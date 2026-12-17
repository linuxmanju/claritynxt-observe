// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

// Package jaeger implements the Jaeger query HTTP API used by Grafana's built-in Jaeger
// data source, on top of span datasets: services, operations, trace by ID, trace search
// and the service dependency graph.
package jaeger

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"

	"github.com/linuxmanju/claritynxt-observe/internal/model"
	"github.com/linuxmanju/claritynxt-observe/internal/search"
	"github.com/linuxmanju/claritynxt-observe/internal/storage"
)

// Prefix is where the API is mounted; the tenant follows: /api/v1/_jaeger/{tenant}/api/...
// Configure Grafana's Jaeger data source URL as http://<host>:7280/api/v1/_jaeger/<tenant>.
const Prefix = "/api/v1/_jaeger"

const (
	defaultLimit = 20
	maxLimit     = 1500
	// maxDependencySpans bounds the dependency-graph computation.
	maxDependencySpans = 5_000_000
)

// Handler serves the Jaeger-compatible API.
type Handler struct {
	Engine   *search.Engine
	Lookback time.Duration // default search/lookup range when the client sends none (24h)
	Now      func() time.Time

	mu    sync.Mutex
	cache map[string]cached // services per tenant, refreshed every 30s
}

type cached struct {
	at   time.Time
	vals []string
}

// Register mounts the endpoints on mux.
func (h *Handler) Register(mux *http.ServeMux) {
	p := Prefix + "/{tenant}/api"
	mux.HandleFunc("GET "+p+"/services", h.services)
	mux.HandleFunc("GET "+p+"/services/{service}/operations", h.serviceOperations)
	mux.HandleFunc("GET "+p+"/operations", h.operations)
	mux.HandleFunc("GET "+p+"/traces/{traceID}", h.trace)
	mux.HandleFunc("GET "+p+"/traces", h.searchTraces)
	mux.HandleFunc("GET "+p+"/dependencies", h.dependencies)
}

func (h *Handler) now() time.Time {
	if h.Now != nil {
		return h.Now()
	}
	return time.Now()
}

func (h *Handler) lookback() time.Duration {
	if h.Lookback > 0 {
		return h.Lookback
	}
	return 24 * time.Hour
}

// ---- responses ----

type apiError struct {
	Code int    `json:"code"`
	Msg  string `json:"msg"`
}

func writeData(w http.ResponseWriter, data any, total int) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{"data": data, "total": total, "limit": 0, "offset": 0, "errors": nil})
}

func writeErr(w http.ResponseWriter, code int, err error) {
	if code >= 500 && !errors.Is(err, context.Canceled) {
		slog.Error("jaeger request failed", "err", err)
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(map[string]any{"data": nil, "total": 0, "limit": 0, "offset": 0,
		"errors": []apiError{{Code: code, Msg: err.Error()}}})
}

func statusOf(err error) int {
	switch {
	case errors.Is(err, search.ErrBadRequest):
		return 400
	case errors.Is(err, context.Canceled):
		return 499
	}
	return 500
}

// ---- reading spans ----

var spanCols = search.SpanColumns

func (h *Handler) scan(ctx context.Context, tenant string, q search.Query, start, end time.Time, cols []string,
	fn func(arrow.RecordBatch) error) error {
	_, err := h.Engine.ScanColumns(ctx, model.SignalSpans, tenant, q, start, end, cols, fn)
	return err
}

func eq(column string, vals ...string) search.Filter {
	return search.Filter{Column: column, Values: vals}
}

// ---- time parameters ----

// timeRange reads start/end (Unix µs) or lookback ("1h", "2d") from the query string.
func (h *Handler) timeRange(r *http.Request) (time.Time, time.Time, error) {
	now := h.now()
	end, start := now.Add(time.Minute), now.Add(-h.lookback())
	v := r.URL.Query()
	if s := v.Get("end"); s != "" {
		n, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			return start, end, fmt.Errorf("%w: bad end %q (Unix microseconds)", search.ErrBadRequest, s)
		}
		end = time.UnixMicro(n)
	}
	if lb := v.Get("lookback"); lb != "" && lb != "custom" {
		d, err := parseLookback(lb)
		if err != nil {
			return start, end, err
		}
		start = end.Add(-d)
	}
	if s := v.Get("start"); s != "" {
		n, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			return start, end, fmt.Errorf("%w: bad start %q (Unix microseconds)", search.ErrBadRequest, s)
		}
		start = time.UnixMicro(n)
	}
	if !start.Before(end) {
		return start, end, fmt.Errorf("%w: start must be before end", search.ErrBadRequest)
	}
	return start, end, nil
}

func parseLookback(s string) (time.Duration, error) {
	if strings.HasSuffix(s, "d") {
		n, err := strconv.Atoi(strings.TrimSuffix(s, "d"))
		if err == nil && n > 0 {
			return time.Duration(n) * 24 * time.Hour, nil
		}
	}
	d, err := time.ParseDuration(s)
	if err != nil || d <= 0 {
		return 0, fmt.Errorf("%w: bad lookback %q", search.ErrBadRequest, s)
	}
	return d, nil
}

func tenantOf(r *http.Request) (string, error) {
	t := r.PathValue("tenant")
	if err := storage.ValidateTenant(t); err != nil {
		return "", fmt.Errorf("%w: %v", search.ErrBadRequest, err)
	}
	return t, nil
}

// ---- endpoints ----

func (h *Handler) distinct(ctx context.Context, tenant string, q search.Query, start, end time.Time, column string) ([]string, error) {
	seen := map[string]bool{}
	err := h.scan(ctx, tenant, q, start, end, []string{column}, func(rec arrow.RecordBatch) error {
		c, ok := search.Col(rec, column).(*array.String)
		if !ok {
			return nil
		}
		for i := 0; i < c.Len(); i++ {
			v := c.Value(i) // borrowed: read-only lookup, clone on insert
			if v != "" && !seen[v] {
				seen[strings.Clone(v)] = true
			}
		}
		return nil
	})
	out := make([]string, 0, len(seen))
	for v := range seen {
		out = append(out, v)
	}
	slices.Sort(out)
	return out, err
}

func (h *Handler) services(w http.ResponseWriter, r *http.Request) {
	tenant, err := tenantOf(r)
	if err != nil {
		writeErr(w, 400, err)
		return
	}
	h.mu.Lock()
	if c, ok := h.cache[tenant]; ok && time.Since(c.at) < 30*time.Second {
		h.mu.Unlock()
		writeData(w, c.vals, len(c.vals))
		return
	}
	h.mu.Unlock()
	now := h.now()
	vals, err := h.distinct(r.Context(), tenant, search.Query{}, now.Add(-h.lookback()), now.Add(time.Minute), model.ColService)
	if err != nil {
		writeErr(w, statusOf(err), err)
		return
	}
	h.mu.Lock()
	if h.cache == nil {
		h.cache = map[string]cached{}
	}
	h.cache[tenant] = cached{at: time.Now(), vals: vals}
	h.mu.Unlock()
	writeData(w, vals, len(vals))
}

type operation struct {
	Name     string `json:"name"`
	SpanKind string `json:"spanKind"`
}

func (h *Handler) listOperations(ctx context.Context, tenant, service, kind string) ([]operation, error) {
	now := h.now()
	q := search.Query{Filters: []search.Filter{eq(model.ColService, service)}}
	if kind != "" {
		q.Filters = append(q.Filters, eq(model.ColKind, strings.ToUpper(kind)))
	}
	seen := map[[2]string]bool{}
	err := h.scan(ctx, tenant, q, now.Add(-h.lookback()), now.Add(time.Minute), []string{model.ColName, model.ColKind},
		func(rec arrow.RecordBatch) error {
			name, k := search.StrCol(rec, model.ColName), search.StrCol(rec, model.ColKind)
			for i := 0; i < int(rec.NumRows()); i++ {
				seen[[2]string{name(i), strings.ToLower(k(i))}] = true
			}
			return nil
		})
	ops := make([]operation, 0, len(seen))
	for k := range seen {
		ops = append(ops, operation{Name: k[0], SpanKind: k[1]})
	}
	slices.SortFunc(ops, func(a, b operation) int { return strings.Compare(a.Name+a.SpanKind, b.Name+b.SpanKind) })
	return ops, err
}

func (h *Handler) serviceOperations(w http.ResponseWriter, r *http.Request) {
	tenant, err := tenantOf(r)
	if err != nil {
		writeErr(w, 400, err)
		return
	}
	ops, err := h.listOperations(r.Context(), tenant, r.PathValue("service"), "")
	if err != nil {
		writeErr(w, statusOf(err), err)
		return
	}
	var names []string
	for _, o := range ops {
		if !slices.Contains(names, o.Name) {
			names = append(names, o.Name)
		}
	}
	if names == nil {
		names = []string{}
	}
	writeData(w, names, len(names))
}

func (h *Handler) operations(w http.ResponseWriter, r *http.Request) {
	tenant, err := tenantOf(r)
	if err != nil {
		writeErr(w, 400, err)
		return
	}
	svc := r.URL.Query().Get("service")
	if svc == "" {
		writeErr(w, 400, errors.New("service is required"))
		return
	}
	ops, err := h.listOperations(r.Context(), tenant, svc, r.URL.Query().Get("spanKind"))
	if err != nil {
		writeErr(w, statusOf(err), err)
		return
	}
	writeData(w, ops, len(ops))
}

// normTraceID lowercases and left-pads 64-bit IDs to the stored 128-bit hex form.
func normTraceID(id string) string {
	id = strings.ToLower(strings.TrimSpace(id))
	if len(id) < 32 {
		id = strings.Repeat("0", 32-len(id)) + id
	}
	return id
}

// fetchTraces loads every span of the given traces in [start, end).
func (h *Handler) fetchTraces(ctx context.Context, tenant string, ids []string, start, end time.Time) (map[string][]model.Span, error) {
	out := map[string][]model.Span{}
	q := search.Query{Filters: []search.Filter{eq(model.ColTraceID, ids...)}}
	err := h.scan(ctx, tenant, q, start, end, spanCols, func(rec arrow.RecordBatch) error {
		for _, s := range search.ReadSpans(rec) {
			out[s.TraceID] = append(out[s.TraceID], s)
		}
		return nil
	})
	return out, err
}

func (h *Handler) trace(w http.ResponseWriter, r *http.Request) {
	tenant, err := tenantOf(r)
	if err != nil {
		writeErr(w, 400, err)
		return
	}
	start, end, err := h.timeRange(r)
	if err != nil {
		writeErr(w, 400, err)
		return
	}
	id := normTraceID(r.PathValue("traceID"))
	traces, err := h.fetchTraces(r.Context(), tenant, []string{id}, start, end)
	if err != nil {
		writeErr(w, statusOf(err), err)
		return
	}
	spans := traces[id]
	if len(spans) == 0 {
		writeErr(w, 404, fmt.Errorf("trace not found"))
		return
	}
	writeData(w, []any{toJaegerTrace(id, spans)}, 1)
}

// tagMatch reports whether a span satisfies one Jaeger tag condition.
func tagMatch(s *model.Span, attrs map[string]string, k, v string) bool {
	switch k {
	case "error":
		return (s.Status == "ERROR") == (v == "true")
	case "span.kind":
		return strings.EqualFold(s.Kind, v)
	case "otel.status_code":
		return strings.EqualFold(s.Status, v)
	}
	got, ok := attrs[k]
	return ok && got == v
}

func (h *Handler) searchTraces(w http.ResponseWriter, r *http.Request) {
	tenant, err := tenantOf(r)
	if err != nil {
		writeErr(w, 400, err)
		return
	}
	v := r.URL.Query()
	service := v.Get("service")
	if service == "" {
		writeErr(w, 400, errors.New("service is required"))
		return
	}
	start, end, err := h.timeRange(r)
	if err != nil {
		writeErr(w, 400, err)
		return
	}
	limit := defaultLimit
	if s := v.Get("limit"); s != "" {
		if n, err := strconv.Atoi(s); err == nil && n > 0 {
			limit = min(n, maxLimit)
		}
	}
	q := search.Query{Filters: []search.Filter{eq(model.ColService, service)}}
	if op := v.Get("operation"); op != "" && op != "all" {
		q.Filters = append(q.Filters, eq(model.ColName, op))
	}
	var rg search.Range
	for _, p := range []struct {
		param string
		dst   **int64
	}{{"minDuration", &rg.Min}, {"maxDuration", &rg.Max}} {
		if s := v.Get(p.param); s != "" {
			d, err := time.ParseDuration(s)
			if err != nil {
				writeErr(w, 400, fmt.Errorf("bad %s %q", p.param, s))
				return
			}
			us := d.Microseconds()
			*p.dst = &us
		}
	}
	if rg.Min != nil || rg.Max != nil {
		rg.Column = model.ColDurationUS
		q.Ranges = append(q.Ranges, rg)
	}
	tags := map[string]string{}
	if s := v.Get("tags"); s != "" {
		var raw map[string]any
		if err := json.Unmarshal([]byte(s), &raw); err != nil {
			writeErr(w, 400, fmt.Errorf("tags must be a JSON object: %v", err))
			return
		}
		for k, val := range raw {
			tags[k] = fmt.Sprint(val)
		}
	}
	for _, t := range v["tag"] { // Jaeger UI form: tag=key:value
		if k, val, ok := strings.Cut(t, ":"); ok {
			tags[k] = val
		}
	}
	if s, ok := tags["error"]; ok && s == "true" {
		q.Filters = append(q.Filters, eq(model.ColStatus, "ERROR"))
	}

	// 1. Find matching spans; remember the latest start per trace.
	latest := map[string]time.Time{}
	cols := []string{model.ColTimestamp, model.ColDurationUS, model.ColTraceID, model.ColStatus, model.ColKind, model.ColAttributes}
	err = h.scan(r.Context(), tenant, q, start, end, cols, func(rec arrow.RecordBatch) error {
		for _, s := range search.ReadSpans(rec) {
			if len(tags) > 0 {
				attrs := flatAttrs(s.Attributes)
				ok := true
				for k, val := range tags {
					if !tagMatch(&s, attrs, k, val) {
						ok = false
						break
					}
				}
				if !ok {
					continue
				}
			}
			if s.Start.After(latest[s.TraceID]) {
				latest[s.TraceID] = s.Start
			}
		}
		return nil
	})
	if err != nil {
		writeErr(w, statusOf(err), err)
		return
	}
	ids := make([]string, 0, len(latest))
	for id := range latest {
		ids = append(ids, id)
	}
	slices.SortFunc(ids, func(a, b string) int { return latest[b].Compare(latest[a]) })
	if len(ids) > limit {
		ids = ids[:limit]
	}
	if len(ids) == 0 {
		writeData(w, []any{}, 0)
		return
	}
	// 2. Load whole traces. Spans of a trace can start before the search window.
	traces, err := h.fetchTraces(r.Context(), tenant, ids, start.Add(-time.Hour), end.Add(time.Hour))
	if err != nil {
		writeErr(w, statusOf(err), err)
		return
	}
	out := make([]any, 0, len(ids))
	for _, id := range ids {
		if spans := traces[id]; len(spans) > 0 {
			out = append(out, toJaegerTrace(id, spans))
		}
	}
	writeData(w, out, len(out))
}

type dependency struct {
	Parent    string `json:"parent"`
	Child     string `json:"child"`
	CallCount int64  `json:"callCount"`
}

func (h *Handler) dependencies(w http.ResponseWriter, r *http.Request) {
	tenant, err := tenantOf(r)
	if err != nil {
		writeErr(w, 400, err)
		return
	}
	v := r.URL.Query()
	end := h.now()
	if s := v.Get("endTs"); s != "" {
		n, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			writeErr(w, 400, fmt.Errorf("bad endTs %q (Unix ms)", s))
			return
		}
		end = time.UnixMilli(n)
	}
	lookback := time.Hour
	if s := v.Get("lookback"); s != "" {
		n, err := strconv.ParseInt(s, 10, 64)
		if err != nil || n <= 0 {
			writeErr(w, 400, fmt.Errorf("bad lookback %q (ms)", s))
			return
		}
		lookback = time.Duration(n) * time.Millisecond
	}
	type node struct{ svc, parent string }
	byTrace := map[string]map[string]node{}
	var rows int
	cols := []string{model.ColTraceID, model.ColSpanID, model.ColParentSpanID, model.ColService}
	err = h.scan(r.Context(), tenant, search.Query{}, end.Add(-lookback), end, cols, func(rec arrow.RecordBatch) error {
		tid, sid, pid, svc := search.StrCol(rec, model.ColTraceID), search.StrCol(rec, model.ColSpanID), search.StrCol(rec, model.ColParentSpanID), search.StrCol(rec, model.ColService)
		for i := 0; i < int(rec.NumRows()); i++ {
			if rows++; rows > maxDependencySpans {
				return fmt.Errorf("%w: too many spans for a dependency graph; use a shorter lookback", search.ErrBadRequest)
			}
			t := tid(i)
			m := byTrace[t]
			if m == nil {
				m = map[string]node{}
				byTrace[t] = m
			}
			m[sid(i)] = node{svc: svc(i), parent: pid(i)}
		}
		return nil
	})
	if err != nil {
		writeErr(w, statusOf(err), err)
		return
	}
	counts := map[[2]string]int64{}
	for _, spans := range byTrace {
		for _, n := range spans {
			if p, ok := spans[n.parent]; ok && p.svc != n.svc {
				counts[[2]string{p.svc, n.svc}]++
			}
		}
	}
	deps := make([]dependency, 0, len(counts))
	for k, c := range counts {
		deps = append(deps, dependency{Parent: k[0], Child: k[1], CallCount: c})
	}
	slices.SortFunc(deps, func(a, b dependency) int { return strings.Compare(a.Parent+"→"+a.Child, b.Parent+"→"+b.Child) })
	writeData(w, deps, len(deps))
}
