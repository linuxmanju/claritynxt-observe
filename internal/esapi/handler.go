// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

package esapi

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"log/slog"
	"net/http"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/apache/arrow-go/v18/arrow"

	"github.com/linuxmanju/claritynxt-observe/internal/metastore"
	"github.com/linuxmanju/claritynxt-observe/internal/model"
	"github.com/linuxmanju/claritynxt-observe/internal/search"
	"github.com/linuxmanju/claritynxt-observe/internal/storage"
)

// Prefix is where the Elasticsearch-compatible API is mounted.
const Prefix = "/api/v1/_elastic"

// CompatVersion is the Elasticsearch version reported to clients.
const CompatVersion = "8.11.0"

// Handler serves the Elasticsearch-compatible API. Index names are tenants.
type Handler struct {
	Engine  *search.Engine
	Meta    metastore.Metastore
	Version string
	Now     func() time.Time
}

type esError struct {
	status int
	typ    string
	reason string
}

func (e *esError) Error() string { return e.reason }

func (e *esError) body() map[string]any {
	cause := map[string]any{"type": e.typ, "reason": e.reason}
	return map[string]any{"error": map[string]any{"root_cause": []any{cause}, "type": e.typ, "reason": e.reason}, "status": e.status}
}

func toESError(err error) *esError {
	var ee *esError
	if errors.As(err, &ee) {
		return ee
	}
	if errors.Is(err, context.Canceled) {
		// The client (e.g. Grafana refreshing a panel) gave up; not a server error.
		return &esError{status: 499, typ: "task_cancelled_exception", reason: "request cancelled by the client"}
	}
	if errors.Is(err, search.ErrBadRequest) {
		return &esError{status: 400, typ: "illegal_argument_exception", reason: err.Error()}
	}
	return &esError{status: 500, typ: "exception", reason: err.Error()}
}

// Register mounts the endpoints on mux.
func (h *Handler) Register(mux *http.ServeMux) {
	mux.HandleFunc("GET "+Prefix, h.info)
	mux.HandleFunc("GET "+Prefix+"/{$}", h.info)
	mux.HandleFunc("HEAD "+Prefix+"/{$}", h.info)
	mux.HandleFunc("GET "+Prefix+"/_cluster/health", h.clusterHealth)
	mux.HandleFunc("GET "+Prefix+"/_cluster/health/{index}", h.clusterHealth)
	mux.HandleFunc("GET "+Prefix+"/_resolve/index/{index}", h.resolveIndexAPI)
	mux.HandleFunc("GET "+Prefix+"/_mapping", h.mapping)
	mux.HandleFunc("GET "+Prefix+"/{index}/_mapping", h.mapping)
	mux.HandleFunc("GET "+Prefix+"/_field_caps", h.fieldCaps)
	mux.HandleFunc("GET "+Prefix+"/{index}/_field_caps", h.fieldCaps)
	mux.HandleFunc("POST "+Prefix+"/{index}/_field_caps", h.fieldCaps)
	for _, m := range []string{"GET", "POST"} {
		mux.HandleFunc(m+" "+Prefix+"/{index}/_search", h.search)
		mux.HandleFunc(m+" "+Prefix+"/_msearch", h.msearch)
		mux.HandleFunc(m+" "+Prefix+"/{index}/_msearch", h.msearch)
	}
	// Catch-all for unsupported endpoints, with an Elasticsearch-style error. It needs at
	// least two segments after the prefix so it can't overlap /api/v1/{tenant}/… routes.
	mux.HandleFunc(Prefix+"/{p}/{rest...}", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, 404, (&esError{status: 404, typ: "unsupported_operation",
			reason: fmt.Sprintf("%s %s is not supported by the ClarityNxt Elasticsearch-compatible API", r.Method, r.URL.Path)}).body())
	})
}

func (h *Handler) now() time.Time {
	if h.Now != nil {
		return h.Now()
	}
	return time.Now()
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=UTF-8")
	w.Header().Set("X-Elastic-Product", "Elasticsearch") // some clients check this header
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(v)
}

func (h *Handler) info(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, 200, map[string]any{
		"name":         "claritynxt-observe",
		"cluster_name": "claritynxt-observe",
		"cluster_uuid": "claritynxt-observe",
		"version": map[string]any{
			"number": CompatVersion, "build_flavor": "default", "build_type": "docker",
			"build_hash": "claritynxt-" + h.Version, "build_date": "2026-01-01T00:00:00.000Z", "build_snapshot": false,
			"lucene_version": "9.8.0", "minimum_wire_compatibility_version": "7.17.0",
			"minimum_index_compatibility_version": "7.0.0",
		},
		"tagline": "ClarityNxt Observe (Elasticsearch-compatible API)",
	})
}

// clusterHealth is used by Grafana's data source health check: green when the metastore
// is reachable, red otherwise.
func (h *Handler) clusterHealth(w http.ResponseWriter, r *http.Request) {
	status, code := "green", 200
	tenants, err := h.Meta.Tenants(r.Context())
	if err != nil {
		status, code = "red", 503
	}
	writeJSON(w, code, map[string]any{
		"cluster_name": "claritynxt-observe", "status": status, "timed_out": false,
		"number_of_nodes": 1, "number_of_data_nodes": 1,
		"active_primary_shards": len(tenants), "active_shards": len(tenants),
		"relocating_shards": 0, "initializing_shards": 0, "unassigned_shards": 0,
		"active_shards_percent_as_number": 100.0,
	})
}

// SpansSuffix selects a tenant's spans: index "acme.spans" = tenant acme, signal spans.
const SpansSuffix = ".spans"

// target is one resolved index: a tenant and a signal.
type target struct {
	name, tenant, signal string
}

func parseIndexName(part string) (tenant, signal string) {
	if t, ok := strings.CutSuffix(part, SpansSuffix); ok {
		return t, model.SignalSpans
	}
	return part, model.SignalLogs
}

// resolveIndex maps an index expression (name, comma list, wildcard) to tenant+signal targets.
func (h *Handler) resolveIndex(ctx context.Context, expr string) ([]target, error) {
	var out []target
	var known []string
	for _, part := range strings.Split(expr, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		pat, signal := parseIndexName(part)
		if strings.ContainsAny(pat, "*?") || pat == "_all" {
			if known == nil {
				var err error
				if known, err = h.Meta.Tenants(ctx); err != nil {
					return nil, err
				}
			}
			if pat == "_all" {
				pat = "*"
			}
			for _, t := range known {
				if ok, _ := path.Match(pat, t); ok {
					name := t
					if signal == model.SignalSpans {
						name += SpansSuffix
					}
					out = append(out, target{name: name, tenant: t, signal: signal})
				}
			}
			continue
		}
		if err := storage.ValidateTenant(pat); err != nil {
			return nil, &esError{status: 404, typ: "index_not_found_exception", reason: fmt.Sprintf("no such index [%s]: %v", part, err)}
		}
		out = append(out, target{name: part, tenant: pat, signal: signal})
	}
	return out, nil
}

// resolveIndexAPI implements GET /_resolve/index/{expr} (Grafana's index picker). Wildcards
// list each tenant's logs index and, unless the pattern already targets spans, its spans index.
func (h *Handler) resolveIndexAPI(w http.ResponseWriter, r *http.Request) {
	expr := r.PathValue("index")
	targets, err := h.resolveIndex(r.Context(), expr)
	if err != nil {
		e := toESError(err)
		writeJSON(w, e.status, e.body())
		return
	}
	if strings.ContainsAny(expr, "*?") && !strings.HasSuffix(expr, SpansSuffix) {
		var spanExpr []string
		for _, part := range strings.Split(expr, ",") {
			spanExpr = append(spanExpr, strings.TrimSpace(part)+SpansSuffix)
		}
		more, err := h.resolveIndex(r.Context(), strings.Join(spanExpr, ","))
		if err == nil {
			targets = append(targets, more...)
		}
	}
	indices := make([]map[string]any, 0, len(targets))
	for _, t := range targets {
		indices = append(indices, map[string]any{"name": t.name, "attributes": []string{"open"}})
	}
	writeJSON(w, 200, map[string]any{"indices": indices, "aliases": []any{}, "data_streams": []any{}})
}

var spanMappingProps = map[string]any{
	model.ColTimestamp:     map[string]any{"type": "date", "format": "strict_date_optional_time||epoch_millis"},
	model.ColDurationUS:    map[string]any{"type": "long"},
	model.ColTraceID:       map[string]any{"type": "keyword"},
	model.ColSpanID:        map[string]any{"type": "keyword"},
	model.ColParentSpanID:  map[string]any{"type": "keyword"},
	model.ColService:       map[string]any{"type": "keyword"},
	model.ColName:          map[string]any{"type": "keyword"},
	model.ColKind:          map[string]any{"type": "keyword"},
	model.ColStatus:        map[string]any{"type": "keyword"},
	model.ColStatusMessage: map[string]any{"type": "keyword"},
	model.ColAttributes:    map[string]any{"type": "object", "enabled": false},
	model.ColEvents:        map[string]any{"type": "object", "enabled": false},
}

func propsFor(signal string) map[string]any {
	if signal == model.SignalSpans {
		return spanMappingProps
	}
	return mappingProps
}

var mappingProps = map[string]any{
	model.ColTimestamp:  map[string]any{"type": "date", "format": "strict_date_optional_time||epoch_millis"},
	model.ColService:    map[string]any{"type": "keyword"},
	model.ColSeverity:   map[string]any{"type": "keyword"},
	model.ColHost:       map[string]any{"type": "keyword"},
	model.ColTraceID:    map[string]any{"type": "keyword"},
	model.ColSpanID:     map[string]any{"type": "keyword"},
	model.ColBody:       map[string]any{"type": "text"},
	model.ColAttributes: map[string]any{"type": "object", "enabled": false},
}

func (h *Handler) mapping(w http.ResponseWriter, r *http.Request) {
	expr := r.PathValue("index")
	if expr == "" {
		expr = "*"
	}
	targets, err := h.resolveIndex(r.Context(), expr)
	if err != nil {
		e := toESError(err)
		writeJSON(w, e.status, e.body())
		return
	}
	out := map[string]any{}
	for _, t := range targets {
		out[t.name] = map[string]any{"mappings": map[string]any{"properties": propsFor(t.signal)}}
	}
	writeJSON(w, 200, out)
}

func (h *Handler) fieldCaps(w http.ResponseWriter, r *http.Request) {
	expr := r.PathValue("index")
	if expr == "" {
		expr = "*"
	}
	targets, _ := h.resolveIndex(r.Context(), expr)
	names := []string{}
	fields := map[string]any{}
	for _, t := range targets {
		names = append(names, t.name)
		for name, p := range propsFor(t.signal) {
			typ := p.(map[string]any)["type"].(string)
			fields[name] = map[string]any{typ: map[string]any{"type": typ, "searchable": typ != "object",
				"aggregatable": typ == "keyword" || typ == "date" || typ == "long"}}
		}
	}
	writeJSON(w, 200, map[string]any{"indices": names, "fields": fields})
}

func (h *Handler) search(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(io.LimitReader(r.Body, 8<<20))
	if err != nil {
		e := toESError(err)
		writeJSON(w, e.status, e.body())
		return
	}
	resp, eerr := h.runOne(r.Context(), r.PathValue("index"), body)
	if eerr != nil {
		writeJSON(w, eerr.status, eerr.body())
		return
	}
	writeJSON(w, 200, resp)
}

// msearch handles the NDJSON multi-search Grafana sends: header line, body line, ...
func (h *Handler) msearch(w http.ResponseWriter, r *http.Request) {
	sc := bufio.NewScanner(io.LimitReader(r.Body, 32<<20))
	sc.Buffer(make([]byte, 64<<10), 8<<20)
	var lines [][]byte
	for sc.Scan() {
		if l := bytes.TrimSpace(sc.Bytes()); len(l) > 0 {
			lines = append(lines, bytes.Clone(l))
		}
	}
	if err := sc.Err(); err != nil || len(lines)%2 != 0 {
		writeJSON(w, 400, (&esError{status: 400, typ: "parse_exception", reason: "msearch body must be pairs of header and body lines"}).body())
		return
	}
	started := time.Now()
	responses := make([]any, 0, len(lines)/2)
	for i := 0; i < len(lines); i += 2 {
		var hdr struct {
			Index json.RawMessage `json:"index"`
		}
		json.Unmarshal(lines[i], &hdr)
		index := r.PathValue("index")
		if len(hdr.Index) > 0 {
			var s string
			var arr []string
			if json.Unmarshal(hdr.Index, &s) == nil {
				index = s
			} else if json.Unmarshal(hdr.Index, &arr) == nil {
				index = strings.Join(arr, ",")
			}
		}
		slog.Debug("es msearch", "index", index, "body", truncate(string(lines[i+1]), 2000))
		resp, eerr := h.runOne(r.Context(), index, lines[i+1])
		if eerr != nil {
			switch {
			case eerr.status == 499:
				slog.Debug("es search cancelled by client", "index", index)
			case eerr.status >= 500:
				slog.Error("es search failed", "index", index, "err", eerr.reason)
			default:
				slog.Info("es search rejected", "index", index, "reason", eerr.reason)
			}
			responses = append(responses, eerr.body())
			continue
		}
		resp["status"] = 200
		responses = append(responses, resp)
	}
	writeJSON(w, 200, map[string]any{"took": time.Since(started).Milliseconds(), "responses": responses})
}

func truncate(s string, n int) string {
	if len(s) > n {
		return s[:n] + "…"
	}
	return s
}

// runOne executes one search body against an index expression.
func (h *Handler) runOne(ctx context.Context, index string, raw []byte) (map[string]any, *esError) {
	started := time.Now()
	if index == "" {
		return nil, &esError{status: 400, typ: "action_request_validation_exception", reason: "no index specified"}
	}
	targets, err := h.resolveIndex(ctx, index)
	if err != nil {
		return nil, toESError(err)
	}
	if len(targets) > 1 {
		var names []string
		for _, t := range targets {
			names = append(names, t.name)
		}
		return nil, &esError{status: 400, typ: "illegal_argument_exception",
			reason: fmt.Sprintf("searching several indices at once (%s) is not supported yet; use one", strings.Join(names, ","))}
	}
	signal := model.SignalLogs
	if len(targets) == 1 {
		signal = targets[0].signal
	}
	var b SearchBody
	if len(bytes.TrimSpace(raw)) > 0 {
		dec := json.NewDecoder(bytes.NewReader(raw))
		if err := dec.Decode(&b); err != nil {
			return nil, &esError{status: 400, typ: "parsing_exception", reason: "invalid search body: " + err.Error()}
		}
	}
	p, err := translate(b, h.now(), signal)
	if err != nil {
		return nil, toESError(err)
	}
	if len(targets) == 0 { // wildcard matched nothing
		return h.envelope(started, nil, 0, "eq", nil), nil
	}
	tenant, indexName := targets[0].tenant, targets[0].name

	var aggsOut map[string]any
	var total int64 = -1
	if len(p.aggs) > 0 {
		states := newStates(p.aggs)
		strs, nums := map[string]bool{}, map[string]bool{}
		columnsFor(p.aggs, strs, nums)
		cols := []string{model.ColTimestamp}
		for c := range strs {
			cols = append(cols, c)
		}
		for c := range nums {
			cols = append(cols, c)
		}
		var n int64
		var sumFn func([]storage.SummaryRow) error
		if summaryCompatible(p.aggs) {
			sumFn = func(rows []storage.SummaryRow) error {
				n += feedSummary(states, rows)
				return nil
			}
		}
		if _, err := h.Engine.ScanColumnsOrSummaries(ctx, signal, tenant, p.query, p.start, p.end, cols, func(rec arrow.RecordBatch) error {
			n += feed(states, rec, strs, nums)
			return nil
		}, sumFn); err != nil {
			return nil, toESError(err)
		}
		total = n
		if aggsOut, err = render(states, p.start, p.end, p.hasRange); err != nil {
			return nil, toESError(err)
		}
	}

	if signal == model.SignalSpans {
		var hits []any
		if p.size > 0 || total < 0 {
			var n int64
			hits, n, err = h.spanHits(ctx, tenant, indexName, p)
			if err != nil {
				return nil, toESError(err)
			}
			if total < 0 {
				total = n
			}
		}
		return h.envelope(started, hits, total, "eq", aggsOut), nil
	}

	var hits []search.Hit
	if p.size > 0 || (total < 0 && p.trackTotal) || (total < 0 && p.size == 0) {
		sortBy := search.SortTime
		if p.byScore {
			sortBy = search.SortScore
		}
		needCount := total < 0 && (p.trackTotal || p.size == 0)
		limit := p.size
		if limit == 0 {
			limit = 1
		}
		q := p.query
		resp, err := h.Engine.Search(ctx, search.Request{Tenant: tenant, Parsed: &q, Start: p.start, End: p.end,
			Limit: limit, Sort: sortBy, Ascending: p.ascending, Count: needCount})
		if err != nil {
			return nil, toESError(err)
		}
		if p.size > 0 {
			hits = resp.Hits
		}
		if resp.NumHits != nil {
			total = *resp.NumHits
		}
	}
	relation := "eq"
	if total < 0 {
		total = int64(len(hits))
		if len(hits) == p.size {
			relation = "gte"
		}
	}
	return h.envelope(started, logHits(hits, indexName), total, relation, aggsOut), nil
}

func logHits(hits []search.Hit, index string) []any {
	out := make([]any, 0, len(hits))
	for _, hit := range hits {
		src := map[string]any{
			model.ColTimestamp: hit.Timestamp.UTC().Format("2006-01-02T15:04:05.000000Z"),
			model.ColBody:      hit.Body,
		}
		for k, v := range map[string]string{model.ColService: hit.Service, model.ColSeverity: hit.Severity,
			model.ColHost: hit.Host, model.ColTraceID: hit.TraceID, model.ColSpanID: hit.SpanID} {
			if v != "" {
				src[k] = v
			}
		}
		if len(hit.Attributes) > 0 {
			src[model.ColAttributes] = hit.Attributes
		}
		var score any
		if hit.Score != nil {
			score = *hit.Score
		}
		out = append(out, map[string]any{
			"_index": index, "_id": stableID(hit), "_score": score, "_source": src,
			"sort": []any{hit.Timestamp.UnixMilli()},
		})
	}
	return out
}

func (h *Handler) envelope(started time.Time, out []any, total int64, relation string, aggs map[string]any) map[string]any {
	if out == nil {
		out = []any{}
	}
	resp := map[string]any{
		"took": time.Since(started).Milliseconds(), "timed_out": false,
		"_shards": map[string]any{"total": 1, "successful": 1, "skipped": 0, "failed": 0},
		"hits":    map[string]any{"total": map[string]any{"value": total, "relation": relation}, "max_score": nil, "hits": out},
	}
	if aggs != nil {
		resp["aggregations"] = aggs
	}
	return resp
}

// stableID derives a deterministic document ID, so clients can de-duplicate rows that
// appear twice across search_after pages (boundaries are inclusive at ms precision).
func stableID(h search.Hit) string {
	f := fnv.New64a()
	fmt.Fprintf(f, "%d\x00%s\x00%s\x00%s\x00%s\x00%s", h.Timestamp.UnixMicro(), h.Service, h.Host, h.TraceID, h.SpanID, h.Body)
	return strconv.FormatUint(f.Sum64(), 16)
}
