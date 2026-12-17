// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

package search

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	lance "github.com/lance-format/lance-go"

	"github.com/linuxmanju/claritynxt-observe/internal/metastore"
	"github.com/linuxmanju/claritynxt-observe/internal/model"
	"github.com/linuxmanju/claritynxt-observe/internal/storage"
)

// Sort orders.
const (
	SortTime  = "time"  // newest first (exact)
	SortScore = "score" // BM25 per window, merged (approximate across windows)
)

const (
	DefaultLimit = 100
	MaxLimit     = 10_000
)

// Request is a search request.
type Request struct {
	Tenant string
	Query  string
	Start  time.Time
	End    time.Time
	Limit  int
	Sort   string
	Count  bool // also compute the total number of matches (scans all windows)

	// Parsed, if set, is used instead of parsing Query (e.g. a translated Lucene query).
	Parsed *Query
	// Ascending returns the oldest matches first (time sort only).
	Ascending bool
}

// Hit is one matching log record.
type Hit struct {
	Timestamp  time.Time       `json:"ts"`
	Service    string          `json:"service,omitempty"`
	Severity   string          `json:"severity,omitempty"`
	Host       string          `json:"host,omitempty"`
	TraceID    string          `json:"trace_id,omitempty"`
	SpanID     string          `json:"span_id,omitempty"`
	Body       string          `json:"body"`
	Attributes json.RawMessage `json:"attributes,omitempty"`
	Score      *float32        `json:"score,omitempty"`
}

// Response is a search response.
type Response struct {
	Hits           []Hit  `json:"hits"`
	NumHits        *int64 `json:"num_hits,omitempty"`
	WindowsTotal   int    `json:"windows_total"`
	WindowsScanned int    `json:"windows_scanned"`
	Sort           string `json:"sort"`
	TookMS         int64  `json:"took_ms"`
}

// ErrBadRequest marks invalid requests (HTTP 400).
var ErrBadRequest = errors.New("bad request")

// Engine executes searches.
type Engine struct {
	Store    *storage.Store
	Meta     metastore.Metastore
	Parallel int // concurrent windows for score sort and counts (default 8)
}

var hitColumns = []string{
	model.ColTimestamp, model.ColService, model.ColSeverity, model.ColHost,
	model.ColTraceID, model.ColSpanID, model.ColBody, model.ColAttributes,
}

func badRequest(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrBadRequest, fmt.Sprintf(format, args...))
}

func (r *Request) normalize(now time.Time) error {
	if err := storage.ValidateTenant(r.Tenant); err != nil {
		return badRequest("%v", err)
	}
	if r.End.IsZero() {
		r.End = now
	}
	if r.Start.IsZero() {
		r.Start = r.End.Add(-time.Hour)
	}
	if !r.Start.Before(r.End) {
		return badRequest("start must be before end")
	}
	if r.Limit <= 0 {
		r.Limit = DefaultLimit
	}
	if r.Limit > MaxLimit {
		return badRequest("limit must be ≤ %d", MaxLimit)
	}
	switch r.Sort {
	case "":
		r.Sort = SortTime
	case SortTime, SortScore:
	default:
		return badRequest("sort must be %q or %q", SortTime, SortScore)
	}
	return nil
}

// Search runs req.
func (e *Engine) Search(ctx context.Context, req Request) (Response, error) {
	started := time.Now()
	if err := req.normalize(started); err != nil {
		return Response{}, err
	}
	var q Query
	if req.Parsed != nil {
		q = *req.Parsed
	} else {
		var err error
		if q, err = Parse(req.Query); err != nil {
			return Response{}, badRequest("%v", err)
		}
	}
	if !q.HasText() && req.Sort == SortScore {
		req.Sort = SortTime // nothing to score
	}
	windows, err := e.Meta.ListWindows(ctx, model.SignalLogs, req.Tenant, req.Start, req.End)
	if err != nil {
		return Response{}, err
	}
	if !req.Ascending {
		slices.Reverse(windows) // newest first
	}
	filter := q.SQLFilter(req.Start, req.End)

	resp := Response{Sort: req.Sort, WindowsTotal: len(windows), Hits: []Hit{}}
	switch req.Sort {
	case SortTime:
		err = e.byTime(ctx, q, filter, windows, req.Limit, req.Ascending, &resp)
	case SortScore:
		err = e.byScore(ctx, q, filter, windows, req.Limit, &resp)
	}
	if err != nil {
		return Response{}, err
	}
	if req.Count {
		n, err := e.count(ctx, q, filter, windows)
		if err != nil {
			return Response{}, err
		}
		resp.NumHits = &n
	}
	resp.TookMS = time.Since(started).Milliseconds()
	return resp, nil
}

// ftsQuery builds the full-text query; nil if the query has no text.
func ftsQuery(q Query) (*lance.FTSQuery, error) {
	var parts []*lance.FTSQuery
	closeAll := func() {
		for _, p := range parts {
			p.Close()
		}
	}
	if len(q.Terms) > 0 {
		m, err := lance.NewFTSMatchQuery(strings.Join(q.Terms, " "), model.ColBody,
			lance.FTSMatchOptions{Operator: lance.MatchOperatorAnd})
		if err != nil {
			return nil, err
		}
		parts = append(parts, m)
	}
	for _, f := range q.Fuzzy {
		m, err := lance.NewFTSMatchQuery(f.Word, model.ColBody,
			lance.FTSMatchOptions{Operator: lance.MatchOperatorAnd, Fuzziness: int64(f.Edits)})
		if err != nil {
			closeAll()
			return nil, err
		}
		parts = append(parts, m)
	}
	for _, ph := range q.Phrases {
		p, err := lance.NewFTSPhraseQuery(ph, model.ColBody, lance.FTSPhraseOptions{})
		if err != nil {
			closeAll()
			return nil, err
		}
		parts = append(parts, p)
	}
	switch len(parts) {
	case 0:
		return nil, nil
	case 1:
		return parts[0], nil
	}
	occurs := make([]lance.FTSOccur, len(parts))
	for i := range occurs {
		occurs[i] = lance.FTSOccurMust
	}
	b, err := lance.NewFTSBooleanQuery(occurs, parts)
	closeAll() // the boolean query keeps its own references
	return b, err
}

// textOpts returns scan options for the query text. Prefilter is mandatory: without it,
// Lance applies the SQL filter after taking the top-k matches and silently drops results.
func textOpts(q Query, filter string) ([]lance.ScanOption, func(), error) {
	opts := []lance.ScanOption{lance.WithSQLFilter(filter)}
	fq, err := ftsQuery(q)
	if err != nil {
		return nil, nil, badRequest("%v", err)
	}
	if fq == nil {
		return opts, func() {}, nil
	}
	opts = append(opts, lance.WithFTSQuery(fq), lance.WithVectorPrefilter(true))
	return opts, func() { fq.Close() }, nil
}

func (e *Engine) open(ctx context.Context, wi metastore.WindowInfo) (*lance.Dataset, error) {
	ds, err := e.Store.Open(ctx, wi.Window)
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", wi.Window.Key(), err)
	}
	return ds, nil
}

// byTime walks hours newest-first (or oldest-first). Different hours don't overlap in time,
// so once the limit is reached in earlier-visited hours, later hours can't contribute. The
// partitions of one hour DO overlap, so they're searched in parallel (each returns its
// newest `need`) and merged before deciding whether to continue.
func (e *Engine) byTime(ctx context.Context, q Query, filter string, windows []metastore.WindowInfo, limit int, asc bool, resp *Response) error {
	for _, group := range groupByHour(windows) {
		need := limit - len(resp.Hits)
		if need <= 0 {
			break
		}
		if len(group) == 1 {
			hits, err := e.windowByTime(ctx, q, filter, group[0], need, asc)
			if err != nil {
				return err
			}
			resp.WindowsScanned++
			resp.Hits = append(resp.Hits, hits...)
			continue
		}
		parts := make([][]Hit, len(group))
		err := e.forEach(ctx, group, func(i int, wi metastore.WindowInfo) error {
			var err error
			parts[i], err = e.windowByTime(ctx, q, filter, wi, need, asc)
			return err
		})
		if err != nil {
			return err
		}
		var merged []Hit
		for _, p := range parts {
			merged = append(merged, p...)
		}
		sortByTime(merged, asc)
		if len(merged) > need {
			merged = merged[:need]
		}
		resp.WindowsScanned += len(group)
		resp.Hits = append(resp.Hits, merged...)
	}
	return nil
}

// groupByHour splits windows (already ordered by time) into runs of the same hour,
// keeping the order.
func groupByHour(windows []metastore.WindowInfo) [][]metastore.WindowInfo {
	var out [][]metastore.WindowInfo
	for _, wi := range windows {
		if n := len(out); n > 0 && out[n-1][0].Window.Hour() == wi.Window.Hour() {
			out[n-1] = append(out[n-1], wi)
			continue
		}
		out = append(out, []metastore.WindowInfo{wi})
	}
	return out
}

func (e *Engine) windowByTime(ctx context.Context, q Query, filter string, wi metastore.WindowInfo, need int, asc bool) ([]Hit, error) {
	ds, err := e.open(ctx, wi)
	if err != nil {
		return nil, err
	}
	defer ds.Close()
	opts, done, err := textOpts(q, filter)
	if err != nil {
		return nil, err
	}
	defer done()

	dir := lance.Descending
	if asc {
		dir = lance.Ascending
	}
	if !q.HasText() {
		opts = append(opts, lance.WithColumns(hitColumns...),
			lance.WithOrderBy(lance.Ordering{Column: model.ColTimestamp, Direction: dir}),
			lance.WithLimit(int64(need)))
		return scanHits(ctx, ds, opts)
	}

	// Full-text: collect (ts, rowid) of all matches in this window, keep the newest
	// (or oldest) `need`, then fetch their full rows.
	opts = append(opts, lance.WithColumns(model.ColTimestamp), lance.WithRowID(true), lance.WithoutScoringAutoprojection())
	sc, err := ds.Scan(opts...)
	if err != nil {
		return nil, err
	}
	defer sc.Close()
	type match struct {
		ts  int64
		row uint64
	}
	var matches []match
	for rec, err := range sc.Records(ctx) {
		if err != nil {
			return nil, err
		}
		tsCol := columnByName(rec, model.ColTimestamp).(*array.Timestamp)
		rowCol := columnByName(rec, "_rowid").(*array.Uint64)
		for i := 0; i < int(rec.NumRows()); i++ {
			matches = append(matches, match{int64(tsCol.Value(i)), rowCol.Value(i)})
		}
	}
	if len(matches) == 0 {
		return nil, nil
	}
	slices.SortFunc(matches, func(a, b match) int {
		if asc {
			return cmp.Compare(a.ts, b.ts)
		}
		return cmp.Compare(b.ts, a.ts)
	})
	if len(matches) > need {
		matches = matches[:need]
	}
	rows := make([]uint64, len(matches))
	for i, m := range matches {
		rows[i] = m.row
	}
	batches, err := ds.TakeRows(ctx, rows, hitColumns...)
	if err != nil {
		return nil, fmt.Errorf("take rows %s: %w", wi.Window.Key(), err)
	}
	var hits []Hit
	for _, b := range batches {
		hits = append(hits, readHits(b)...)
		b.Release()
	}
	sortByTime(hits, asc)
	return hits, nil
}

// byScore searches windows in parallel, top-`limit` by BM25 each, and merges by score.
// BM25 statistics are per window, so the merge is approximate across windows.
func (e *Engine) byScore(ctx context.Context, q Query, filter string, windows []metastore.WindowInfo, limit int, resp *Response) error {
	results := make([][]Hit, len(windows))
	err := e.forEach(ctx, windows, func(i int, wi metastore.WindowInfo) error {
		ds, err := e.open(ctx, wi)
		if err != nil {
			return err
		}
		defer ds.Close()
		opts, done, err := textOpts(q, filter)
		if err != nil {
			return err
		}
		defer done()
		opts = append(opts, lance.WithColumns(hitColumns...), lance.WithLimit(int64(limit)))
		results[i], err = scanHits(ctx, ds, opts)
		return err
	})
	if err != nil {
		return err
	}
	for _, r := range results {
		resp.Hits = append(resp.Hits, r...)
	}
	resp.WindowsScanned = len(windows)
	slices.SortStableFunc(resp.Hits, func(a, b Hit) int {
		switch {
		case score(a) > score(b):
			return -1
		case score(a) < score(b):
			return 1
		}
		return b.Timestamp.Compare(a.Timestamp)
	})
	if len(resp.Hits) > limit {
		resp.Hits = resp.Hits[:limit]
	}
	return nil
}

func (e *Engine) count(ctx context.Context, q Query, filter string, windows []metastore.WindowInfo) (int64, error) {
	counts := make([]uint64, len(windows))
	err := e.forEach(ctx, windows, func(i int, wi metastore.WindowInfo) error {
		ds, err := e.open(ctx, wi)
		if err != nil {
			return err
		}
		defer ds.Close()
		if !q.HasText() {
			counts[i], err = ds.CountRowsFiltered(ctx, filter)
			return err
		}
		opts, done, err := textOpts(q, filter)
		if err != nil {
			return err
		}
		defer done()
		sc, err := ds.Scan(opts...)
		if err != nil {
			return err
		}
		defer sc.Close()
		counts[i], err = sc.CountRows(ctx)
		return err
	})
	var total int64
	for _, c := range counts {
		total += int64(c)
	}
	return total, err
}

func (e *Engine) forEach(ctx context.Context, windows []metastore.WindowInfo, fn func(int, metastore.WindowInfo) error) error {
	par := e.Parallel
	if par <= 0 {
		par = 8
	}
	sem := make(chan struct{}, par)
	var wg sync.WaitGroup
	var mu sync.Mutex
	var first error
	for i, wi := range windows {
		if ctx.Err() != nil {
			break
		}
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			if err := fn(i, wi); err != nil {
				mu.Lock()
				if first == nil {
					first = err
				}
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if first == nil {
		first = ctx.Err()
	}
	return first
}

func scanHits(ctx context.Context, ds *lance.Dataset, opts []lance.ScanOption) ([]Hit, error) {
	sc, err := ds.Scan(opts...)
	if err != nil {
		return nil, err
	}
	defer sc.Close()
	var hits []Hit
	for rec, err := range sc.Records(ctx) {
		if err != nil {
			return nil, err
		}
		hits = append(hits, readHits(rec)...)
	}
	return hits, nil
}

func columnByName(rec arrow.RecordBatch, name string) arrow.Array {
	idx := rec.Schema().FieldIndices(name)
	if len(idx) == 0 {
		return nil
	}
	return rec.Column(idx[0])
}

// readHits converts a batch into hits. Strings are cloned: Arrow values alias the
// batch's buffers, which are only valid until the next iteration step.
func readHits(rec arrow.RecordBatch) []Hit {
	str := func(name string) func(int) string {
		col, ok := columnByName(rec, name).(*array.String)
		if !ok {
			return func(int) string { return "" }
		}
		return func(i int) string {
			if col.IsNull(i) {
				return ""
			}
			return strings.Clone(col.Value(i))
		}
	}
	ts := columnByName(rec, model.ColTimestamp).(*array.Timestamp)
	svc, sev, host := str(model.ColService), str(model.ColSeverity), str(model.ColHost)
	trace, span, body, attrs := str(model.ColTraceID), str(model.ColSpanID), str(model.ColBody), str(model.ColAttributes)
	scores, _ := columnByName(rec, "_score").(*array.Float32)

	hits := make([]Hit, rec.NumRows())
	for i := range hits {
		h := Hit{
			Timestamp: time.UnixMicro(int64(ts.Value(i))).UTC(),
			Service:   svc(i), Severity: sev(i), Host: host(i), TraceID: trace(i), SpanID: span(i), Body: body(i),
		}
		if a := attrs(i); a != "" && a != "{}" {
			if json.Valid([]byte(a)) {
				h.Attributes = json.RawMessage(a)
			} else {
				slog.Warn("invalid attributes JSON in storage", "ts", h.Timestamp)
			}
		}
		if scores != nil && !scores.IsNull(i) {
			s := scores.Value(i)
			h.Score = &s
		}
		hits[i] = h
	}
	return hits
}

func score(h Hit) float32 {
	if h.Score == nil {
		return 0
	}
	return *h.Score
}

func sortByTime(hits []Hit, asc bool) {
	slices.SortStableFunc(hits, func(a, b Hit) int {
		if asc {
			return a.Timestamp.Compare(b.Timestamp)
		}
		return b.Timestamp.Compare(a.Timestamp)
	})
}

// ScanColumns streams the given columns of every row of a signal (logs or spans) of tenant
// matching q in [start, end), window by window (oldest first). fn must not retain the batch
// or its values after returning: Arrow values alias the batch's buffers. It returns the
// number of windows read.
func (e *Engine) ScanColumns(ctx context.Context, signal, tenant string, q Query, start, end time.Time,
	cols []string, fn func(arrow.RecordBatch) error) (int, error) {
	if err := storage.ValidateTenant(tenant); err != nil {
		return 0, badRequest("%v", err)
	}
	if signal == model.SignalSpans && q.HasText() {
		return 0, badRequest("full-text search applies to logs; filter spans by field (service, name, status, …)")
	}
	windows, err := e.Meta.ListWindows(ctx, signal, tenant, start, end)
	if err != nil {
		return 0, err
	}
	filter := q.SQLFilter(start, end)
	for _, wi := range windows {
		if err := func() error {
			ds, err := e.open(ctx, wi)
			if err != nil {
				return err
			}
			defer ds.Close()
			opts, done, err := textOpts(q, filter)
			if err != nil {
				return err
			}
			defer done()
			opts = append(opts, lance.WithColumns(cols...), lance.WithoutScoringAutoprojection())
			sc, err := ds.Scan(opts...)
			if err != nil {
				return err
			}
			defer sc.Close()
			for rec, err := range sc.Records(ctx) {
				if err != nil {
					return err
				}
				if err := fn(rec); err != nil {
					return err
				}
			}
			return nil
		}(); err != nil {
			return 0, err
		}
	}
	return len(windows), nil
}
