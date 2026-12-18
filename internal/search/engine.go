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
	// Profile records where the time goes (Response.Profile).
	Profile bool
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
	Hits           []Hit    `json:"hits"`
	NumHits        *int64   `json:"num_hits,omitempty"`
	WindowsTotal   int      `json:"windows_total"`
	WindowsScanned int      `json:"windows_scanned"`
	Sort           string   `json:"sort"`
	TookMS         int64    `json:"took_ms"`
	Profile        *Profile `json:"profile,omitempty"`
}

// Profile is a query's time breakdown (Request.Profile).
type Profile struct {
	ListMS  float64         `json:"list_windows_ms"`
	CountMS float64         `json:"count_ms,omitempty"`
	Rounds  []ProfileRound  `json:"rounds,omitempty"`
	Windows []ProfileWindow `json:"windows,omitempty"`
}

// ProfileRound is one newest-first round.
type ProfileRound struct {
	Groups  int     `json:"groups"`
	Windows int     `json:"windows"`
	Need    int     `json:"need"`
	Sparse  bool    `json:"sparse,omitempty"`
	Hits    int     `json:"hits"`
	MS      float64 `json:"ms"`
}

// ProfileWindow is one window's work in one step.
type ProfileWindow struct {
	Op     string  `json:"op"`
	Window string  `json:"window"`
	Node   string  `json:"node,omitempty"`
	MS     float64 `json:"ms"`
	Hits   int     `json:"hits,omitempty"`
}

func msSince(t time.Time) float64 { return float64(time.Since(t).Microseconds()) / 1000 }

// ErrBadRequest marks invalid requests (HTTP 400).
var ErrBadRequest = errors.New("bad request")

// Engine executes searches.
type Engine struct {
	Store    *storage.Store
	Meta     metastore.Metastore
	Parallel int // concurrent windows for score sort and counts (default 32)

	// Cluster spreads per-window work over the live search nodes (nil = this node only).
	Cluster *Cluster
	// Partition is the partition this node writes: its open windows are served from the
	// store's live rollups and hot tails (see storage/live.go).
	Partition int

	summaries summaryCache
	fragments fragmentCache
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
	tList := time.Now()
	windows, err := e.Meta.ListWindows(ctx, model.SignalLogs, req.Tenant, req.Start, req.End)
	if err != nil {
		return Response{}, err
	}
	if !req.Ascending {
		slices.Reverse(windows) // newest first
	}

	resp := Response{Sort: req.Sort, WindowsTotal: len(windows), Hits: []Hit{}}
	if req.Profile {
		resp.Profile = &Profile{ListMS: msSince(tList)}
		ctx = withProfile(ctx, resp.Profile)
	}
	// The total (if asked) is computed alongside the hits, not after them.
	type counted struct {
		n   int64
		err error
	}
	var countc chan counted
	if req.Count {
		countc = make(chan counted, 1)
		go func() {
			t := time.Now()
			n, err := e.count(ctx, q, req.Start, req.End, windows)
			if resp.Profile != nil {
				resp.Profile.CountMS = msSince(t)
			}
			countc <- counted{n, err}
		}()
	}
	switch req.Sort {
	case SortTime:
		err = e.byTime(ctx, q, req.Start, req.End, windows, req.Limit, req.Ascending, &resp)
	case SortScore:
		err = e.byScore(ctx, q, req.Start, req.End, windows, req.Limit, &resp)
	}
	if countc != nil {
		c := <-countc
		if err == nil && c.err != nil {
			err = c.err
		}
		resp.NumHits = &c.n
	}
	if err != nil {
		return Response{}, err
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
	return textOptsFilter(q, filter, true)
}

// textOptsFilter is textOpts choosing how the SQL filter combines with full-text search:
// prefilter (restrict the search to filtered rows: needed with a result limit, and cheap when
// many rows match the text) or postfilter (filter the full-text matches: much cheaper when
// they are few, since the filter then only reads those rows). Without a limit both return the
// same rows.
func textOptsFilter(q Query, filter string, prefilter bool) ([]lance.ScanOption, func(), error) {
	var opts []lance.ScanOption
	if filter != "" {
		opts = append(opts, lance.WithSQLFilter(filter))
	}
	fq, err := ftsQuery(q)
	if err != nil {
		return nil, nil, badRequest("%v", err)
	}
	if fq == nil {
		return opts, func() {}, nil
	}
	opts = append(opts, lance.WithFTSQuery(fq))
	if filter != "" && prefilter {
		opts = append(opts, lance.WithVectorPrefilter(true))
	}
	return opts, func() { fq.Close() }, nil
}

// open returns a shared read handle for a window (reused across queries while it's at least
// at the version the metastore reports) and its release function.
func (e *Engine) open(ctx context.Context, wi metastore.WindowInfo) (*lance.Dataset, func(), error) {
	if wi.State == metastore.StateSealed && wi.SealedVersion > 0 && wi.LastAppendVersion <= wi.SealedVersion {
		// Immutable: may be served from (and, by its owner, copied to) the local disk cache.
		return e.Store.AcquireSealed(ctx, wi.Window, wi.SealedVersion, e.owns(wi))
	}
	if wi.State != metastore.StateSealed && wi.Window.Partition == e.Partition {
		// The window this node is writing: read its local copy if it's complete.
		if ds, release, err := e.Store.AcquireTail(ctx, wi.Window, wi.Rows); err == nil && ds != nil {
			return ds, release, nil
		}
	}
	ds, release, err := e.Store.Acquire(ctx, wi.Window, max(wi.LastAppendVersion, wi.SealedVersion))
	if err != nil {
		return nil, nil, fmt.Errorf("open %s: %w", wi.Window.Key(), err)
	}
	return ds, release, nil
}

// byTime walks hours newest-first (or oldest-first). Different hours don't overlap in time,
// so once the limit is reached in earlier-visited hours, later hours can't contribute. The
// partitions of one hour DO overlap, so their results are merged before deciding.
//
// Hours are visited in rounds of 1, 2, 4, 8… hours searched in parallel: broad queries stop
// after the first hour without extra work, selective ones (e.g. a trace ID with one match)
// need ~log2(hours) rounds instead of one round per hour.
func (e *Engine) byTime(ctx context.Context, q Query, start, end time.Time, windows []metastore.WindowInfo, limit int, asc bool, resp *Response) error {
	groups := groupOverlapping(windows, asc)
	sparse := false // set once a round has come back short: the matches are rare
	batch := 1
	if needleQuery(q) {
		batch, sparse = len(groups), true // an ID matches a few rows: search everything at once
	}
	for i := 0; i < len(groups); i, batch = i+batch, batch*2 {
		need := limit - len(resp.Hits)
		if need <= 0 {
			break
		}
		if i > 0 {
			// The previous round came back short: the rest is searched in one round rather
			// than in doubling batches, each of which costs a fan-out to every node.
			sparse, batch = true, len(groups)-i
		}
		round := groups[i:min(i+batch, len(groups))]
		var flat []metastore.WindowInfo
		var owner []int // group index (within round) of each flat window
		for gi, g := range round {
			for _, wi := range g {
				flat = append(flat, wi)
				owner = append(owner, gi)
			}
		}
		tRound := time.Now()
		parts, err := e.runWindows(ctx, leafOp{Kind: "time", Query: q, Start: start, End: end, Need: need, Asc: asc, Sparse: sparse}, flat)
		if err != nil {
			return err
		}
		if p := profileFrom(ctx); p != nil {
			hits := 0
			for _, r := range parts {
				hits += len(r.Hits)
			}
			p.addRound(ProfileRound{Groups: len(round), Windows: len(flat), Need: need, Sparse: sparse, Hits: hits, MS: msSince(tRound)})
		}
		perGroup := make([][]Hit, len(round))
		for j, r := range parts {
			perGroup[owner[j]] = append(perGroup[owner[j]], r.Hits...)
		}
		resp.WindowsScanned += len(flat)
		for _, hs := range perGroup { // groups in time order: merge partitions, take what's needed
			if need = limit - len(resp.Hits); need <= 0 {
				break
			}
			sortByTime(hs, asc)
			resp.Hits = append(resp.Hits, hs[:min(need, len(hs))]...)
		}
	}
	return nil
}

// groupOverlapping splits windows into groups whose time spans overlap (the partitions of an
// hour; a 6 h window with the hourly windows of partitions not folded yet), ordered oldest
// first (newest first unless asc). Groups don't overlap each other, so once enough matches
// are found in earlier-visited groups, later groups can't contribute.
func groupOverlapping(windows []metastore.WindowInfo, asc bool) [][]metastore.WindowInfo {
	sorted := slices.Clone(windows)
	slices.SortStableFunc(sorted, func(a, b metastore.WindowInfo) int { return timeSpan(a).lo.Compare(timeSpan(b).lo) })
	var out [][]metastore.WindowInfo
	var groupEnd time.Time
	for _, wi := range sorted {
		sp := timeSpan(wi)
		if n := len(out); n > 0 && sp.lo.Before(groupEnd) {
			out[n-1] = append(out[n-1], wi)
			groupEnd = later(groupEnd, sp.hi)
			continue
		}
		out = append(out, []metastore.WindowInfo{wi})
		groupEnd = sp.hi
	}
	if !asc {
		slices.Reverse(out)
	}
	return out
}

type span struct{ lo, hi time.Time }

// timeSpan is the time range a window's rows can have: its data range once sealed (final), its
// whole span while open (rows can still arrive anywhere in it). Grouping by data range keeps
// a 6 h window whose data ends at 09:59 out of the first newest-first round with the open
// 10:00 hour, which its nominal span (06:00–12:00) overlaps.
func timeSpan(wi metastore.WindowInfo) span {
	s := span{wi.Window.Start, wi.Window.End()}
	if wi.State == metastore.StateSealed && !wi.MinTS.IsZero() && !wi.MaxTS.IsZero() {
		s = span{later(s.lo, wi.MinTS), earlier(s.hi, wi.MaxTS.Add(time.Microsecond))}
	}
	return s
}

// ftsSlices are the widths of the time slices full-text newest-first search visits, newest
// first, before falling back to the rest of the window. Common terms are satisfied by the
// first slice; rare terms reach the remainder.
var ftsSlices = []time.Duration{time.Minute, 4 * time.Minute, 15 * time.Minute}

// sparseMatches: when fewer full-text matches than this are expected in a window, its slices
// filter the matches by time instead of prefiltering every row by time.
const sparseMatches = 20_000

func (e *Engine) windowByTime(ctx context.Context, q Query, start, end time.Time, wi metastore.WindowInfo, need int, asc bool, sparse bool) ([]Hit, error) {
	ds, release, err := e.open(ctx, wi)
	if err != nil {
		return nil, err
	}
	defer release()

	// Visit time slices from the newest end (1 min, 4 min, 15 min, rest; oldest end when
	// ascending): each slice is newer than everything after it, so once `need` matches are
	// collected the answer is exact, without sorting or collecting the whole hour.
	lo, hi := later(start, wi.Window.Start), earlier(end, wi.Window.End())
	if !wi.MinTS.IsZero() {
		lo = later(lo, wi.MinTS)
	}
	if !wi.MaxTS.IsZero() {
		hi = earlier(hi, wi.MaxTS.Add(time.Microsecond))
	}
	if !lo.Before(hi) {
		return nil, nil
	}

	if !q.HasText() {
		dir := lance.Descending
		if asc {
			dir = lance.Ascending
		}
		var hits []Hit
		slicer := timeSlices
		if needleQuery(q) || sparse {
			slicer = wholeRange // a few matches per hour: slicing only multiplies index lookups
		}
		frags := e.fragmentsIn(ctx, ds, wi)
		err := slicer(lo, hi, asc, func(a, b time.Time) (int, bool, error) {
			restrict, any := frags(a, b)
			if !any {
				return len(hits), false, nil // no fragment holds rows of this slice
			}
			opts, done, err := textOpts(q, q.SQLFilter(a, b))
			if err != nil {
				return 0, false, err
			}
			defer done()
			opts = append(opts, restrict...)
			opts = append(opts, lance.WithColumns(hitColumns...),
				lance.WithOrderBy(lance.Ordering{Column: model.ColTimestamp, Direction: dir}),
				lance.WithLimit(int64(need-len(hits))))
			h, err := scanHits(ctx, ds, opts)
			hits = append(hits, h...)
			return len(hits), len(hits) >= need, err
		})
		return hits, err
	}

	// Full-text: Lance ranks matches by relevance, not time, so collect the (ts, rowid) of
	// matches per slice and sort them.
	type match struct {
		ts  int64
		row uint64
	}
	var matches []match
	frags := e.fragmentsIn(ctx, ds, wi)
	var covered time.Duration // time already searched
	collect := func(a, b time.Time) error {
		defer func() { covered += b.Sub(a) }()
		restrict, any := frags(a, b)
		if !any {
			return nil
		}
		// After the first slice, the match density so far predicts the matches left in the
		// window; if they're few (a rare term, a selective filter), filter after the search.
		// Only for pure full-text queries: with field filters the full-text step alone can match
		// far more rows than the filtered result suggests (e.g. "timeout" in every service).
		prefilter := true
		pureText := len(q.Filters) == 0 && len(q.Ranges) == 0
		if sparse && pureText {
			prefilter = false
		} else if covered > 0 && pureText {
			expected := float64(len(matches)) / covered.Seconds() * hi.Sub(lo).Seconds()
			prefilter = expected > sparseMatches
		}
		opts, done, err := textOptsFilter(q, q.SQLFilter(a, b), prefilter)
		if err != nil {
			return err
		}
		defer done()
		opts = append(opts, restrict...)
		opts = append(opts, lance.WithColumns(model.ColTimestamp), lance.WithRowID(true), lance.WithoutScoringAutoprojection())
		sc, err := ds.Scan(opts...)
		if err != nil {
			return err
		}
		defer sc.Close()
		for rec, err := range sc.Records(ctx) {
			if err != nil {
				return err
			}
			tsCol := columnByName(rec, model.ColTimestamp).(*array.Timestamp)
			rowCol := columnByName(rec, "_rowid").(*array.Uint64)
			for i := 0; i < int(rec.NumRows()); i++ {
				matches = append(matches, match{int64(tsCol.Value(i)), rowCol.Value(i)})
			}
		}
		return nil
	}
	slicer := timeSlices
	if sparse {
		slicer = wholeRange
	}
	if err := slicer(lo, hi, asc, func(a, b time.Time) (int, bool, error) {
		err := collect(a, b)
		return len(matches), len(matches) >= need, err
	}); err != nil {
		return nil, err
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

// timeSlices calls fn on consecutive slices of [lo, hi) (widths ftsSlices, then the rest),
// newest first (oldest first if asc), until fn reports done or fails.
func timeSlices(lo, hi time.Time, asc bool, fn func(a, b time.Time) (int, bool, error)) error {
	edge := hi
	if asc {
		edge = lo
	}
	widths := append(slices.Clone(ftsSlices), 0)
	for i := 0; i < len(widths); i++ {
		width := widths[i]
		var a, b time.Time
		switch {
		case width == 0 && !asc:
			a, b = lo, edge
		case width == 0:
			a, b = edge, hi
		case !asc:
			a, b = later(lo, edge.Add(-width)), edge
		default:
			a, b = edge, earlier(hi, edge.Add(width))
		}
		found := -1
		if a.Before(b) {
			n, done, err := fn(a, b)
			if err != nil || done {
				return err
			}
			found = n
		}
		if !asc {
			edge = a
		} else {
			edge = b
		}
		if found == 0 && width != 0 {
			// Nothing in the newest slice: the matches are sparse (a rare term or a selective
			// filter), so bigger slices would mostly find nothing too. Read the rest at once.
			i = len(widths) - 2
		}
		if !lo.Before(edge) || !edge.Before(hi) {
			return nil
		}
	}
	return nil
}

func wholeRange(lo, hi time.Time, _ bool, fn func(a, b time.Time) (int, bool, error)) error {
	_, _, err := fn(lo, hi)
	return err
}

// needleQuery reports whether q looks up a near-unique ID (trace or span), which matches a
// handful of rows at most.
func needleQuery(q Query) bool {
	for _, f := range q.Filters {
		if !f.Negate && (f.Column == model.ColTraceID || f.Column == model.ColSpanID) {
			return true
		}
	}
	return false
}

// windowFilter is q's SQL filter for one window. A window only holds rows of its own hour,
// so when that hour lies inside [start, end) the time bounds are always true and dropped:
// that saves evaluating them on every row (and, with no filter left, the FTS prefilter).
func windowFilter(q Query, start, end time.Time, wi metastore.WindowInfo) string {
	if !wi.Window.Start.Before(start) && !wi.Window.End().After(end) {
		return q.SQLFilterNoTime()
	}
	// A sealed window's data range is final: if it lies inside [start, end), so do all rows
	// (e.g. the oldest 6 h window of a range, whose data starts after the range does).
	if wi.State == metastore.StateSealed && !wi.MinTS.IsZero() && !wi.MinTS.Before(start) && wi.MaxTS.Before(end) {
		return q.SQLFilterNoTime()
	}
	return q.SQLFilter(start, end)
}

func later(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}

func earlier(a, b time.Time) time.Time {
	if b.Before(a) {
		return b
	}
	return a
}

// byScore searches windows in parallel, top-`limit` by BM25 each, and merges by score.
// BM25 statistics are per window, so the merge is approximate across windows.
func (e *Engine) byScore(ctx context.Context, q Query, start, end time.Time, windows []metastore.WindowInfo, limit int, resp *Response) error {
	results, err := e.runWindows(ctx, leafOp{Kind: "score", Query: q, Start: start, End: end, Need: limit}, windows)
	if err != nil {
		return err
	}
	for _, r := range results {
		resp.Hits = append(resp.Hits, r.Hits...)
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

// windowByScore returns a window's top-k matches by BM25.
func (e *Engine) windowByScore(ctx context.Context, q Query, start, end time.Time, wi metastore.WindowInfo, k int) ([]Hit, error) {
	ds, release, err := e.open(ctx, wi)
	if err != nil {
		return nil, err
	}
	defer release()
	opts, done, err := textOpts(q, windowFilter(q, start, end, wi))
	if err != nil {
		return nil, err
	}
	defer done()
	opts = append(opts, lance.WithColumns(hitColumns...), lance.WithLimit(int64(k)))
	return scanHits(ctx, ds, opts)
}

func (e *Engine) count(ctx context.Context, q Query, start, end time.Time, windows []metastore.WindowInfo) (int64, error) {
	res, err := e.runWindows(ctx, leafOp{Kind: "count", Query: q, Start: start, End: end}, windows)
	var total int64
	for _, r := range res {
		total += int64(r.Count)
	}
	return total, err
}

// countRange counts wi's matches of filter-only query q in [a, b).
func (e *Engine) countRange(ctx context.Context, wi metastore.WindowInfo, q Query, a, b time.Time) (uint64, error) {
	ds, release, err := e.open(ctx, wi)
	if err != nil {
		return 0, err
	}
	defer release()
	return ds.CountRowsFiltered(ctx, q.SQLFilter(a, b))
}

// windowCount counts a window's matches, from its rollup when that is exact.
func (e *Engine) windowCount(ctx context.Context, q Query, start, end time.Time, wi metastore.WindowInfo) (uint64, error) {
	if summarizable(model.SignalLogs, q) {
		sum, err := e.windowSummary(ctx, wi)
		if err != nil {
			return 0, err
		}
		if lo, loM, hiM, hi, ok := minuteSplit(wi, start, end); sum != nil && ok {
			var n uint64
			for _, r := range summaryRowsIn(sum, q, loM, hiM) {
				n += uint64(r.Count)
			}
			for _, edge := range [][2]time.Time{{lo, loM}, {hiM, hi}} {
				if !edge[0].Before(edge[1]) {
					continue
				}
				c, err := e.countRange(ctx, wi, q, edge[0], edge[1])
				if err != nil {
					return 0, err
				}
				n += c
			}
			return n, nil
		}
	}
	ds, release, err := e.open(ctx, wi)
	if err != nil {
		return 0, err
	}
	defer release()
	filter := windowFilter(q, start, end, wi)
	if !q.HasText() {
		if filter == "" {
			return ds.CountRows(ctx)
		}
		return ds.CountRowsFiltered(ctx, filter)
	}
	opts, done, err := textOpts(q, filter)
	if err != nil {
		return 0, err
	}
	defer done()
	sc, err := ds.Scan(opts...)
	if err != nil {
		return 0, err
	}
	defer sc.Close()
	return sc.CountRows(ctx)
}

func (e *Engine) forEach(ctx context.Context, windows []metastore.WindowInfo, fn func(int, metastore.WindowInfo) error) error {
	par := e.Parallel
	if par <= 0 {
		par = 32 // object-storage reads are latency-bound: keep many in flight
	}
	return e.forEachN(ctx, windows, par, fn)
}

// forEachN is forEach with par windows in flight.
func (e *Engine) forEachN(ctx context.Context, windows []metastore.WindowInfo, par int, fn func(int, metastore.WindowInfo) error) error {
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
// matching q in [start, end). Windows are read in parallel; fn is called for one batch at a
// time (never concurrently) and in no particular window order. fn must not retain the batch
// or its values after returning: Arrow values alias the batch's buffers. It returns the
// number of windows read.
func (e *Engine) ScanColumns(ctx context.Context, signal, tenant string, q Query, start, end time.Time,
	cols []string, fn func(arrow.RecordBatch) error) (int, error) {
	return e.ScanColumnsOrSummaries(ctx, signal, tenant, q, start, end, cols, fn, nil)
}

// ScanColumnsOrSummaries is ScanColumns, except that windows whose rollup gives the exact
// answer (see summaries.go) are passed to sumFn as matching rollup rows instead of being
// read. It only does so if sumFn is set and every requested column is in SummaryColumns.
// fn and sumFn are never called concurrently.
func (e *Engine) ScanColumnsOrSummaries(ctx context.Context, signal, tenant string, q Query, start, end time.Time,
	cols []string, fn func(arrow.RecordBatch) error, sumFn func([]storage.SummaryRow) error) (int, error) {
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
	useSummaries := sumFn != nil && summarizable(signal, q)
	for _, c := range cols {
		useSummaries = useSummaries && SummaryColumns[c]
	}
	// Open windows of other partitions: their live rollups are on the nodes writing them.
	remote := map[storage.Window]*storage.Summary{}
	if useSummaries && e.Cluster != nil {
		var need []metastore.WindowInfo
		for _, wi := range windows {
			if wi.State != metastore.StateSealed && !wi.Window.Merged() && wi.Window.Partition != e.Partition {
				need = append(need, wi)
			}
		}
		if len(need) > 0 {
			res, err := e.runWindows(ctx, leafOp{Kind: "summary"}, need)
			if err != nil {
				return 0, err
			}
			for i, r := range res {
				if r.HasSum {
					remote[need[i].Window] = &storage.Summary{Rows: r.Summary}
				}
			}
		}
	}
	var mu sync.Mutex // serialises fn and sumFn across windows
	err = e.forEach(ctx, windows, func(_ int, wi metastore.WindowInfo) error {
		filter := windowFilter(q, start, end, wi)
		var edges [][2]time.Time
		if useSummaries {
			sum, ok := remote[wi.Window]
			var err error
			if !ok {
				sum, err = e.windowSummary(ctx, wi)
			}
			if err != nil {
				return err
			}
			if lo, loM, hiM, hi, ok := minuteSplit(wi, start, end); sum != nil && ok {
				rows := summaryRowsIn(sum, q, loM, hiM)
				mu.Lock()
				err := sumFn(rows)
				mu.Unlock()
				if err != nil {
					return err
				}
				for _, edge := range [][2]time.Time{{lo, loM}, {hiM, hi}} {
					if edge[0].Before(edge[1]) {
						edges = append(edges, edge)
					}
				}
				if len(edges) == 0 {
					return nil
				}
			}
		}
		ds, release, err := e.open(ctx, wi)
		if err != nil {
			return err
		}
		defer release()
		if len(edges) > 0 { // only the partial minutes at the range's ends are left to scan
			parts := make([]string, len(edges))
			for i, edge := range edges {
				parts[i] = "(" + q.SQLFilter(edge[0], edge[1]) + ")"
			}
			filter = strings.Join(parts, " OR ")
		}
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
			mu.Lock()
			err = fn(rec)
			mu.Unlock()
			if err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	return len(windows), nil
}

type profileKey struct{}

var profileMu sync.Mutex

func withProfile(ctx context.Context, p *Profile) context.Context {
	return context.WithValue(ctx, profileKey{}, p)
}

func profileFrom(ctx context.Context) *Profile {
	p, _ := ctx.Value(profileKey{}).(*Profile)
	return p
}

func (p *Profile) addRound(r ProfileRound) {
	profileMu.Lock()
	p.Rounds = append(p.Rounds, r)
	profileMu.Unlock()
}

func (p *Profile) addWindow(w ProfileWindow) {
	profileMu.Lock()
	p.Windows = append(p.Windows, w)
	profileMu.Unlock()
}
