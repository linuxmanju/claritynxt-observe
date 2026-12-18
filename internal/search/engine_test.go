// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

package search

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"

	"github.com/linuxmanju/claritynxt-observe/internal/metastore"
	"github.com/linuxmanju/claritynxt-observe/internal/model"
	"github.com/linuxmanju/claritynxt-observe/internal/storage"
)

var bodies = []string{
	"request completed ok",
	"connection refused by upstream ledger",
	"timeout calling payments gateway",
	"user login success",
	"refused connection after timeout",
	"upstream timeouts to the ledger", // plural + stop words: must match identically before and after sealing
}

// fixture: 3 hourly windows × 400 rows; the oldest window is sealed (indexed),
// the other two are open (unindexed), so both query paths are exercised.
func fixture(t *testing.T) (*Engine, []model.Record, time.Time) { return fixtureP(t, 1) }

// fixtureP is fixture with each hour split into `parts` partitions; records are assigned
// round-robin, so partitions of the same hour interleave in time.
func fixtureP(t *testing.T, parts int) (*Engine, []model.Record, time.Time) {
	t.Helper()
	ctx := context.Background()
	// Hot tails on: open windows of partition 0 (the engine's) are read from their local copy.
	st, err := storage.New(storage.Options{Root: t.TempDir(), TailDir: t.TempDir(), CleanupGrace: time.Nanosecond})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	meta, err := metastore.OpenSQLite(filepath.Join(t.TempDir(), "m.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { meta.Close() })

	base := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	var all []model.Record
	for wn := 0; wn < 3; wn++ {
		var recs []model.Record
		for i := 0; i < 400; i++ {
			n := wn*400 + i
			recs = append(recs, model.Record{
				Timestamp: base.Add(time.Duration(wn)*time.Hour + time.Duration(i)*7*time.Second),
				Service:   []string{"api", "payments", "auth", "ledger"}[n%4],
				Severity:  []string{"INFO", "INFO", "WARN", "ERROR", "INFO"}[n%5],
				Host:      fmt.Sprintf("h%d", n%3),
				TraceID:   fmt.Sprintf("t%05d", n),
				Body:      fmt.Sprintf("%s id=%d", bodies[(n/3)%len(bodies)], n),
			})
		}
		hour := storage.WindowFor("acme", recs[0].Timestamp)
		byPart := make([][]model.Record, parts)
		for i, r := range recs {
			byPart[i%parts] = append(byPart[i%parts], r)
		}
		for p, precs := range byPart {
			w := hour.WithPartition(p)
			// Two appends per window → multiple fragments.
			half := len(precs) / 2
			for _, chunk := range [][]model.Record{precs[:half], precs[half:]} {
				v, err := st.Append(ctx, w, chunk)
				if err != nil {
					t.Fatal(err)
				}
				if err := meta.RecordAppend(ctx, w, len(chunk), chunk[0].Timestamp, chunk[len(chunk)-1].Timestamp, v); err != nil {
					t.Fatal(err)
				}
			}
			if wn == 1 { // open but indexed (as the sealer does for busy open windows)
				ist, err := st.IndexOpen(ctx, w, 1)
				if err != nil || !ist.Built {
					t.Fatalf("index open window: %+v %v", ist, err)
				}
			}
			if wn == 0 {
				sst, err := st.Seal(ctx, w)
				if err != nil {
					t.Fatal(err)
				}
				if err := meta.PutSummary(ctx, w, sst.Version, sst.Summary); err != nil {
					t.Fatal(err)
				}
				if err := meta.MarkSealed(ctx, w, sst.Version, int64(sst.Rows)); err != nil {
					t.Fatal(err)
				}
			}
		}
		all = append(all, recs...)
	}
	return &Engine{Store: st, Meta: meta}, all, base
}

// truth filters records the way the engine should (words: all must appear as tokens).
func truth(all []model.Record, keep func(model.Record) bool) []model.Record {
	var out []model.Record
	for _, r := range all {
		if keep(r) {
			out = append(out, r)
		}
	}
	slices.SortStableFunc(out, func(a, b model.Record) int { return b.Timestamp.Compare(a.Timestamp) })
	return out
}

func hasWords(body string, words ...string) bool {
	toks := strings.FieldsFunc(strings.ToLower(body), func(r rune) bool {
		return !(r >= 'a' && r <= 'z' || r >= '0' && r <= '9')
	})
	for _, w := range words {
		if !slices.Contains(toks, w) {
			return false
		}
	}
	return true
}

func tokens(body string) []string {
	return strings.FieldsFunc(strings.ToLower(body), func(r rune) bool {
		return !(r >= 'a' && r <= 'z' || r >= '0' && r <= '9')
	})
}

// levenshtein is the plain edit distance (insert, delete, substitute; a transposition costs 2).
func levenshtein(a, b string) int {
	ra, rb := []rune(a), []rune(b)
	prev := make([]int, len(rb)+1)
	for j := range prev {
		prev[j] = j
	}
	for i := 1; i <= len(ra); i++ {
		cur := make([]int, len(rb)+1)
		cur[0] = i
		for j := 1; j <= len(rb); j++ {
			cost := 1
			if ra[i-1] == rb[j-1] {
				cost = 0
			}
			cur[j] = min(prev[j]+1, cur[j-1]+1, prev[j-1]+cost)
		}
		prev = cur
	}
	return prev[len(rb)]
}

// hasFuzzy reports whether some token of body is within edits of word.
func hasFuzzy(body, word string, edits int) bool {
	for _, tok := range tokens(body) {
		if levenshtein(tok, strings.ToLower(word)) <= edits {
			return true
		}
	}
	return false
}

func traceIDs(hits []Hit) []string {
	out := make([]string, len(hits))
	for i, h := range hits {
		out[i] = h.TraceID
	}
	return out
}

func recIDs(recs []model.Record) []string {
	out := make([]string, len(recs))
	for i, r := range recs {
		out[i] = r.TraceID
	}
	return out
}

func TestSearchMatchesGroundTruth(t *testing.T) {
	e, all, base := fixture(t)
	ctx := context.Background()
	from, to := base, base.Add(3*time.Hour)

	// Cases whose correct answer is "no matches".
	emptyOK := map[string]bool{"singular does not match plural": true, "fuzzy transposition fails with 1": true}
	cases := []struct {
		name  string
		query string
		keep  func(model.Record) bool
	}{
		{"filter only", "service:payments severity:ERROR,WARN",
			func(r model.Record) bool {
				return r.Service == "payments" && (r.Severity == "ERROR" || r.Severity == "WARN")
			}},
		{"term", "timeout",
			func(r model.Record) bool { return hasWords(r.Body, "timeout") }},
		{"terms AND", "refused timeout",
			func(r model.Record) bool { return hasWords(r.Body, "refused", "timeout") }},
		{"phrase", `"connection refused"`,
			func(r model.Record) bool { return strings.Contains(r.Body, "connection refused") }},
		// Rare filter + common term: the case that silently returns nothing without prefilter.
		{"term + rare filter (prefilter regression)", "timeout service:ledger severity:ERROR host:h1",
			func(r model.Record) bool {
				return hasWords(r.Body, "timeout") && r.Service == "ledger" && r.Severity == "ERROR" && r.Host == "h1"
			}},
		// Index settings regression: stemming would make "timeout" also match "timeouts"
		// in sealed windows only; stop-word removal would break phrases containing "to the".
		{"plural is a distinct word", "timeouts",
			func(r model.Record) bool { return hasWords(r.Body, "timeouts") }},
		{"singular does not match plural", "timeout ledger",
			func(r model.Record) bool { return hasWords(r.Body, "timeout", "ledger") }},
		{"phrase with stop words", `"timeouts to the ledger"`,
			func(r model.Record) bool { return strings.Contains(r.Body, "timeouts to the ledger") }},
		// Fuzzy (typo-tolerant) words, checked against a real edit-distance computation.
		{"fuzzy auto (6 letters → 2 edits)", "timout~",
			func(r model.Record) bool { return hasFuzzy(r.Body, "timout", 2) }},
		// Lance lowercases exact words but not fuzzy ones; the parser must do it.
		{"fuzzy is case-insensitive", "TimOut~",
			func(r model.Record) bool { return hasFuzzy(r.Body, "timout", 2) }},
		{"fuzzy explicit 1 edit", "conection~1",
			func(r model.Record) bool { return hasFuzzy(r.Body, "conection", 1) }},
		{"fuzzy transposition needs 2", "refsued~2",
			func(r model.Record) bool { return hasFuzzy(r.Body, "refsued", 2) }},
		{"fuzzy transposition fails with 1", "refsued~1",
			func(r model.Record) bool { return hasFuzzy(r.Body, "refsued", 1) }},
		{"fuzzy + exact word + filter", "paymnets~ gateway service:payments",
			func(r model.Record) bool {
				return hasFuzzy(r.Body, "paymnets", 2) && hasWords(r.Body, "gateway") && r.Service == "payments"
			}},
		{"negation", "timeout -service:api",
			func(r model.Record) bool { return hasWords(r.Body, "timeout") && r.Service != "api" }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			want := truth(all, tc.keep)
			if len(want) == 0 && !emptyOK[tc.name] {
				t.Fatal("fixture produced no expected matches")
			}
			for _, limit := range []int{5, 50, 10_000} {
				resp, err := e.Search(ctx, Request{Tenant: "acme", Query: tc.query, Start: from, End: to, Limit: limit, Count: true})
				if err != nil {
					t.Fatal(err)
				}
				exp := want[:min(limit, len(want))]
				if got := traceIDs(resp.Hits); !slices.Equal(got, recIDs(exp)) {
					t.Fatalf("limit %d: got %d hits %v…, want %d %v…", limit, len(got), head(got), len(exp), head(recIDs(exp)))
				}
				if resp.NumHits == nil || *resp.NumHits != int64(len(want)) {
					t.Fatalf("limit %d: num_hits %v, want %d", limit, resp.NumHits, len(want))
				}
			}
		})
	}
}

func head(s []string) []string { return s[:min(5, len(s))] }

func TestSearchAscending(t *testing.T) {
	e, all, base := fixture(t)
	ctx := context.Background()
	for _, tc := range []struct {
		query string
		keep  func(model.Record) bool
	}{
		{"service:payments", func(r model.Record) bool { return r.Service == "payments" }},
		{"timeout", func(r model.Record) bool { return hasWords(r.Body, "timeout") }},
	} {
		want := truth(all, tc.keep)
		slices.Reverse(want) // oldest first
		for _, limit := range []int{7, 10_000} {
			resp, err := e.Search(ctx, Request{Tenant: "acme", Query: tc.query, Start: base, End: base.Add(3 * time.Hour),
				Limit: limit, Ascending: true})
			if err != nil {
				t.Fatal(err)
			}
			exp := recIDs(want[:min(limit, len(want))])
			if got := traceIDs(resp.Hits); !slices.Equal(got, exp) {
				t.Fatalf("%q limit %d ascending: got %v…, want %v…", tc.query, limit, head(got), head(exp))
			}
			if limit == 7 && resp.WindowsScanned != 1 {
				t.Fatalf("%q: ascending should stop after the oldest window, scanned %d", tc.query, resp.WindowsScanned)
			}
		}
	}
}

func TestSearchEarlyExitAndTimeRange(t *testing.T) {
	e, all, base := fixture(t)
	ctx := context.Background()
	resp, err := e.Search(ctx, Request{Tenant: "acme", Query: "*", Start: base, End: base.Add(3 * time.Hour), Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	if resp.WindowsTotal != 3 || resp.WindowsScanned != 1 {
		t.Fatalf("expected early exit after newest window: total=%d scanned=%d", resp.WindowsTotal, resp.WindowsScanned)
	}
	if resp.Hits[0].TraceID != all[len(all)-1].TraceID {
		t.Fatalf("newest hit %s, want %s", resp.Hits[0].TraceID, all[len(all)-1].TraceID)
	}
	// Narrow range inside the sealed window only.
	from, to := base.Add(10*time.Minute), base.Add(20*time.Minute)
	resp, err = e.Search(ctx, Request{Tenant: "acme", Query: "*", Start: from, End: to, Limit: 10_000, Count: true})
	if err != nil {
		t.Fatal(err)
	}
	want := truth(all, func(r model.Record) bool { return !r.Timestamp.Before(from) && r.Timestamp.Before(to) })
	if len(resp.Hits) != len(want) || *resp.NumHits != int64(len(want)) || resp.WindowsTotal != 1 {
		t.Fatalf("range: hits=%d num=%d windows=%d, want %d in 1 window", len(resp.Hits), *resp.NumHits, resp.WindowsTotal, len(want))
	}
}

func TestSearchScoreSortAndErrors(t *testing.T) {
	e, all, base := fixture(t)
	ctx := context.Background()
	resp, err := e.Search(ctx, Request{Tenant: "acme", Query: "timeout", Start: base, End: base.Add(3 * time.Hour), Limit: 20, Sort: SortScore})
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.Hits) != 20 || resp.Hits[0].Score == nil {
		t.Fatalf("score sort: %d hits, first score %v", len(resp.Hits), resp.Hits[0].Score)
	}
	for i := 1; i < len(resp.Hits); i++ {
		if *resp.Hits[i].Score > *resp.Hits[i-1].Score {
			t.Fatalf("not sorted by score at %d", i)
		}
	}
	// Score sort applies a top-k limit inside Lance: with a rare filter, a missing
	// prefilter returns fewer (often zero) hits. Every expected match must come back.
	rare := "timeout service:ledger severity:ERROR host:h1"
	want := len(truth(all, func(r model.Record) bool {
		return hasWords(r.Body, "timeout") && r.Service == "ledger" && r.Severity == "ERROR" && r.Host == "h1"
	}))
	resp, err = e.Search(ctx, Request{Tenant: "acme", Query: rare, Start: base, End: base.Add(3 * time.Hour), Limit: 5, Sort: SortScore})
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.Hits) != min(5, want) {
		t.Fatalf("score sort with rare filter: %d hits, want %d (prefilter missing?)", len(resp.Hits), min(5, want))
	}
	for _, h := range resp.Hits {
		if h.Service != "ledger" || h.Severity != "ERROR" || h.Host != "h1" {
			t.Fatalf("hit violates filter: %+v", h)
		}
	}

	for _, bad := range []Request{
		{Tenant: "Bad!"},
		{Tenant: "acme", Query: "body:x"},
		{Tenant: "acme", Limit: MaxLimit + 1},
		{Tenant: "acme", Sort: "random"},
		{Tenant: "acme", Start: base, End: base},
	} {
		if _, err := e.Search(ctx, bad); !errors.Is(err, ErrBadRequest) {
			t.Errorf("%+v: want ErrBadRequest, got %v", bad, err)
		}
	}
	// Unknown tenant: empty result, not an error.
	resp, err = e.Search(ctx, Request{Tenant: "nobody", Query: "x", Start: base, End: base.Add(time.Hour)})
	if err != nil || len(resp.Hits) != 0 {
		t.Fatalf("unknown tenant: %+v %v", resp, err)
	}
}

// With several partitions per hour, results must equal the single-partition ground truth for
// both orders and every limit (partitions of one hour overlap in time).
func TestSearchAcrossPartitions(t *testing.T) {
	e, all, base := fixtureP(t, 3)
	ctx := context.Background()
	from, to := base, base.Add(3*time.Hour)
	for _, tc := range []struct {
		query string
		keep  func(model.Record) bool
	}{
		{"*", func(model.Record) bool { return true }},
		{"service:payments severity:ERROR,WARN", func(r model.Record) bool {
			return r.Service == "payments" && (r.Severity == "ERROR" || r.Severity == "WARN")
		}},
		{"timeout", func(r model.Record) bool { return hasWords(r.Body, "timeout") }},
		{`"connection refused"`, func(r model.Record) bool { return strings.Contains(r.Body, "connection refused") }},
	} {
		want := truth(all, tc.keep)
		for _, asc := range []bool{false, true} {
			exp := slices.Clone(want)
			if asc {
				slices.Reverse(exp)
			}
			for _, limit := range []int{1, 7, 450, 10_000} {
				resp, err := e.Search(ctx, Request{Tenant: "acme", Query: tc.query, Start: from, End: to, Limit: limit, Ascending: asc, Count: true})
				if err != nil {
					t.Fatal(err)
				}
				if got, w := traceIDs(resp.Hits), recIDs(exp[:min(limit, len(exp))]); !slices.Equal(got, w) {
					t.Fatalf("%q asc=%v limit=%d: got %v…, want %v…", tc.query, asc, limit, head(got), head(w))
				}
				if *resp.NumHits != int64(len(want)) {
					t.Fatalf("%q: num_hits %d, want %d", tc.query, *resp.NumHits, len(want))
				}
				if resp.WindowsTotal != 9 {
					t.Fatalf("windows total %d, want 9 (3 hours × 3 partitions)", resp.WindowsTotal)
				}
			}
		}
	}
	// Early exit still happens at hour boundaries: a small limit reads only the newest hour.
	resp, _ := e.Search(ctx, Request{Tenant: "acme", Query: "*", Start: from, End: to, Limit: 5})
	if resp.WindowsScanned != 3 {
		t.Fatalf("limit 5 scanned %d windows, want the 3 partitions of one hour", resp.WindowsScanned)
	}
}

// noSummaries hides rollups, forcing scans.
type noSummaries struct{ metastore.Metastore }

func (noSummaries) Summary(context.Context, storage.Window, uint64) ([]byte, error) { return nil, nil }

func TestCountsFromSummariesMatchScans(t *testing.T) {
	ctx := context.Background()
	for _, parts := range []int{1, 3} {
		e, _, base := fixtureP(t, parts)
		scan := &Engine{Store: e.Store, Meta: noSummaries{e.Meta}, Partition: -1} // no stored or live rollups
		for _, qs := range []string{"*", "severity:ERROR", "service:payments,auth severity:INFO", "-service:api", "-severity:INFO,WARN service:ledger", "host:h1"} {
			// Whole range (sealed hour fully inside → rollup), and a range cutting the sealed hour.
			for _, rng := range [][2]time.Time{{base, base.Add(3 * time.Hour)}, {base.Add(10 * time.Minute), base.Add(3 * time.Hour)},
				// mid-minute edges cutting through the sealed hour and an open one
				{base.Add(10*time.Minute + 17*time.Second), base.Add(2*time.Hour + 33*time.Minute + 5500*time.Millisecond)},
				{base.Add(59*time.Minute + 30*time.Second), base.Add(time.Hour + 20*time.Second)}} {
				req := Request{Tenant: "acme", Query: qs, Start: rng[0], End: rng[1], Limit: 1, Count: true}
				got, err := e.Search(ctx, req)
				if err != nil {
					t.Fatal(err)
				}
				want, err := scan.Search(ctx, req)
				if err != nil {
					t.Fatal(err)
				}
				if *got.NumHits != *want.NumHits {
					t.Fatalf("parts=%d %q %v: summary count %d, scan count %d", parts, qs, rng[0].Sub(base), *got.NumHits, *want.NumHits)
				}
			}
		}
		e.summaries.mu.Lock()
		n := len(e.summaries.m)
		e.summaries.mu.Unlock()
		if n != parts {
			t.Fatalf("parts=%d: %d rollups used, want %d (one per sealed window)", parts, n, parts)
		}
	}
}

func TestWarmer(t *testing.T) {
	e, _, base := fixtureP(t, 2)
	warmed := map[string]int64{}
	// The fixture's sealed hour is in the past relative to now; warm a window wide enough.
	n, err := e.warmOnce(context.Background(), time.Since(base)+time.Hour, warmed)
	if err != nil || n != 2 {
		t.Fatalf("warmed %d windows (%v), want the 2 sealed partitions", n, err)
	}
	if n, _ := e.warmOnce(context.Background(), time.Since(base)+time.Hour, warmed); n != 0 {
		t.Fatalf("second pass re-warmed %d windows", n)
	}
}

// TestClusterFallback: a cluster whose other node is unreachable still answers exactly
// (that node's windows run locally), and windows really were assigned to it.
func TestClusterFallback(t *testing.T) {
	ctx := context.Background()
	e, _, base := fixtureP(t, 3)
	local := &Engine{Store: e.Store, Meta: e.Meta}
	e.Cluster = &Cluster{Self: "self:1", Partition: -1, Meta: e.Meta, nodes: []metastore.Node{{Addr: "127.0.0.1:1", Partition: -1}, {Addr: "self:1", Partition: -1}}}
	_, before := LeafStats()
	for _, req := range []Request{
		{Tenant: "acme", Query: "timeout", Start: base, End: base.Add(3 * time.Hour), Limit: 50, Count: true},
		{Tenant: "acme", Query: "severity:ERROR", Start: base, End: base.Add(3 * time.Hour), Limit: 50, Count: true},
		{Tenant: "acme", Query: "refused", Start: base, End: base.Add(3 * time.Hour), Limit: 20, Sort: SortScore},
	} {
		got, err := e.Search(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		want, err := local.Search(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		if len(got.Hits) != len(want.Hits) || (want.NumHits != nil && *got.NumHits != *want.NumHits) {
			t.Fatalf("%q: clustered %d hits, local %d", req.Query, len(got.Hits), len(want.Hits))
		}
		for i := range got.Hits {
			if got.Hits[i].TraceID != want.Hits[i].TraceID {
				t.Fatalf("%q hit %d: %s vs %s", req.Query, i, got.Hits[i].TraceID, want.Hits[i].TraceID)
			}
		}
	}
	if _, after := LeafStats(); after == before {
		t.Fatal("no windows were assigned to the unreachable node")
	}
}

func TestOwnerSpread(t *testing.T) {
	nodes := []metastore.Node{{Addr: "172.31.1.10:7280"}, {Addr: "172.31.1.11:7280", Partition: 1}, {Addr: "172.31.1.12:7280", Partition: 2}}
	cnt := map[string]int{}
	base := time.Date(2026, 12, 17, 0, 0, 0, 0, time.UTC)
	for h := 0; h < 48; h++ {
		for p := 0; p < 3; p++ {
			w := storage.WindowFor("default", base.Add(time.Duration(h)*time.Hour)).WithPartition(p)
			cnt[ownerOf(nodes, metastore.WindowInfo{Window: w, State: metastore.StateSealed})]++
			// Open windows belong to the node writing their partition.
			if o := ownerOf(nodes, metastore.WindowInfo{Window: w, State: metastore.StateOpen}); o != nodes[p].Addr {
				t.Fatalf("open %s owned by %s, want writer %s", w.Key(), o, nodes[p].Addr)
			}
		}
	}
	for _, n := range nodes {
		if cnt[n.Addr] < 144/3*7/10 { // within 30% of an even split
			t.Fatalf("uneven window ownership: %v", cnt)
		}
	}
}

// TestScanColumnsWithSummariesMatchScans: aggregating via rollups (whole minutes) plus edge
// scans gives the same counts by service × severity as scanning everything.
func TestScanColumnsWithSummariesMatchScans(t *testing.T) {
	ctx := context.Background()
	e, _, base := fixtureP(t, 3)
	scan := &Engine{Store: e.Store, Meta: noSummaries{e.Meta}, Partition: -1}
	cols := []string{model.ColTimestamp, model.ColService, model.ColSeverity}
	count := func(eng *Engine, q Query, a, b time.Time) map[string]int64 {
		out := map[string]int64{}
		add := func(k string, n int64) { out[k] += n }
		_, err := eng.ScanColumnsOrSummaries(ctx, model.SignalLogs, "acme", q, a, b, cols, func(rec arrow.RecordBatch) error {
			svc := columnByName(rec, model.ColService).(*array.String)
			sev := columnByName(rec, model.ColSeverity).(*array.String)
			for i := 0; i < int(rec.NumRows()); i++ {
				add(svc.Value(i)+"/"+sev.Value(i), 1)
			}
			return nil
		}, func(rows []storage.SummaryRow) error {
			for _, r := range rows {
				add(r.Service+"/"+r.Severity, r.Count)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	for _, qs := range []string{"*", "severity:ERROR", "-service:api"} {
		q, _ := Parse(qs)
		for _, rng := range [][2]time.Time{{base, base.Add(3 * time.Hour)},
			{base.Add(10*time.Minute + 17*time.Second), base.Add(2*time.Hour + 33*time.Minute + 5500*time.Millisecond)}} {
			got, want := count(e, q, rng[0], rng[1]), count(scan, q, rng[0], rng[1])
			if fmt.Sprint(got) != fmt.Sprint(want) {
				t.Fatalf("%q %v: rollups %v, scan %v", qs, rng[0].Sub(base), got, want)
			}
		}
	}
}

// TestRemoteLiveSummaries: aggregations on one node use the live rollups of open windows
// held by the node writing their partition (fetched over the leaf API), and still match a scan.
func TestRemoteLiveSummaries(t *testing.T) {
	ctx := context.Background()
	e, _, base := fixtureP(t, 3)
	writer := &Engine{Store: e.Store, Meta: e.Meta, Partition: 1}
	mux := http.NewServeMux()
	(&LeafHandler{Engine: writer}).Register(mux)
	srv := httptest.NewServer(mux)
	defer srv.Close()
	addr := strings.TrimPrefix(srv.URL, "http://")
	root := &Engine{Store: e.Store, Meta: e.Meta, Partition: 0}
	root.Cluster = &Cluster{Self: "root:1", Partition: 0, Meta: e.Meta, Client: srv.Client(),
		nodes: []metastore.Node{{Addr: addr, Partition: 1}, {Addr: "root:1", Partition: 0}}}
	writer.Cluster = &Cluster{Self: addr, Partition: 1, Meta: e.Meta, nodes: root.Cluster.nodes}
	scan := &Engine{Store: e.Store, Meta: noSummaries{e.Meta}, Partition: -1}
	cols := []string{model.ColTimestamp, model.ColService}
	count := func(eng *Engine) map[string]int64 {
		out := map[string]int64{}
		_, err := eng.ScanColumnsOrSummaries(ctx, model.SignalLogs, "acme", Query{}, base, base.Add(3*time.Hour), cols,
			func(rec arrow.RecordBatch) error {
				svc := columnByName(rec, model.ColService).(*array.String)
				for i := 0; i < int(rec.NumRows()); i++ {
					out[strings.Clone(svc.Value(i))]++
				}
				return nil
			}, func(rows []storage.SummaryRow) error {
				for _, r := range rows {
					out[r.Service] += r.Count
				}
				return nil
			})
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	served, _ := LeafStats()
	got, want := count(root), count(scan)
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("with remote rollups %v, scan %v", got, want)
	}
	if s2, _ := LeafStats(); s2 == served {
		t.Fatal("the writer node was never asked for its rollups")
	}
}

// TestGroupByDataRange: a sealed 6 h window whose data ends before the open hour forms its own
// group, so newest-first search starts with the open hour alone; open windows use their span.
func TestGroupByDataRange(t *testing.T) {
	t0 := time.Date(2026, 12, 18, 6, 0, 0, 0, time.UTC)
	folded := metastore.WindowInfo{Window: storage.WindowFor("a", t0).WithSpan(6 * time.Hour), State: metastore.StateSealed,
		MinTS: t0, MaxTS: t0.Add(3*time.Hour - time.Second)}
	open := metastore.WindowInfo{Window: storage.WindowFor("a", t0.Add(3*time.Hour)), State: metastore.StateOpen}
	openP1 := metastore.WindowInfo{Window: storage.WindowFor("a", t0.Add(3*time.Hour)).WithPartition(1), State: metastore.StateOpen}
	groups := groupOverlapping([]metastore.WindowInfo{folded, open, openP1}, false)
	if len(groups) != 2 || len(groups[0]) != 2 || groups[1][0].Window != folded.Window {
		t.Fatalf("groups: %v", groups)
	}
	// Late data makes the folded window dirty: its span counts again and it joins the open hour.
	dirty := folded
	dirty.State = metastore.StateDirty
	if g := groupOverlapping([]metastore.WindowInfo{dirty, open}, false); len(g) != 1 {
		t.Fatalf("dirty window not grouped with the open hour: %v", g)
	}
}
