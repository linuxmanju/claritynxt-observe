// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

package esapi

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/linuxmanju/claritynxt-observe/internal/metastore"
	"github.com/linuxmanju/claritynxt-observe/internal/model"
	"github.com/linuxmanju/claritynxt-observe/internal/search"
	"github.com/linuxmanju/claritynxt-observe/internal/storage"
)

var base = time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)

// fixture: 2 hourly windows × 300 rows; the first is sealed, the second open.
func fixture(t *testing.T) (*httptest.Server, []model.Record) {
	t.Helper()
	ctx := context.Background()
	st, err := storage.New(storage.Options{Root: t.TempDir(), CleanupGrace: time.Nanosecond})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	meta, err := metastore.OpenSQLite(filepath.Join(t.TempDir(), "m.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { meta.Close() })
	msgs := []string{"request completed ok", "payment gateway timeout", "connection refused by ledger", "cache miss"}
	var all []model.Record
	for wn := 0; wn < 2; wn++ {
		var recs []model.Record
		for i := 0; i < 300; i++ {
			n := wn*300 + i
			recs = append(recs, model.Record{
				Timestamp: base.Add(time.Duration(wn)*time.Hour + time.Duration(i)*11*time.Second + time.Duration(n)*time.Microsecond),
				Service:   []string{"api", "payments", "ledger"}[n%3],
				Severity:  []string{"INFO", "INFO", "ERROR", "WARN"}[n%4],
				Host:      fmt.Sprintf("h%d", n%2),
				TraceID:   fmt.Sprintf("t%04d", n),
				Body:      fmt.Sprintf("%s n=%d", msgs[(n/5)%len(msgs)], n),
			})
		}
		w := storage.WindowFor("acme", recs[0].Timestamp)
		v, err := st.Append(ctx, w, recs)
		if err != nil {
			t.Fatal(err)
		}
		if err := meta.RecordAppend(ctx, w, len(recs), recs[0].Timestamp, recs[len(recs)-1].Timestamp, v); err != nil {
			t.Fatal(err)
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
		all = append(all, recs...)
	}
	mux := http.NewServeMux()
	(&Handler{Engine: &search.Engine{Store: st, Meta: meta}, Meta: meta, Version: "test",
		Now: func() time.Time { return base.Add(3 * time.Hour) }}).Register(mux)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv, all
}

func ms(t time.Time) int64 { return t.UnixMilli() }

// grafanaBody builds a search body shaped like Grafana's Elasticsearch data source.
func grafanaBody(query string, from, to time.Time, extra string) string {
	return fmt.Sprintf(`{"size":0,"query":{"bool":{"filter":[{"range":{"ts":{"gte":%d,"lte":%d,"format":"epoch_millis"}}},`+
		`{"query_string":{"analyze_wildcard":true,"query":%q}}]}}%s}`, ms(from), ms(to), query, extra)
}

func msearch(t *testing.T, srv *httptest.Server, bodies ...string) []map[string]any {
	t.Helper()
	var nd strings.Builder
	for _, b := range bodies {
		nd.WriteString(`{"search_type":"query_then_fetch","ignore_unavailable":true,"index":"acme"}` + "\n" + b + "\n")
	}
	resp, err := http.Post(srv.URL+Prefix+"/_msearch?max_concurrent_shard_requests=5", "application/x-ndjson", strings.NewReader(nd.String()))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != 200 {
		t.Fatalf("msearch status %d: %s", resp.StatusCode, raw)
	}
	var out struct {
		Responses []map[string]any `json:"responses"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("decode: %v: %s", err, raw)
	}
	return out.Responses
}

func getJSON(t *testing.T, url string) map[string]any {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var m map[string]any
	json.NewDecoder(resp.Body).Decode(&m)
	return m
}

func hitIDs(r map[string]any) []string {
	var out []string
	for _, h := range r["hits"].(map[string]any)["hits"].([]any) {
		out = append(out, h.(map[string]any)["_source"].(map[string]any)["trace_id"].(string))
	}
	return out
}

func total(r map[string]any) int {
	return int(r["hits"].(map[string]any)["total"].(map[string]any)["value"].(float64))
}

func filterRecs(all []model.Record, from, to time.Time, keep func(model.Record) bool) []model.Record {
	var out []model.Record
	for _, r := range all {
		if !r.Timestamp.Before(from) && r.Timestamp.Before(to) && keep(r) {
			out = append(out, r)
		}
	}
	return out
}

func TestInfoAndMapping(t *testing.T) {
	srv, _ := fixture(t)
	info := getJSON(t, srv.URL+Prefix+"/")
	if info["version"].(map[string]any)["number"] != CompatVersion {
		t.Fatalf("info: %v", info)
	}
	if h := getJSON(t, srv.URL+Prefix+"/_cluster/health"); h["status"] != "green" {
		t.Fatalf("cluster health: %v", h)
	}
	m := getJSON(t, srv.URL+Prefix+"/acme/_mapping")
	props := m["acme"].(map[string]any)["mappings"].(map[string]any)["properties"].(map[string]any)
	if props["ts"].(map[string]any)["type"] != "date" || props["service"].(map[string]any)["type"] != "keyword" ||
		props["body"].(map[string]any)["type"] != "text" {
		t.Fatalf("mapping: %v", props)
	}
	if m := getJSON(t, srv.URL+Prefix+"/ac*/_mapping"); m["acme"] == nil {
		t.Fatalf("wildcard mapping: %v", m)
	}
	// Grafana's index picker.
	ri := getJSON(t, srv.URL+Prefix+"/_resolve/index/*")
	var names []string
	for _, ix := range ri["indices"].([]any) {
		names = append(names, ix.(map[string]any)["name"].(string))
	}
	if !slices.Equal(names, []string{"acme", "acme.spans"}) {
		t.Fatalf("_resolve/index/*: %v", names)
	}
	if e := getJSON(t, srv.URL+Prefix+"/_cat/indices"); e["status"].(float64) != 404 {
		t.Fatalf("unsupported endpoint: %v", e)
	}
}

func TestLogsQuery(t *testing.T) {
	srv, all := fixture(t)
	from, to := base, base.Add(2*time.Hour)
	keep := func(r model.Record) bool { return r.Service == "payments" && strings.Contains(r.Body, "timeout") }
	want := filterRecs(all, from, to, keep)
	slices.Reverse(want) // newest first

	logs := strings.Replace(grafanaBody(`service:"payments" AND timeout`, from, to,
		`,"sort":[{"ts":{"order":"desc","unmapped_type":"boolean"}},{"_doc":{"order":"desc"}}],"script_fields":{},"highlight":{"fields":{"*":{}}}`),
		`"size":0`, `"size":7`, 1)
	r := msearch(t, srv, logs)[0]
	if r["status"].(float64) != 200 {
		t.Fatalf("logs query failed: %v", r)
	}
	var wantIDs []string
	for _, rec := range want[:7] {
		wantIDs = append(wantIDs, rec.TraceID)
	}
	if got := hitIDs(r); !slices.Equal(got, wantIDs) {
		t.Fatalf("logs hits %v, want %v", got, wantIDs)
	}
	hit := r["hits"].(map[string]any)["hits"].([]any)[0].(map[string]any)
	if hit["_id"] == "" || hit["_index"] != "acme" || len(hit["sort"].([]any)) != 1 {
		t.Fatalf("hit envelope: %v", hit)
	}

	// search_after: the next page continues where the first stopped (inclusive ms boundary
	// may repeat a row, which has the same _id).
	lastHit := r["hits"].(map[string]any)["hits"].([]any)[6].(map[string]any)
	sa, _ := json.Marshal(lastHit["sort"])
	page2 := strings.Replace(logs, `"script_fields"`, `"search_after":`+string(sa)+`,"script_fields"`, 1)
	r2 := msearch(t, srv, page2)[0]
	ids2 := hitIDs(r2)
	ids2 = slices.DeleteFunc(ids2, func(id string) bool { return slices.Contains(wantIDs, id) })
	var wantNext []string
	for _, rec := range want[7:min(14, len(want))] {
		wantNext = append(wantNext, rec.TraceID)
	}
	if !slices.Equal(ids2, wantNext[:len(ids2)]) || len(ids2) < 6 {
		t.Fatalf("page 2 %v, want prefix of %v", ids2, wantNext)
	}

	// Ascending (Grafana "show context" after a line).
	asc := strings.Replace(logs, `"order":"desc","unmapped_type"`, `"order":"asc","unmapped_type"`, 1)
	r3 := msearch(t, srv, asc)[0]
	if got := hitIDs(r3); got[0] != want[len(want)-1].TraceID {
		t.Fatalf("ascending first hit %s, want %s", got[0], want[len(want)-1].TraceID)
	}
}

func TestHistogramAndTerms(t *testing.T) {
	srv, all := fixture(t)
	from, to := base.Add(30*time.Minute), base.Add(90*time.Minute) // spans both windows
	keep := func(r model.Record) bool { return r.Severity == "ERROR" || r.Severity == "WARN" }
	want := filterRecs(all, from, to, keep)
	wantBuckets := map[int64]int{}
	wantSvc := map[string]int{}
	for _, r := range want {
		wantBuckets[ms(r.Timestamp)/600_000*600_000]++
		wantSvc[r.Service]++
	}

	hist := grafanaBody("level:ERROR OR level:WARN", from, to,
		fmt.Sprintf(`,"aggs":{"2":{"date_histogram":{"field":"ts","min_doc_count":0,"extended_bounds":{"min":%d,"max":%d},"format":"epoch_millis","fixed_interval":"10m"},"aggs":{}}}`,
			ms(from), ms(to)))
	terms := grafanaBody("*", from, to, `,"aggs":{"3":{"terms":{"field":"service","size":2,"order":{"_count":"desc"},"min_doc_count":1},"aggs":{"4":{"date_histogram":{"field":"ts","fixed_interval":"30m","min_doc_count":1,"format":"epoch_millis"}}}}}`)
	termsErr := strings.Replace(terms, `"*"`, `"severity:(ERROR OR WARN)"`, 1)
	bad := grafanaBody("*", from, to, `,"aggs":{"1":{"avg":{"field":"latency"}}}`)
	badQuery := grafanaBody("timeout OR refused", from, to, "")

	rs := msearch(t, srv, hist, termsErr, bad, badQuery)

	// 1. date_histogram: every 10-minute bucket in range, counts match ground truth.
	if rs[0]["status"].(float64) != 200 {
		t.Fatalf("histogram failed: %v", rs[0])
	}
	buckets := rs[0]["aggregations"].(map[string]any)["2"].(map[string]any)["buckets"].([]any)
	if len(buckets) != 7 { // 10:30 … 11:30 inclusive bounds at 10-minute steps
		t.Fatalf("got %d buckets, want 7", len(buckets))
	}
	sum := 0
	for _, b := range buckets {
		b := b.(map[string]any)
		k, n := int64(b["key"].(float64)), int(b["doc_count"].(float64))
		if n != wantBuckets[k] {
			t.Fatalf("bucket %d: %d, want %d", k, n, wantBuckets[k])
		}
		if b["key_as_string"] != fmt.Sprint(k) {
			t.Fatalf("key_as_string %v", b["key_as_string"])
		}
		sum += n
	}
	if sum != len(want) || total(rs[0]) != len(want) {
		t.Fatalf("histogram total %d / hits.total %d, want %d", sum, total(rs[0]), len(want))
	}

	// 2. terms (top 2 services) with a nested date_histogram.
	agg := rs[1]["aggregations"].(map[string]any)["3"].(map[string]any)
	tb := agg["buckets"].([]any)
	type sc struct {
		k string
		n int
	}
	var exp []sc
	for k, n := range wantSvc {
		exp = append(exp, sc{k, n})
	}
	sort.Slice(exp, func(i, j int) bool { return exp[i].n > exp[j].n || exp[i].n == exp[j].n && exp[i].k < exp[j].k })
	if len(tb) != 2 {
		t.Fatalf("terms buckets %d", len(tb))
	}
	other := len(want)
	for i, b := range tb {
		b := b.(map[string]any)
		if b["key"] != exp[i].k || int(b["doc_count"].(float64)) != exp[i].n {
			t.Fatalf("terms bucket %d = %v, want %+v", i, b, exp[i])
		}
		inner := 0
		for _, ib := range b["4"].(map[string]any)["buckets"].([]any) {
			inner += int(ib.(map[string]any)["doc_count"].(float64))
		}
		if inner != exp[i].n {
			t.Fatalf("nested histogram for %s sums to %d, want %d", exp[i].k, inner, exp[i].n)
		}
		other -= exp[i].n
	}
	if int(agg["sum_other_doc_count"].(float64)) != other {
		t.Fatalf("sum_other_doc_count %v, want %d", agg["sum_other_doc_count"], other)
	}

	// 3 + 4. Unsupported aggregation / query: per-item 400 with a reason; other items unaffected.
	for i, wantMsg := range map[int]string{2: "avg", 3: "same field"} {
		e, ok := rs[i]["error"].(map[string]any)
		if !ok || rs[i]["status"].(float64) != 400 || !strings.Contains(e["reason"].(string), wantMsg) {
			t.Fatalf("item %d: want 400 mentioning %q, got %v", i, wantMsg, rs[i])
		}
	}
}

func TestSearchEndpointAndTotals(t *testing.T) {
	srv, all := fixture(t)
	from, to := base, base.Add(2*time.Hour)
	want := filterRecs(all, from, to, func(r model.Record) bool { return strings.Contains(r.Body, "refused") })
	body := fmt.Sprintf(`{"size":0,"track_total_hits":true,"query":{"bool":{"must":[{"match":{"body":"refused"}}],`+
		`"filter":{"range":{"@timestamp":{"gte":"%s","lt":"%s"}}}}}}`, from.Format(time.RFC3339), to.Format(time.RFC3339))
	resp, err := http.Post(srv.URL+Prefix+"/acme/_search", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	var r map[string]any
	json.NewDecoder(resp.Body).Decode(&r)
	resp.Body.Close()
	if total(r) != len(want) {
		t.Fatalf("total %d, want %d (%v)", total(r), len(want), r)
	}
	// must_not on a field + terms filter.
	body = fmt.Sprintf(`{"size":1000,"query":{"bool":{"filter":[{"terms":{"service":["api","ledger"]}},{"range":{"ts":{"gte":%d,"lt":%d}}}],`+
		`"must_not":[{"term":{"host":"h1"}}]}}}`, ms(from), ms(to))
	resp, _ = http.Post(srv.URL+Prefix+"/acme/_search", "application/json", strings.NewReader(body))
	json.NewDecoder(resp.Body).Decode(&r)
	resp.Body.Close()
	exp := filterRecs(all, from, to, func(r model.Record) bool { return (r.Service == "api" || r.Service == "ledger") && r.Host != "h1" })
	if got := len(r["hits"].(map[string]any)["hits"].([]any)); got != len(exp) {
		t.Fatalf("must_not/terms: %d hits, want %d", got, len(exp))
	}
}
