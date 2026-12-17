// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

package esapi

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/linuxmanju/claritynxt-observe/internal/metastore"
	"github.com/linuxmanju/claritynxt-observe/internal/model"
	"github.com/linuxmanju/claritynxt-observe/internal/search"
	"github.com/linuxmanju/claritynxt-observe/internal/storage"
)

// spanFixture: 400 spans over 2 hours; durations 1ms…400ms with every 7th span slow (×10),
// every 9th an error. The first hour is sealed.
func spanFixture(t *testing.T) (*httptest.Server, []model.Span) {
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
	var all []model.Span
	for wn := 0; wn < 2; wn++ {
		var spans []model.Span
		for i := 0; i < 200; i++ {
			n := wn*200 + i
			d := time.Duration(n+1) * time.Millisecond
			if n%7 == 0 {
				d *= 10
			}
			status := "OK"
			if n%9 == 0 {
				status = "ERROR"
			}
			spans = append(spans, model.Span{
				Start: base.Add(time.Duration(wn)*time.Hour + time.Duration(i)*17*time.Second), Duration: d,
				TraceID: fmt.Sprintf("%032x", n), SpanID: fmt.Sprintf("%016x", n), Service: []string{"gateway", "orders", "payments"}[n%3],
				Name: []string{"GET /a", "POST /b"}[n%2], Kind: "SERVER", Status: status,
			})
		}
		w := storage.SignalWindowFor(model.SignalSpans, "acme", spans[0].Start)
		v, err := st.AppendSpans(ctx, w, spans)
		if err != nil {
			t.Fatal(err)
		}
		if err := meta.RecordAppend(ctx, w, len(spans), spans[0].Start, spans[len(spans)-1].Start, v); err != nil {
			t.Fatal(err)
		}
		if wn == 0 {
			if _, err := st.Seal(ctx, w); err != nil {
				t.Fatal(err)
			}
		}
		all = append(all, spans...)
	}
	mux := http.NewServeMux()
	(&Handler{Engine: &search.Engine{Store: st, Meta: meta}, Meta: meta, Now: func() time.Time { return base.Add(3 * time.Hour) }}).Register(mux)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv, all
}

func spanSearch(t *testing.T, srv *httptest.Server, body string) map[string]any {
	t.Helper()
	nd := `{"index":"acme.spans"}` + "\n" + body + "\n"
	resp, err := http.Post(srv.URL+Prefix+"/_msearch", "application/x-ndjson", strings.NewReader(nd))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var out struct {
		Responses []map[string]any `json:"responses"`
	}
	json.NewDecoder(resp.Body).Decode(&out)
	return out.Responses[0]
}

func pct(vals []float64, p float64) float64 {
	s := slices.Clone(vals)
	slices.Sort(s)
	return percentile(s, p)
}

func TestSpansIndex(t *testing.T) {
	srv, all := spanFixture(t)
	from, to := base, base.Add(2*time.Hour)

	// Mapping exposes duration_us as a number.
	m := getJSON(t, srv.URL+Prefix+"/acme.spans/_mapping")
	props := m["acme.spans"].(map[string]any)["mappings"].(map[string]any)["properties"].(map[string]any)
	if props["duration_us"].(map[string]any)["type"] != "long" || props["name"].(map[string]any)["type"] != "keyword" {
		t.Fatalf("spans mapping: %v", props)
	}

	// 1. p50/p95 of duration per 30-minute bucket (Grafana "Percentiles" metric).
	r := spanSearch(t, srv, grafanaBody("*", from, to,
		`,"aggs":{"2":{"date_histogram":{"field":"ts","fixed_interval":"30m","min_doc_count":0,"format":"epoch_millis"},`+
			`"aggs":{"1":{"percentiles":{"field":"duration_us","percents":["50","95"]}}}}}`))
	if r["status"].(float64) != 200 {
		t.Fatalf("percentiles: %v", r)
	}
	byBucket := map[int64][]float64{}
	for _, s := range all {
		k := ms(s.Start) / 1_800_000 * 1_800_000
		byBucket[k] = append(byBucket[k], float64(s.Duration.Microseconds()))
	}
	for _, b := range r["aggregations"].(map[string]any)["2"].(map[string]any)["buckets"].([]any) {
		b := b.(map[string]any)
		k := int64(b["key"].(float64))
		vals := b["1"].(map[string]any)["values"].(map[string]any)
		for _, p := range []struct {
			key string
			p   float64
		}{{"50.0", 50}, {"95.0", 95}} {
			want := pct(byBucket[k], p.p)
			if got := vals[p.key].(float64); math.Abs(got-want) > 1e-6 {
				t.Fatalf("bucket %d p%v = %v, want %v", k, p.p, got, want)
			}
		}
	}

	// Empty buckets (min_doc_count 0 with extended bounds) must still name every percentile,
	// with null values: Grafana takes the percentile names from the first bucket.
	r = spanSearch(t, srv, grafanaBody("*", from.Add(-time.Hour), to,
		fmt.Sprintf(`,"aggs":{"2":{"date_histogram":{"field":"ts","fixed_interval":"30m","min_doc_count":0,"format":"epoch_millis","extended_bounds":{"min":%d,"max":%d}},`+
			`"aggs":{"1":{"percentiles":{"field":"duration_us","percents":["50","95"]}}}}}`, ms(from.Add(-time.Hour)), ms(to))))
	first := r["aggregations"].(map[string]any)["2"].(map[string]any)["buckets"].([]any)[0].(map[string]any)
	fv := first["1"].(map[string]any)["values"].(map[string]any)
	if first["doc_count"].(float64) != 0 || len(fv) != 2 || fv["50.0"] != nil || fv["95.0"] != nil {
		t.Fatalf("empty first bucket percentiles: %v", first)
	}
	if _, ok := fv["50.0"]; !ok {
		t.Fatalf("empty bucket must list percentile keys: %v", fv)
	}

	// 2. Average duration per operation (terms + avg).
	r = spanSearch(t, srv, grafanaBody("*", from, to,
		`,"aggs":{"3":{"terms":{"field":"name","size":10,"order":{"_key":"asc"}},"aggs":{"1":{"avg":{"field":"duration_us"}},"4":{"max":{"field":"duration_us"}}}}}`))
	sum, cnt, mx := map[string]float64{}, map[string]float64{}, map[string]float64{}
	for _, s := range all {
		v := float64(s.Duration.Microseconds())
		sum[s.Name] += v
		cnt[s.Name]++
		mx[s.Name] = math.Max(mx[s.Name], v)
	}
	for _, b := range r["aggregations"].(map[string]any)["3"].(map[string]any)["buckets"].([]any) {
		b := b.(map[string]any)
		name := b["key"].(string)
		if got, want := b["1"].(map[string]any)["value"].(float64), sum[name]/cnt[name]; math.Abs(got-want) > 1e-6 {
			t.Fatalf("avg %s = %v, want %v", name, got, want)
		}
		if got := b["4"].(map[string]any)["value"].(float64); got != mx[name] {
			t.Fatalf("max %s = %v, want %v", name, got, mx[name])
		}
	}

	// 3. Lucene on spans: errors slower than 1s, counted.
	var want int
	for _, s := range all {
		if s.Status == "ERROR" && s.Duration > time.Second {
			want++
		}
	}
	r = spanSearch(t, srv, strings.Replace(grafanaBody("status:error AND duration:>1s", from, to, ""), `"size":0`, `"size":0,"track_total_hits":true`, 1))
	if total(r) != want || want == 0 {
		t.Fatalf("status:error AND duration:>1s → %d, want %d (%v)", total(r), want, r)
	}
	r = spanSearch(t, srv, grafanaBody("service:payments AND duration_us:>=200000", from, to, `,"track_total_hits":true`))
	want = 0
	for _, s := range all {
		if s.Service == "payments" && s.Duration.Microseconds() >= 200000 {
			want++
		}
	}
	if total(r) != want {
		t.Fatalf("duration_us:>=200000 → %d, want %d", total(r), want)
	}

	// 4. Slowest spans first (table panel sorted by duration).
	body := strings.Replace(grafanaBody("*", from, to, `,"sort":[{"duration_us":{"order":"desc"}}]`), `"size":0`, `"size":3`, 1)
	r = spanSearch(t, srv, body)
	durs := slices.Clone(all)
	slices.SortFunc(durs, func(a, b model.Span) int { return cmpInt(b.Duration.Microseconds(), a.Duration.Microseconds()) })
	hits := r["hits"].(map[string]any)["hits"].([]any)
	for i, h := range hits {
		got := int64(h.(map[string]any)["_source"].(map[string]any)["duration_us"].(float64))
		if got != durs[i].Duration.Microseconds() {
			t.Fatalf("slowest #%d = %d, want %d", i, got, durs[i].Duration.Microseconds())
		}
	}

	// 5. Full-text and metrics on logs are rejected with a reason.
	if r := spanSearch(t, srv, grafanaBody("timeout", from, to, "")); r["status"].(float64) != 400 {
		t.Fatalf("full-text on spans should be 400: %v", r)
	}
}

func TestLogMetricsRejected(t *testing.T) {
	srv, _ := fixture(t)
	r := msearch(t, srv, grafanaBody("*", base, base.Add(time.Hour), `,"aggs":{"1":{"avg":{"field":"duration_us"}}}`))[0]
	if r["status"].(float64) != 400 || !strings.Contains(r["error"].(map[string]any)["reason"].(string), "spans") {
		t.Fatalf("avg on logs: %v", r)
	}
}
