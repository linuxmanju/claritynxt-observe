// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strings"
	"time"
)

// bench runs the standard query suite (the same set as the Lance vs Quickwit benchmark, plus
// traces) against a server and prints first-run and warm timings.
func bench(args []string) error {
	fs := flag.NewFlagSet("bench", flag.ExitOnError)
	target := fs.String("url", env("URL", "http://localhost:7280"), "server URL (any node) [LOGSEARCH_URL]")
	tenant := fs.String("tenant", env("TENANT", "default"), "tenant [LOGSEARCH_TENANT]")
	start := fs.String("start", "now-3h", "start of the searched range")
	warm := fs.Int("warm", 5, "warm repetitions per query (median reported)")
	traceLookback := fs.Duration("trace-lookback", 15*time.Minute, "lookback for the trace panels (p95, service graph, error traces)")
	windowAgo := fs.Duration("window-ago", 2*time.Minute, "start of the 10s time-range query, this long before now (put it inside the ingested data)")
	fs.Parse(args)
	base := strings.TrimRight(*target, "/")
	client := &http.Client{Timeout: 5 * time.Minute}

	get := func(u string) (int, []byte, time.Duration, error) {
		t0 := time.Now()
		resp, err := client.Get(u)
		if err != nil {
			return 0, nil, 0, err
		}
		defer resp.Body.Close()
		b, err := io.ReadAll(resp.Body)
		return resp.StatusCode, b, time.Since(t0), err
	}
	post := func(u, ctype, body string) (int, []byte, time.Duration, error) {
		t0 := time.Now()
		resp, err := client.Post(u, ctype, strings.NewReader(body))
		if err != nil {
			return 0, nil, 0, err
		}
		defer resp.Body.Close()
		b, err := io.ReadAll(resp.Body)
		return resp.StatusCode, b, time.Since(t0), err
	}
	search := func(q string, extra url.Values) string {
		v := url.Values{"q": {q}, "start": {*start}, "end": {"now"}}
		for k, vv := range extra {
			v[k] = vv
		}
		return base + "/api/v1/" + url.PathEscape(*tenant) + "/search?" + v.Encode()
	}
	jaeger := base + "/api/v1/_jaeger/" + url.PathEscape(*tenant) + "/api"
	now := time.Now()
	esBody := func(index, query, aggs string, from time.Time) string {
		return fmt.Sprintf(`{"index":%q}`+"\n"+`{"size":0,"query":{"bool":{"filter":[{"range":{"ts":{"gte":%d,"lte":%d,"format":"epoch_millis"}}},`+
			`{"query_string":{"query":%q}}]}},"aggs":%s}`+"\n", index, from.UnixMilli(), now.UnixMilli(), query, aggs)
	}
	startTime := now.Add(-3 * time.Hour)
	if d, err := time.ParseDuration(strings.TrimPrefix(*start, "now-")); err == nil {
		startTime = now.Add(-d)
	}

	// A real trace ID to look up (from the trace search API).
	lb := fmt.Sprintf("%dm", int(traceLookback.Minutes()))
	_, b, _, err := get(jaeger + "/traces?service=gateway&limit=1&lookback=" + lb)
	if err != nil {
		return err
	}
	var tr struct {
		Data []struct {
			TraceID string `json:"traceID"`
		} `json:"data"`
	}
	json.Unmarshal(b, &tr)
	traceID := ""
	if len(tr.Data) > 0 {
		traceID = tr.Data[0].TraceID
	}
	win := now.Add(-*windowAgo)

	type query struct {
		name string
		run  func() (int, []byte, time.Duration, error)
		hits func([]byte) string
	}
	numHits := func(b []byte) string {
		var r struct {
			Hits    []json.RawMessage `json:"hits"`
			NumHits *int64            `json:"num_hits"`
		}
		json.Unmarshal(b, &r)
		if r.NumHits != nil {
			return fmt.Sprintf("%d of %d", len(r.Hits), *r.NumHits)
		}
		return fmt.Sprint(len(r.Hits))
	}
	esFirst := func(b []byte) map[string]any {
		var r struct {
			Responses []map[string]any `json:"responses"`
		}
		json.Unmarshal(b, &r)
		if len(r.Responses) == 0 {
			return nil
		}
		return r.Responses[0]
	}
	queries := []query{
		{"FTS rare term (OutOfMemoryError) top100", func() (int, []byte, time.Duration, error) {
			return get(search("OutOfMemoryError", url.Values{"limit": {"100"}, "count": {"true"}}))
		}, numHits},
		{"FTS common term (timeout) top100", func() (int, []byte, time.Duration, error) {
			return get(search("timeout", url.Values{"limit": {"100"}}))
		}, numHits},
		{`FTS phrase "connection refused" top100`, func() (int, []byte, time.Duration, error) {
			return get(search(`"connection refused"`, url.Values{"limit": {"100"}}))
		}, numHits},
		{"FTS + filter (timeout service:payments severity:ERROR)", func() (int, []byte, time.Duration, error) {
			return get(search("timeout service:payments severity:ERROR", url.Values{"limit": {"100"}}))
		}, numHits},
		{"trace_id lookup in logs", func() (int, []byte, time.Duration, error) {
			return get(search("trace_id:"+traceID, url.Values{"limit": {"100"}}))
		}, numHits},
		{"time range 10s window (all rows)", func() (int, []byte, time.Duration, error) {
			v := url.Values{"q": {"*"}, "start": {fmt.Sprint(win.Unix())}, "end": {fmt.Sprint(win.Add(10 * time.Second).Unix())}, "limit": {"10000"}}
			return get(base + "/api/v1/" + url.PathEscape(*tenant) + "/search?" + v.Encode())
		}, numHits},
		{"COUNT severity:ERROR (whole range)", func() (int, []byte, time.Duration, error) {
			return get(search("severity:ERROR", url.Values{"limit": {"1"}, "count": {"true"}}))
		}, numHits},
		{"count by service (ES terms agg, whole range)", func() (int, []byte, time.Duration, error) {
			return post(base+"/api/v1/_elastic/_msearch", "application/x-ndjson",
				esBody(*tenant, "*", `{"s":{"terms":{"field":"service","size":50}}}`, startTime))
		}, func(b []byte) string {
			r := esFirst(b)
			if r == nil || r["aggregations"] == nil {
				return fmt.Sprint(r["error"])
			}
			return fmt.Sprintf("%d services", len(r["aggregations"].(map[string]any)["s"].(map[string]any)["buckets"].([]any)))
		}},
		{"trace by ID (Jaeger)", func() (int, []byte, time.Duration, error) {
			return get(jaeger + "/traces/" + traceID)
		}, func(b []byte) string {
			var r struct {
				Data []struct {
					Spans []json.RawMessage `json:"spans"`
				} `json:"data"`
			}
			json.Unmarshal(b, &r)
			if len(r.Data) == 0 {
				return "0"
			}
			return fmt.Sprintf("%d spans", len(r.Data[0].Spans))
		}},
		{"error traces search (Jaeger, payments)", func() (int, []byte, time.Duration, error) {
			return get(jaeger + "/traces?service=payments&tags=" + url.QueryEscape(`{"error":"true"}`) + "&limit=20&lookback=" + lb)
		}, func(b []byte) string {
			var r struct {
				Data []json.RawMessage `json:"data"`
			}
			json.Unmarshal(b, &r)
			return fmt.Sprintf("%d traces", len(r.Data))
		}},
		{"p95 latency per minute (spans)", func() (int, []byte, time.Duration, error) {
			return post(base+"/api/v1/_elastic/_msearch", "application/x-ndjson",
				esBody(*tenant+".spans", "service:gateway AND kind:SERVER",
					`{"2":{"date_histogram":{"field":"ts","fixed_interval":"1m","min_doc_count":0,"format":"epoch_millis"},"aggs":{"1":{"percentiles":{"field":"duration_us","percents":["95"]}}}}}`,
					now.Add(-*traceLookback)))
		}, func(b []byte) string {
			r := esFirst(b)
			if r == nil || r["aggregations"] == nil {
				return fmt.Sprint(r["error"])
			}
			return fmt.Sprintf("%d buckets", len(r["aggregations"].(map[string]any)["2"].(map[string]any)["buckets"].([]any)))
		}},
		{"service graph (Jaeger dependencies)", func() (int, []byte, time.Duration, error) {
			return get(fmt.Sprintf("%s/dependencies?endTs=%d&lookback=%d", jaeger, now.UnixMilli(), traceLookback.Milliseconds()))
		}, func(b []byte) string {
			var r struct {
				Data []json.RawMessage `json:"data"`
			}
			json.Unmarshal(b, &r)
			return fmt.Sprintf("%d edges", len(r.Data))
		}},
	}

	fmt.Printf("%-56s %10s %10s  %s\n", "query", "first", "warm p50", "result")
	for _, q := range queries {
		code, body, first, err := q.run()
		if err != nil || code != http.StatusOK {
			fmt.Printf("%-56s %10s %10s  ERROR %d %v %s\n", q.name, "-", "-", code, err, strings.TrimSpace(string(body))[:min(160, len(body))])
			continue
		}
		var ws []time.Duration
		for i := 0; i < *warm; i++ {
			if _, _, d, err := q.run(); err == nil {
				ws = append(ws, d)
			}
		}
		slices.Sort(ws)
		p50 := time.Duration(0)
		if len(ws) > 0 {
			p50 = ws[len(ws)/2]
		}
		fmt.Printf("%-56s %10v %10v  %s\n", q.name, first.Round(time.Millisecond), p50.Round(time.Millisecond), q.hits(body))
	}
	if traceID == "" {
		fmt.Fprintln(os.Stderr, "note: no traces found; trace queries used an empty ID")
	}
	return nil
}
