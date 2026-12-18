// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"encoding/json"
	"fmt"
	"net/url"
	"strings"
	"time"
)

type httpFn func(u string) (int, []byte, time.Duration, error)
type postFn func(u, ctype, body string) (int, []byte, time.Duration, error)

// benchQuickwit runs the bench suite against Quickwit (0.9): the same questions, asked
// through Quickwit's search and Elasticsearch-compatible APIs. Logs are expected in an index
// with fields ts, service, severity, host, trace_id, span_id, body (see docs/benchmarks);
// traces in Quickwit's OTLP index. Searches that don't need a total ask Quickwit not to
// count (count_all=false), as logsearch doesn't count unless asked.
func benchQuickwit(base, grpcAddr, logsIndex, tracesIndex, traceID string, now, startTime, win time.Time,
	traceLookback time.Duration, warm int, logsOnly bool, get httpFn, post postFn) error {
	jg, closeJ, err := dialJaeger(grpcAddr)
	if err != nil {
		return err
	}
	defer closeJ()
	// Quickwit's ES API takes RFC 3339 bounds (it rejects "format": "epoch_millis").
	esBodyOn := func(index, tsField, query, aggs string, from time.Time) string {
		return fmt.Sprintf(`{"index":%q}`+"\n"+`{"size":0,"query":{"bool":{"filter":[{"range":{%q:{"gte":%q,"lte":%q}}},`+
			`{"query_string":{"query":%q}}]}},"aggs":%s}`+"\n", index, tsField,
			from.UTC().Format(time.RFC3339Nano), now.UTC().Format(time.RFC3339Nano), query, aggs)
	}
	search := func(index, q string, from, to time.Time, maxHits int, count bool, sortBy string) string {
		v := url.Values{"query": {q}, "max_hits": {fmt.Sprint(maxHits)},
			"start_timestamp": {fmt.Sprint(from.Unix())}, "end_timestamp": {fmt.Sprint(to.Unix() + 1)}}
		if sortBy != "" {
			v.Set("sort_by", sortBy)
		}
		if !count {
			v.Set("count_all", "false")
		}
		return base + "/api/v1/" + url.PathEscape(index) + "/search?" + v.Encode()
	}
	logs := func(q string, maxHits int, count bool) string {
		return search(logsIndex, q, startTime, now, maxHits, count, "-ts")
	}
	numHits := func(b []byte) string {
		var r struct {
			Hits    []json.RawMessage `json:"hits"`
			NumHits int64             `json:"num_hits"`
			Errors  []any             `json:"errors"`
		}
		json.Unmarshal(b, &r)
		if len(r.Errors) > 0 {
			return fmt.Sprintf("%d (errors: %v)", len(r.Hits), r.Errors)
		}
		return fmt.Sprintf("%d of %d", len(r.Hits), r.NumHits)
	}
	hitCount := func(b []byte) string {
		var r struct {
			Hits []json.RawMessage `json:"hits"`
		}
		json.Unmarshal(b, &r)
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
	buckets := func(b []byte, agg string) (int, string) {
		r := esFirst(b)
		if r == nil || r["aggregations"] == nil {
			if r == nil {
				return 0, truncate(strings.TrimSpace(string(b)), 160)
			}
			return 0, fmt.Sprint(r["error"])
		}
		return len(r["aggregations"].(map[string]any)[agg].(map[string]any)["buckets"].([]any)), ""
	}

	traceFrom := now.Add(-traceLookback)
	if traceID == "" && !logsOnly { // the newest gateway span's trace
		_, b, _, err := get(search(tracesIndex, "service_name:gateway", traceFrom, now, 1, false, "-span_start_timestamp_nanos"))
		if err != nil {
			return err
		}
		var tr struct {
			Hits []struct {
				TraceID string `json:"trace_id"`
			} `json:"hits"`
		}
		json.Unmarshal(b, &tr)
		if len(tr.Hits) > 0 {
			traceID = tr.Hits[0].TraceID
		}
	}
	traceSummary := func(b []byte) string {
		var r map[string]int
		if json.Unmarshal(b, &r) != nil {
			return string(b)
		}
		if e, ok := r["edges"]; ok {
			return fmt.Sprintf("%d edges", e)
		}
		return fmt.Sprintf("%d traces, %d spans", r["traces"], r["spans"])
	}

	queries := []benchQuery{
		{"FTS rare term (OutOfMemoryError) top100", func() (int, []byte, time.Duration, error) {
			return get(logs("body:OutOfMemoryError", 100, true))
		}, numHits},
		{"FTS common term (timeout) top100", func() (int, []byte, time.Duration, error) {
			return get(logs("body:timeout", 100, false))
		}, hitCount},
		{`FTS phrase "connection refused" top100`, func() (int, []byte, time.Duration, error) {
			return get(logs(`body:"connection refused"`, 100, false))
		}, hitCount},
		{"FTS + filter (timeout service:payments severity:ERROR)", func() (int, []byte, time.Duration, error) {
			return get(logs("body:timeout AND service:payments AND severity:ERROR", 100, false))
		}, hitCount},
		{"trace_id lookup in logs", func() (int, []byte, time.Duration, error) {
			return get(logs("trace_id:"+traceID, 100, false))
		}, hitCount},
		{"time range 10s window (all rows)", func() (int, []byte, time.Duration, error) {
			v := url.Values{"query": {"*"}, "max_hits": {"10000"}, "count_all": {"false"}, "sort_by": {"-ts"},
				"start_timestamp": {fmt.Sprint(win.Unix())}, "end_timestamp": {fmt.Sprint(win.Add(10 * time.Second).Unix())}}
			return get(base + "/api/v1/" + url.PathEscape(logsIndex) + "/search?" + v.Encode())
		}, hitCount},
		{"COUNT severity:ERROR (whole range)", func() (int, []byte, time.Duration, error) {
			return get(logs("severity:ERROR", 1, true))
		}, numHits},
		{"count by service (ES terms agg, whole range)", func() (int, []byte, time.Duration, error) {
			return post(base+"/api/v1/_elastic/_msearch", "application/x-ndjson",
				esBodyOn(logsIndex, "ts", "*", `{"s":{"terms":{"field":"service","size":50}}}`, startTime))
		}, func(b []byte) string {
			n, e := buckets(b, "s")
			if e != "" {
				return e
			}
			return fmt.Sprintf("%d services", n)
		}},
		{"trace by ID (Jaeger)", func() (int, []byte, time.Duration, error) { return jg.getTrace(traceID) }, traceSummary},
		{"error traces search (Jaeger, payments)", func() (int, []byte, time.Duration, error) {
			return jg.findTraces("payments", map[string]string{"error": "true"}, traceFrom, now, 20)
		}, traceSummary},
		{"p95 latency per minute (spans)", func() (int, []byte, time.Duration, error) {
			return post(base+"/api/v1/_elastic/_msearch", "application/x-ndjson",
				esBodyOn(tracesIndex, "span_start_timestamp_nanos", "service_name:gateway AND span_kind:2",
					`{"2":{"date_histogram":{"field":"span_start_timestamp_nanos","fixed_interval":"1m","min_doc_count":0},"aggs":{"1":{"percentiles":{"field":"span_duration_millis","percents":[95]}}}}}`,
					traceFrom))
		}, func(b []byte) string {
			n, e := buckets(b, "2")
			if e != "" {
				return e
			}
			return fmt.Sprintf("%d buckets", n)
		}},
		{"service graph (Jaeger dependencies)", func() (int, []byte, time.Duration, error) {
			return jg.dependencies(traceFrom, now)
		}, traceSummary},
	}
	if logsOnly {
		queries = queries[:8]
	}
	runQueries(queries, warm)
	if traceID == "" {
		fmt.Println("note: no traces found; trace queries used an empty ID")
	}
	return nil
}
