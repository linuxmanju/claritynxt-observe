// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

package esapi

import (
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"

	"github.com/linuxmanju/claritynxt-observe/internal/model"
	"github.com/linuxmanju/claritynxt-observe/internal/search"
	"github.com/linuxmanju/claritynxt-observe/internal/storage"
)

// maxHistogramBuckets caps date_histogram output (protects against tiny intervals).
const maxHistogramBuckets = 50_000

// aggSpec is a parsed bucket aggregation (date_histogram or terms) with sub-aggregations.
type aggSpec struct {
	name     string
	kind     string // "date_histogram" | "terms" | "metric"
	metric   string // metric kind: avg, min, max, sum, value_count, percentiles
	numCol   string // metric: numeric column
	percents []float64
	column   string // terms: filterable column
	interval int64  // date_histogram: bucket width in ms
	minDoc   int64
	boundMin *int64 // extended_bounds, ms
	boundMax *int64
	format   string // "epoch_millis" or "" (RFC3339 key_as_string)
	size     int    // terms
	orderKey string // "_count" | "_key"
	orderAsc bool
	children []*aggSpec
}

var metricKinds = map[string]bool{"avg": true, "min": true, "max": true, "sum": true, "value_count": true, "percentiles": true}

func parseAggs(m map[string]json.RawMessage, tr *translator) ([]*aggSpec, error) {
	var out []*aggSpec
	names := make([]string, 0, len(m))
	for k := range m {
		names = append(names, k)
	}
	slices.Sort(names)
	for _, name := range names {
		var body map[string]json.RawMessage
		if err := json.Unmarshal(m[name], &body); err != nil {
			return nil, badReq("aggregation [%s]: %v", name, err)
		}
		spec := &aggSpec{name: name}
		for k, v := range body {
			switch k {
			case "aggs", "aggregations":
				var sub map[string]json.RawMessage
				if err := json.Unmarshal(v, &sub); err != nil {
					return nil, badReq("aggregation [%s] sub-aggregations: %v", name, err)
				}
				children, err := parseAggs(sub, tr)
				if err != nil {
					return nil, err
				}
				spec.children = children
			case "date_histogram":
				spec.kind = k
				if err := spec.parseHistogram(v); err != nil {
					return nil, err
				}
			case "terms":
				spec.kind = k
				if err := spec.parseTerms(v, tr); err != nil {
					return nil, err
				}
			case "avg", "min", "max", "sum", "value_count", "percentiles":
				spec.kind, spec.metric = "metric", k
				if err := spec.parseMetric(v, tr); err != nil {
					return nil, err
				}
			case "meta":
			default:
				return nil, badReq("aggregation type [%s] is not supported (date_histogram, terms, and avg/min/max/sum/value_count/percentiles on numeric fields)", k)
			}
		}
		if spec.kind == "" {
			return nil, badReq("aggregation [%s] has no type", name)
		}
		if spec.kind == "metric" && len(spec.children) > 0 {
			return nil, badReq("metric aggregation [%s] cannot have sub-aggregations", name)
		}
		out = append(out, spec)
	}
	return out, nil
}

// parseInterval accepts fixed intervals like 500ms, 30s, 5m, 1h, 1d, 2w.
func parseInterval(s string) (int64, error) {
	s = strings.TrimSpace(s)
	units := []struct {
		suffix string
		ms     int64
	}{{"ms", 1}, {"s", 1000}, {"m", 60_000}, {"h", 3_600_000}, {"d", 86_400_000}, {"w", 7 * 86_400_000}}
	for _, u := range units {
		if strings.HasSuffix(s, u.suffix) {
			n, err := strconv.ParseInt(strings.TrimSuffix(s, u.suffix), 10, 64)
			if err != nil || n <= 0 {
				break
			}
			return n * u.ms, nil
		}
	}
	return 0, fmt.Errorf("unsupported interval %q (use fixed intervals like 30s, 5m, 1h, 1d)", s)
}

func (a *aggSpec) parseHistogram(raw json.RawMessage) error {
	var h struct {
		Field            string          `json:"field"`
		FixedInterval    string          `json:"fixed_interval"`
		Interval         string          `json:"interval"`
		CalendarInterval string          `json:"calendar_interval"`
		MinDocCount      *int64          `json:"min_doc_count"`
		Format           string          `json:"format"`
		ExtendedBounds   json.RawMessage `json:"extended_bounds"`
		TimeZone         string          `json:"time_zone"`
	}
	if err := json.Unmarshal(raw, &h); err != nil {
		return badReq("date_histogram [%s]: %v", a.name, err)
	}
	if !timeFields[h.Field] {
		return badReq("date_histogram on field [%s] is not supported (timestamp only)", h.Field)
	}
	iv := h.FixedInterval
	if iv == "" {
		iv = h.Interval
	}
	if iv == "" {
		iv = h.CalendarInterval
		switch iv {
		case "minute", "1m":
			iv = "1m"
		case "hour", "1h":
			iv = "1h"
		case "day", "1d":
			iv = "1d"
		case "week", "1w":
			iv = "1w"
		case "":
		default:
			return badReq("calendar_interval [%s] is not supported (months/years); use fixed_interval", iv)
		}
	}
	if iv == "" {
		return badReq("date_histogram [%s] needs fixed_interval", a.name)
	}
	ms, err := parseInterval(iv)
	if err != nil {
		return badReq("%v", err)
	}
	a.interval, a.format = ms, h.Format
	if h.MinDocCount != nil {
		a.minDoc = *h.MinDocCount
	}
	if len(h.ExtendedBounds) > 0 && string(h.ExtendedBounds) != "null" {
		var eb struct{ Min, Max json.RawMessage }
		if err := json.Unmarshal(h.ExtendedBounds, &eb); err != nil {
			return badReq("extended_bounds: %v", err)
		}
		for _, b := range []struct {
			raw json.RawMessage
			dst **int64
		}{{eb.Min, &a.boundMin}, {eb.Max, &a.boundMax}} {
			if len(b.raw) == 0 {
				continue
			}
			t, err := parseESTime(b.raw)
			if err != nil {
				return badReq("extended_bounds: %v", err)
			}
			v := t.UnixMilli()
			*b.dst = &v
		}
	}
	return nil
}

func (a *aggSpec) parseMetric(raw json.RawMessage, tr *translator) error {
	var m struct {
		Field    string            `json:"field"`
		Percents []json.RawMessage `json:"percents"`
	}
	if err := json.Unmarshal(raw, &m); err != nil {
		return badReq("%s [%s]: %v", a.metric, a.name, err)
	}
	col, ok := numericFields[m.Field]
	if !ok || m.Field == "duration" || tr.signal != model.SignalSpans {
		if tr.signal != model.SignalSpans {
			return badReq("%s on [%s]: logs have no numeric fields; numeric metrics work on spans (index <tenant>.spans, field duration_us)", a.metric, m.Field)
		}
		return badReq("%s on field [%s] is not supported (numeric fields: duration_us)", a.metric, m.Field)
	}
	a.numCol = col
	if a.metric == "percentiles" {
		for _, p := range m.Percents {
			var f float64
			if json.Unmarshal(p, &f) != nil {
				var s string
				json.Unmarshal(p, &s)
				var err error
				if f, err = strconv.ParseFloat(s, 64); err != nil {
					return badReq("percentiles [%s]: bad percent %s", a.name, p)
				}
			}
			if f < 0 || f > 100 {
				return badReq("percentiles [%s]: percent %v out of range", a.name, f)
			}
			a.percents = append(a.percents, f)
		}
		if len(a.percents) == 0 {
			a.percents = []float64{1, 5, 25, 50, 75, 95, 99}
		}
	}
	return nil
}

func (a *aggSpec) parseTerms(raw json.RawMessage, tr *translator) error {
	var t struct {
		Field       string          `json:"field"`
		Size        *int            `json:"size"`
		MinDocCount *int64          `json:"min_doc_count"`
		Order       json.RawMessage `json:"order"`
	}
	if err := json.Unmarshal(raw, &t); err != nil {
		return badReq("terms [%s]: %v", a.name, err)
	}
	col, ok := tr.aliases[t.Field]
	if !ok {
		return badReq("terms on field [%s] is not supported", t.Field)
	}
	a.column, a.size, a.minDoc, a.orderKey = col, 10, 1, "_count"
	if t.Size != nil && *t.Size > 0 {
		a.size = *t.Size
	}
	if t.MinDocCount != nil && *t.MinDocCount > 1 {
		a.minDoc = *t.MinDocCount
	}
	if len(t.Order) > 0 && string(t.Order) != "null" {
		var o map[string]string
		if err := json.Unmarshal(t.Order, &o); err != nil {
			var arr []map[string]string
			if json.Unmarshal(t.Order, &arr) != nil || len(arr) == 0 {
				return badReq("terms order: %v", err)
			}
			o = arr[0]
		}
		for k, dir := range o {
			switch k {
			case "_count", "_key", "_term":
				a.orderKey = strings.Replace(k, "_term", "_key", 1)
				a.orderAsc = strings.EqualFold(dir, "asc")
			default:
				return badReq("terms order by [%s] is not supported (_count or _key)", k)
			}
		}
	}
	return nil
}

// columnsFor collects the string (terms) and numeric (metric) columns aggregation needs besides ts.
func columnsFor(specs []*aggSpec, strs, nums map[string]bool) {
	for _, s := range specs {
		switch s.kind {
		case "terms":
			strs[s.column] = true
		case "metric":
			nums[s.numCol] = true
		}
		columnsFor(s.children, strs, nums)
	}
}

// ---- execution ----

type bucket struct {
	count int64
	sub   []*aggState
}

type aggState struct {
	spec *aggSpec
	// metric state
	count           int64
	sum, minV, maxV float64
	values          []float64          // percentiles
	byTime          map[int64]*bucket  // date_histogram
	byValue         map[string]*bucket // terms (keys are cloned strings; lookups use borrowed ones)
}

func newStates(specs []*aggSpec) []*aggState {
	out := make([]*aggState, len(specs))
	for i, s := range specs {
		out[i] = &aggState{spec: s, byTime: map[int64]*bucket{}, byValue: map[string]*bucket{}}
	}
	return out
}

// row gives access to one record's values inside a borrowed batch, or (sum set) to one
// rollup row standing for sum.Count records.
type row struct {
	tsMS int64
	cols map[string]*array.String
	nums map[string]*array.Int64
	i    int
	sum  *storage.SummaryRow
}

// weight is the number of records r stands for.
func (r row) weight() int64 {
	if r.sum != nil {
		return r.sum.Count
	}
	return 1
}

// summaryCompatible reports whether specs can be computed from per-minute rollups: no
// metrics, and date_histogram buckets made of whole minutes.
func summaryCompatible(specs []*aggSpec) bool {
	for _, s := range specs {
		switch s.kind {
		case "metric":
			return false
		case "date_histogram":
			if s.interval%60_000 != 0 {
				return false
			}
		case "terms":
			if !search.SummaryColumns[s.column] {
				return false
			}
		}
		if !summaryCompatible(s.children) {
			return false
		}
	}
	return true
}

// feedSummary adds rollup rows to the root states and returns the record count.
func feedSummary(states []*aggState, rows []storage.SummaryRow) int64 {
	var n int64
	for i := range rows {
		r := row{tsMS: rows[i].MinuteMS, sum: &rows[i]}
		for _, s := range states {
			s.add(r)
		}
		n += rows[i].Count
	}
	return n
}

func (st *aggState) add(r row) {
	var b *bucket
	switch st.spec.kind {
	case "metric":
		if r.sum != nil {
			return // never: summaryCompatible excludes metrics
		}
		c := r.nums[st.spec.numCol]
		if c == nil || c.IsNull(r.i) {
			return
		}
		v := float64(c.Value(r.i))
		if st.count == 0 || v < st.minV {
			st.minV = v
		}
		if st.count == 0 || v > st.maxV {
			st.maxV = v
		}
		st.count++
		st.sum += v
		if st.spec.metric == "percentiles" {
			st.values = append(st.values, v)
		}
		return
	case "date_histogram":
		k := r.tsMS - mod(r.tsMS, st.spec.interval)
		if b = st.byTime[k]; b == nil {
			b = &bucket{sub: newStates(st.spec.children)}
			st.byTime[k] = b
		}
	case "terms":
		col := r.cols[st.spec.column]
		v := ""
		switch {
		case r.sum != nil && st.spec.column == model.ColService:
			v = r.sum.Service
		case r.sum != nil && st.spec.column == model.ColSeverity:
			v = r.sum.Severity
		case r.sum != nil:
		case col != nil && !col.IsNull(r.i):
			v = col.Value(r.i) // aliases the batch: read-only lookup, clone on insert
		}
		if b = st.byValue[v]; b == nil {
			b = &bucket{sub: newStates(st.spec.children)}
			st.byValue[strings.Clone(v)] = b
		}
	}
	b.count += r.weight()
	for _, s := range b.sub {
		s.add(r)
	}
}

func mod(a, b int64) int64 {
	m := a % b
	if m < 0 {
		m += b
	}
	return m
}

// feed adds every row of a batch to the root states and returns the row count.
func feed(states []*aggState, rec arrow.RecordBatch, strs, nums map[string]bool) int64 {
	idx := rec.Schema().FieldIndices(model.ColTimestamp)
	ts := rec.Column(idx[0]).(*array.Timestamp)
	cols := map[string]*array.String{}
	for c := range strs {
		if ix := rec.Schema().FieldIndices(c); len(ix) > 0 {
			cols[c], _ = rec.Column(ix[0]).(*array.String)
		}
	}
	numCols := map[string]*array.Int64{}
	for c := range nums {
		if ix := rec.Schema().FieldIndices(c); len(ix) > 0 {
			numCols[c], _ = rec.Column(ix[0]).(*array.Int64)
		}
	}
	n := int(rec.NumRows())
	for i := 0; i < n; i++ {
		r := row{tsMS: int64(ts.Value(i)) / 1000, cols: cols, nums: numCols, i: i}
		for _, s := range states {
			s.add(r)
		}
	}
	return int64(n)
}

// ---- output ----

func render(states []*aggState, rangeStart, rangeEnd time.Time, hasRange bool) (map[string]any, error) {
	out := map[string]any{}
	for _, st := range states {
		v, err := st.render(rangeStart, rangeEnd, hasRange)
		if err != nil {
			return nil, err
		}
		out[st.spec.name] = v
	}
	return out, nil
}

func (st *aggState) render(rangeStart, rangeEnd time.Time, hasRange bool) (map[string]any, error) {
	s := st.spec
	if s.kind == "metric" {
		return st.renderMetric(), nil
	}
	var buckets []map[string]any
	emit := func(key any, keyStr string, b *bucket) error {
		m := map[string]any{"key": key, "doc_count": int64(0)}
		if keyStr != "" {
			m["key_as_string"] = keyStr
		}
		if b != nil {
			m["doc_count"] = b.count
			sub, err := render(b.sub, rangeStart, rangeEnd, hasRange)
			if err != nil {
				return err
			}
			for k, v := range sub {
				m[k] = v
			}
		} else {
			for _, c := range s.children { // empty sub-aggregations for empty buckets
				m[c.name] = emptyAgg(c)
			}
		}
		buckets = append(buckets, m)
		return nil
	}
	switch s.kind {
	case "date_histogram":
		keys := make([]int64, 0, len(st.byTime))
		for k := range st.byTime {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		keyStr := func(k int64) string {
			if s.format == "epoch_millis" {
				return strconv.FormatInt(k, 10)
			}
			return time.UnixMilli(k).UTC().Format("2006-01-02T15:04:05.000Z")
		}
		if s.minDoc == 0 {
			lo, hi, ok := int64(0), int64(0), false
			if len(keys) > 0 {
				lo, hi, ok = keys[0], keys[len(keys)-1], true
			}
			if s.boundMin != nil {
				b := *s.boundMin - mod(*s.boundMin, s.interval)
				if !ok || b < lo {
					lo = b
				}
				ok = true
			}
			if s.boundMax != nil {
				b := *s.boundMax - mod(*s.boundMax, s.interval)
				if !ok || b > hi {
					hi = b
				}
				ok = true
			}
			if ok {
				if (hi-lo)/s.interval > maxHistogramBuckets {
					return nil, badReq("date_histogram [%s] would produce more than %d buckets; use a larger interval", s.name, maxHistogramBuckets)
				}
				for k := lo; k <= hi; k += s.interval {
					if err := emit(k, keyStr(k), st.byTime[k]); err != nil {
						return nil, err
					}
				}
			}
		} else {
			for _, k := range keys {
				if b := st.byTime[k]; b.count >= s.minDoc {
					if err := emit(k, keyStr(k), b); err != nil {
						return nil, err
					}
				}
			}
		}
		if buckets == nil {
			buckets = []map[string]any{}
		}
		return map[string]any{"buckets": buckets}, nil

	case "terms":
		type kv struct {
			k string
			b *bucket
		}
		var all []kv
		var total int64
		for k, b := range st.byValue {
			if b.count >= s.minDoc {
				all = append(all, kv{k, b})
				total += b.count
			}
		}
		slices.SortFunc(all, func(x, y kv) int {
			var c int
			if s.orderKey == "_key" {
				c = strings.Compare(x.k, y.k)
			} else {
				c = cmpInt(x.b.count, y.b.count)
				if c == 0 {
					c = -strings.Compare(x.k, y.k) // stable: key asc on ties (after negation below)
				}
			}
			if !s.orderAsc {
				c = -c
			}
			return c
		})
		var shown int64
		for i, e := range all {
			if i >= s.size {
				break
			}
			shown += e.b.count
			if err := emit(e.k, "", e.b); err != nil {
				return nil, err
			}
		}
		if buckets == nil {
			buckets = []map[string]any{}
		}
		return map[string]any{"doc_count_error_upper_bound": 0, "sum_other_doc_count": total - shown, "buckets": buckets}, nil
	}
	return nil, fmt.Errorf("internal: unknown aggregation kind %q", s.kind)
}

func emptyAgg(c *aggSpec) map[string]any {
	switch {
	case c.kind != "metric":
		return map[string]any{"buckets": []any{}}
	case c.metric == "value_count":
		return map[string]any{"value": 0}
	case c.metric == "percentiles":
		// Like Elasticsearch: every requested percentile, null. Grafana reads the percentile
		// names from the first bucket, which is often empty (min_doc_count 0).
		vals := map[string]any{}
		for _, p := range c.percents {
			vals[strconv.FormatFloat(p, 'f', 1, 64)] = nil
		}
		return map[string]any{"values": vals}
	}
	return map[string]any{"value": nil}
}

// renderMetric formats a metric like Elasticsearch: {"value": x} or {"values": {"95.0": x}}.
func (st *aggState) renderMetric() map[string]any {
	s := st.spec
	if st.count == 0 {
		return emptyAgg(s)
	}
	switch s.metric {
	case "avg":
		return map[string]any{"value": st.sum / float64(st.count)}
	case "min":
		return map[string]any{"value": st.minV}
	case "max":
		return map[string]any{"value": st.maxV}
	case "sum":
		return map[string]any{"value": st.sum}
	case "value_count":
		return map[string]any{"value": st.count}
	}
	slices.Sort(st.values)
	vals := map[string]any{}
	for _, p := range s.percents {
		vals[strconv.FormatFloat(p, 'f', 1, 64)] = percentile(st.values, p)
	}
	return map[string]any{"values": vals}
}

// percentile uses linear interpolation between closest ranks (sorted input).
func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 1 {
		return sorted[0]
	}
	rank := p / 100 * float64(len(sorted)-1)
	lo := int(rank)
	if lo >= len(sorted)-1 {
		return sorted[len(sorted)-1]
	}
	frac := rank - float64(lo)
	return sorted[lo] + frac*(sorted[lo+1]-sorted[lo])
}

func cmpInt(a, b int64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}
