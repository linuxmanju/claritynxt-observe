// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

package esapi

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/linuxmanju/claritynxt-observe/internal/model"
	"github.com/linuxmanju/claritynxt-observe/internal/search"
)

// timeFields are accepted names for the timestamp in range filters and sorts.
var timeFields = map[string]bool{model.ColTimestamp: true, "@timestamp": true, "timestamp": true}

// SearchBody is the subset of the Elasticsearch search request body we understand.
type SearchBody struct {
	Size           *int                       `json:"size"`
	From           int                        `json:"from"`
	Query          json.RawMessage            `json:"query"`
	Sort           json.RawMessage            `json:"sort"`
	SearchAfter    []json.RawMessage          `json:"search_after"`
	Aggs           map[string]json.RawMessage `json:"aggs"`
	Aggregations   map[string]json.RawMessage `json:"aggregations"`
	TrackTotalHits json.RawMessage            `json:"track_total_hits"`
	// Accepted and ignored: highlight, script_fields, docvalue_fields, stored_fields, _source.
}

// plan is a translated search request.
type plan struct {
	signal     string
	tr         *translator
	query      search.Query
	start, end time.Time // [start, end)
	hasRange   bool
	size       int
	ascending  bool
	byScore    bool
	aggs       []*aggSpec
	trackTotal bool
	sortField  string // spans: "" (time) or duration_us
}

func badReq(format string, args ...any) error {
	return &esError{status: 400, typ: "parsing_exception", reason: fmt.Sprintf(format, args...)}
}

// translate turns an ES search body into a plan for a signal (logs or spans).
func translate(b SearchBody, now time.Time, signal string) (*plan, error) {
	tr := translatorFor(signal)
	p := &plan{signal: tr.signal, tr: tr, size: 10, start: time.Unix(0, 0).UTC(), end: now.Add(time.Hour)}
	if b.Size != nil {
		p.size = *b.Size
	}
	if p.size < 0 || p.size > search.MaxLimit {
		return nil, badReq("size must be between 0 and %d", search.MaxLimit)
	}
	if b.From != 0 {
		return nil, badReq("from/size pagination is not supported; use search_after")
	}
	if len(b.Query) > 0 && string(b.Query) != "null" {
		if err := p.addQuery(b.Query, false); err != nil {
			return nil, err
		}
	}
	if err := p.parseSort(b.Sort); err != nil {
		return nil, err
	}
	if err := p.applySearchAfter(b.SearchAfter); err != nil {
		return nil, err
	}
	aggs := b.Aggs
	if aggs == nil {
		aggs = b.Aggregations
	}
	var err error
	if p.aggs, err = parseAggs(aggs, tr); err != nil {
		return nil, err
	}
	tt := strings.TrimSpace(string(b.TrackTotalHits))
	p.trackTotal = tt == "true" || (tt != "" && tt != "false" && tt != "null")
	if !p.start.Before(p.end) {
		return nil, badReq("empty time range")
	}
	return p, nil
}

// firstKey decodes a single-key object like {"term": {...}}.
func firstKey(raw json.RawMessage) (string, json.RawMessage, error) {
	var m map[string]json.RawMessage
	if err := json.Unmarshal(raw, &m); err != nil {
		return "", nil, badReq("query clause must be an object: %v", err)
	}
	if len(m) != 1 {
		return "", nil, badReq("query clause must have exactly one key, got %d", len(m))
	}
	for k, v := range m {
		return k, v, nil
	}
	return "", nil, nil
}

// clauses decodes a bool section that may be an object or an array of objects.
func clauses(raw json.RawMessage) ([]json.RawMessage, error) {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 || string(raw) == "null" {
		return nil, nil
	}
	if raw[0] == '[' {
		var arr []json.RawMessage
		return arr, json.Unmarshal(raw, &arr)
	}
	return []json.RawMessage{raw}, nil
}

func (p *plan) addQuery(raw json.RawMessage, negate bool) error {
	kind, body, err := firstKey(raw)
	if err != nil {
		return err
	}
	switch kind {
	case "match_all":
		return nil
	case "bool":
		var b map[string]json.RawMessage
		if err := json.Unmarshal(body, &b); err != nil {
			return badReq("bool: %v", err)
		}
		for _, sec := range []json.RawMessage{b["must"], b["filter"]} {
			cs, err := clauses(sec)
			if err != nil {
				return badReq("bool: %v", err)
			}
			for _, c := range cs {
				if err := p.addQuery(c, negate); err != nil {
					return err
				}
			}
		}
		cs, err := clauses(b["must_not"])
		if err != nil {
			return badReq("bool.must_not: %v", err)
		}
		for _, c := range cs {
			if err := p.addQuery(c, !negate); err != nil {
				return err
			}
		}
		if cs, _ := clauses(b["should"]); len(cs) > 0 {
			return badReq("bool.should is not supported")
		}
		return nil
	case "range":
		if negate {
			return badReq("negated range is not supported")
		}
		return p.addRange(body)
	case "query_string", "simple_query_string":
		var qs struct {
			Query           string `json:"query"`
			DefaultOperator string `json:"default_operator"`
		}
		if err := json.Unmarshal(body, &qs); err != nil {
			return badReq("%s: %v", kind, err)
		}
		q, err := p.tr.translate(qs.Query)
		if err != nil {
			return badReq("%v", err)
		}
		return p.merge(q, negate)
	case "term", "terms", "match", "match_phrase":
		return p.addFieldClause(kind, body, negate)
	case "exists":
		return nil // the fixed schema always has every field
	}
	return badReq("query type [%s] is not supported", kind)
}

func (p *plan) merge(q search.Query, negate bool) error {
	if negate {
		if q.HasText() {
			return badReq("negated full-text conditions are not supported (only field filters)")
		}
		if len(q.Ranges) > 0 {
			return badReq("negated numeric ranges are not supported; use the opposite comparison")
		}
		for i := range q.Filters {
			q.Filters[i].Negate = !q.Filters[i].Negate
		}
	}
	p.query.Terms = append(p.query.Terms, q.Terms...)
	p.query.Fuzzy = append(p.query.Fuzzy, q.Fuzzy...)
	p.query.Phrases = append(p.query.Phrases, q.Phrases...)
	p.query.Filters = append(p.query.Filters, q.Filters...)
	p.query.Ranges = append(p.query.Ranges, q.Ranges...)
	return nil
}

func scalarString(raw json.RawMessage) (string, error) {
	var v any
	if err := json.Unmarshal(raw, &v); err != nil {
		return "", err
	}
	switch t := v.(type) {
	case string:
		return t, nil
	case float64:
		return strconv.FormatFloat(t, 'f', -1, 64), nil
	case bool:
		return strconv.FormatBool(t), nil
	case map[string]any: // {"value": x} or {"query": x}
		for _, k := range []string{"value", "query"} {
			if x, ok := t[k]; ok {
				b, _ := json.Marshal(x)
				return scalarString(b)
			}
		}
	}
	return "", fmt.Errorf("unsupported value %s", raw)
}

func (p *plan) addFieldClause(kind string, body json.RawMessage, negate bool) error {
	field, val, err := firstKey(body)
	if err != nil {
		return err
	}
	if textFields[field] && p.signal == model.SignalLogs {
		s, err := scalarString(val)
		if err != nil {
			return badReq("%s.%s: %v", kind, field, err)
		}
		var q search.Query
		if kind == "match_phrase" {
			q.Phrases = []string{s}
		} else {
			q.Terms = strings.Fields(s)
		}
		return p.merge(q, negate)
	}
	col, ok := p.tr.aliases[field]
	if !ok {
		return badReq("%s on field [%s] is not supported", kind, field)
	}
	var vals []string
	if kind == "terms" {
		var arr []json.RawMessage
		if err := json.Unmarshal(val, &arr); err != nil {
			return badReq("terms.%s must be an array", field)
		}
		for _, a := range arr {
			s, err := scalarString(a)
			if err != nil {
				return badReq("terms.%s: %v", field, err)
			}
			vals = append(vals, s)
		}
	} else {
		s, err := scalarString(val)
		if err != nil {
			return badReq("%s.%s: %v", kind, field, err)
		}
		vals = []string{s}
	}
	if upperCol(col) {
		for i := range vals {
			vals[i] = strings.ToUpper(vals[i])
		}
	}
	if len(vals) == 0 {
		return badReq("terms.%s is empty", field)
	}
	p.query.Filters = append(p.query.Filters, search.Filter{Column: col, Values: vals, Negate: negate})
	return nil
}

// parseESTime accepts epoch millis (number or digit string) or RFC3339.
func parseESTime(raw json.RawMessage) (time.Time, error) {
	var v any
	if err := json.Unmarshal(raw, &v); err != nil {
		return time.Time{}, err
	}
	switch t := v.(type) {
	case float64:
		return time.UnixMilli(int64(t)).UTC(), nil
	case string:
		if n, err := strconv.ParseInt(t, 10, 64); err == nil {
			return time.UnixMilli(n).UTC(), nil
		}
		if ts, err := time.Parse(time.RFC3339Nano, t); err == nil {
			return ts.UTC(), nil
		}
		if strings.HasPrefix(t, "now") {
			return time.Time{}, fmt.Errorf("date math (%q) is not supported; send epoch_millis", t)
		}
	}
	return time.Time{}, fmt.Errorf("unsupported time value %s", raw)
}

func (p *plan) addRange(body json.RawMessage) error {
	field, spec, err := firstKey(body)
	if err != nil {
		return err
	}
	if numCol, ok := numericFields[field]; ok && p.signal == model.SignalSpans && field != "duration" {
		return p.addNumericRange(numCol, spec)
	}
	if !timeFields[field] {
		return badReq("range on field [%s] is not supported (only the timestamp)", field)
	}
	var r map[string]json.RawMessage
	if err := json.Unmarshal(spec, &r); err != nil {
		return badReq("range.%s: %v", field, err)
	}
	for op, raw := range r {
		switch op {
		case "format", "time_zone", "boost":
			continue
		}
		ts, err := parseESTime(raw)
		if err != nil {
			return badReq("range.%s.%s: %v", field, op, err)
		}
		switch op {
		case "gte":
			p.start = later(p.start, ts)
		case "gt":
			p.start = later(p.start, ts.Add(time.Microsecond))
		case "lte":
			p.end = earlier(p.end, ts.Add(time.Millisecond)) // millisecond inputs: include the whole ms
		case "lt":
			p.end = earlier(p.end, ts)
		default:
			return badReq("range.%s: operator [%s] is not supported", field, op)
		}
		p.hasRange = true
	}
	return nil
}

func (p *plan) addNumericRange(col string, spec json.RawMessage) error {
	var r map[string]json.RawMessage
	if err := json.Unmarshal(spec, &r); err != nil {
		return badReq("range.%s: %v", col, err)
	}
	rg := search.Range{Column: col}
	for op, raw := range r {
		var f float64
		if err := json.Unmarshal(raw, &f); err != nil {
			var s string
			if json.Unmarshal(raw, &s) != nil {
				return badReq("range.%s.%s: not a number", col, op)
			}
			if f, err = strconv.ParseFloat(s, 64); err != nil {
				return badReq("range.%s.%s: not a number", col, op)
			}
		}
		n := int64(f)
		switch op {
		case "gte":
			rg.Min = &n
		case "gt":
			n++
			rg.Min = &n
		case "lte":
			rg.Max = &n
		case "lt":
			n--
			rg.Max = &n
		case "format", "boost":
		default:
			return badReq("range.%s: operator [%s] is not supported", col, op)
		}
	}
	p.query.Ranges = append(p.query.Ranges, rg)
	return nil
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

// parseSort accepts the timestamp (asc/desc), _score and _doc (ignored tiebreaker).
func (p *plan) parseSort(raw json.RawMessage) error {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 || string(raw) == "null" {
		return nil
	}
	var items []json.RawMessage
	if raw[0] == '[' {
		if err := json.Unmarshal(raw, &items); err != nil {
			return badReq("sort: %v", err)
		}
	} else {
		items = []json.RawMessage{raw}
	}
	for i, it := range items {
		var field, order string
		var asString string
		if json.Unmarshal(it, &asString) == nil {
			field, order = asString, ""
		} else {
			k, spec, err := firstKey(it)
			if err != nil {
				return err
			}
			field = k
			var o struct {
				Order string `json:"order"`
			}
			if json.Unmarshal(spec, &o) != nil {
				json.Unmarshal(spec, &o.Order) // {"ts": "asc"}
			}
			order = o.Order
		}
		switch {
		case field == "_doc":
			continue
		case field == "_score":
			if i == 0 {
				p.byScore = true
			}
		case timeFields[field]:
			if i == 0 {
				p.ascending = strings.EqualFold(order, "asc")
			}
		case field == model.ColDurationUS && p.signal == model.SignalSpans:
			if i == 0 {
				p.sortField = model.ColDurationUS
				p.ascending = strings.EqualFold(order, "asc")
			}
		default:
			return badReq("sort on field [%s] is not supported (timestamp or _score only)", field)
		}
	}
	return nil
}

// applySearchAfter narrows the time range after the last returned hit. Boundaries are
// inclusive at millisecond precision; duplicates at the boundary have the same stable _id.
func (p *plan) applySearchAfter(vals []json.RawMessage) error {
	if len(vals) == 0 {
		return nil
	}
	if p.byScore || p.sortField != "" {
		return badReq("search_after is only supported when sorting by time")
	}
	ts, err := parseESTime(vals[0])
	if err != nil {
		return badReq("search_after: %v", err)
	}
	if p.ascending {
		p.start = later(p.start, ts)
	} else {
		p.end = earlier(p.end, ts.Add(time.Millisecond))
	}
	return nil
}
