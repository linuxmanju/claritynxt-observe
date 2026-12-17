// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

// Package esapi implements the subset of the Elasticsearch REST API used by Grafana's
// Elasticsearch data source: cluster info, mappings, _search / _msearch with Lucene
// query_string, bool/range/term filters, and date_histogram / terms aggregations.
package esapi

import (
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/linuxmanju/claritynxt-observe/internal/model"
	"github.com/linuxmanju/claritynxt-observe/internal/search"
)

// fieldAliases maps Elasticsearch-style field names to filterable columns.
var fieldAliases = map[string]string{
	"service": model.ColService, "service.name": model.ColService,
	"severity": model.ColSeverity, "level": model.ColSeverity, "severity_text": model.ColSeverity,
	"host": model.ColHost, "host.name": model.ColHost, "hostname": model.ColHost,
	"trace_id": model.ColTraceID, "traceId": model.ColTraceID, "trace.id": model.ColTraceID,
	"span_id": model.ColSpanID, "spanId": model.ColSpanID, "span.id": model.ColSpanID,
}

// spanFieldAliases maps field names to filterable span columns.
var spanFieldAliases = map[string]string{
	"service": model.ColService, "service.name": model.ColService, "serviceName": model.ColService,
	"name": model.ColName, "operation": model.ColName, "operationName": model.ColName, "span.name": model.ColName,
	"kind": model.ColKind, "span.kind": model.ColKind,
	"status": model.ColStatus, "otel.status_code": model.ColStatus,
	"trace_id": model.ColTraceID, "traceId": model.ColTraceID, "traceID": model.ColTraceID, "trace.id": model.ColTraceID,
	"span_id": model.ColSpanID, "spanId": model.ColSpanID, "spanID": model.ColSpanID,
	"parent_span_id": model.ColParentSpanID, "parentSpanId": model.ColParentSpanID,
}

// numericFields maps numeric field names to columns; "duration" takes Go durations (500ms).
var numericFields = map[string]string{model.ColDurationUS: model.ColDurationUS, "duration": model.ColDurationUS}

// translator holds the field vocabulary of one signal.
type translator struct {
	signal  string
	aliases map[string]string
}

func translatorFor(signal string) *translator {
	if signal == model.SignalSpans {
		return &translator{signal: signal, aliases: spanFieldAliases}
	}
	return &translator{signal: model.SignalLogs, aliases: fieldAliases}
}

// upper reports columns whose values are normalised to upper case.
func upperCol(col string) bool {
	return col == model.ColSeverity || col == model.ColKind || col == model.ColStatus
}

// textFields are names that refer to the log message (full-text).
var textFields = map[string]bool{"body": true, "message": true, "msg": true, "_all": true}

func unsupported(format string, args ...any) error {
	return fmt.Errorf("unsupported query: %s", fmt.Sprintf(format, args...))
}

// ---- tokenizer ----

type tokKind int

const (
	tWord tokKind = iota
	tPhrase
	tLParen
	tRParen
	tAnd
	tOr
	tNot
)

type tok struct {
	kind  tokKind
	field string // set for field:value / field:"phrase" / field:(
	text  string
	open  bool // field:( — the value is a parenthesised group
	plus  bool // leading + (required)
}

func lexLucene(s string) ([]tok, error) {
	var out []tok
	rs := []rune(s)
	i := 0
	readPhrase := func() (string, error) { // rs[i] == '"'
		var b strings.Builder
		i++
		for i < len(rs) {
			switch rs[i] {
			case '\\':
				if i+1 < len(rs) {
					b.WriteRune(rs[i+1])
					i += 2
					continue
				}
			case '"':
				i++
				if i < len(rs) && rs[i] == '~' { // "phrase"~N proximity
					return "", unsupported("phrase proximity (\"...\"~N)")
				}
				return b.String(), nil
			}
			b.WriteRune(rs[i])
			i++
		}
		return "", fmt.Errorf("unterminated quote")
	}
	for i < len(rs) {
		r := rs[i]
		switch {
		case unicode.IsSpace(r):
			i++
			continue
		case r == '(':
			out = append(out, tok{kind: tLParen})
			i++
			continue
		case r == ')':
			out = append(out, tok{kind: tRParen})
			i++
			continue
		case r == '"':
			p, err := readPhrase()
			if err != nil {
				return nil, err
			}
			out = append(out, tok{kind: tPhrase, text: p})
			continue
		case r == '!' || (r == '-' && i+1 < len(rs) && !unicode.IsSpace(rs[i+1])):
			out = append(out, tok{kind: tNot})
			i++
			continue
		case r == '&' && i+1 < len(rs) && rs[i+1] == '&':
			out = append(out, tok{kind: tAnd})
			i += 2
			continue
		case r == '|' && i+1 < len(rs) && rs[i+1] == '|':
			out = append(out, tok{kind: tOr})
			i += 2
			continue
		}
		plus := false
		if r == '+' {
			plus = true
			i++
		}
		// word, possibly field:value
		var b strings.Builder
		field := ""
		for i < len(rs) && !unicode.IsSpace(rs[i]) && rs[i] != '(' && rs[i] != ')' {
			c := rs[i]
			if c == '\\' && i+1 < len(rs) {
				b.WriteRune(rs[i+1])
				i += 2
				continue
			}
			if c == ':' && field == "" && b.Len() > 0 {
				field = b.String()
				b.Reset()
				i++
				if i < len(rs) && rs[i] == '"' {
					p, err := readPhrase()
					if err != nil {
						return nil, err
					}
					out = append(out, tok{kind: tPhrase, field: field, text: p, plus: plus})
					field = "-"
					break
				}
				if i < len(rs) && rs[i] == '(' {
					out = append(out, tok{kind: tWord, field: field, open: true, plus: plus})
					i++
					field = "-"
					break
				}
				continue
			}
			b.WriteRune(c)
			i++
		}
		if field == "-" { // already emitted
			continue
		}
		w := b.String()
		if field == "" {
			switch w {
			case "AND":
				out = append(out, tok{kind: tAnd})
				continue
			case "OR":
				out = append(out, tok{kind: tOr})
				continue
			case "NOT":
				out = append(out, tok{kind: tNot})
				continue
			}
		}
		if w == "" && field != "" {
			return nil, fmt.Errorf("empty value for field %q", field)
		}
		out = append(out, tok{kind: tWord, field: field, text: w, plus: plus})
	}
	return out, nil
}

// ---- parser: OR of ANDs of (NOT?) primaries ----

type node struct {
	op       string // "and", "or", "not", "leaf"
	children []*node
	leaf     tok
}

type parser struct {
	toks []tok
	pos  int
}

func (p *parser) peek() (tok, bool) {
	if p.pos < len(p.toks) {
		return p.toks[p.pos], true
	}
	return tok{}, false
}

func (p *parser) parseOr() (*node, error) {
	left, err := p.parseAnd()
	if err != nil {
		return nil, err
	}
	n := &node{op: "or", children: []*node{left}}
	for {
		t, ok := p.peek()
		if !ok || t.kind != tOr {
			break
		}
		p.pos++
		right, err := p.parseAnd()
		if err != nil {
			return nil, err
		}
		n.children = append(n.children, right)
	}
	if len(n.children) == 1 {
		return left, nil
	}
	return n, nil
}

func (p *parser) parseAnd() (*node, error) {
	n := &node{op: "and"}
	for {
		t, ok := p.peek()
		if !ok || t.kind == tOr || t.kind == tRParen {
			break
		}
		if t.kind == tAnd {
			p.pos++
			continue
		}
		u, err := p.parseUnary()
		if err != nil {
			return nil, err
		}
		n.children = append(n.children, u)
	}
	if len(n.children) == 0 {
		return nil, fmt.Errorf("empty expression")
	}
	if len(n.children) == 1 {
		return n.children[0], nil
	}
	return n, nil
}

func (p *parser) parseUnary() (*node, error) {
	t, _ := p.peek()
	if t.kind == tNot {
		p.pos++
		inner, err := p.parseUnary()
		if err != nil {
			return nil, err
		}
		return &node{op: "not", children: []*node{inner}}, nil
	}
	return p.parsePrimary()
}

func (p *parser) parsePrimary() (*node, error) {
	t, ok := p.peek()
	if !ok {
		return nil, fmt.Errorf("unexpected end of query")
	}
	switch t.kind {
	case tLParen:
		p.pos++
		inner, err := p.parseOr()
		if err != nil {
			return nil, err
		}
		if c, ok := p.peek(); !ok || c.kind != tRParen {
			return nil, fmt.Errorf("missing )")
		}
		p.pos++
		return inner, nil
	case tWord, tPhrase:
		p.pos++
		if t.open { // field:( v1 OR v2 ... )
			inner, err := p.parseOr()
			if err != nil {
				return nil, err
			}
			if c, ok := p.peek(); !ok || c.kind != tRParen {
				return nil, fmt.Errorf("missing ) after %s:(", t.field)
			}
			p.pos++
			return applyField(inner, t.field)
		}
		return &node{op: "leaf", leaf: t}, nil
	}
	return nil, fmt.Errorf("unexpected token in query")
}

// applyField assigns field to the bare leaves of a field:( ... ) group.
func applyField(n *node, field string) (*node, error) {
	if n.op == "leaf" {
		if n.leaf.field != "" {
			return nil, unsupported("nested field inside %s:(...)", field)
		}
		n.leaf.field = field
		return n, nil
	}
	for i, c := range n.children {
		nc, err := applyField(c, field)
		if err != nil {
			return nil, err
		}
		n.children[i] = nc
	}
	return n, nil
}

// ---- lowering to search.Query ----

// TranslateLucene converts a Lucene query_string into a search.Query.
// Supported: words (AND by default), "phrases", word~ / word~N, field:value, field:"value",
// field:(a OR b), OR between values of the same field, NOT / - / ! on field filters, *, *:*.
func TranslateLucene(s string) (search.Query, error) {
	return translatorFor(model.SignalLogs).translate(s)
}

// TranslateLuceneFor translates a query for a signal (logs or spans).
func TranslateLuceneFor(signal, s string) (search.Query, error) {
	return translatorFor(signal).translate(s)
}

func (tr *translator) translate(s string) (search.Query, error) {
	var q search.Query
	s = strings.TrimSpace(s)
	if s == "" || s == "*" || s == "*:*" {
		return q, nil
	}
	toks, err := lexLucene(s)
	if err != nil {
		return q, err
	}
	p := &parser{toks: toks}
	root, err := p.parseOr()
	if err != nil {
		return q, err
	}
	if p.pos != len(p.toks) {
		return q, fmt.Errorf("unexpected ) in query")
	}
	return q, tr.lower(root, &q)
}

func (tr *translator) lower(n *node, q *search.Query) error {
	switch n.op {
	case "and":
		for _, c := range n.children {
			if err := tr.lower(c, q); err != nil {
				return err
			}
		}
		return nil
	case "or":
		f, err := tr.sameFieldOr(n)
		if err != nil {
			return err
		}
		q.Filters = append(q.Filters, f)
		return nil
	case "not":
		inner := n.children[0]
		var f search.Filter
		var err error
		switch inner.op {
		case "leaf":
			f, err = tr.leafFilter(inner.leaf)
		case "or":
			f, err = tr.sameFieldOr(inner)
		default:
			err = unsupported("NOT applied to a group")
		}
		if err != nil {
			return unsupported("NOT is only supported on field filters (e.g. NOT service:auth): %v", err)
		}
		f.Negate = !f.Negate
		q.Filters = append(q.Filters, f)
		return nil
	case "leaf":
		t := n.leaf
		_, isFilter := tr.aliases[t.field]
		_, isNumeric := numericFields[t.field]
		switch {
		case t.field != "" && t.kind == tWord && t.text == "*", t.field == "_exists_":
			// field:* / _exists_:field: every record has the fixed fields.
		case isNumeric && tr.signal == model.SignalSpans:
			r, err := numericRange(t)
			if err != nil {
				return err
			}
			q.Ranges = append(q.Ranges, r)
		case isFilter:
			f, err := tr.leafFilter(t)
			if err != nil {
				return err
			}
			q.Filters = append(q.Filters, f)
		case (t.field == "" || textFields[t.field]) && tr.signal == model.SignalSpans:
			if t.kind == tWord && t.text == "*" {
				return nil
			}
			return unsupported("full-text search applies to logs; filter spans by field (service, name, status, kind, duration_us:>N)")
		case t.field == "" || textFields[t.field]:
			return lowerText(t, q)
		default:
			return unsupported("unknown field %q", t.field)
		}
		return nil
	}
	return fmt.Errorf("internal: bad node %q", n.op)
}

func lowerText(t tok, q *search.Query) error {
	if t.kind == tPhrase {
		if strings.TrimSpace(t.text) != "" {
			q.Phrases = append(q.Phrases, t.text)
		}
		return nil
	}
	if t.text == "*" {
		return nil
	}
	if strings.HasPrefix(t.text, "/") {
		return unsupported("regular expressions (%q)", t.text)
	}
	if strings.ContainsAny(t.text, "*?") {
		return unsupported("wildcards in words (%q); use word~ for typo-tolerant matching", t.text)
	}
	ft, ok, err := search.ParseFuzzyTerm(t.text)
	if err != nil {
		return err
	}
	switch {
	case !ok:
		q.Terms = append(q.Terms, t.text)
	case ft.Edits == 0:
		q.Terms = append(q.Terms, ft.Word)
	default:
		q.Fuzzy = append(q.Fuzzy, ft)
	}
	return nil
}

func (tr *translator) leafFilter(t tok) (search.Filter, error) {
	col, ok := tr.aliases[t.field]
	if !ok {
		if tr.signal == model.SignalSpans {
			return search.Filter{}, unsupported("field %q cannot be filtered (spans: service, name, kind, status, trace_id, span_id, parent_span_id)", t.field)
		}
		return search.Filter{}, unsupported("field %q cannot be filtered (filterable: service, severity, host, trace_id, span_id)", t.field)
	}
	v := t.text
	if t.kind == tWord && strings.ContainsAny(v, "*?") {
		return search.Filter{}, unsupported("wildcards in field values (%s:%s)", t.field, v)
	}
	if strings.HasPrefix(v, "[") || strings.HasPrefix(v, "{") {
		return search.Filter{}, unsupported("range queries (%s:%s)", t.field, v)
	}
	if upperCol(col) {
		v = strings.ToUpper(v)
	}
	return search.Filter{Column: col, Values: []string{v}}, nil
}

// numericRange parses field:>N, :>=N, :<N, :<=N (µs, or Go durations for "duration").
func numericRange(t tok) (search.Range, error) {
	r := search.Range{Column: numericFields[t.field]}
	v := t.text
	op := ""
	for _, o := range []string{">=", "<=", ">", "<"} {
		if strings.HasPrefix(v, o) {
			op, v = o, v[len(o):]
			break
		}
	}
	if strings.HasPrefix(v, "[") || strings.HasPrefix(v, "{") {
		return r, unsupported("range brackets (%s:%s); use two comparisons, e.g. %s:>=1000 AND %s:<=5000", t.field, t.text, t.field, t.field)
	}
	var n int64
	if t.field == "duration" {
		d, err := time.ParseDuration(v)
		if err != nil {
			return r, unsupported("duration value %q (use e.g. duration:>500ms)", v)
		}
		n = d.Microseconds()
	} else {
		var err error
		if n, err = strconv.ParseInt(v, 10, 64); err != nil {
			return r, unsupported("numeric value %q for %s (microseconds)", v, t.field)
		}
	}
	switch op {
	case ">":
		n++
		r.Min = &n
	case ">=":
		r.Min = &n
	case "<":
		n--
		r.Max = &n
	case "<=":
		r.Max = &n
	default:
		r.Min, r.Max = &n, &n
	}
	return r, nil
}

// sameFieldOr merges "f:a OR f:b OR f:(c OR d)" into one any-of filter.
func (tr *translator) sameFieldOr(n *node) (search.Filter, error) {
	var out search.Filter
	var walk func(*node) error
	walk = func(c *node) error {
		switch c.op {
		case "or":
			for _, cc := range c.children {
				if err := walk(cc); err != nil {
					return err
				}
			}
			return nil
		case "leaf":
			f, err := tr.leafFilter(c.leaf)
			if err != nil {
				return unsupported("OR is only supported between values of the same field (e.g. service:a OR service:b)")
			}
			if out.Column != "" && out.Column != f.Column {
				return unsupported("OR across different fields (%s, %s)", out.Column, f.Column)
			}
			out.Column = f.Column
			out.Values = append(out.Values, f.Values...)
			return nil
		}
		return unsupported("OR is only supported between values of the same field (e.g. service:a OR service:b)")
	}
	return out, walk(n)
}
