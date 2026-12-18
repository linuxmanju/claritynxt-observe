// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

// Package search parses queries and executes them across window datasets.
package search

import (
	"fmt"
	"regexp"
	"sort"
	"strings"
	"time"
	"unicode"

	"github.com/linuxmanju/claritynxt-observe/internal/model"
)

// Query is a parsed search.
//
// Syntax (v0.1):
//
//	timeout payments        all words must match the body (full-text)
//	"connection refused"    phrase in the body
//	service:payments        equality filter on service/severity/host/trace_id/span_id
//	severity:ERROR,WARN     any-of
//	-host:ip-10-0-0-1       exclusion
//	timout~                 typo-tolerant word (edits allowed by length: 0 for ≤2, 1 for 3–5, 2 for longer)
//	postgress~1             typo-tolerant word with exactly N allowed edits (0–2)
//	*                       match everything (filters only)
type Query struct {
	Terms   []string
	Fuzzy   []FuzzyTerm
	Phrases []string
	Filters []Filter
	Ranges  []Range
}

// Range is an inclusive numeric range condition (nil bound = unbounded), e.g. duration_us.
type Range struct {
	Column   string
	Min, Max *int64
}

// FuzzyTerm is a word matched within Edits insertions, deletions or substitutions.
type FuzzyTerm struct {
	Word  string
	Edits int
}

// fuzzySuffix matches values ending in "~" or "~<digit>".
var fuzzySuffix = regexp.MustCompile(`~[0-9]?$`)

// MaxFuzzyEdits is the largest edit distance accepted in word~N.
const MaxFuzzyEdits = 2

// AutoEdits returns the edit distance used for word~ (Elasticsearch-style AUTO).
func AutoEdits(word string) int {
	switch n := len([]rune(word)); {
	case n <= 2:
		return 0
	case n <= 5:
		return 1
	default:
		return 2
	}
}

// ParseFuzzyTerm splits "word~" / "word~N". ok is false if text has no fuzzy suffix.
func ParseFuzzyTerm(text string) (FuzzyTerm, bool, error) { return parseFuzzy(text) }

func parseFuzzy(text string) (FuzzyTerm, bool, error) {
	i := strings.LastIndexByte(text, '~')
	if i < 0 {
		return FuzzyTerm{}, false, nil
	}
	word, suffix := text[:i], text[i+1:]
	if word == "" || strings.ContainsRune(word, '~') {
		return FuzzyTerm{}, false, fmt.Errorf("bad fuzzy term %q (use word~ or word~1)", text)
	}
	// The index stores lowercased words. Lance lowercases exact query words itself but not
	// fuzzy ones, so without this "OutOfMemoryEror~" would spend its edits on capital letters.
	word = strings.ToLower(word)
	if suffix == "" {
		return FuzzyTerm{Word: word, Edits: AutoEdits(word)}, true, nil
	}
	if strings.Trim(suffix, "0123456789") != "" {
		return FuzzyTerm{}, false, nil // a tilde inside a word ("a~b") is literal
	}
	if len(suffix) != 1 || suffix[0] > '0'+MaxFuzzyEdits {
		return FuzzyTerm{}, false, fmt.Errorf("bad fuzzy term %q: edits must be 0-%d", text, MaxFuzzyEdits)
	}
	return FuzzyTerm{Word: word, Edits: int(suffix[0] - '0')}, true, nil
}

// Filter is an equality (or any-of) condition on a column.
type Filter struct {
	Column string
	Values []string
	Negate bool
}

// HasText reports whether the query needs the full-text index.
func (q Query) HasText() bool { return len(q.Terms) > 0 || len(q.Fuzzy) > 0 || len(q.Phrases) > 0 }

// Parse parses the query string.
func Parse(s string) (Query, error) {
	var q Query
	toks, err := tokenize(s)
	if err != nil {
		return q, err
	}
	for _, t := range toks {
		switch {
		case t.quoted:
			if strings.TrimSpace(t.text) != "" {
				q.Phrases = append(q.Phrases, t.text)
			}
		case t.field != "":
			col := strings.ToLower(t.field)
			if !model.FilterableColumns[col] {
				return q, fmt.Errorf("unknown field %q (filterable: %s)", t.field, filterableList())
			}
			var vals []string
			for _, v := range strings.Split(t.text, ",") {
				if v = strings.TrimSpace(v); v != "" {
					if col == model.ColSeverity {
						v = strings.ToUpper(v)
					}
					vals = append(vals, v)
				}
			}
			if len(vals) == 0 {
				return q, fmt.Errorf("empty value for field %q", t.field)
			}
			if fuzzySuffix.MatchString(t.text) {
				return q, fmt.Errorf("fuzzy matching (~) applies to words in the message, not to field filters (%s:%s)", t.field, t.text)
			}
			q.Filters = append(q.Filters, Filter{Column: col, Values: vals, Negate: t.negate})
		case t.text == "*":
		default:
			if t.negate {
				return q, fmt.Errorf("negated free-text terms are not supported yet (-%s)", t.text)
			}
			ft, ok, err := parseFuzzy(t.text)
			if err != nil {
				return q, err
			}
			switch {
			case !ok:
				q.Terms = append(q.Terms, t.text)
			case ft.Edits == 0:
				q.Terms = append(q.Terms, ft.Word) // word~0 is an exact match
			default:
				q.Fuzzy = append(q.Fuzzy, ft)
			}
		}
	}
	return q, nil
}

func filterableList() string {
	var cols []string
	for c := range model.FilterableColumns {
		cols = append(cols, c)
	}
	sort.Strings(cols)
	return strings.Join(cols, ", ")
}

type token struct {
	field, text    string
	quoted, negate bool
}

func tokenize(s string) ([]token, error) {
	var out []token
	rs := []rune(s)
	for i := 0; i < len(rs); {
		if unicode.IsSpace(rs[i]) {
			i++
			continue
		}
		var t token
		if rs[i] == '-' && i+1 < len(rs) && !unicode.IsSpace(rs[i+1]) {
			t.negate = true
			i++
		}
		if rs[i] == '"' {
			j := i + 1
			for j < len(rs) && rs[j] != '"' {
				j++
			}
			if j >= len(rs) {
				return nil, fmt.Errorf("unterminated quote at position %d", i)
			}
			t.text, t.quoted = string(rs[i+1:j]), true
			if t.negate {
				return nil, fmt.Errorf("negated phrases are not supported yet")
			}
			out = append(out, t)
			i = j + 1
			continue
		}
		j := i
		for j < len(rs) && !unicode.IsSpace(rs[j]) && rs[j] != ':' {
			j++
		}
		if j < len(rs) && rs[j] == ':' && j > i {
			t.field = string(rs[i:j])
			j++
			if j < len(rs) && rs[j] == '"' { // field:"quoted value"
				k := j + 1
				for k < len(rs) && rs[k] != '"' {
					k++
				}
				if k >= len(rs) {
					return nil, fmt.Errorf("unterminated quote at position %d", j)
				}
				t.text = string(rs[j+1 : k])
				out = append(out, t)
				i = k + 1
				continue
			}
			k := j
			for k < len(rs) && !unicode.IsSpace(rs[k]) {
				k++
			}
			t.text = string(rs[j:k])
			out = append(out, t)
			i = k
			continue
		}
		for j < len(rs) && !unicode.IsSpace(rs[j]) {
			j++
		}
		t.text = string(rs[i:j])
		out = append(out, t)
		i = j
	}
	return out, nil
}

// sqlString quotes a SQL string literal.
func sqlString(v string) string { return "'" + strings.ReplaceAll(v, "'", "''") + "'" }

// SQLFilter renders the filters plus the time range as a Lance SQL predicate.
// Column names come from the model whitelist; values are quoted and escaped.
func (q Query) SQLFilter(from, to time.Time) string {
	parts := []string{
		fmt.Sprintf("%s >= TIMESTAMP '%s'", model.ColTimestamp, from.UTC().Format("2006-01-02 15:04:05.000000")),
		fmt.Sprintf("%s < TIMESTAMP '%s'", model.ColTimestamp, to.UTC().Format("2006-01-02 15:04:05.000000")),
	}
	return q.sqlFilter(parts)
}

// SQLFilterNoTime renders only the field filters and ranges ("" if there are none).
func (q Query) SQLFilterNoTime() string { return q.sqlFilter(nil) }

func (q Query) sqlFilter(parts []string) string {
	for _, r := range q.Ranges {
		if r.Min != nil {
			parts = append(parts, fmt.Sprintf("%s >= %d", r.Column, *r.Min))
		}
		if r.Max != nil {
			parts = append(parts, fmt.Sprintf("%s <= %d", r.Column, *r.Max))
		}
	}
	for _, f := range q.Filters {
		var p string
		if len(f.Values) == 1 {
			op := "="
			if f.Negate {
				op = "!="
			}
			p = fmt.Sprintf("%s %s %s", f.Column, op, sqlString(f.Values[0]))
		} else {
			vals := make([]string, len(f.Values))
			for i, v := range f.Values {
				vals[i] = sqlString(v)
			}
			op := "IN"
			if f.Negate {
				op = "NOT IN"
			}
			p = fmt.Sprintf("%s %s (%s)", f.Column, op, strings.Join(vals, ", "))
		}
		parts = append(parts, p)
	}
	return strings.Join(parts, " AND ")
}
