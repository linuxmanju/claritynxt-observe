// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

package search

import (
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestParse(t *testing.T) {
	q, err := Parse(`timeout  "connection refused" service:payments severity:error,warn -host:"ip 1" *`)
	if err != nil {
		t.Fatal(err)
	}
	want := Query{
		Terms:   []string{"timeout"},
		Phrases: []string{"connection refused"},
		Filters: []Filter{
			{Column: "service", Values: []string{"payments"}},
			{Column: "severity", Values: []string{"ERROR", "WARN"}},
			{Column: "host", Values: []string{"ip 1"}, Negate: true},
		},
	}
	if !reflect.DeepEqual(q, want) {
		t.Fatalf("got %+v\nwant %+v", q, want)
	}
	for _, bad := range []string{`"open`, `body:x`, `service:`, `-"phrase"`, `-word`} {
		if _, err := Parse(bad); err == nil {
			t.Errorf("Parse(%q): expected error", bad)
		}
	}
	if q, _ := Parse("*"); q.HasText() || len(q.Filters) != 0 {
		t.Fatalf("star: %+v", q)
	}
}

func TestParseFuzzy(t *testing.T) {
	q, err := Parse(`timout~ postgress~1 ok~ refused~0 service:payments`)
	if err != nil {
		t.Fatal(err)
	}
	wantFuzzy := []FuzzyTerm{{"timout", 2}, {"postgress", 1}}
	if !reflect.DeepEqual(q.Fuzzy, wantFuzzy) {
		t.Fatalf("fuzzy %+v, want %+v", q.Fuzzy, wantFuzzy)
	}
	// "ok~" auto → 0 edits and "refused~0" → exact terms.
	if !reflect.DeepEqual(q.Terms, []string{"ok", "refused"}) || !q.HasText() {
		t.Fatalf("terms %+v", q.Terms)
	}
	for word, want := range map[string]int{"ab": 0, "abc": 1, "abcde": 1, "abcdef": 2, "ünïcø": 1} {
		if got := AutoEdits(word); got != want {
			t.Errorf("AutoEdits(%q) = %d, want %d", word, got, want)
		}
	}
	for _, bad := range []string{`x~3`, `~`, `~1`, `a~b~`, `x~12`, `service:paymnts~`, `host:h1~1`} {
		if _, err := Parse(bad); err == nil {
			t.Errorf("Parse(%q): expected error", bad)
		}
	}
	// A tilde inside a word is literal.
	if q, err := Parse(`a~b`); err != nil || len(q.Fuzzy) != 0 || q.Terms[0] != "a~b" {
		t.Fatalf("literal tilde: %+v %v", q, err)
	}
}

func TestSQLFilterRanges(t *testing.T) {
	lo, hi := int64(1000), int64(5000)
	q := Query{Ranges: []Range{{Column: "duration_us", Min: &lo, Max: &hi}, {Column: "duration_us", Min: &hi}}}
	from := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	got := q.SQLFilter(from, from.Add(time.Hour))
	for _, want := range []string{"duration_us >= 1000", "duration_us <= 5000", "duration_us >= 5000"} {
		if !strings.Contains(got, want) {
			t.Errorf("filter %q missing %q", got, want)
		}
	}
}

func TestSQLFilterEscapes(t *testing.T) {
	q, _ := Parse(`service:"o'brien" severity:ERROR,WARN -host:h1`)
	from := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	got := q.SQLFilter(from, from.Add(time.Hour))
	for _, want := range []string{
		"ts >= TIMESTAMP '2026-12-16 10:00:00.000000'",
		"ts < TIMESTAMP '2026-12-16 11:00:00.000000'",
		"service = 'o''brien'",
		"severity IN ('ERROR', 'WARN')",
		"host != 'h1'",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("filter %q missing %q", got, want)
		}
	}
}
