// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

package esapi

import (
	"reflect"
	"strings"
	"testing"

	"github.com/linuxmanju/claritynxt-observe/internal/search"
)

func f(col string, neg bool, vals ...string) search.Filter {
	return search.Filter{Column: col, Values: vals, Negate: neg}
}

func TestTranslateLucene(t *testing.T) {
	cases := []struct {
		in   string
		want search.Query
	}{
		{"*", search.Query{}},
		{"*:*", search.Query{}},
		{"timeout", search.Query{Terms: []string{"timeout"}}},
		{"timeout AND redis", search.Query{Terms: []string{"timeout", "redis"}}},
		{"timeout && redis", search.Query{Terms: []string{"timeout", "redis"}}},
		{`"connection refused"`, search.Query{Phrases: []string{"connection refused"}}},
		{`body:timeout message:"gateway down"`, search.Query{Terms: []string{"timeout"}, Phrases: []string{"gateway down"}}},
		{"timout~ postgres~1", search.Query{Fuzzy: []search.FuzzyTerm{{Word: "timout", Edits: 2}, {Word: "postgres", Edits: 1}}}},
		// Grafana ad-hoc filters arrive as quoted field values.
		{`service:"payments" AND level:"error"`, search.Query{Filters: []search.Filter{f("service", false, "payments"), f("severity", false, "ERROR")}}},
		{`service.name:payments`, search.Query{Filters: []search.Filter{f("service", false, "payments")}}},
		{`service:payments OR service:ledger`, search.Query{Filters: []search.Filter{f("service", false, "payments", "ledger")}}},
		{`service:(payments OR ledger OR auth)`, search.Query{Filters: []search.Filter{f("service", false, "payments", "ledger", "auth")}}},
		{`(service:a OR service:b) AND timeout`, search.Query{Terms: []string{"timeout"}, Filters: []search.Filter{f("service", false, "a", "b")}}},
		{`NOT service:auth timeout`, search.Query{Terms: []string{"timeout"}, Filters: []search.Filter{f("service", true, "auth")}}},
		{`-service:auth !host:h1`, search.Query{Filters: []search.Filter{f("service", true, "auth"), f("host", true, "h1")}}},
		{`NOT service:(a OR b)`, search.Query{Filters: []search.Filter{f("service", true, "a", "b")}}},
		{`+timeout +service:api`, search.Query{Terms: []string{"timeout"}, Filters: []search.Filter{f("service", false, "api")}}},
		{`trace_id:abc\-123`, search.Query{Filters: []search.Filter{f("trace_id", false, "abc-123")}}},
		{`service:"o\"brien"`, search.Query{Filters: []search.Filter{f("service", false, `o"brien`)}}},
		{`service:* timeout`, search.Query{Terms: []string{"timeout"}}},
		{`_exists_:host`, search.Query{}},
	}
	for _, tc := range cases {
		got, err := TranslateLucene(tc.in)
		if err != nil {
			t.Errorf("%q: %v", tc.in, err)
			continue
		}
		if !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%q:\n got %+v\nwant %+v", tc.in, got, tc.want)
		}
	}
}

func TestTranslateLuceneUnsupported(t *testing.T) {
	for in, wantMsg := range map[string]string{
		"timeout OR refused":          "same field",
		"service:a OR host:b":         "different fields",
		"NOT timeout":                 "field filters",
		"time*":                       "wildcards",
		"service:pay*":                "wildcards",
		"ts:[now-1h TO now]":          "unknown field",
		"service:[a TO b]":            "range",
		`"connection refused"~2`:      "proximity",
		"attributes.order:o-1":        "unknown field",
		"/time.*/":                    "regular expressions",
		`"open`:                       "unterminated",
		"(service:a":                  "missing )",
		"service:":                    "empty value",
		"timeout)":                    "unexpected )",
		"NOT (timeout AND service:a)": "field filters",
	} {
		_, err := TranslateLucene(in)
		if err == nil || !strings.Contains(err.Error(), wantMsg) {
			t.Errorf("%q: want error containing %q, got %v", in, wantMsg, err)
		}
	}
}
