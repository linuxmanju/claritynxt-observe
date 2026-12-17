// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

package jaeger

import (
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strings"

	"github.com/linuxmanju/claritynxt-observe/internal/model"
)

// Jaeger JSON model (as served by jaeger-query and parsed by Grafana).
type kv struct {
	Key   string `json:"key"`
	Type  string `json:"type"`
	Value any    `json:"value"`
}

type ref struct {
	RefType string `json:"refType"`
	TraceID string `json:"traceID"`
	SpanID  string `json:"spanID"`
}

type jlog struct {
	Timestamp int64 `json:"timestamp"`
	Fields    []kv  `json:"fields"`
}

type jspan struct {
	TraceID       string `json:"traceID"`
	SpanID        string `json:"spanID"`
	OperationName string `json:"operationName"`
	References    []ref  `json:"references"`
	StartTime     int64  `json:"startTime"` // µs
	Duration      int64  `json:"duration"`  // µs
	Tags          []kv   `json:"tags"`
	Logs          []jlog `json:"logs"`
	ProcessID     string `json:"processID"`
	Warnings      any    `json:"warnings"`
	Flags         int    `json:"flags"`
}

type process struct {
	ServiceName string `json:"serviceName"`
	Tags        []kv   `json:"tags"`
}

type jtrace struct {
	TraceID   string             `json:"traceID"`
	Spans     []jspan            `json:"spans"`
	Processes map[string]process `json:"processes"`
	Warnings  any                `json:"warnings"`
}

// tagValue maps a JSON value to a typed Jaeger tag.
func tagValue(key string, v any) kv {
	switch t := v.(type) {
	case string:
		return kv{key, "string", t}
	case bool:
		return kv{key, "bool", t}
	case float64:
		if t == math.Trunc(t) && math.Abs(t) < 1<<53 {
			return kv{key, "int64", int64(t)}
		}
		return kv{key, "float64", t}
	case nil:
		return kv{key, "string", ""}
	default:
		b, _ := json.Marshal(t)
		return kv{key, "string", string(b)}
	}
}

// flatten writes nested attribute objects as dotted keys.
func flatten(prefix string, v any, out map[string]any) {
	if m, ok := v.(map[string]any); ok {
		for k, vv := range m {
			key := k
			if prefix != "" {
				key = prefix + "." + k
			}
			flatten(key, vv, out)
		}
		return
	}
	out[prefix] = v
}

// splitAttrs parses span attributes JSON into span-level and resource-level flat maps.
func splitAttrs(raw string) (span, resource map[string]any) {
	span, resource = map[string]any{}, map[string]any{}
	if raw == "" || raw == "{}" {
		return
	}
	var m map[string]any
	if json.Unmarshal([]byte(raw), &m) != nil {
		return
	}
	if r, ok := m["resource"]; ok {
		flatten("", r, resource)
		delete(m, "resource")
	}
	flatten("", m, span)
	return
}

// flatAttrs returns span attributes as flat key → string (for tag matching).
func flatAttrs(raw string) map[string]string {
	span, _ := splitAttrs(raw)
	out := make(map[string]string, len(span))
	for k, v := range span {
		out[k] = fmt.Sprint(v)
	}
	return out
}

func sortedTags(m map[string]any) []kv {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	out := make([]kv, 0, len(keys))
	for _, k := range keys {
		out = append(out, tagValue(k, m[k]))
	}
	return out
}

func toJaegerTrace(traceID string, spans []model.Span) jtrace {
	slices.SortFunc(spans, func(a, b model.Span) int { return a.Start.Compare(b.Start) })
	tr := jtrace{TraceID: traceID, Spans: make([]jspan, 0, len(spans)), Processes: map[string]process{}}
	pids := map[string]string{} // service → processID
	for _, s := range spans {
		attrs, res := splitAttrs(s.Attributes)
		pid, ok := pids[s.Service]
		if !ok {
			pid = fmt.Sprintf("p%d", len(pids)+1)
			pids[s.Service] = pid
			tr.Processes[pid] = process{ServiceName: s.Service, Tags: sortedTags(res)}
		}
		if s.Kind != "" && s.Kind != "UNSPECIFIED" {
			attrs["span.kind"] = strings.ToLower(s.Kind)
		}
		if s.Status != "" && s.Status != "UNSET" {
			attrs["otel.status_code"] = s.Status
		}
		if s.Status == "ERROR" {
			attrs["error"] = true
		}
		if s.StatusMessage != "" {
			attrs["otel.status_description"] = s.StatusMessage
		}
		js := jspan{
			TraceID: s.TraceID, SpanID: s.SpanID, OperationName: s.Name,
			References: []ref{}, StartTime: s.Start.UnixMicro(), Duration: s.Duration.Microseconds(),
			Tags: sortedTags(attrs), Logs: []jlog{}, ProcessID: pid, Flags: 1,
		}
		if s.ParentSpanID != "" {
			js.References = append(js.References, ref{RefType: "CHILD_OF", TraceID: s.TraceID, SpanID: s.ParentSpanID})
		}
		if s.Events != "" && s.Events != "[]" {
			var evs []struct {
				TS    int64          `json:"ts_us"`
				Name  string         `json:"name"`
				Attrs map[string]any `json:"attributes"`
			}
			if json.Unmarshal([]byte(s.Events), &evs) == nil {
				for _, e := range evs {
					fields := []kv{{"event", "string", e.Name}}
					fields = append(fields, sortedTags(e.Attrs)...)
					js.Logs = append(js.Logs, jlog{Timestamp: e.TS, Fields: fields})
				}
			}
		}
		tr.Spans = append(tr.Spans, js)
	}
	return tr
}
