// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

package ingest

import (
	"bufio"
	"bytes"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"strings"
	"time"

	collogs "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/linuxmanju/claritynxt-observe/internal/model"
)

// Field aliases accepted in NDJSON input (first match wins).
var (
	tsKeys       = []string{"ts", "timestamp", "@timestamp", "time"}
	serviceKeys  = []string{"service", "service.name", "app"}
	severityKeys = []string{"severity", "level", "severity_text", "lvl"}
	hostKeys     = []string{"host", "hostname", "host.name"}
	traceKeys    = []string{"trace_id", "traceId", "trace.id"}
	spanKeys     = []string{"span_id", "spanId", "span.id"}
	bodyKeys     = []string{"body", "message", "msg", "log"}
)

// DecodeNDJSON parses newline-delimited JSON objects into records. A body that is a JSON array
// of objects (e.g. Logstash's json_batch format) is accepted too.
// Unknown fields are kept in Attributes. Line numbers in errors are 1-based.
func DecodeNDJSON(r io.Reader) ([]model.Record, error) {
	br := bufio.NewReader(r)
	for {
		b, err := br.Peek(1)
		if err != nil {
			return nil, nil // empty body
		}
		if b[0] == ' ' || b[0] == '\t' || b[0] == '\n' || b[0] == '\r' {
			br.ReadByte()
			continue
		}
		if b[0] == '[' {
			return decodeJSONArray(br)
		}
		break
	}
	sc := bufio.NewScanner(br)
	sc.Buffer(make([]byte, 64<<10), 8<<20)
	var out []model.Record
	line := 0
	for sc.Scan() {
		line++
		raw := bytes.TrimSpace(sc.Bytes())
		if len(raw) == 0 {
			continue
		}
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.UseNumber()
		var obj map[string]any
		if err := dec.Decode(&obj); err != nil {
			return nil, fmt.Errorf("line %d: invalid JSON: %w", line, err)
		}
		rec, err := recordFromMap(obj)
		if err != nil {
			return nil, fmt.Errorf("line %d: %w", line, err)
		}
		out = append(out, rec)
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// decodeJSONArray parses a JSON array of objects into records. Errors name the element (1-based).
func decodeJSONArray(r io.Reader) ([]model.Record, error) {
	dec := json.NewDecoder(r)
	dec.UseNumber()
	if _, err := dec.Token(); err != nil { // [
		return nil, fmt.Errorf("invalid JSON array: %w", err)
	}
	var out []model.Record
	for i := 1; dec.More(); i++ {
		var obj map[string]any
		if err := dec.Decode(&obj); err != nil {
			return nil, fmt.Errorf("element %d: invalid JSON object: %w", i, err)
		}
		rec, err := recordFromMap(obj)
		if err != nil {
			return nil, fmt.Errorf("element %d: %w", i, err)
		}
		out = append(out, rec)
	}
	if _, err := dec.Token(); err != nil { // ]
		return nil, fmt.Errorf("invalid JSON array: %w", err)
	}
	return out, nil
}

func take(obj map[string]any, keys []string) (any, bool) {
	for _, k := range keys {
		if v, ok := obj[k]; ok {
			delete(obj, k)
			return v, true
		}
	}
	return nil, false
}

func asString(v any) string {
	switch t := v.(type) {
	case nil:
		return ""
	case string:
		return t
	case json.Number:
		return t.String()
	default:
		b, _ := json.Marshal(t)
		return string(b)
	}
}

func recordFromMap(obj map[string]any) (model.Record, error) {
	var r model.Record
	if v, ok := take(obj, tsKeys); ok {
		ts, err := parseTime(v)
		if err != nil {
			return r, err
		}
		r.Timestamp = ts
	}
	if v, ok := take(obj, serviceKeys); ok {
		r.Service = asString(v)
	}
	if v, ok := take(obj, severityKeys); ok {
		r.Severity = strings.ToUpper(asString(v))
	}
	if v, ok := take(obj, hostKeys); ok {
		r.Host = asString(v)
	}
	if v, ok := take(obj, traceKeys); ok {
		r.TraceID = strings.ToLower(asString(v))
	}
	if v, ok := take(obj, spanKeys); ok {
		r.SpanID = strings.ToLower(asString(v))
	}
	if v, ok := take(obj, bodyKeys); ok {
		r.Body = asString(v)
	}
	if len(obj) > 0 {
		b, err := json.Marshal(obj)
		if err != nil {
			return r, err
		}
		r.Attributes = string(b)
	}
	return r, nil
}

// parseTime accepts RFC3339 strings or Unix epoch numbers in s, ms, µs or ns
// (unit inferred from magnitude).
func parseTime(v any) (time.Time, error) {
	switch t := v.(type) {
	case string:
		if ts, err := time.Parse(time.RFC3339Nano, t); err == nil {
			return ts.UTC(), nil
		}
		if n, err := json.Number(t).Float64(); err == nil {
			return epoch(n), nil
		}
		return time.Time{}, fmt.Errorf("unparseable timestamp %q (use RFC3339 or Unix epoch)", t)
	case json.Number:
		n, err := t.Float64()
		if err != nil {
			return time.Time{}, fmt.Errorf("bad timestamp %q", t)
		}
		return epoch(n), nil
	default:
		return time.Time{}, fmt.Errorf("bad timestamp type %T", v)
	}
}

func epoch(n float64) time.Time {
	switch a := math.Abs(n); {
	case a >= 1e17:
		return time.Unix(0, int64(n)).UTC()
	case a >= 1e14:
		return time.UnixMicro(int64(n)).UTC()
	case a >= 1e11:
		return time.UnixMilli(int64(n)).UTC()
	default:
		sec, frac := math.Modf(n)
		return time.Unix(int64(sec), int64(frac*1e9)).UTC()
	}
}

// DecodeOTLP parses an OTLP/HTTP logs export request (protobuf or JSON).
func DecodeOTLP(body []byte, isJSON bool) ([]model.Record, error) {
	var req collogs.ExportLogsServiceRequest
	var err error
	if isJSON {
		err = protojson.Unmarshal(body, &req)
	} else {
		err = proto.Unmarshal(body, &req)
	}
	if err != nil {
		return nil, fmt.Errorf("invalid OTLP logs payload: %w", err)
	}
	var out []model.Record
	for _, rl := range req.GetResourceLogs() {
		resAttrs := attrMap(rl.GetResource().GetAttributes())
		service := asString(resAttrs["service.name"])
		host := asString(resAttrs["host.name"])
		delete(resAttrs, "service.name")
		delete(resAttrs, "host.name")
		for _, sl := range rl.GetScopeLogs() {
			for _, lr := range sl.GetLogRecords() {
				r := model.Record{Service: service, Host: host}
				switch {
				case lr.GetTimeUnixNano() != 0:
					r.Timestamp = time.Unix(0, int64(lr.GetTimeUnixNano())).UTC()
				case lr.GetObservedTimeUnixNano() != 0:
					r.Timestamp = time.Unix(0, int64(lr.GetObservedTimeUnixNano())).UTC()
				}
				r.Severity = strings.ToUpper(lr.GetSeverityText())
				if r.Severity == "" {
					r.Severity = severityFromNumber(int32(lr.GetSeverityNumber()))
				}
				if id := lr.GetTraceId(); len(id) > 0 {
					r.TraceID = hex.EncodeToString(id)
				}
				if id := lr.GetSpanId(); len(id) > 0 {
					r.SpanID = hex.EncodeToString(id)
				}
				r.Body = asString(anyValue(lr.GetBody()))
				attrs := attrMap(lr.GetAttributes())
				if len(resAttrs) > 0 {
					attrs["resource"] = resAttrs
				}
				if len(attrs) > 0 {
					b, _ := json.Marshal(attrs)
					r.Attributes = string(b)
				}
				out = append(out, r)
			}
		}
	}
	return out, nil
}

func severityFromNumber(n int32) string {
	switch {
	case n <= 0:
		return ""
	case n <= 4:
		return "TRACE"
	case n <= 8:
		return "DEBUG"
	case n <= 12:
		return "INFO"
	case n <= 16:
		return "WARN"
	case n <= 20:
		return "ERROR"
	default:
		return "FATAL"
	}
}

func attrMap(kvs []*commonpb.KeyValue) map[string]any {
	m := make(map[string]any, len(kvs))
	for _, kv := range kvs {
		m[kv.GetKey()] = anyValue(kv.GetValue())
	}
	return m
}

func anyValue(v *commonpb.AnyValue) any {
	if v == nil {
		return nil
	}
	switch x := v.GetValue().(type) {
	case *commonpb.AnyValue_StringValue:
		return x.StringValue
	case *commonpb.AnyValue_BoolValue:
		return x.BoolValue
	case *commonpb.AnyValue_IntValue:
		return x.IntValue
	case *commonpb.AnyValue_DoubleValue:
		return x.DoubleValue
	case *commonpb.AnyValue_BytesValue:
		return hex.EncodeToString(x.BytesValue)
	case *commonpb.AnyValue_ArrayValue:
		arr := make([]any, 0, len(x.ArrayValue.GetValues()))
		for _, e := range x.ArrayValue.GetValues() {
			arr = append(arr, anyValue(e))
		}
		return arr
	case *commonpb.AnyValue_KvlistValue:
		return attrMap(x.KvlistValue.GetValues())
	default:
		return nil
	}
}
