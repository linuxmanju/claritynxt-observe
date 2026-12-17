// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

package search

import (
	"strings"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"

	"github.com/linuxmanju/claritynxt-observe/internal/model"
)

// SpanColumns are all span columns, in schema order.
var SpanColumns = []string{
	model.ColTimestamp, model.ColDurationUS, model.ColTraceID, model.ColSpanID, model.ColParentSpanID,
	model.ColService, model.ColName, model.ColKind, model.ColStatus, model.ColStatusMessage,
	model.ColAttributes, model.ColEvents,
}

// Col returns the named column of a batch, or nil.
func Col(rec arrow.RecordBatch, name string) arrow.Array {
	if ix := rec.Schema().FieldIndices(name); len(ix) > 0 {
		return rec.Column(ix[0])
	}
	return nil
}

// StrCol returns a cloning accessor (Arrow strings alias the borrowed batch).
func StrCol(rec arrow.RecordBatch, name string) func(int) string {
	c, ok := Col(rec, name).(*array.String)
	if !ok {
		return func(int) string { return "" }
	}
	return func(i int) string {
		if c.IsNull(i) {
			return ""
		}
		return strings.Clone(c.Value(i))
	}
}

// ReadSpans converts a batch of span columns into spans (strings are cloned).
func ReadSpans(rec arrow.RecordBatch) []model.Span {
	ts, _ := Col(rec, model.ColTimestamp).(*array.Timestamp)
	dur, _ := Col(rec, model.ColDurationUS).(*array.Int64)
	traceID, spanID, parent := StrCol(rec, model.ColTraceID), StrCol(rec, model.ColSpanID), StrCol(rec, model.ColParentSpanID)
	svc, name, kind := StrCol(rec, model.ColService), StrCol(rec, model.ColName), StrCol(rec, model.ColKind)
	status, msg := StrCol(rec, model.ColStatus), StrCol(rec, model.ColStatusMessage)
	attrs, events := StrCol(rec, model.ColAttributes), StrCol(rec, model.ColEvents)
	out := make([]model.Span, rec.NumRows())
	for i := range out {
		s := model.Span{TraceID: traceID(i), SpanID: spanID(i), ParentSpanID: parent(i), Service: svc(i),
			Name: name(i), Kind: kind(i), Status: status(i), StatusMessage: msg(i), Attributes: attrs(i), Events: events(i)}
		if ts != nil {
			s.Start = time.UnixMicro(int64(ts.Value(i))).UTC()
		}
		if dur != nil {
			s.Duration = time.Duration(dur.Value(i)) * time.Microsecond
		}
		out[i] = s
	}
	return out
}
