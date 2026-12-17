// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

package model

import (
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

// Signals stored by the system. Each window (tenant × hour) has one dataset per signal.
const (
	SignalLogs  = "logs"
	SignalSpans = "spans"
)

// Span is one trace span (OpenTelemetry semantics).
type Span struct {
	Start         time.Time
	Duration      time.Duration
	TraceID       string // lowercase hex
	SpanID        string
	ParentSpanID  string // empty for root spans
	Service       string
	Name          string // operation
	Kind          string // SERVER, CLIENT, INTERNAL, PRODUCER, CONSUMER, UNSPECIFIED
	Status        string // OK, ERROR, UNSET
	StatusMessage string
	Attributes    string // JSON object (span attributes, resource attributes under "resource")
	Events        string // JSON array of {"ts_us": ..., "name": ..., "attributes": {...}}
}

// Span column names (on-disk format; changes require an RFC). The start time uses the same
// column name as logs ("ts") so time pruning and filters are shared.
const (
	ColDurationUS    = "duration_us"
	ColParentSpanID  = "parent_span_id"
	ColName          = "name"
	ColKind          = "kind"
	ColStatus        = "status"
	ColStatusMessage = "status_message"
	ColEvents        = "events"
)

// SpanSchema is the v0.2 span schema.
var SpanSchema = arrow.NewSchema([]arrow.Field{
	{Name: ColTimestamp, Type: &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}},
	{Name: ColDurationUS, Type: arrow.PrimitiveTypes.Int64},
	{Name: ColTraceID, Type: arrow.BinaryTypes.String},
	{Name: ColSpanID, Type: arrow.BinaryTypes.String},
	{Name: ColParentSpanID, Type: arrow.BinaryTypes.String},
	{Name: ColService, Type: arrow.BinaryTypes.String},
	{Name: ColName, Type: arrow.BinaryTypes.String},
	{Name: ColKind, Type: arrow.BinaryTypes.String},
	{Name: ColStatus, Type: arrow.BinaryTypes.String},
	{Name: ColStatusMessage, Type: arrow.BinaryTypes.String},
	{Name: ColAttributes, Type: arrow.BinaryTypes.String},
	{Name: ColEvents, Type: arrow.BinaryTypes.String},
}, nil)

// FilterableSpanColumns accept equality filters on spans.
var FilterableSpanColumns = map[string]bool{
	ColService: true, ColName: true, ColKind: true, ColStatus: true,
	ColTraceID: true, ColSpanID: true, ColParentSpanID: true,
}

// NumericColumns accept range comparisons (e.g. duration_us:>500000).
var NumericColumns = map[string]bool{ColDurationUS: true}

// Filterable returns the equality-filterable columns of a signal.
func Filterable(signal string) map[string]bool {
	if signal == SignalSpans {
		return FilterableSpanColumns
	}
	return FilterableColumns
}

// Time returns the span start (used to assign windows).
func (s *Span) Time() time.Time { return s.Start }

// SetTime sets the span start.
func (s *Span) SetTime(t time.Time) { s.Start = t }

// ApproxSize estimates the raw size of a span.
func (s *Span) ApproxSize() int {
	return 16 + len(s.TraceID) + len(s.SpanID) + len(s.ParentSpanID) + len(s.Service) + len(s.Name) +
		len(s.Kind) + len(s.Status) + len(s.StatusMessage) + len(s.Attributes) + len(s.Events)
}

// NewSpanReader builds an Arrow RecordReader over spans. The caller must Release it.
func NewSpanReader(spans []Span, batchSize int) (array.RecordReader, error) {
	if batchSize <= 0 {
		batchSize = 8192
	}
	var batches []arrow.RecordBatch
	defer func() {
		for _, b := range batches {
			b.Release()
		}
	}()
	b := array.NewRecordBuilder(memory.DefaultAllocator, SpanSchema)
	defer b.Release()
	orEmpty := func(s, def string) string {
		if s == "" {
			return def
		}
		return s
	}
	for start := 0; start < len(spans); start += batchSize {
		for _, s := range spans[start:min(start+batchSize, len(spans))] {
			b.Field(0).(*array.TimestampBuilder).Append(arrow.Timestamp(s.Start.UnixMicro()))
			b.Field(1).(*array.Int64Builder).Append(s.Duration.Microseconds())
			b.Field(2).(*array.StringBuilder).Append(s.TraceID)
			b.Field(3).(*array.StringBuilder).Append(s.SpanID)
			b.Field(4).(*array.StringBuilder).Append(s.ParentSpanID)
			b.Field(5).(*array.StringBuilder).Append(s.Service)
			b.Field(6).(*array.StringBuilder).Append(s.Name)
			b.Field(7).(*array.StringBuilder).Append(orEmpty(s.Kind, "UNSPECIFIED"))
			b.Field(8).(*array.StringBuilder).Append(orEmpty(s.Status, "UNSET"))
			b.Field(9).(*array.StringBuilder).Append(s.StatusMessage)
			b.Field(10).(*array.StringBuilder).Append(orEmpty(s.Attributes, "{}"))
			b.Field(11).(*array.StringBuilder).Append(orEmpty(s.Events, "[]"))
		}
		batches = append(batches, b.NewRecordBatch())
	}
	return array.NewRecordReader(SpanSchema, batches)
}

// Time returns the log timestamp (used to assign windows).
func (r *Record) Time() time.Time { return r.Timestamp }

// SetTime sets the log timestamp.
func (r *Record) SetTime(t time.Time) { r.Timestamp = t }
