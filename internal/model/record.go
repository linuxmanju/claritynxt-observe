// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

// Package model defines the log record, its Arrow schema and batch building.
package model

import (
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

// Record is one log line. Attributes holds any remaining fields as a JSON object string.
type Record struct {
	Timestamp  time.Time
	Service    string
	Severity   string
	Host       string
	TraceID    string
	SpanID     string
	Body       string
	Attributes string
}

// Column names. They are part of the on-disk format: changing them is a format change (RFC).
const (
	ColTimestamp  = "ts"
	ColService    = "service"
	ColSeverity   = "severity"
	ColHost       = "host"
	ColTraceID    = "trace_id"
	ColSpanID     = "span_id"
	ColBody       = "body"
	ColAttributes = "attributes"
)

// Schema is the v0.1 fixed log schema.
var Schema = arrow.NewSchema([]arrow.Field{
	{Name: ColTimestamp, Type: &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}},
	{Name: ColService, Type: arrow.BinaryTypes.String},
	{Name: ColSeverity, Type: arrow.BinaryTypes.String},
	{Name: ColHost, Type: arrow.BinaryTypes.String},
	{Name: ColTraceID, Type: arrow.BinaryTypes.String},
	{Name: ColSpanID, Type: arrow.BinaryTypes.String},
	{Name: ColBody, Type: arrow.BinaryTypes.String},
	{Name: ColAttributes, Type: arrow.BinaryTypes.String},
}, nil)

// FilterableColumns are the string columns that accept equality filters (field:value).
var FilterableColumns = map[string]bool{
	ColService: true, ColSeverity: true, ColHost: true, ColTraceID: true, ColSpanID: true,
}

// NewReader builds an Arrow RecordReader over records, in batches of batchSize rows.
// The caller must Release the reader.
func NewReader(records []Record, batchSize int) (array.RecordReader, error) {
	if batchSize <= 0 {
		batchSize = 8192
	}
	var batches []arrow.RecordBatch
	defer func() {
		for _, b := range batches {
			b.Release()
		}
	}()
	b := array.NewRecordBuilder(memory.DefaultAllocator, Schema)
	defer b.Release()
	for start := 0; start < len(records); start += batchSize {
		end := min(start+batchSize, len(records))
		for _, r := range records[start:end] {
			b.Field(0).(*array.TimestampBuilder).Append(arrow.Timestamp(r.Timestamp.UnixMicro()))
			b.Field(1).(*array.StringBuilder).Append(r.Service)
			b.Field(2).(*array.StringBuilder).Append(r.Severity)
			b.Field(3).(*array.StringBuilder).Append(r.Host)
			b.Field(4).(*array.StringBuilder).Append(r.TraceID)
			b.Field(5).(*array.StringBuilder).Append(r.SpanID)
			b.Field(6).(*array.StringBuilder).Append(r.Body)
			attrs := r.Attributes
			if attrs == "" {
				attrs = "{}"
			}
			b.Field(7).(*array.StringBuilder).Append(attrs)
		}
		batches = append(batches, b.NewRecordBatch())
	}
	return array.NewRecordReader(Schema, batches)
}

// ApproxSize estimates the raw byte size of a record (used for flush thresholds).
func (r *Record) ApproxSize() int {
	return 8 + len(r.Service) + len(r.Severity) + len(r.Host) + len(r.TraceID) + len(r.SpanID) + len(r.Body) + len(r.Attributes)
}
