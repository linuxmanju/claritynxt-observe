// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

package esapi

import (
	"context"
	"encoding/json"
	"slices"

	"github.com/apache/arrow-go/v18/arrow"

	"github.com/linuxmanju/claritynxt-observe/internal/model"
	"github.com/linuxmanju/claritynxt-observe/internal/search"
)

// spanHits returns the top p.size spans (newest first by default, or by duration_us) as
// Elasticsearch hits, plus the total number of matching spans.
func (h *Handler) spanHits(ctx context.Context, tenant, index string, p *plan) ([]any, int64, error) {
	byDuration := p.sortField == model.ColDurationUS
	less := func(a, b model.Span) int { // "a ranks before b"
		var c int
		if byDuration {
			c = cmpInt(b.Duration.Microseconds(), a.Duration.Microseconds())
		} else {
			c = b.Start.Compare(a.Start)
		}
		if p.ascending {
			c = -c
		}
		return c
	}
	var top []model.Span
	var total int64
	trim := func() {
		slices.SortStableFunc(top, less)
		if len(top) > p.size {
			top = top[:p.size]
		}
	}
	_, err := h.Engine.ScanColumns(ctx, model.SignalSpans, tenant, p.query, p.start, p.end, search.SpanColumns,
		func(rec arrow.RecordBatch) error {
			total += rec.NumRows()
			if p.size == 0 {
				return nil
			}
			top = append(top, search.ReadSpans(rec)...)
			if len(top) > 4*p.size+1024 { // bounded memory: keep only the best candidates
				trim()
			}
			return nil
		})
	if err != nil {
		return nil, 0, err
	}
	trim()
	out := make([]any, 0, len(top))
	for _, s := range top {
		src := map[string]any{
			model.ColTimestamp:    s.Start.UTC().Format("2006-01-02T15:04:05.000000Z"),
			model.ColDurationUS:   s.Duration.Microseconds(),
			model.ColTraceID:      s.TraceID,
			model.ColSpanID:       s.SpanID,
			model.ColService:      s.Service,
			model.ColName:         s.Name,
			model.ColKind:         s.Kind,
			model.ColStatus:       s.Status,
			model.ColParentSpanID: s.ParentSpanID,
		}
		if s.StatusMessage != "" {
			src[model.ColStatusMessage] = s.StatusMessage
		}
		if s.Attributes != "" && s.Attributes != "{}" && json.Valid([]byte(s.Attributes)) {
			src[model.ColAttributes] = json.RawMessage(s.Attributes)
		}
		if s.Events != "" && s.Events != "[]" && json.Valid([]byte(s.Events)) {
			src[model.ColEvents] = json.RawMessage(s.Events)
		}
		sortVal := any(s.Start.UnixMilli())
		if byDuration {
			sortVal = s.Duration.Microseconds()
		}
		out = append(out, map[string]any{
			"_index": index, "_id": s.TraceID + "-" + s.SpanID, "_score": nil, "_source": src, "sort": []any{sortVal},
		})
	}
	return out, total, nil
}
