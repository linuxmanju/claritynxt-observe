// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

package search

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/linuxmanju/claritynxt-observe/internal/metastore"
	"github.com/linuxmanju/claritynxt-observe/internal/model"
	"github.com/linuxmanju/claritynxt-observe/internal/storage"
)

// Sealed logs windows carry a rollup (per-minute counts by service × severity, computed at
// seal). Counts and count aggregations over such a window are answered from it instead of
// reading the data, when that gives the exact answer:
//   - the window is sealed (no data newer than the rollup) and lies wholly inside the range;
//   - the query has no full-text part and no numeric ranges;
//   - filters are only on service and severity (both non-null columns).

// SummaryColumns are the columns a rollup can answer for.
var SummaryColumns = map[string]bool{model.ColTimestamp: true, model.ColService: true, model.ColSeverity: true}

const maxCachedSummaries = 16_384

type summaryCache struct {
	mu sync.Mutex
	m  map[string]*storage.Summary // key: window key @ sealed version; nil value = none stored
}

// summarizable reports whether q can be answered from rollups at all.
func summarizable(signal string, q Query) bool {
	if signal != model.SignalLogs || q.HasText() || len(q.Ranges) > 0 {
		return false
	}
	for _, f := range q.Filters {
		if !SummaryColumns[f.Column] || f.Column == model.ColTimestamp {
			return false
		}
	}
	return true
}

// summaryFor returns wi's rollup if it can stand in for a scan of [start, end), else nil.
func (e *Engine) summaryFor(ctx context.Context, wi metastore.WindowInfo, start, end time.Time) (*storage.Summary, error) {
	if wi.State != metastore.StateSealed || wi.SealedVersion == 0 || wi.LastAppendVersion > wi.SealedVersion ||
		wi.MinTS.Before(start) || !wi.MaxTS.Before(end) {
		return nil, nil
	}
	key := fmt.Sprintf("%s@%d", wi.Window.Key(), wi.SealedVersion)
	c := &e.summaries
	c.mu.Lock()
	s, ok := c.m[key]
	c.mu.Unlock()
	if ok {
		return s, nil
	}
	b, err := e.Meta.Summary(ctx, wi.Window, wi.SealedVersion)
	if err != nil {
		return nil, err
	}
	if b != nil {
		if s, err = storage.DecodeSummary(b); err != nil {
			return nil, err
		}
	}
	c.mu.Lock()
	if c.m == nil || len(c.m) >= maxCachedSummaries {
		c.m = map[string]*storage.Summary{} // rollups are small and cheap to refetch
	}
	c.m[key] = s
	c.mu.Unlock()
	return s, nil
}

// matchSummary returns the rollup rows matching q's filters.
func matchSummary(s *storage.Summary, q Query) []storage.SummaryRow {
	if len(q.Filters) == 0 {
		return s.Rows
	}
	out := make([]storage.SummaryRow, 0, len(s.Rows))
	for _, r := range s.Rows {
		ok := true
		for _, f := range q.Filters {
			v := r.Service
			if f.Column == model.ColSeverity {
				v = r.Severity
			}
			if slices.Contains(f.Values, v) == f.Negate {
				ok = false
				break
			}
		}
		if ok {
			out = append(out, r)
		}
	}
	return out
}
