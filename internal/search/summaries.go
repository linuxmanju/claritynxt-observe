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

// windowSummary returns an exact rollup of all of wi's data, or nil: the stored rollup of a
// sealed window, or, on the node writing wi's partition, the live rollup of an open window.
func (e *Engine) windowSummary(ctx context.Context, wi metastore.WindowInfo) (*storage.Summary, error) {
	if wi.State != metastore.StateSealed {
		if !wi.Window.Merged() && wi.Window.Partition == e.Partition {
			return e.Store.LiveSummary(ctx, wi.Window)
		}
		return nil, nil
	}
	if wi.SealedVersion == 0 || wi.LastAppendVersion > wi.SealedVersion {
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

// minuteSplit splits the part of [start, end) inside wi into whole minutes [loM, hiM), which a
// rollup answers, and edges [lo, loM) and [hiM, hi), which are scanned. ok is false when no
// whole minute is inside.
func minuteSplit(wi metastore.WindowInfo, start, end time.Time) (lo, loM, hiM, hi time.Time, ok bool) {
	lo, hi = later(start, wi.Window.Start), earlier(end, wi.Window.End())
	loM = lo.Truncate(time.Minute)
	if loM.Before(lo) {
		loM = loM.Add(time.Minute)
	}
	hiM = hi.Truncate(time.Minute)
	return lo, loM, hiM, hi, loM.Before(hiM)
}

// summaryRowsIn returns the rows of s in minutes [loM, hiM) that match q's filters.
func summaryRowsIn(s *storage.Summary, q Query, loM, hiM time.Time) []storage.SummaryRow {
	lo, hi := loM.UnixMilli(), hiM.UnixMilli()
	var out []storage.SummaryRow
	for _, r := range matchSummary(s, q) {
		if r.MinuteMS >= lo && r.MinuteMS < hi {
			out = append(out, r)
		}
	}
	return out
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
