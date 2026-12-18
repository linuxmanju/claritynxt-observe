// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

package search

import (
	"context"
	"fmt"
	"sync"
	"time"

	lance "github.com/lance-format/lance-go"

	"github.com/linuxmanju/claritynxt-observe/internal/metastore"
	"github.com/linuxmanju/claritynxt-observe/internal/storage"
)

// Sealed windows are written in time order in fragments of storage.SortedFragmentRows, so a
// newest-first time slice lies in one or two fragments. Restricting the slice's scan to them
// spares evaluating the time filter over the whole (multi-hour) window. The time filter still
// applies, so fragments with mixed times (late data) only cost efficiency, never correctness.

const maxCachedFragmentMaps = 4096

type fragmentCache struct {
	mu sync.Mutex
	m  map[string][]storage.FragmentSpan // window key @ sealed version
}

// fragmentsIn returns, for a window being read through ds, a function giving the scan
// options that restrict a time slice [a, b) to the fragments holding rows of it (none when
// that doesn't prune), and whether any fragment does. Only sealed windows are mapped: their
// fragments don't change.
func (e *Engine) fragmentsIn(ctx context.Context, ds *lance.Dataset, wi metastore.WindowInfo) func(a, b time.Time) ([]lance.ScanOption, bool) {
	all := func(time.Time, time.Time) ([]lance.ScanOption, bool) { return nil, true }
	if wi.State != metastore.StateSealed || wi.SealedVersion == 0 || wi.LastAppendVersion > wi.SealedVersion {
		return all
	}
	key := fmt.Sprintf("%s@%d", wi.Window.Key(), wi.SealedVersion)
	c := &e.fragments
	c.mu.Lock()
	spans, ok := c.m[key]
	c.mu.Unlock()
	if !ok {
		var err error
		if spans, err = storage.FragmentSpans(ctx, ds); err != nil {
			return all
		}
		c.mu.Lock()
		if c.m == nil || len(c.m) >= maxCachedFragmentMaps {
			c.m = map[string][]storage.FragmentSpan{}
		}
		c.m[key] = spans
		c.mu.Unlock()
	}
	if len(spans) < 2 {
		return all
	}
	return func(a, b time.Time) ([]lance.ScanOption, bool) {
		lo, hi := a.UnixMicro(), b.UnixMicro() // [lo, hi)
		var ids []uint64
		for _, s := range spans {
			if s.Max >= lo && s.Min < hi {
				ids = append(ids, s.ID)
			}
		}
		switch {
		case len(ids) == 0:
			return nil, false
		case len(ids) == len(spans):
			return nil, true
		}
		return []lance.ScanOption{lance.WithFragmentIDs(ids...)}, true
	}
}

// FragmentMapsCached returns how many windows have a cached fragment map with more than one
// fragment (for tests).
func FragmentMapsCached(e *Engine) int {
	e.fragments.mu.Lock()
	defer e.fragments.mu.Unlock()
	n := 0
	for _, spans := range e.fragments.m {
		if len(spans) > 1 {
			n++
		}
	}
	return n
}
