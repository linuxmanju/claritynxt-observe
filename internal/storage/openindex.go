// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

package storage

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	lance "github.com/lance-format/lance-go"
	"github.com/lance-format/lance-go/index"
)

// OpenIndexStats reports an IndexOpen call.
type OpenIndexStats struct {
	Unindexed uint64 // rows not covered by the full-text index before the call
	Built     bool   // indexes were created or updated
	Version   uint64 // dataset version after the update (when Built)
	Duration  time.Duration
}

// IndexOpen keeps an open (still written) window searchable through its indexes: once at
// least minRows rows are not covered by the full-text index, it creates the window's indexes
// or folds the new fragments into them (OptimizeIndices). Without it, everything written to
// the current hour is searched by brute force until the hour is sealed.
//
// It doesn't take the window's write lock: Lance commits an index update and concurrent
// appends without conflict (appended fragments simply stay unindexed until the next call).
// Callers must not run it concurrently with compaction or sealing of the same window (the
// sealer runs them one after another).
func (s *Store) IndexOpen(ctx context.Context, w Window, minRows uint64) (OpenIndexStats, error) {
	ds, err := s.Open(ctx, w)
	if err != nil {
		return OpenIndexStats{}, err
	}
	defer func() { ds.Close() }()
	var st OpenIndexStats
	ds, st, err = s.indexOpenDataset(ctx, ds, w, minRows)
	if err == nil {
		s.tailIndexOpen(ctx, w, minRows)
	}
	return st, err
}

// indexOpenDataset is IndexOpen on an open dataset; it returns the newest dataset handle
// (the caller closes it).
func (s *Store) indexOpenDataset(ctx context.Context, ds *lance.Dataset, w Window, minRows uint64) (*lance.Dataset, OpenIndexStats, error) {
	start := time.Now()
	var st OpenIndexStats
	existing, err := ds.ListIndices()
	if err != nil {
		return ds, st, err
	}
	have := map[string]bool{}
	for _, ix := range existing {
		have[ix.Name] = true
	}
	specs := IndexesFor(w.Sig())
	if have[specs[0].Name] {
		raw, err := ds.IndexStatistics(specs[0].Name)
		if err != nil {
			return ds, st, err
		}
		var stats struct {
			Unindexed uint64 `json:"num_unindexed_rows"`
		}
		if err := json.Unmarshal(raw, &stats); err != nil {
			return ds, st, fmt.Errorf("index statistics: %w", err)
		}
		st.Unindexed = stats.Unindexed
	} else {
		if st.Unindexed, err = ds.CountRows(ctx); err != nil {
			return ds, st, err
		}
	}
	if st.Unindexed < max(minRows, 1) {
		return ds, st, nil
	}
	swap := func(nu *lance.Dataset) {
		if nu != nil && nu != ds {
			ds.Close()
			ds = nu
		}
	}
	missing := false
	for _, spec := range specs {
		if have[spec.Name] {
			continue
		}
		missing = true
		var params json.RawMessage
		if spec.Params != "" {
			params = json.RawMessage(spec.Params)
		}
		nu, err := ds.CreateScalarIndex(ctx, spec.Column, spec.Type, params, index.ScalarOptions{},
			lance.WithIndexName(spec.Name), lance.WithIndexReplace(true))
		if err != nil {
			return ds, st, fmt.Errorf("storage: index open %s: %s: %w", w.Key(), spec.Name, err)
		}
		swap(nu)
	}
	if !missing || len(existing) > 0 {
		nu, err := ds.OptimizeIndices(ctx, nil)
		if err != nil {
			return ds, st, fmt.Errorf("storage: index open %s: optimize: %w", w.Key(), err)
		}
		swap(nu)
	}
	if st.Version, err = ds.Version(); err != nil {
		return ds, st, err
	}
	st.Built, st.Duration = true, time.Since(start)
	return ds, st, nil
}
