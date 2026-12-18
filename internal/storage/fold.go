// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	lance "github.com/lance-format/lance-go"
	"github.com/lance-format/lance-go/compaction"
	"github.com/lance-format/lance-go/index"

	"github.com/linuxmanju/claritynxt-observe/internal/model"
)

// Folding: the writer of a partition copies each closed hour into the longer window (e.g.
// 6 h) of the same partition that contains it, so a query over a day reads a few datasets
// per partition instead of 24. Rows are written in time order. Afterwards, appends for that
// hour (late data) go to the longer window: see route. Only the partition's writer folds and
// appends, under the same per-window locks, so no append can be lost or duplicated.

// router maps folded hourly windows to the longer window they were folded into. Only hours
// actually folded are routed: the open hours of a span keep their own datasets.
type router struct {
	mu     sync.RWMutex
	folded map[Window]Window // hourly window → destination
}

// SetFolded loads the folded hours of this node's partition (from the metastore at start),
// so appends for them go to their longer window.
func (s *Store) SetFolded(folded map[Window]Window) {
	s.route.mu.Lock()
	defer s.route.mu.Unlock()
	s.route.folded = make(map[Window]Window, len(folded))
	for h, d := range folded {
		s.route.folded[h] = d
	}
}

func (s *Store) addFolded(h, d Window) {
	s.route.mu.Lock()
	defer s.route.mu.Unlock()
	if s.route.folded == nil {
		s.route.folded = map[Window]Window{}
	}
	s.route.folded[h] = d
}

// Route returns the window an append for w goes to: the longer window w's hour was folded
// into, or w itself.
func (s *Store) Route(w Window) Window {
	if w.Merged() {
		return w
	}
	k := w
	k.Signal = w.Sig()
	k.Start = w.Start.UTC()
	s.route.mu.RLock()
	defer s.route.mu.RUnlock()
	if d, ok := s.route.folded[k]; ok {
		return d
	}
	return w
}

// SpanFor returns the longer window of length span containing hourly window w (aligned to
// UTC multiples of span: 00/06/12/18 h for 6 h).
func SpanFor(w Window, span time.Duration) Window {
	d := w.WithSpan(span)
	d.Start = w.Start.UTC().Truncate(span)
	return d
}

// FoldRequest describes one fold.
type FoldRequest struct {
	Src    Window
	SrcMin time.Time // the source's data time range (from the metastore)
	SrcMax time.Time
	Span   time.Duration
}

// DstState is what the metastore records about the destination; Fold reads it while holding
// the destination's lock, when every committed append to it has been recorded.
type DstState struct {
	Exists   bool   // the metastore has the destination window
	Recorded uint64 // its highest recorded version (max of last append and sealed)
	Min, Max time.Time
	Summary  []byte // its rollup at that version (nil = recompute)
}

// FoldResult is what the caller records (in the metastore) to complete a fold.
type FoldResult struct {
	Dst      Window
	Version  uint64 // destination version holding the folded rows, indexed
	Rows     uint64 // destination total rows
	SrcRows  uint64
	Min, Max time.Time // destination data time range
	Summary  []byte    // destination rollup (logs only)
	Duration time.Duration
}

// Fold copies src (sorted by time) into the longer window containing it and calls commit
// (which must record the fold durably) while still holding both windows' locks; only then do
// appends for src's hour start going to the destination. If an earlier attempt crashed
// before commit, the destination is first rolled back to its last recorded version: all
// other writes to it are recorded, so newer versions can only come from that attempt.
func (s *Store) Fold(ctx context.Context, r FoldRequest, lookup func(dst Window) (DstState, error), commit func(FoldResult) error) error {
	start := time.Now()
	if r.Src.Merged() {
		return fmt.Errorf("storage: fold: %s is not an hourly window", r.Src.Key())
	}
	dst := SpanFor(r.Src, r.Span)
	unlockSrc := s.lock(r.Src)
	defer unlockSrc()
	unlockDst := s.lock(dst)
	defer unlockDst()
	st, err := lookup(dst)
	if err != nil {
		return fmt.Errorf("storage: fold %s: %w", r.Src.Key(), err)
	}

	src, err := s.Open(ctx, r.Src)
	if err != nil {
		return fmt.Errorf("storage: fold %s: open: %w", r.Src.Key(), err)
	}
	defer src.Close()
	res := FoldResult{Dst: dst}
	if res.SrcRows, err = src.CountRows(ctx); err != nil {
		return err
	}
	var srcSum *Summary
	if r.Src.Sig() == model.SignalLogs {
		if srcSum, err = computeSummary(ctx, src); err != nil {
			return err
		}
	}

	// Recover from a crashed attempt, then append (or create) the sorted rows.
	mode := lance.WriteModeAppend
	switch existing, err := s.Open(ctx, dst); {
	case errors.Is(err, lance.ErrNotFound):
		mode = lance.WriteModeCreate
	case err != nil:
		return fmt.Errorf("storage: fold %s: open destination: %w", dst.Key(), err)
	default:
		latest, verr := existing.Version()
		if verr == nil && !st.Exists {
			mode = lance.WriteModeOverwrite // never recorded: all of it is from a crashed attempt
		} else if verr == nil && latest > st.Recorded {
			var restored *lance.Dataset
			restored, verr = existing.Restore(ctx, st.Recorded)
			if restored != nil {
				restored.Close()
			}
		}
		existing.Close()
		if verr != nil {
			return fmt.Errorf("storage: fold %s: recover destination: %w", dst.Key(), verr)
		}
	}
	ds, err := s.writeSorted(ctx, src, dst.URI(s.opts.Root), mode)
	if err != nil {
		return fmt.Errorf("storage: fold %s into %s: %w", r.Src.Key(), dst.Key(), err)
	}
	defer func() { ds.Close() }()
	if ds, err = s.ensureIndexes(ctx, ds, dst, mode != lance.WriteModeAppend); err != nil {
		return fmt.Errorf("storage: fold %s: index: %w", dst.Key(), err)
	}
	if res.Version, err = ds.Version(); err != nil {
		return err
	}
	if res.Rows, err = ds.CountRows(ctx); err != nil {
		return err
	}
	res.Min, res.Max = r.SrcMin, r.SrcMax
	if mode == lance.WriteModeAppend {
		res.Min, res.Max = earlierNonZero(st.Min, r.SrcMin), laterTime(st.Max, r.SrcMax)
	}
	if srcSum != nil {
		var sum *Summary
		switch {
		case mode != lance.WriteModeAppend:
			sum = srcSum
		case st.Summary != nil:
			prev, err := DecodeSummary(st.Summary)
			if err != nil {
				return err
			}
			sum = MergeSummaries(prev, srcSum)
		default:
			if sum, err = computeSummary(ctx, ds); err != nil {
				return err
			}
		}
		if res.Summary, err = sum.Encode(); err != nil {
			return err
		}
	}
	res.Duration = time.Since(start)
	if err := commit(res); err != nil {
		return err
	}
	// Each fold adds versions (append + index update); drop those past the grace period, as
	// seals do, so superseded index files and manifests don't accumulate on object storage.
	if _, err := ds.CleanupOldVersions(ctx, compaction.CleanupOldVersionsOptions{OlderThan: s.opts.CleanupGrace}); err != nil {
		slog.Warn("fold: cleanup of old versions failed", "window", dst.Key(), "err", err)
	}
	k := r.Src
	k.Signal, k.Start = r.Src.Sig(), r.Src.Start.UTC()
	s.addFolded(k, dst)
	s.dropLive(r.Src)
	return nil
}

// Windows are written in time order, and folds merge their index, only if they fit the memory
// budget (Options.SortMaxRows):
// sorting happens in memory, so larger windows are copied in arrival order instead (for live
// data already close to time order). Queries don't depend on the order: newest-first slices
// use each fragment's time range.
const defaultSortMaxRows = 1 << 20

func (s *Store) sortMaxRows() uint64 {
	if s.opts.SortMaxRows > 0 {
		return s.opts.SortMaxRows
	}
	return defaultSortMaxRows
}

// writeSorted writes all rows of src to uri with the given mode, in time order unless src has
// more than MaxSortRows rows.
func (s *Store) writeSorted(ctx context.Context, src *lance.Dataset, uri string, mode lance.WriteMode) (*lance.Dataset, error) {
	var scanOpts []lance.ScanOption
	if n, err := src.CountRows(ctx); err == nil && n <= s.sortMaxRows() {
		scanOpts = append(scanOpts, lance.WithOrderBy(lance.Ordering{Column: model.ColTimestamp, Direction: lance.Ascending}))
	}
	sc, err := src.Scan(scanOpts...)
	if err != nil {
		return nil, err
	}
	defer sc.Close()
	rr, err := sc.ToArrowReader(ctx)
	if err != nil {
		return nil, err
	}
	defer rr.Release()
	opts := append(s.storageOpt(), lance.WithWriteMode(mode),
		lance.WithWriteParams(lance.WriteParams{DataStorageVersion: DataStorageVersion, MaxRowsPerFile: SortedFragmentRows}))
	return lance.Write(ctx, uri, rr, opts...)
}

// ensureIndexes creates the window's indexes (fresh = no indexes yet) or folds new
// fragments into them, returning the newest dataset.
func (s *Store) ensureIndexes(ctx context.Context, ds *lance.Dataset, w Window, fresh bool) (*lance.Dataset, error) {
	have := map[string]bool{}
	if !fresh {
		existing, err := ds.ListIndices()
		if err != nil {
			return ds, err
		}
		for _, ix := range existing {
			have[ix.Name] = true
		}
	}
	swap := func(nu *lance.Dataset) {
		if nu != nil && nu != ds {
			ds.Close()
			ds = nu
		}
	}
	created := false
	for _, spec := range IndexesFor(w.Sig()) {
		if have[spec.Name] {
			continue
		}
		var params json.RawMessage
		if spec.Params != "" {
			params = json.RawMessage(spec.Params)
		}
		nu, err := ds.CreateScalarIndex(ctx, spec.Column, spec.Type, params, index.ScalarOptions{},
			lance.WithIndexName(spec.Name), lance.WithIndexReplace(true))
		if err != nil {
			return ds, fmt.Errorf("%s: %w", spec.Name, err)
		}
		swap(nu)
		created = true
	}
	if len(have) > 0 || !created {
		// Merge the new rows into the window's index while the window fits the memory
		// budget (one index segment: fastest search). Beyond it, append a delta segment, so
		// memory stays bounded by one fold rather than by the whole (growing) window.
		var opts *compaction.OptimizeOptions
		if rows, err := ds.CountRows(ctx); err == nil && rows > s.sortMaxRows() {
			opts = &compaction.OptimizeOptions{NumIndicesToMerge: compaction.Some(uint64(0))}
		}
		nu, err := ds.OptimizeIndices(ctx, opts)
		if err != nil {
			return ds, err
		}
		swap(nu)
	}
	return ds, nil
}

// MergeSummaries adds two rollups.
func MergeSummaries(a, b *Summary) *Summary {
	counts := map[summaryKey]int64{}
	for _, s := range []*Summary{a, b} {
		for _, r := range s.Rows {
			counts[summaryKey{r.MinuteMS, r.Service, r.Severity}] += r.Count
		}
	}
	out := &Summary{Rows: make([]SummaryRow, 0, len(counts))}
	for k, n := range counts {
		out.Rows = append(out.Rows, SummaryRow{k.minute, k.service, k.severity, n})
	}
	return out
}

// DeleteDataset removes a dataset (all its files) from storage. Missing is not an error.
func (s *Store) DeleteDataset(ctx context.Context, uri string) error {
	s.handles.retireKey(uri)
	if !strings.Contains(uri, "://") {
		return removeAll(uri)
	}
	if !strings.HasPrefix(uri, "s3://") {
		return fmt.Errorf("storage: delete %s: unsupported scheme", uri)
	}
	c, err := s.objectClient(ctx)
	if err != nil {
		return err
	}
	return c.deletePrefix(ctx, uri)
}

func earlierNonZero(a, b time.Time) time.Time {
	switch {
	case a.IsZero():
		return b
	case b.IsZero() || a.Before(b):
		return a
	}
	return b
}

func laterTime(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}
