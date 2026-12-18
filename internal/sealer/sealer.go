// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

// Package sealer compacts and indexes windows once they close (and re-seals windows
// that received late data).
package sealer

import (
	"context"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/linuxmanju/claritynxt-observe/internal/metastore"
	"github.com/linuxmanju/claritynxt-observe/internal/storage"
)

// Sealer periodically seals closed windows.
type Sealer struct {
	Store       *storage.Store
	Meta        metastore.Metastore
	Interval    time.Duration // how often to look for work (default 30s)
	Grace       time.Duration // wait this long after a window ends before sealing (default 5m)
	Concurrency int           // windows sealed in parallel (default 2)
	// MaxOpenFragments triggers compaction of open windows above this many fragments
	// (default 64). Every group commit adds a fragment, so busy windows need this.
	MaxOpenFragments uint64
	// Partition limits sealing and compaction to windows of this partition: the node that
	// writes a partition also maintains it, so no two nodes touch the same dataset.
	Partition int
	// OpenIndexRows indexes open windows once this many rows aren't covered by the full-text
	// index (default 20 000; negative = only at seal), so recent data isn't brute-forced.
	OpenIndexRows int
	// MergeSpan folds each closed hour into the window of this length containing it (default
	// 6 h; negative = keep hourly windows), so long queries read a few datasets per partition.
	MergeSpan time.Duration
	// GarbageDelay is how long a folded hour's dataset is kept before deletion (default 10
	// min), for readers that still have it open.
	GarbageDelay time.Duration
	Now          func() time.Time

	catalogs map[string]string // last catalog written per tenant/signal (skip unchanged)
}

func (s *Sealer) defaults() {
	if s.Interval == 0 {
		s.Interval = 30 * time.Second
	}
	if s.Grace == 0 {
		s.Grace = 5 * time.Minute
	}
	if s.Concurrency == 0 {
		s.Concurrency = 2
	}
	if s.Now == nil {
		s.Now = time.Now
	}
	if s.MaxOpenFragments == 0 {
		s.MaxOpenFragments = 64
	}
	if s.OpenIndexRows == 0 {
		s.OpenIndexRows = 20_000
	}
	if s.MergeSpan == 0 {
		s.MergeSpan = 6 * time.Hour
	}
	if s.GarbageDelay == 0 {
		s.GarbageDelay = 10 * time.Minute
	}
}

// Run seals windows until ctx is done.
func (s *Sealer) Run(ctx context.Context) {
	s.defaults()
	t := time.NewTicker(s.Interval)
	defer t.Stop()
	for {
		if _, err := s.RunOnce(ctx); err != nil && ctx.Err() == nil {
			slog.Error("sealer pass failed", "err", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// RunOnce seals or folds every eligible window of this partition, deletes datasets whose
// deletion time has come, updates the partition's catalog files, backfills rollups and
// maintains open windows. It returns how many windows were sealed or folded.
func (s *Sealer) RunOnce(ctx context.Context) (int, error) {
	s.defaults()
	cutoff := s.Now().Add(-s.Grace)
	toSeal, err := s.Meta.WindowsToSeal(ctx, cutoff)
	if err != nil {
		return 0, err
	}
	var seal, fold []metastore.WindowInfo
	for _, wi := range toSeal {
		switch {
		case wi.Window.Partition != s.Partition:
		case s.MergeSpan > 0 && !wi.Window.Merged():
			fold = append(fold, wi)
		default:
			seal = append(seal, wi)
		}
	}
	if s.MergeSpan > 0 { // also hourly windows sealed before folding was enabled
		all, err := s.Meta.PartitionWindows(ctx, s.Partition)
		if err != nil {
			return 0, err
		}
		for _, wi := range all {
			if wi.State == metastore.StateSealed && !wi.Window.Merged() && !wi.Window.End().After(cutoff) {
				fold = append(fold, wi)
			}
		}
	}
	// Seals run in parallel and finish before any fold starts; folds run one at a time,
	// oldest first: a fold reads its destination's recorded state, so nothing else of this
	// partition may write the destination meanwhile.
	n := s.sealAll(ctx, seal)
	slices.SortFunc(fold, func(a, b metastore.WindowInfo) int { return a.Window.Start.Compare(b.Window.Start) })
	for _, wi := range fold {
		if ctx.Err() != nil {
			break
		}
		if err := s.fold(ctx, wi); err != nil {
			slog.Error("fold failed", "window", wi.Window.Key(), "err", err)
			continue
		}
		n++
	}
	s.collectGarbage(ctx)
	s.writeCatalogs(ctx)
	s.backfillSummaries(ctx)
	s.compactOpen(ctx)
	return n, ctx.Err()
}

func (s *Sealer) sealAll(ctx context.Context, todo []metastore.WindowInfo) int {
	sem := make(chan struct{}, s.Concurrency)
	var wg sync.WaitGroup
	var mu sync.Mutex
	sealed := 0
	for _, wi := range todo {
		if ctx.Err() != nil {
			break
		}
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			// A first seal rewrites the window in time order; re-seals (late data) are incremental.
			st, err := s.Store.SealWith(ctx, wi.Window, storage.SealOptions{Sort: wi.SealedVersion == 0})
			if err != nil {
				slog.Error("seal failed", "window", wi.Window.Key(), "err", err)
				return
			}
			if st.Summary != nil {
				if err := s.Meta.PutSummary(ctx, wi.Window, st.Version, st.Summary); err != nil {
					slog.Error("store summary failed", "window", wi.Window.Key(), "err", err) // queries scan instead
				}
			}
			if err := s.Meta.MarkSealed(ctx, wi.Window, st.Version, int64(st.Rows)); err != nil {
				slog.Error("mark sealed failed", "window", wi.Window.Key(), "err", err)
				return
			}
			slog.Info("window sealed", "window", wi.Window.Key(), "rows", st.Rows,
				"fragments", st.FragmentsBefore, "reindexed", st.Reindexed, "took", st.Duration.Round(time.Millisecond))
			mu.Lock()
			sealed++
			mu.Unlock()
		}()
	}
	wg.Wait()
	return sealed
}

// fold copies a closed hour into its longer window and records the swap.
func (s *Sealer) fold(ctx context.Context, wi metastore.WindowInfo) error {
	req := storage.FoldRequest{Src: wi.Window, SrcMin: wi.MinTS, SrcMax: wi.MaxTS, Span: s.MergeSpan}
	lookup := func(dst storage.Window) (storage.DstState, error) {
		ws, err := s.Meta.ListWindows(ctx, dst.Sig(), dst.Tenant, dst.Start, dst.End())
		if err != nil {
			return storage.DstState{}, err
		}
		for _, d := range ws {
			if d.Window != dst {
				continue
			}
			st := storage.DstState{Exists: true, Recorded: max(d.LastAppendVersion, d.SealedVersion), Min: d.MinTS, Max: d.MaxTS}
			if d.State == metastore.StateSealed && dst.Sig() == "logs" { // rollup matches the data
				if st.Summary, err = s.Meta.Summary(ctx, dst, d.SealedVersion); err != nil {
					return st, err
				}
			}
			return st, nil
		}
		return storage.DstState{}, nil
	}
	var res storage.FoldResult
	commit := func(r storage.FoldResult) error {
		res = r
		return s.Meta.FoldWindow(ctx, wi.Window,
			metastore.WindowInfo{Window: r.Dst, Rows: int64(r.Rows), MinTS: r.Min, MaxTS: r.Max, SealedVersion: r.Version},
			r.Summary, metastore.Garbage{URI: s.Store.URI(wi.Window), Partition: s.Partition, After: s.Now().Add(s.GarbageDelay)})
	}
	if err := s.Store.Fold(ctx, req, lookup, commit); err != nil {
		return err
	}
	slog.Info("window folded", "window", wi.Window.Key(), "into", res.Dst.Key(), "rows", res.SrcRows,
		"total_rows", res.Rows, "took", res.Duration.Round(time.Millisecond))
	return nil
}

// collectGarbage deletes datasets of this partition whose deletion time has come.
func (s *Sealer) collectGarbage(ctx context.Context) {
	due, err := s.Meta.DueGarbage(ctx, s.Partition, s.Now())
	if err != nil {
		slog.Error("list garbage failed", "err", err)
		return
	}
	for _, uri := range due {
		if err := s.Store.DeleteDataset(ctx, uri); err != nil {
			slog.Error("delete folded dataset failed", "uri", uri, "err", err)
			continue
		}
		if err := s.Meta.RemoveGarbage(ctx, uri); err != nil {
			slog.Error("forget deleted dataset failed", "uri", uri, "err", err)
		}
	}
}

// writeCatalogs publishes, per tenant and signal, the datasets this partition currently
// has (see storage.Catalog): external readers (pylance, DuckDB, Spark) use it to read
// exactly the live datasets, never a folded hour twice.
func (s *Sealer) writeCatalogs(ctx context.Context) {
	ws, err := s.Meta.PartitionWindows(ctx, s.Partition)
	if err != nil {
		slog.Error("list windows for catalog failed", "err", err)
		return
	}
	by := map[string][]storage.CatalogEntry{}
	for _, wi := range ws {
		k := wi.Window.Tenant + "/" + wi.Window.Sig()
		by[k] = append(by[k], storage.CatalogEntry{Path: s.Store.RelPath(wi.Window), Start: wi.Window.Start,
			End: wi.Window.End(), State: string(wi.State), Rows: wi.Rows, MinTS: wi.MinTS, MaxTS: wi.MaxTS})
	}
	if s.catalogs == nil {
		s.catalogs = map[string]string{}
	}
	for k := range s.catalogs { // tenants/signals with no windows left get an empty catalog
		if _, ok := by[k]; !ok {
			by[k] = nil
		}
	}
	for k, entries := range by {
		tenant, signal, _ := strings.Cut(k, "/")
		c := storage.Catalog{Tenant: tenant, Signal: signal, Partition: s.Partition, Datasets: entries}
		body, err := c.Encode()
		if err != nil {
			continue
		}
		if s.catalogs[k] == string(body) {
			continue
		}
		if err := s.Store.WriteCatalog(ctx, c); err != nil {
			slog.Error("write catalog failed", "tenant", tenant, "signal", signal, "err", err)
			continue
		}
		s.catalogs[k] = string(body)
	}
}

// backfillSummaries computes rollups for sealed windows that lack one (sealed by a release
// without rollups). Queries scan those windows meanwhile. Failures are logged, not fatal.
func (s *Sealer) backfillSummaries(ctx context.Context) {
	todo, err := s.Meta.SealedWithoutSummary(ctx, s.Partition)
	if err != nil {
		slog.Error("list windows without summary failed", "err", err)
		return
	}
	sem := make(chan struct{}, s.Concurrency)
	var wg sync.WaitGroup
	for _, wi := range todo {
		if ctx.Err() != nil {
			break
		}
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			b, err := s.Store.Summarize(ctx, wi.Window, wi.SealedVersion)
			if err == nil && b != nil {
				err = s.Meta.PutSummary(ctx, wi.Window, wi.SealedVersion, b)
			}
			if err != nil {
				slog.Error("summary backfill failed", "window", wi.Window.Key(), "err", err)
				return
			}
			if b != nil {
				slog.Info("summary backfilled", "window", wi.Window.Key())
			}
		}()
	}
	wg.Wait()
}

// compactOpen merges small fragments in open windows. Failures are logged, not fatal.
func (s *Sealer) compactOpen(ctx context.Context) {
	open, err := s.Meta.OpenWindows(ctx)
	if err != nil {
		slog.Error("list open windows failed", "err", err)
		return
	}
	cutoff := s.Now().Add(-s.Grace)
	var mine []storage.Window
	for _, wi := range open {
		if wi.Window.Partition == s.Partition {
			mine = append(mine, wi.Window)
			s.Store.EnsureTail(wi.Window) // ready before queries need it (e.g. after a restart)
		}
	}
	s.Store.PruneTails(mine)
	for _, wi := range open {
		if ctx.Err() != nil {
			return
		}
		if wi.Window.Partition != s.Partition {
			continue
		}
		if !wi.Window.End().After(cutoff) {
			continue // about to be sealed; the seal compacts it anyway
		}
		start := time.Now()
		before, after, err := s.Store.CompactIfFragmented(ctx, wi.Window, s.MaxOpenFragments)
		switch {
		case err != nil:
			slog.Error("open-window compaction failed", "window", wi.Window.Key(), "err", err)
		case after < before:
			slog.Info("open window compacted", "window", wi.Window.Key(), "fragments_before", before,
				"fragments_after", after, "took", time.Since(start).Round(time.Millisecond))
		}
		if s.OpenIndexRows < 0 || ctx.Err() != nil {
			continue
		}
		st, err := s.Store.IndexOpen(ctx, wi.Window, uint64(s.OpenIndexRows))
		if err != nil {
			slog.Error("open-window indexing failed", "window", wi.Window.Key(), "err", err)
			continue
		}
		if !st.Built {
			continue
		}
		// Record the new version so query handles (reused while >= the recorded version) see it.
		if err := s.Meta.RecordAppend(ctx, wi.Window, 0, wi.MinTS, wi.MaxTS, st.Version); err != nil {
			slog.Error("record open-window index failed", "window", wi.Window.Key(), "err", err)
		}
		slog.Info("open window indexed", "window", wi.Window.Key(), "rows_indexed", st.Unindexed,
			"took", st.Duration.Round(time.Millisecond))
	}
}
