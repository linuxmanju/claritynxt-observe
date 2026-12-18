// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

// Package sealer compacts and indexes windows once they close (and re-seals windows
// that received late data).
package sealer

import (
	"context"
	"log/slog"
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
	Now           func() time.Time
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

// RunOnce seals every eligible window, compacts fragmented open windows, and returns how
// many windows were sealed.
func (s *Sealer) RunOnce(ctx context.Context) (int, error) {
	s.defaults()
	defer s.compactOpen(ctx)
	defer s.backfillSummaries(ctx)
	all, err := s.Meta.WindowsToSeal(ctx, s.Now().Add(-s.Grace))
	if err != nil {
		return 0, err
	}
	var todo []metastore.WindowInfo
	for _, wi := range all {
		if wi.Window.Partition == s.Partition {
			todo = append(todo, wi)
		}
	}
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
			st, err := s.Store.Seal(ctx, wi.Window)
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
	return sealed, ctx.Err()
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
