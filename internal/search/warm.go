// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

package search

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/lance-format/lance-go/index"

	"github.com/linuxmanju/claritynxt-observe/internal/metastore"
	"github.com/linuxmanju/claritynxt-observe/internal/model"
)

// DefaultPrewarmWindow is how far back the warmer preloads sealed windows' indexes.
const DefaultPrewarmWindow = 24 * time.Hour

// RunWarmer keeps the indexes of recently sealed windows (all tenants; in a cluster, the
// windows this node owns) in this node's index cache, so the first query over them doesn't fetch every index from
// object storage. Each window version is warmed once; newest windows first. window ≤ 0
// selects DefaultPrewarmWindow; a negative window disables warming.
func (e *Engine) RunWarmer(ctx context.Context, window, interval time.Duration) {
	if window < 0 {
		return
	}
	if window == 0 {
		window = DefaultPrewarmWindow
	}
	warmed := map[string]int64{} // window version → estimated index bytes loaded
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		n, err := e.warmOnce(ctx, window, warmed)
		if err != nil && ctx.Err() == nil {
			slog.Warn("index prewarm pass failed", "err", err)
		} else if n > 0 {
			slog.Info("indexes prewarmed", "windows", n)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// warmBytesPerRow estimates a window's indexes in memory (≈ 44 bytes per row on disk, measured).
const warmBytesPerRow = 100

func (e *Engine) warmOnce(ctx context.Context, window time.Duration, warmed map[string]int64) (int, error) {
	tenants, err := e.Meta.Tenants(ctx)
	if err != nil {
		return 0, err
	}
	now := time.Now()
	var todo []metastore.WindowInfo
	live := map[string]bool{}
	for _, tenant := range tenants {
		for _, sig := range []string{model.SignalLogs, model.SignalSpans} {
			ws, err := e.Meta.ListWindows(ctx, sig, tenant, now.Add(-window), now.Add(time.Hour))
			if err != nil {
				return 0, err
			}
			for _, wi := range ws {
				live[warmKey(wi)] = true
				if _, done := warmed[warmKey(wi)]; wi.State == metastore.StateSealed && !done && e.owns(wi) {
					todo = append(todo, wi)
				}
			}
		}
	}
	// Newest first: those are queried most.
	for i, j := 0, len(todo)-1; i < j; i, j = i+1, j-1 {
		todo[i], todo[j] = todo[j], todo[i]
	}
	var mu sync.Mutex
	n := 0
	// Stay within the index cache: windows that wouldn't fit are served without prewarming
	// (newest are kept). Windows that left the prewarm range no longer count.
	budget := int64(e.Store.IndexCacheBytes())
	var used int64
	for k, b := range warmed {
		if live[k] {
			used += b
		} else {
			delete(warmed, k)
		}
	}
	keep := todo[:0]
	for _, wi := range todo {
		est := max(wi.Rows, 1) * warmBytesPerRow
		if budget > 0 && used+est > budget {
			break
		}
		used += est
		keep = append(keep, wi)
	}
	todo = keep
	par := int(min(8, max(1, budget>>30))) // about one window in flight per GiB of cache
	err = e.forEachN(ctx, todo, par, func(_ int, wi metastore.WindowInfo) error {
		err := e.warmWindow(ctx, wi)
		mu.Lock()
		// Best effort, once per window version: a window whose prewarm fails (e.g. a Lance
		// error on an old index) is served cold rather than retried every pass.
		warmed[warmKey(wi)] = max(wi.Rows, 1) * warmBytesPerRow
		if err == nil {
			n++
		}
		mu.Unlock()
		if err != nil {
			slog.Debug("prewarm failed; the window is served without it", "window", wi.Window.Key(), "err", err)
		}
		return nil
	})
	return n, err
}

func warmKey(wi metastore.WindowInfo) string {
	return fmt.Sprintf("%s@%d", wi.Window.Key(), wi.SealedVersion)
}

// warmWindow loads every index of a window (FTS with positions, for phrases) into the
// session cache, and keeps an open handle for queries.
func (e *Engine) warmWindow(ctx context.Context, wi metastore.WindowInfo) error {
	// Copy to local disk first (if enabled), so the indexes warmed are the local copy's.
	if err := e.Store.FetchSealed(ctx, wi.Window, wi.SealedVersion); err != nil {
		slog.Warn("disk cache fill failed; serving from object storage", "err", err)
	}
	ds, release, err := e.open(ctx, wi)
	if err != nil {
		return err
	}
	defer release()
	e.fragmentsIn(ctx, ds, wi) // fragment time map, for newest-first slices
	idx, err := ds.ListIndices()
	if err != nil {
		return err
	}
	for _, ix := range idx {
		// Positions (for phrase queries) exist only in inverted (full-text) indexes.
		opts := index.PrewarmOptions{WithPosition: strings.EqualFold(ix.Type, "inverted")}
		if err := ds.PrewarmIndex(ctx, ix.Name, opts); err != nil {
			return fmt.Errorf("index %s: %w", ix.Name, err)
		}
	}
	return nil
}
