// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

package storage

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	lance "github.com/lance-format/lance-go"

	"github.com/linuxmanju/claritynxt-observe/internal/model"
)

// The node writing a partition keeps two things for its open (hourly) logs windows:
//
//   - a live rollup: per-minute counts by service × severity, updated with every committed
//     append, so counts over the current hour need no scan;
//   - a hot tail: a local copy of the window (TailDir), appended with the same records right
//     after each commit to object storage, so queries on the newest data read local disk.
//     Object storage stays the durable copy: appends are acknowledged after the S3 commit.
//
// Both are exact only if this store saw every append: it created the window, or rebuilt the
// rollup / copy from the dataset while holding the window's lock. Otherwise they're unused.

type liveWindow struct {
	sum     map[summaryKey]int64
	sumOK   bool
	tail    string // local dataset path ("" = no copy)
	tailOK  bool
	tailRow uint64 // rows in the local copy
	tailVer uint64 // its latest version
	syncing bool   // a copy rebuild is running
}

type liveState struct {
	mu sync.Mutex
	m  map[Window]*liveWindow
}

func liveKey(w Window) Window {
	w.Signal, w.Start = w.Sig(), w.Start.UTC()
	return w
}

// liveFor returns w's entry, creating it; the caller holds w's lock.
func (s *Store) liveFor(w Window) *liveWindow {
	s.live.mu.Lock()
	defer s.live.mu.Unlock()
	if s.live.m == nil {
		s.live.m = map[Window]*liveWindow{}
	}
	k := liveKey(w)
	lw := s.live.m[k]
	if lw == nil {
		lw = &liveWindow{}
		s.live.m[k] = lw
	}
	return lw
}

// dropLive forgets w's live state and deletes its hot tail (after a seal or fold).
func (s *Store) dropLive(w Window) {
	s.live.mu.Lock()
	lw := s.live.m[liveKey(w)]
	delete(s.live.m, liveKey(w))
	s.live.mu.Unlock()
	if lw != nil && lw.tail != "" {
		s.handles.retireKey("tail:" + lw.tail)
		time.AfterFunc(evictDelay, func() { os.RemoveAll(lw.tail) })
	}
}

// tracksLive reports whether w gets a live rollup and hot tail.
func (s *Store) tracksLive(w Window) bool { return w.Sig() == model.SignalLogs && !w.Merged() }

// afterAppend updates w's live state after records were committed at version v (under w's
// lock). created: this append created the dataset (so the store saw every row).
func (s *Store) afterAppend(ctx context.Context, w Window, records []model.Record, created bool) {
	if !s.tracksLive(w) {
		return
	}
	lw := s.liveFor(w)
	if created {
		lw.sum, lw.sumOK = map[summaryKey]int64{}, true
	}
	if lw.sumOK {
		for i := range records {
			r := &records[i]
			lw.sum[summaryKey{r.Timestamp.UnixMilli() / 60_000 * 60_000, r.Service, r.Severity}]++
		}
	}
	if s.opts.TailDir == "" {
		return
	}
	if created {
		lw.tail = filepath.Join(s.opts.TailDir, filepath.FromSlash(strings.TrimPrefix(w.URI(""), "/")))
		os.RemoveAll(lw.tail)
		lw.tailOK, lw.tailRow = true, 0
	}
	if !lw.tailOK {
		return
	}
	rr, err := model.NewReader(records, 0)
	if err == nil {
		var ds *lance.Dataset
		ds, err = lance.Write(ctx, lw.tail, rr, lance.WithWriteMode(lance.WriteModeAppend),
			lance.WithWriteParams(lance.WriteParams{DataStorageVersion: DataStorageVersion}))
		rr.Release()
		if err == nil {
			lw.tailVer, err = ds.Version()
			ds.Close()
		}
	}
	if err != nil {
		slog.Warn("hot tail append failed; serving the window from object storage", "window", w.Key(), "err", err)
		lw.tailOK = false
		return
	}
	lw.tailRow += uint64(len(records))
}

// LiveSummary returns the exact rollup of open window w, rebuilding it from the dataset (under
// w's lock) if this store didn't see every append. It returns nil for windows it doesn't
// track. Call it only on the node writing w's partition: elsewhere it can't stay current.
func (s *Store) LiveSummary(ctx context.Context, w Window) (*Summary, error) {
	if !s.tracksLive(w) {
		return nil, nil
	}
	unlock := s.lock(w)
	defer unlock()
	lw := s.liveFor(w)
	if !lw.sumOK {
		ds, err := s.Open(ctx, w)
		if errors.Is(err, lance.ErrNotFound) {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		sum, err := computeSummary(ctx, ds)
		ds.Close()
		if err != nil {
			return nil, err
		}
		lw.sum, lw.sumOK = map[summaryKey]int64{}, true
		for _, r := range sum.Rows {
			lw.sum[summaryKey{r.MinuteMS, r.Service, r.Severity}] = r.Count
		}
	}
	out := &Summary{Rows: make([]SummaryRow, 0, len(lw.sum))}
	for k, n := range lw.sum {
		out.Rows = append(out.Rows, SummaryRow{k.minute, k.service, k.severity, n})
	}
	return out, nil
}

// AcquireTail returns a read handle on w's hot tail if it holds at least minRows rows (the
// rows the metastore has recorded: every recorded append is in the copy). Otherwise it
// returns nil, and starts rebuilding the copy from object storage in the background.
func (s *Store) AcquireTail(ctx context.Context, w Window, minRows int64) (*lance.Dataset, func(), error) {
	if s.opts.TailDir == "" || !s.tracksLive(w) {
		return nil, nil, nil
	}
	lw := s.liveFor(w)
	unlock := s.lock(w)
	ok, path, ver, rows := lw.tailOK, lw.tail, lw.tailVer, lw.tailRow
	if !ok && !lw.syncing {
		lw.syncing = true
		go s.rebuildTail(w)
	}
	unlock()
	if !ok || rows < uint64(max(minRows, 0)) {
		return nil, nil, nil
	}
	return s.acquire(ctx, "tail:"+path, ver, func() (*lance.Dataset, error) {
		return lance.Open(ctx, path, lance.WithSession(s.session))
	})
}

// EnsureTail starts rebuilding w's hot tail in the background if this store has no complete
// copy (e.g. after a restart). The writer calls it for its open windows on every sealer pass,
// so tails are ready before queries need them.
func (s *Store) EnsureTail(w Window) {
	if s.opts.TailDir == "" || !s.tracksLive(w) {
		return
	}
	lw := s.liveFor(w)
	unlock := s.lock(w)
	defer unlock()
	if !lw.tailOK && !lw.syncing {
		lw.syncing = true
		go s.rebuildTail(w)
	}
}

// PruneTails deletes hot tails of windows that aren't in open (closed, folded or sealed
// hours), e.g. left over from before a restart.
func (s *Store) PruneTails(open []Window) {
	if s.opts.TailDir == "" {
		return
	}
	keep := map[string]bool{}
	for _, w := range open {
		keep[filepath.Join(s.opts.TailDir, filepath.FromSlash(strings.TrimPrefix(w.URI(""), "/")))] = true
	}
	matches, _ := filepath.Glob(filepath.Join(s.opts.TailDir, "*", "*", "*.lance"))
	for _, p := range matches {
		if !keep[p] {
			os.RemoveAll(p)
			os.Remove(filepath.Dir(p)) // the hour directory, if now empty
		}
	}
}

// rebuildTail copies w from object storage to the tail directory while holding w's lock
// (appends wait). On S3 it copies the dataset's files, so the copy arrives with its indexes;
// elsewhere it rewrites the rows.
func (s *Store) rebuildTail(w Window) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	unlock := s.lock(w)
	defer unlock()
	lw := s.liveFor(w)
	defer func() { lw.syncing = false }()
	path := filepath.Join(s.opts.TailDir, filepath.FromSlash(strings.TrimPrefix(w.URI(""), "/")))
	os.RemoveAll(path)
	start := time.Now()
	var ds *lance.Dataset
	var err error
	if strings.HasPrefix(s.opts.Root, "s3://") {
		ds, err = s.copyTail(ctx, w, path)
	} else {
		ds, err = s.rewriteTail(ctx, w, path)
	}
	if err != nil {
		os.RemoveAll(path)
		if !errors.Is(err, lance.ErrNotFound) {
			slog.Warn("hot tail rebuild failed; serving the window from object storage", "window", w.Key(), "err", err)
		}
		return
	}
	defer ds.Close()
	rows, err1 := ds.CountRows(ctx)
	ver, err2 := ds.Version()
	if err1 != nil || err2 != nil {
		return
	}
	lw.tail, lw.tailOK, lw.tailRow, lw.tailVer = path, true, rows, ver
	slog.Info("hot tail rebuilt", "window", w.Key(), "rows", rows, "took", time.Since(start).Round(time.Millisecond))
}

// copyTail downloads w's files (data and indexes) into path.
func (s *Store) copyTail(ctx context.Context, w Window, path string) (*lance.Dataset, error) {
	o, err := s.objectClient(ctx)
	if err != nil {
		return nil, err
	}
	tmp := path + ".tmp"
	os.RemoveAll(tmp)
	if err := o.downloadPrefix(ctx, s.URI(w), tmp); err != nil {
		os.RemoveAll(tmp)
		return nil, err
	}
	if err := os.Rename(tmp, path); err != nil {
		return nil, err
	}
	return lance.Open(ctx, path, lance.WithSession(s.session))
}

// rewriteTail writes w's rows into a new dataset at path (local roots, tests).
func (s *Store) rewriteTail(ctx context.Context, w Window, path string) (*lance.Dataset, error) {
	src, err := s.Open(ctx, w)
	if err != nil {
		return nil, err
	}
	defer src.Close()
	sc, err := src.Scan()
	if err != nil {
		return nil, err
	}
	defer sc.Close()
	rr, err := sc.ToArrowReader(ctx)
	if err != nil {
		return nil, err
	}
	defer rr.Release()
	return lance.Write(ctx, path, rr, lance.WithWriteMode(lance.WriteModeCreate),
		lance.WithWriteParams(lance.WriteParams{DataStorageVersion: DataStorageVersion}))
}

// tailIndexOpen indexes w's hot tail like IndexOpen does the durable copy.
func (s *Store) tailIndexOpen(ctx context.Context, w Window, minRows uint64) {
	s.live.mu.Lock()
	lw := s.live.m[liveKey(w)]
	s.live.mu.Unlock()
	if lw == nil {
		return
	}
	unlock := s.lock(w) // the tail's fields change with appends, under this lock
	ok, path := lw.tailOK, lw.tail
	unlock()
	if !ok || path == "" {
		return
	}
	ds, err := lance.Open(ctx, path, lance.WithSession(s.session))
	if err != nil {
		return
	}
	defer func() { ds.Close() }()
	var st OpenIndexStats
	if ds, st, err = s.indexOpenDataset(ctx, ds, w, minRows); err != nil {
		slog.Warn("hot tail indexing failed", "window", w.Key(), "err", err)
		return
	}
	if st.Built {
		// Later appends see the indexed version; handles reopen at the newer version.
		unlock := s.lock(w)
		if st.Version > lw.tailVer {
			lw.tailVer = st.Version
		}
		unlock()
	}
}
