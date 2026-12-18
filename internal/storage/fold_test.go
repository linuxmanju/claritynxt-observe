// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

package storage

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow/array"
	lance "github.com/lance-format/lance-go"

	"github.com/linuxmanju/claritynxt-observe/internal/model"
)

// shuffled returns n records over [base, base+span) in a scrambled time order.
func shuffled(n int, base time.Time, span time.Duration) []model.Record {
	recs := testRecords(n, base)
	for i := range recs {
		recs[i].Timestamp = base.Add(time.Duration((i*7919)%n) * span / time.Duration(n))
	}
	return recs
}

func timestamps(t *testing.T, s *Store, w Window) []int64 {
	t.Helper()
	ds, err := s.Open(context.Background(), w)
	if err != nil {
		t.Fatal(err)
	}
	defer ds.Close()
	sc, err := ds.Scan(lance.WithColumns(model.ColTimestamp))
	if err != nil {
		t.Fatal(err)
	}
	defer sc.Close()
	var out []int64
	for rec, err := range sc.Records(context.Background()) {
		if err != nil {
			t.Fatal(err)
		}
		col := rec.Column(0).(*array.Timestamp)
		for i := 0; i < col.Len(); i++ {
			out = append(out, int64(col.Value(i)))
		}
	}
	return out
}

func isSorted(ts []int64) bool {
	for i := 1; i < len(ts); i++ {
		if ts[i] < ts[i-1] {
			return false
		}
	}
	return true
}

func TestSealSorted(t *testing.T) {
	ctx := context.Background()
	s := newStore(t)
	base := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	w := WindowFor("acme", base)
	recs := shuffled(2000, base, 59*time.Minute)
	for i := 0; i < 2000; i += 500 {
		if _, err := s.Append(ctx, w, recs[i:i+500]); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.IndexOpen(ctx, w, 1); err != nil { // indexes from while it was open
		t.Fatal(err)
	}
	if isSorted(timestamps(t, s, w)) {
		t.Fatal("fixture already sorted")
	}
	st, err := s.SealWith(ctx, w, SealOptions{Sort: true})
	if err != nil || st.Rows != 2000 {
		t.Fatalf("seal: %+v %v", st, err)
	}
	if ts := timestamps(t, s, w); len(ts) != 2000 || !isSorted(ts) {
		t.Fatalf("not sorted after seal (%d rows)", len(ts))
	}
	if got := ftsCount(t, s, w, "completed"); got != 2000 {
		t.Fatalf("FTS after sorted seal: %d", got)
	}
}

func TestFoldAndRoute(t *testing.T) {
	ctx := context.Background()
	s := newStore(t)
	t0 := time.Date(2026, 12, 16, 6, 0, 0, 0, time.UTC)
	h7 := WindowFor("acme", t0.Add(time.Hour)).WithPartition(2)
	h8 := WindowFor("acme", t0.Add(2*time.Hour)).WithPartition(2)
	for _, w := range []Window{h8, h7} {
		if _, err := s.Append(ctx, w, shuffled(600, w.Start, 50*time.Minute)); err != nil {
			t.Fatal(err)
		}
	}
	dst := SpanFor(h7, 6*time.Hour)
	if dst.Start != t0 || dst.Key() != "acme/2026-12-16T06/logs/p2/6h" {
		t.Fatalf("span window %s", dst.Key())
	}

	var recorded FoldResult
	var rec metastoreSim
	fold := func(src Window) {
		t.Helper()
		err := s.Fold(ctx, rec.request(src, 6*time.Hour), rec.lookup, func(r FoldResult) error {
			recorded = r
			rec.commit(r)
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	fold(h7)
	fold(h8)
	if recorded.Rows != 1200 || recorded.SrcRows != 600 || recorded.Dst != dst {
		t.Fatalf("fold result: %+v", recorded)
	}
	if ts := timestamps(t, s, dst); len(ts) != 1200 || !isSorted(ts) {
		t.Fatalf("folded rows not in time order (%d)", len(ts))
	}
	sum, _ := DecodeSummary(recorded.Summary)
	var n int64
	for _, r := range sum.Rows {
		n += r.Count
	}
	if n != 1200 {
		t.Fatalf("merged rollup counts %d rows", n)
	}
	if got := ftsCount(t, s, dst, "completed"); got != 0 { // ftsCount filters 10:00–11:00
		t.Fatalf("unexpected matches outside range: %d", got)
	}

	// Late data for a folded hour goes to the longer window; an unfolded hour stays put.
	got, _, err := s.AppendRouted(ctx, h8, testRecords(10, h8.Start.Add(55*time.Minute)))
	if err != nil || got != dst {
		t.Fatalf("late append routed to %s (%v), want %s", got.Key(), err, dst.Key())
	}
	h9 := WindowFor("acme", t0.Add(3*time.Hour)).WithPartition(2)
	if r := s.Route(h9); r != h9 {
		t.Fatalf("hour not folded yet (still open) routed to %s", r.Key())
	}
	if r := s.Route(WindowFor("acme", t0.Add(7*time.Hour)).WithPartition(2)); r.Merged() {
		t.Fatal("hour outside the span routed to it")
	}
	if r := s.Route(h8.WithPartition(1)); r.Merged() {
		t.Fatal("another partition's hour routed to this partition's window")
	}

	// A crashed fold (destination written, never recorded) is rolled back and redone.
	h10 := WindowFor("acme", t0.Add(4*time.Hour)).WithPartition(2)
	if _, err := s.Append(ctx, h10, testRecords(100, h10.Start)); err != nil {
		t.Fatal(err)
	}
	crash := errors.New("crash before commit")
	if err := s.Fold(ctx, rec.request(h10, 6*time.Hour), rec.lookup, func(FoldResult) error { return crash }); !errors.Is(err, crash) {
		t.Fatalf("fold: %v", err)
	}
	// The late append above was recorded (as ingest would); the crashed fold was not.
	rec.recordAppend(dst, 10)
	fold(h10)
	if recorded.Rows != 1310 {
		t.Fatalf("after crashed + redone fold: %d rows, want 1310 (no duplicates)", recorded.Rows)
	}

	// Retired hourly datasets can be deleted.
	if err := s.DeleteDataset(ctx, h7.URI(s.opts.Root)); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(h7.URI(s.opts.Root)); !os.IsNotExist(err) {
		t.Fatal("dataset not deleted")
	}
}

// metastoreSim tracks what the metastore would record for the destination window.
type metastoreSim struct {
	exists   bool
	version  uint64
	min, max time.Time
	summary  []byte
}

func (m *metastoreSim) request(src Window, span time.Duration) FoldRequest {
	return FoldRequest{Src: src, SrcMin: src.Start, SrcMax: src.End().Add(-time.Microsecond), Span: span}
}

func (m *metastoreSim) lookup(Window) (DstState, error) {
	return DstState{Exists: m.exists, Recorded: m.version, Min: m.min, Max: m.max, Summary: m.summary}, nil
}

func (m *metastoreSim) commit(r FoldResult) {
	m.exists, m.version, m.min, m.max, m.summary = true, r.Version, r.Min, r.Max, r.Summary
}

// recordAppend registers an append to the destination made outside folds (late data).
func (m *metastoreSim) recordAppend(w Window, _ int) {
	m.version++ // the late append's version, recorded by ingest
	m.summary = nil
}

func TestHotTail(t *testing.T) {
	ctx := context.Background()
	root, tailDir := t.TempDir(), t.TempDir()
	open := func() *Store {
		s, err := New(Options{Root: root, TailDir: tailDir, CleanupGrace: time.Nanosecond})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { s.Close() })
		return s
	}
	s := open()
	base := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	w := WindowFor("acme", base)
	recs := testRecords(900, base)
	for i := 0; i < 900; i += 300 {
		if _, err := s.Append(ctx, w, recs[i:i+300]); err != nil {
			t.Fatal(err)
		}
	}
	ds, release, err := s.AcquireTail(ctx, w, 900)
	if err != nil || ds == nil {
		t.Fatalf("tail: %v %v", ds, err)
	}
	if n, _ := ds.CountRows(ctx); n != 900 || !strings.HasPrefix(ds.URI(), tailDir) && !strings.Contains(ds.URI(), tailDir) {
		t.Fatalf("tail rows %d at %s", n, ds.URI())
	}
	release()
	if ds, _, _ := s.AcquireTail(ctx, w, 901); ds != nil {
		t.Fatal("tail used although the metastore records more rows than it has")
	}
	if _, err := s.IndexOpen(ctx, w, 1); err != nil {
		t.Fatal(err)
	}
	ds, release, _ = s.AcquireTail(ctx, w, 900)
	idx, _ := ds.ListIndices()
	release()
	if len(idx) == 0 {
		t.Fatal("hot tail not indexed with the window")
	}
	if sum, err := s.LiveSummary(ctx, w); err != nil || len(sum.Rows) == 0 {
		t.Fatalf("live summary: %v", err)
	}

	// After a restart the copy is rebuilt from object storage before it's used.
	s2 := open()
	if ds, _, _ := s2.AcquireTail(ctx, w, 900); ds != nil {
		t.Fatal("unverified tail used after restart")
	}
	deadline := time.Now().Add(30 * time.Second)
	for {
		ds, release, _ := s2.AcquireTail(ctx, w, 900)
		if ds != nil {
			n, _ := ds.CountRows(ctx)
			release()
			if n != 900 {
				t.Fatalf("rebuilt tail has %d rows", n)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("tail not rebuilt")
		}
		time.Sleep(20 * time.Millisecond)
	}
	// A rebuilt live rollup counts every row.
	sum, _ := s2.LiveSummary(ctx, w)
	var n int64
	for _, r := range sum.Rows {
		n += r.Count
	}
	if n != 900 {
		t.Fatalf("rebuilt live summary counts %d rows", n)
	}
}

// TestFoldLargeWindowUnsorted: windows above the sort limit are folded in arrival order
// (bounded memory), with every row kept.
func TestFoldLargeWindowUnsorted(t *testing.T) {
	ctx := context.Background()
	s := newStore(t)
	s.opts.SortMaxRows = 100
	h := WindowFor("acme", time.Date(2026, 12, 16, 7, 0, 0, 0, time.UTC))
	if _, err := s.Append(ctx, h, shuffled(600, h.Start, 50*time.Minute)); err != nil {
		t.Fatal(err)
	}
	var rec metastoreSim
	var got FoldResult
	if err := s.Fold(ctx, rec.request(h, 6*time.Hour), rec.lookup, func(r FoldResult) error { got = r; return nil }); err != nil {
		t.Fatal(err)
	}
	ts := timestamps(t, s, got.Dst)
	if got.Rows != 600 || len(ts) != 600 || isSorted(ts) {
		t.Fatalf("large window: %d rows (sorted=%v), want 600 in arrival order", len(ts), isSorted(ts))
	}
}

// TestFoldIndexSegments: within the memory budget a fold merges the window's full-text index
// (one segment: fastest search); past it, folds append delta segments (bounded memory).
func TestFoldIndexSegments(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		budget   uint64
		multiple bool
	}{{1 << 20, false}, {100, true}} {
		s := newStore(t)
		s.opts.SortMaxRows = tc.budget
		var rec metastoreSim
		var dst Window
		for h := 1; h <= 2; h++ {
			w := WindowFor("acme", time.Date(2026, 12, 16, 6+h, 0, 0, 0, time.UTC))
			if _, err := s.Append(ctx, w, testRecords(300, w.Start)); err != nil {
				t.Fatal(err)
			}
			if err := s.Fold(ctx, rec.request(w, 6*time.Hour), rec.lookup, func(r FoldResult) error {
				dst = r.Dst
				rec.commit(r)
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		}
		ds, err := s.Open(ctx, dst)
		if err != nil {
			t.Fatal(err)
		}
		segs, err := ds.IndexSegmentUUIDs("body_fts")
		ds.Close()
		if err != nil {
			t.Fatal(err)
		}
		if (len(segs) > 1) != tc.multiple {
			t.Fatalf("budget %d rows: %d full-text index segments after 2 folds", tc.budget, len(segs))
		}
		if got := ftsCount(t, s, dst, "completed"); got != 0 && got > 600 {
			t.Fatalf("matches %d", got)
		}
	}
}
