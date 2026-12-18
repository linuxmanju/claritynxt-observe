// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

package storage

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/linuxmanju/claritynxt-observe/internal/model"
)

func testRecords(n int, base time.Time) []model.Record {
	out := make([]model.Record, n)
	for i := range out {
		out[i] = model.Record{
			Timestamp: base.Add(time.Duration(i) * time.Second),
			Service:   []string{"api", "payments", "auth"}[i%3],
			Severity:  []string{"INFO", "WARN", "ERROR"}[i%3],
			Host:      fmt.Sprintf("host-%d", i%4),
			TraceID:   fmt.Sprintf("trace-%04d", i),
			Body:      fmt.Sprintf("request %d completed with timeout=%v", i, i%5 == 0),
		}
	}
	return out
}

func newStore(t *testing.T) *Store {
	t.Helper()
	s, err := New(Options{Root: t.TempDir(), CleanupGrace: time.Nanosecond})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func TestWindowLayout(t *testing.T) {
	ts := time.Date(2026, 12, 16, 10, 42, 7, 0, time.UTC)
	w := WindowFor("acme", ts)
	if got, want := w.Key(), "acme/2026-12-16T10/logs"; got != want {
		t.Fatalf("key %q, want %q", got, want)
	}
	// Logs keep the v0.1 path, so existing data stays readable.
	if got, want := w.URI("s3://b/p/"), "s3://b/p/acme/2026-12-16T10/logs.lance"; got != want {
		t.Fatalf("uri %q, want %q", got, want)
	}
	sw := SignalWindowFor("spans", "acme", ts)
	if got, want := sw.URI("/d"), "/d/acme/2026-12-16T10/spans.lance"; got != want {
		t.Fatalf("spans uri %q, want %q", got, want)
	}
	for _, x := range []Window{w, sw} {
		back, err := ParseWindowKey(x.Key())
		if err != nil || !back.Start.Equal(x.Start) || back.Tenant != "acme" || back.Sig() != x.Sig() {
			t.Fatalf("round trip %q: %+v %v", x.Key(), back, err)
		}
	}
	if legacy, err := ParseWindowKey("acme/2026-12-16T10"); err != nil || legacy.Sig() != "logs" {
		t.Fatalf("legacy key: %+v %v", legacy, err)
	}
	// Partitions: partition 0 keeps the original path; others get a suffix.
	p3 := sw.WithPartition(3)
	if got, want := p3.Key(), "acme/2026-12-16T10/spans/p3"; got != want {
		t.Fatalf("partition key %q, want %q", got, want)
	}
	if got, want := p3.URI("/d"), "/d/acme/2026-12-16T10/spans-p0003.lance"; got != want {
		t.Fatalf("partition uri %q, want %q", got, want)
	}
	if back, err := ParseWindowKey(p3.Key()); err != nil || back.Partition != 3 || back.Sig() != "spans" || back.Hour() != p3.Hour() {
		t.Fatalf("partition round trip: %+v %v", back, err)
	}
	for _, bad := range []string{"acme/2026-12-16T10/logs/x", "acme/2026-12-16T10/logs/p0", "a/b/c/d/e"} {
		if _, err := ParseWindowKey(bad); err == nil {
			t.Errorf("ParseWindowKey(%q) should fail", bad)
		}
	}
	if n := len(WindowsBetween("acme", ts, ts.Add(3*time.Hour))); n != 4 {
		t.Fatalf("windows between: %d, want 4", n)
	}
	for _, bad := range []string{"", "Acme", "../x", "a/b", "-x"} {
		if ValidateTenant(bad) == nil {
			t.Errorf("tenant %q accepted", bad)
		}
	}
}

func TestAppendSealAndLateData(t *testing.T) {
	ctx := context.Background()
	s := newStore(t)
	base := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	w := WindowFor("acme", base)

	if _, err := s.Open(ctx, w); err == nil {
		t.Fatal("expected error opening a missing window")
	}
	for i := 0; i < 3; i++ {
		if _, err := s.Append(ctx, w, testRecords(100, base.Add(time.Duration(i)*time.Minute))); err != nil {
			t.Fatal(err)
		}
	}
	st, err := s.Seal(ctx, w)
	if err != nil {
		t.Fatal(err)
	}
	if st.Rows != 300 || st.FragmentsBefore != 3 || st.FragmentsAfter != 1 || st.Reindexed {
		t.Fatalf("unexpected seal stats %+v", st)
	}
	ds, err := s.Open(ctx, w)
	if err != nil {
		t.Fatal(err)
	}
	idx, err := ds.ListIndices()
	ds.Close()
	if err != nil {
		t.Fatal(err)
	}
	if len(idx) != len(SealIndexes) {
		t.Fatalf("got %d indexes, want %d: %+v", len(idx), len(SealIndexes), idx)
	}

	// Late data into a sealed window, then re-seal incrementally.
	if _, err := s.Append(ctx, w, testRecords(10, base.Add(50*time.Minute))); err != nil {
		t.Fatal(err)
	}
	st, err = s.Seal(ctx, w)
	if err != nil {
		t.Fatal(err)
	}
	if st.Rows != 310 || !st.Reindexed {
		t.Fatalf("unexpected re-seal stats %+v", st)
	}
}

func TestCompactIfFragmented(t *testing.T) {
	ctx := context.Background()
	s := newStore(t)
	base := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	w := WindowFor("acme", base)
	for i := 0; i < 10; i++ {
		if _, err := s.Append(ctx, w, testRecords(20, base.Add(time.Duration(i)*time.Minute))); err != nil {
			t.Fatal(err)
		}
	}
	if b, a, err := s.CompactIfFragmented(ctx, w, 64); err != nil || b != 10 || a != 10 {
		t.Fatalf("below threshold: before=%d after=%d err=%v", b, a, err)
	}
	b, a, err := s.CompactIfFragmented(ctx, w, 4)
	if err != nil || b != 10 || a != 1 {
		t.Fatalf("compaction: before=%d after=%d err=%v", b, a, err)
	}
	// Still appendable, then sealable, with every row intact.
	if _, err := s.Append(ctx, w, testRecords(5, base.Add(30*time.Minute))); err != nil {
		t.Fatal(err)
	}
	st, err := s.Seal(ctx, w)
	if err != nil || st.Rows != 205 {
		t.Fatalf("seal after compaction: %+v %v", st, err)
	}
}

func TestSpansAppendAndSeal(t *testing.T) {
	ctx := context.Background()
	s := newStore(t)
	base := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	w := SignalWindowFor(model.SignalSpans, "acme", base)
	var spans []model.Span
	for i := 0; i < 200; i++ {
		spans = append(spans, model.Span{
			Start: base.Add(time.Duration(i) * time.Second), Duration: time.Duration(i) * time.Millisecond,
			TraceID: fmt.Sprintf("%032x", i/4), SpanID: fmt.Sprintf("%016x", i), Service: []string{"gateway", "orders"}[i%2],
			Name: "GET /orders", Kind: "SERVER", Status: []string{"OK", "ERROR"}[min(i%10, 1)],
		})
	}
	for _, part := range [][]model.Span{spans[:100], spans[100:]} {
		if _, err := s.AppendSpans(ctx, w, part); err != nil {
			t.Fatal(err)
		}
	}
	st, err := s.Seal(ctx, w)
	if err != nil {
		t.Fatal(err)
	}
	if st.Rows != 200 || st.FragmentsAfter != 1 {
		t.Fatalf("spans seal: %+v", st)
	}
	ds, err := s.Open(ctx, w)
	if err != nil {
		t.Fatal(err)
	}
	defer ds.Close()
	idx, _ := ds.ListIndices()
	if len(idx) != len(SpanSealIndexes) {
		t.Fatalf("span indexes: %+v", idx)
	}
	n, err := ds.CountRowsFiltered(ctx, "status = 'ERROR' AND duration_us >= 100000")
	if err != nil || n != 90 {
		t.Fatalf("filtered spans: %d %v, want 90", n, err)
	}
	// Logs and spans of the same hour are separate datasets.
	if _, err := s.Append(ctx, WindowFor("acme", base), testRecords(3, base)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Append(ctx, w, testRecords(1, base)); err == nil {
		t.Fatal("appending logs to a spans window must fail")
	}
}

func TestHandleCache(t *testing.T) {
	ctx := context.Background()
	s := newStore(t)
	base := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	w := WindowFor("acme", base)
	v1, err := s.Append(ctx, w, testRecords(10, base))
	if err != nil {
		t.Fatal(err)
	}
	a, relA, err := s.Acquire(ctx, w, v1)
	if err != nil {
		t.Fatal(err)
	}
	b, relB, _ := s.Acquire(ctx, w, v1)
	if a != b {
		t.Fatal("second acquire at the same version should reuse the handle")
	}
	relB()
	// New data: asking for the newer version must reopen, and the old handle stays usable
	// for its current holder until released.
	v2, _ := s.Append(ctx, w, testRecords(5, base.Add(time.Minute)))
	c, relC, _ := s.Acquire(ctx, w, v2)
	if c == a {
		t.Fatal("acquire at a newer version must reopen")
	}
	if n, err := a.CountRows(ctx); err != nil || n != 10 {
		t.Fatalf("old handle still usable by its holder: %d %v", n, err)
	}
	relA() // last user of the stale handle: closed now
	if n, err := c.CountRows(ctx); err != nil || n != 15 {
		t.Fatalf("new handle sees new data: %d %v", n, err)
	}
	relC()
	relC() // double release is harmless
	if d, relD, _ := s.Acquire(ctx, w, 0); d != c {
		t.Fatal("version 0 should reuse the current handle")
	} else {
		relD()
	}
}

func TestSealSummary(t *testing.T) {
	ctx := context.Background()
	s := newStore(t)
	base := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	w := WindowFor("acme", base)
	recs := testRecords(300, base) // 1 record/s over 5 minutes, services/severities cycle by 3
	if _, err := s.Append(ctx, w, recs); err != nil {
		t.Fatal(err)
	}
	st, err := s.Seal(ctx, w)
	if err != nil || st.Summary == nil {
		t.Fatalf("seal: %+v %v", st, err)
	}
	sum, err := DecodeSummary(st.Summary)
	if err != nil {
		t.Fatal(err)
	}
	want := map[summaryKey]int64{}
	for _, r := range recs {
		want[summaryKey{r.Timestamp.UnixMilli() / 60_000 * 60_000, r.Service, r.Severity}]++
	}
	got := map[summaryKey]int64{}
	var total int64
	for _, r := range sum.Rows {
		got[summaryKey{r.MinuteMS, r.Service, r.Severity}] = r.Count
		total += r.Count
	}
	if total != 300 || len(got) != len(want) {
		t.Fatalf("summary total %d (%d keys), want 300 (%d keys)", total, len(got), len(want))
	}
	for k, n := range want {
		if got[k] != n {
			t.Fatalf("summary %+v = %d, want %d", k, got[k], n)
		}
	}
	// Spans windows carry no summary.
	sw := SignalWindowFor(model.SignalSpans, "acme", base)
	s.AppendSpans(ctx, sw, []model.Span{{Start: base, TraceID: "t", SpanID: "s", Service: "a", Name: "op"}})
	if st, _ := s.Seal(ctx, sw); st.Summary != nil {
		t.Fatal("spans seal should not produce a logs summary")
	}
}

func TestWindowSpans(t *testing.T) {
	start := time.Date(2026, 12, 17, 6, 0, 0, 0, time.UTC)
	for _, w := range []Window{
		WindowFor("acme", start),
		WindowFor("acme", start).WithPartition(3),
		WindowFor("acme", start).WithSpan(6 * time.Hour),
		WindowFor("acme", start).WithPartition(3).WithSpan(6 * time.Hour),
	} {
		got, err := ParseWindowKey(w.Key())
		if err != nil || got != w {
			t.Fatalf("round trip %q: %+v %v", w.Key(), got, err)
		}
	}
	m := WindowFor("acme", start).WithPartition(3).WithSpan(6 * time.Hour)
	if m.Key() != "acme/2026-12-17T06/logs/p3/6h" || !strings.HasSuffix(m.URI("/r"), "/acme/2026-12-17T06/logs-p0003-6h.lance") ||
		!m.End().Equal(start.Add(6*time.Hour)) || !m.Merged() {
		t.Fatalf("6h window: %s %s %v", m.Key(), m.URI("/r"), m.End())
	}
	h := WindowFor("acme", start.Add(2*time.Hour))
	if !m.Overlaps(h) || m.Overlaps(WindowFor("acme", start.Add(6*time.Hour))) {
		t.Fatal("overlap")
	}
	if h.URI("/r") != "/r/acme/2026-12-17T08/logs.lance" || h.WithSpan(time.Hour) != h {
		t.Fatalf("hourly window changed: %s", h.URI("/r"))
	}
}
