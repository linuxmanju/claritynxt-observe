// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

package storage

import (
	"context"
	"sync"
	"testing"
	"time"

	lance "github.com/lance-format/lance-go"

	"github.com/linuxmanju/claritynxt-observe/internal/model"
)

// ftsCount counts rows matching word in the body, with a time prefilter (as queries use).
func ftsCount(t *testing.T, s *Store, w Window, word string) uint64 {
	t.Helper()
	ctx := context.Background()
	ds, err := s.Open(ctx, w)
	if err != nil {
		t.Fatal(err)
	}
	defer ds.Close()
	q, err := lance.NewFTSMatchQuery(word, model.ColBody, lance.FTSMatchOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	sc, err := ds.Scan(lance.WithFTSQuery(q), lance.WithVectorPrefilter(true),
		lance.WithSQLFilter("ts >= TIMESTAMP '2026-12-16 10:00:00' AND ts < TIMESTAMP '2026-12-16 11:00:00'"))
	if err != nil {
		t.Fatal(err)
	}
	defer sc.Close()
	n, err := sc.CountRows(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func TestIndexOpen(t *testing.T) {
	ctx := context.Background()
	s := newStore(t)
	base := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	w := WindowFor("acme", base)
	recs := testRecords(3000, base) // body "request N completed with timeout=true|false"; 1 in 5 true
	if _, err := s.Append(ctx, w, recs[:1000]); err != nil {
		t.Fatal(err)
	}
	if st, err := s.IndexOpen(ctx, w, 5000); err != nil || st.Built || st.Unindexed != 1000 {
		t.Fatalf("below threshold: %+v %v", st, err)
	}
	want := ftsCount(t, s, w, "completed") // brute force
	st, err := s.IndexOpen(ctx, w, 500)
	if err != nil || !st.Built {
		t.Fatalf("create: %+v %v", st, err)
	}
	if got := ftsCount(t, s, w, "completed"); got != want || want != 1000 {
		t.Fatalf("after indexing: %d matches, want %d (1000)", got, want)
	}

	// Appends while indexing (no write lock is taken), then a second, incremental pass.
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 1000; i < 3000; i += 250 {
			if _, err := s.Append(ctx, w, recs[i:i+250]); err != nil {
				t.Error(err)
				return
			}
		}
	}()
	if _, err := s.IndexOpen(ctx, w, 1); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
	if got := ftsCount(t, s, w, "completed"); got != 3000 {
		t.Fatalf("mixed indexed/unindexed: %d matches, want 3000", got)
	}
	st, err = s.IndexOpen(ctx, w, 1)
	if err != nil || !st.Built || st.Unindexed == 0 {
		t.Fatalf("incremental: %+v %v", st, err)
	}
	if st, _ := s.IndexOpen(ctx, w, 1); st.Unindexed != 0 {
		t.Fatalf("still %d unindexed rows after optimize", st.Unindexed)
	}
	if got := ftsCount(t, s, w, "completed"); got != 3000 {
		t.Fatalf("after incremental index: %d matches, want 3000", got)
	}
	// Sealing an already-indexed open window works and keeps results.
	if _, err := s.Seal(ctx, w); err != nil {
		t.Fatal(err)
	}
	if got := ftsCount(t, s, w, "completed"); got != 3000 {
		t.Fatalf("after seal: %d", got)
	}
}
