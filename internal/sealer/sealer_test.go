// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

package sealer

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/linuxmanju/claritynxt-observe/internal/ingest"
	"github.com/linuxmanju/claritynxt-observe/internal/metastore"
	"github.com/linuxmanju/claritynxt-observe/internal/model"
	"github.com/linuxmanju/claritynxt-observe/internal/search"
	"github.com/linuxmanju/claritynxt-observe/internal/storage"
)

// TestFoldEndToEnd: two partitions write five hours; folding into 6 h windows keeps every
// query's answer, late data for a folded hour is found exactly once, the catalog lists the
// live datasets, and folded hours' datasets are deleted after the delay.
func TestFoldEndToEnd(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	meta, err := metastore.OpenSQLite(filepath.Join(t.TempDir(), "m.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer meta.Close()
	newStore := func() *storage.Store {
		st, err := storage.New(storage.Options{Root: root, CleanupGrace: time.Nanosecond})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { st.Close() })
		return st
	}
	stores := []*storage.Store{newStore(), newStore()} // one per partition writer
	base := time.Date(2026, 12, 17, 3, 0, 0, 0, time.UTC)
	now := base.Add(5*time.Hour + 30*time.Minute) // hours 03–07 closed, 08 open
	var all []model.Record
	for p, st := range stores {
		buf := ingest.NewBuffer(st, meta, ingest.Options{Partition: p, FlushRows: 1})
		for h := 0; h < 6; h++ {
			var recs []model.Record
			for i := 0; i < 200; i++ {
				n := p*10_000 + h*1000 + i
				recs = append(recs, model.Record{
					Timestamp: base.Add(time.Duration(h)*time.Hour + time.Duration((i*37)%200)*17*time.Second),
					Service:   []string{"api", "payments", "auth"}[n%3], Severity: []string{"INFO", "ERROR"}[n%2],
					TraceID: fmt.Sprintf("t%06d", n), Body: fmt.Sprintf("request %d timeout=%v", n, n%4 == 0),
				})
			}
			if _, err := buf.Add(ctx, "acme", recs); err != nil {
				t.Fatal(err)
			}
			all = append(all, recs...)
		}
		buf.FlushAll()
	}
	engine := &search.Engine{Store: stores[0], Meta: meta}
	type answer struct {
		ids   []string
		total int64
	}
	queries := []string{"*", "timeout", "severity:ERROR", "service:payments timeout", "trace_id:t010412"}
	ask := func() map[string]answer {
		out := map[string]answer{}
		for _, q := range queries {
			for _, asc := range []bool{false, true} {
				r, err := engine.Search(ctx, search.Request{Tenant: "acme", Query: q, Start: base, End: now.Add(time.Hour),
					Limit: 50, Count: true, Ascending: asc})
				if err != nil {
					t.Fatal(err)
				}
				var ids []string
				for _, h := range r.Hits {
					ids = append(ids, h.TraceID)
				}
				out[fmt.Sprint(q, asc)] = answer{ids, *r.NumHits}
			}
		}
		return out
	}
	before := ask()

	sealers := make([]*Sealer, 2)
	for p := range sealers {
		sealers[p] = &Sealer{Store: stores[p], Meta: meta, Partition: p, Grace: time.Minute,
			GarbageDelay: 10 * time.Minute, OpenIndexRows: -1, Now: func() time.Time { return now }}
		n, err := sealers[p].RunOnce(ctx)
		if err != nil || n != 5 {
			t.Fatalf("partition %d folded %d windows (%v), want 5 (hours 03–07)", p, n, err)
		}
	}
	ws, _ := meta.ListWindows(ctx, "logs", "acme", base, now.Add(time.Hour))
	var keys []string
	for _, wi := range ws {
		keys = append(keys, wi.Window.Key())
	}
	want := []string{"acme/2026-12-17T00/logs/6h", "acme/2026-12-17T00/logs/p1/6h",
		"acme/2026-12-17T06/logs/6h", "acme/2026-12-17T06/logs/p1/6h", "acme/2026-12-17T08/logs", "acme/2026-12-17T08/logs/p1"}
	if !slices.Equal(keys, want) {
		t.Fatalf("windows after fold:\n got %v\nwant %v", keys, want)
	}
	after := ask()
	if n := search.FragmentMapsCached(engine); n == 0 {
		t.Fatal("newest-first slices never used fragment maps of the folded windows")
	}
	for k, a := range before {
		if b := after[k]; a.total != b.total || !slices.Equal(a.ids, b.ids) {
			t.Fatalf("%s changed after folding: %d %v… → %d %v…", k, a.total, a.ids[:min(3, len(a.ids))], b.total, b.ids[:min(3, len(b.ids))])
		}
	}

	// Late data for folded hour 04 of partition 1 goes to its 6 h window and is found once.
	buf := ingest.NewBuffer(stores[1], meta, ingest.Options{Partition: 1, FlushRows: 1})
	late := model.Record{Timestamp: base.Add(time.Hour + 5*time.Minute), Service: "api", Severity: "ERROR", TraceID: "late-1", Body: "late arrival"}
	if _, err := buf.Add(ctx, "acme", []model.Record{late}); err != nil {
		t.Fatal(err)
	}
	buf.FlushAll()
	r, err := engine.Search(ctx, search.Request{Tenant: "acme", Query: "trace_id:late-1", Start: base, End: now, Limit: 10, Count: true})
	if err != nil || len(r.Hits) != 1 || *r.NumHits != 1 {
		t.Fatalf("late record: %+v %v", r, err)
	}
	if n, _ := sealers[1].RunOnce(ctx); n != 1 { // re-seals the dirtied 6 h window
		t.Fatalf("re-sealed %d windows, want 1", n)
	}
	r, _ = engine.Search(ctx, search.Request{Tenant: "acme", Query: "*", Start: base, End: now.Add(time.Hour), Limit: 1, Count: true})
	if *r.NumHits != int64(len(all)+1) {
		t.Fatalf("total after late data: %d, want %d", *r.NumHits, len(all)+1)
	}

	// Catalog: partition 1 lists its two 6 h windows and its open hour.
	b, err := os.ReadFile(stores[1].CatalogURI("acme", "logs", 1))
	if err != nil {
		t.Fatal(err)
	}
	var cat storage.Catalog
	if err := json.Unmarshal(b, &cat); err != nil {
		t.Fatal(err)
	}
	var paths []string
	var rows int64
	for _, d := range cat.Datasets {
		paths = append(paths, d.Path)
		rows += d.Rows
	}
	wantPaths := []string{"acme/2026-12-17T00/logs-p0001-6h.lance", "acme/2026-12-17T06/logs-p0001-6h.lance", "acme/2026-12-17T08/logs-p0001.lance"}
	if !slices.Equal(paths, wantPaths) || rows != 6*200+1 {
		t.Fatalf("catalog: %v (%d rows)", paths, rows)
	}
	for _, p := range paths {
		if _, err := os.Stat(filepath.Join(root, p)); err != nil {
			t.Fatalf("catalog lists missing dataset %s", p)
		}
	}

	// Folded hours' datasets stay until the delay has passed, then are deleted.
	folded := filepath.Join(root, "acme/2026-12-17T04/logs-p0001.lance")
	if _, err := os.Stat(folded); err != nil {
		t.Fatal("folded hour deleted before the delay")
	}
	now = now.Add(11 * time.Minute)
	sealers[1].RunOnce(ctx)
	if _, err := os.Stat(folded); !os.IsNotExist(err) {
		t.Fatal("folded hour not deleted after the delay")
	}
	if _, err := os.Stat(filepath.Join(root, "acme/2026-12-17T04/logs.lance")); err != nil {
		t.Fatal("another partition's folded hour was deleted by the wrong writer")
	}
}
