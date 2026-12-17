// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

package metastore

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/linuxmanju/claritynxt-observe/internal/storage"
)

func TestLifecycle(t *testing.T) { forEachImpl(t, testLifecycle) }

func testLifecycle(t *testing.T, m Metastore) {
	ctx := context.Background()

	t0 := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	w10, w11 := storage.WindowFor("acme", t0), storage.WindowFor("acme", t0.Add(time.Hour))
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(m.RecordAppend(ctx, w10, 100, t0.Add(time.Minute), t0.Add(10*time.Minute), 1))
	must(m.RecordAppend(ctx, w10, 50, t0.Add(5*time.Second), t0.Add(20*time.Minute), 2))
	must(m.RecordAppend(ctx, w11, 10, t0.Add(61*time.Minute), t0.Add(62*time.Minute), 1))

	ws, err := m.ListWindows(ctx, "logs", "acme", t0.Add(15*time.Minute), t0.Add(2*time.Hour))
	must(err)
	if len(ws) != 2 || ws[0].Rows != 150 || !ws[0].MinTS.Equal(t0.Add(5*time.Second)) {
		t.Fatalf("list: %+v", ws)
	}
	// Range after w10's last record should prune it.
	ws, _ = m.ListWindows(ctx, "logs", "acme", t0.Add(30*time.Minute), t0.Add(2*time.Hour))
	if len(ws) != 1 || !ws[0].Window.Start.Equal(w11.Start) {
		t.Fatalf("pruning: %+v", ws)
	}

	// Only w10 has ended by 11:05.
	seal, _ := m.WindowsToSeal(ctx, t0.Add(65*time.Minute))
	if len(seal) != 1 || seal[0].Window.Key() != w10.Key() {
		t.Fatalf("to seal: %+v", seal)
	}
	must(m.MarkSealed(ctx, w10, 5, 150))
	if seal, _ = m.WindowsToSeal(ctx, t0.Add(65*time.Minute)); len(seal) != 0 {
		t.Fatalf("expected nothing to seal, got %+v", seal)
	}

	// Late data makes it dirty; a stale MarkSealed (older version) must not hide it.
	must(m.RecordAppend(ctx, w10, 1, t0.Add(59*time.Minute), t0.Add(59*time.Minute), 7))
	must(m.MarkSealed(ctx, w10, 6, 151))
	seal, _ = m.WindowsToSeal(ctx, t0.Add(65*time.Minute))
	if len(seal) != 1 || seal[0].State != StateDirty {
		t.Fatalf("dirty window lost: %+v", seal)
	}
	tenants, _ := m.Tenants(ctx)
	if len(tenants) != 1 || tenants[0] != "acme" {
		t.Fatalf("tenants %v", tenants)
	}
}

func TestSignalsAreSeparate(t *testing.T) { forEachImpl(t, testSignalsAreSeparate) }

func testSignalsAreSeparate(t *testing.T, m Metastore) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	logs := storage.WindowFor("acme", t0)
	spans := storage.SignalWindowFor("spans", "acme", t0)
	if err := m.RecordAppend(ctx, logs, 5, t0, t0.Add(time.Minute), 1); err != nil {
		t.Fatal(err)
	}
	if err := m.RecordAppend(ctx, spans, 7, t0, t0.Add(time.Minute), 1); err != nil {
		t.Fatal(err)
	}
	l, _ := m.ListWindows(ctx, "logs", "acme", t0, t0.Add(time.Hour))
	s, _ := m.ListWindows(ctx, "spans", "acme", t0, t0.Add(time.Hour))
	if len(l) != 1 || l[0].Rows != 5 || l[0].Window.Sig() != "logs" || len(s) != 1 || s[0].Rows != 7 || s[0].Window.Sig() != "spans" {
		t.Fatalf("logs %+v spans %+v", l, s)
	}
	if err := m.MarkSealed(ctx, spans, 3, 7); err != nil {
		t.Fatal(err)
	}
	open, _ := m.OpenWindows(ctx)
	if len(open) != 1 || open[0].Window.Sig() != "logs" {
		t.Fatalf("sealing spans must not touch the logs window: %+v", open)
	}
}

// A v0.1 metastore (no signal column) is migrated in place; existing rows become logs windows.
func TestMigrateV01(t *testing.T) {
	path := filepath.Join(t.TempDir(), "meta.db")
	db, err := sql.Open("sqlite", "file:"+path)
	if err != nil {
		t.Fatal(err)
	}
	for _, stmt := range []string{
		`CREATE TABLE windows (tenant TEXT NOT NULL, start_us INTEGER NOT NULL, state TEXT NOT NULL, rows INTEGER NOT NULL DEFAULT 0,
		  min_ts_us INTEGER NOT NULL, max_ts_us INTEGER NOT NULL, last_append_version INTEGER NOT NULL DEFAULT 0,
		  sealed_version INTEGER NOT NULL DEFAULT 0, updated_us INTEGER NOT NULL, sealed_us INTEGER NOT NULL DEFAULT 0,
		  PRIMARY KEY (tenant, start_us))`,
		`CREATE INDEX windows_state ON windows(state)`,
		`INSERT INTO windows VALUES ('acme', 1797415200000000, 'sealed', 42, 1797415200000000, 1797418799000000, 3, 4, 1, 1)`,
	} {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatal(err)
		}
	}
	db.Close()

	m, err := OpenSQLite(path)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	ws, err := m.ListWindows(context.Background(), "logs", "acme", time.UnixMicro(1797415200000000), time.UnixMicro(1797418800000000))
	if err != nil || len(ws) != 1 || ws[0].Rows != 42 || ws[0].State != StateSealed || ws[0].Window.Sig() != "logs" {
		t.Fatalf("after migration: %+v %v", ws, err)
	}
	// Reopening an already-migrated database is a no-op.
	m.Close()
	m2, err := OpenSQLite(path)
	if err != nil {
		t.Fatal(err)
	}
	m2.Close()
}

func TestPartitionsAreSeparate(t *testing.T) { forEachImpl(t, testPartitionsAreSeparate) }

func testPartitionsAreSeparate(t *testing.T, m Metastore) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	for p := 0; p < 3; p++ {
		if err := m.RecordAppend(ctx, storage.WindowFor("acme", t0).WithPartition(p), 10+p, t0, t0.Add(time.Minute), 1); err != nil {
			t.Fatal(err)
		}
	}
	ws, _ := m.ListWindows(ctx, "logs", "acme", t0, t0.Add(time.Hour))
	if len(ws) != 3 || ws[0].Window.Partition != 0 || ws[2].Window.Partition != 2 || ws[1].Rows != 11 {
		t.Fatalf("partitions: %+v", ws)
	}
	if err := m.MarkSealed(ctx, storage.WindowFor("acme", t0).WithPartition(1), 5, 11); err != nil {
		t.Fatal(err)
	}
	open, _ := m.OpenWindows(ctx)
	if len(open) != 2 {
		t.Fatalf("sealing partition 1 must leave 0 and 2 open: %+v", open)
	}
}

// A v0.2 metastore (signal but no partition) is migrated in place to partition 0.
func TestMigrateV02(t *testing.T) {
	path := filepath.Join(t.TempDir(), "meta.db")
	db, err := sql.Open("sqlite", "file:"+path)
	if err != nil {
		t.Fatal(err)
	}
	for _, stmt := range []string{
		`CREATE TABLE windows (signal TEXT NOT NULL DEFAULT 'logs', tenant TEXT NOT NULL, start_us INTEGER NOT NULL, state TEXT NOT NULL,
		  rows INTEGER NOT NULL DEFAULT 0, min_ts_us INTEGER NOT NULL, max_ts_us INTEGER NOT NULL, last_append_version INTEGER NOT NULL DEFAULT 0,
		  sealed_version INTEGER NOT NULL DEFAULT 0, updated_us INTEGER NOT NULL, sealed_us INTEGER NOT NULL DEFAULT 0,
		  PRIMARY KEY (signal, tenant, start_us))`,
		`CREATE INDEX windows_state ON windows(state)`,
		`INSERT INTO windows VALUES ('spans', 'acme', 1797415200000000, 'open', 7, 1797415200000000, 1797418799000000, 2, 0, 1, 0)`,
	} {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatal(err)
		}
	}
	db.Close()
	m, err := OpenSQLite(path)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	ws, err := m.ListWindows(context.Background(), "spans", "acme", time.UnixMicro(1797415200000000), time.UnixMicro(1797418800000000))
	if err != nil || len(ws) != 1 || ws[0].Rows != 7 || ws[0].Window.Partition != 0 || ws[0].State != StateOpen {
		t.Fatalf("after v0.2 migration: %+v %v", ws, err)
	}
}

// forEachImpl runs fn against a fresh SQLite metastore and, if LOGSEARCH_TEST_POSTGRES is set
// (e.g. postgres://postgres:test@127.0.0.1:55432/logsearch), a fresh Postgres one.
func forEachImpl(t *testing.T, fn func(*testing.T, Metastore)) {
	t.Run("sqlite", func(t *testing.T) {
		m, err := OpenSQLite(filepath.Join(t.TempDir(), "meta.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer m.Close()
		fn(t, m)
	})
	dsn := os.Getenv("LOGSEARCH_TEST_POSTGRES")
	if dsn == "" {
		return
	}
	t.Run("postgres", func(t *testing.T) {
		ctx := context.Background()
		m, err := OpenPostgres(ctx, dsn)
		if err != nil {
			t.Fatal(err)
		}
		defer m.Close()
		pool, err := pgxpool.New(ctx, dsn)
		if err != nil {
			t.Fatal(err)
		}
		defer pool.Close()
		if _, err := pool.Exec(ctx, `TRUNCATE windows, summaries, nodes`); err != nil {
			t.Fatal(err)
		}
		fn(t, m)
	})
}

func TestSummaries(t *testing.T) { forEachImpl(t, testSummaries) }

func testSummaries(t *testing.T, m Metastore) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	w := storage.WindowFor("acme", t0)
	if err := m.RecordAppend(ctx, w, 10, t0, t0.Add(time.Minute), 5); err != nil {
		t.Fatal(err)
	}
	if err := m.MarkSealed(ctx, w, 5, 10); err != nil {
		t.Fatal(err)
	}
	missing := func() int {
		ws, err := m.SealedWithoutSummary(ctx, 0)
		if err != nil {
			t.Fatal(err)
		}
		return len(ws)
	}
	if missing() != 1 {
		t.Fatal("sealed window without summary not reported")
	}
	if b, err := m.Summary(ctx, w, 3); err != nil || b != nil {
		t.Fatalf("missing summary: %q %v", b, err)
	}
	if err := m.PutSummary(ctx, w, 3, []byte("v3")); err != nil {
		t.Fatal(err)
	}
	if err := m.PutSummary(ctx, w, 5, []byte("v5")); err != nil { // replaces v3
		t.Fatal(err)
	}
	if b, _ := m.Summary(ctx, w, 3); b != nil {
		t.Fatalf("stale version returned: %q", b)
	}
	if b, err := m.Summary(ctx, w, 5); err != nil || string(b) != "v5" {
		t.Fatalf("summary v5: %q %v", b, err)
	}
	if missing() != 0 {
		t.Fatal("window with summary still reported missing")
	}
}

func TestNodes(t *testing.T) { forEachImpl(t, testNodes) }

func testNodes(t *testing.T, m Metastore) {
	ctx := context.Background()
	for _, a := range []string{"10.0.0.2:7280", "10.0.0.1:7280", "10.0.0.2:7280"} {
		if err := m.Heartbeat(ctx, a); err != nil {
			t.Fatal(err)
		}
	}
	got, err := m.Nodes(ctx, time.Now().Add(-time.Minute))
	if err != nil || len(got) != 2 || got[0] != "10.0.0.1:7280" {
		t.Fatalf("nodes: %v %v", got, err)
	}
	if got, _ := m.Nodes(ctx, time.Now().Add(time.Minute)); len(got) != 0 {
		t.Fatalf("stale nodes reported: %v", got)
	}
	if err := m.LeaveCluster(ctx, "10.0.0.1:7280"); err != nil {
		t.Fatal(err)
	}
	if got, _ := m.Nodes(ctx, time.Now().Add(-time.Minute)); len(got) != 1 {
		t.Fatalf("after leave: %v", got)
	}
}
