// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

package metastore

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"strings"
	"time"

	_ "modernc.org/sqlite" // pure-Go SQLite driver (cgo-free)

	"github.com/linuxmanju/claritynxt-observe/internal/storage"
)

// SQLite is a single-node metastore backed by a local SQLite file.
type SQLite struct{ db *sql.DB }

const schema = `
CREATE TABLE IF NOT EXISTS windows (
  signal              TEXT    NOT NULL DEFAULT 'logs',
  tenant              TEXT    NOT NULL,
  start_us            INTEGER NOT NULL,
  partition           INTEGER NOT NULL DEFAULT 0,
  state               TEXT    NOT NULL,
  rows                INTEGER NOT NULL DEFAULT 0,
  min_ts_us           INTEGER NOT NULL,
  max_ts_us           INTEGER NOT NULL,
  last_append_version INTEGER NOT NULL DEFAULT 0,
  sealed_version      INTEGER NOT NULL DEFAULT 0,
  updated_us          INTEGER NOT NULL,
  sealed_us           INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (signal, tenant, start_us, partition)
);
CREATE INDEX IF NOT EXISTS windows_state ON windows(state);
`

// OpenSQLite opens (or creates) the metastore at path.
func OpenSQLite(path string) (*SQLite, error) {
	db, err := sql.Open("sqlite", "file:"+path+"?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=synchronous(NORMAL)")
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1) // SQLite: serialize writers
	if err := migrateSchema(db); err != nil {
		db.Close()
		return nil, fmt.Errorf("metastore: migrate: %w", err)
	}
	if _, err := db.Exec(schema); err != nil {
		db.Close()
		return nil, fmt.Errorf("metastore: init schema: %w", err)
	}
	return &SQLite{db: db}, nil
}

// migrateSchema upgrades older metastores in place:
//   - v0.1: windows keyed by tenant+hour (logs only)         → signal = 'logs', partition 0
//   - v0.2: windows keyed by signal+tenant+hour (no partition) → partition 0
func migrateSchema(db *sql.DB) error {
	rows, err := db.Query(`PRAGMA table_info(windows)`)
	if err != nil {
		return err
	}
	var cols []string
	for rows.Next() {
		var cid, notnull, pk int
		var name, typ string
		var dflt sql.NullString
		if err := rows.Scan(&cid, &name, &typ, &notnull, &dflt, &pk); err != nil {
			rows.Close()
			return err
		}
		cols = append(cols, name)
	}
	rows.Close()
	if len(cols) == 0 || slices.Contains(cols, "partition") {
		return nil // fresh database, or already current
	}
	signalExpr := "'logs'"
	if slices.Contains(cols, "signal") {
		signalExpr = "signal"
	}
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, stmt := range []string{
		`ALTER TABLE windows RENAME TO windows_old`,
		`DROP INDEX IF EXISTS windows_state`,
		strings.Replace(schema, "CREATE INDEX IF NOT EXISTS windows_state ON windows(state);", "", 1),
		`INSERT INTO windows (signal, partition, ` + cols0 + `) SELECT ` + signalExpr + `, 0, ` + cols0 + ` FROM windows_old`,
		`DROP TABLE windows_old`,
	} {
		if _, err := tx.Exec(stmt); err != nil {
			return fmt.Errorf("%s: %w", strings.Fields(stmt)[0], err)
		}
	}
	return tx.Commit()
}

// cols0 are the v0.1 columns.
const cols0 = `tenant, start_us, state, rows, min_ts_us, max_ts_us, last_append_version, sealed_version, updated_us, sealed_us`

func us(t time.Time) int64 { return t.UnixMicro() }
func fromUS(v int64) time.Time {
	if v == 0 {
		return time.Time{}
	}
	return time.UnixMicro(v).UTC()
}

func (m *SQLite) RecordAppend(ctx context.Context, w storage.Window, rows int, minTS, maxTS time.Time, version uint64) error {
	_, err := m.db.ExecContext(ctx, `
INSERT INTO windows (signal, tenant, start_us, partition, state, rows, min_ts_us, max_ts_us, last_append_version, updated_us)
VALUES (?, ?, ?, ?, 'open', ?, ?, ?, ?, ?)
ON CONFLICT (signal, tenant, start_us, partition) DO UPDATE SET
  rows = rows + excluded.rows,
  min_ts_us = MIN(min_ts_us, excluded.min_ts_us),
  max_ts_us = MAX(max_ts_us, excluded.max_ts_us),
  last_append_version = MAX(last_append_version, excluded.last_append_version),
  state = CASE WHEN state = 'sealed' THEN 'dirty' ELSE state END,
  updated_us = excluded.updated_us`,
		w.Sig(), w.Tenant, us(w.Start), w.Partition, rows, us(minTS), us(maxTS), version, us(time.Now()))
	return err
}

func (m *SQLite) scan(rows *sql.Rows) ([]WindowInfo, error) {
	defer rows.Close()
	var out []WindowInfo
	for rows.Next() {
		var wi WindowInfo
		var start, minTS, maxTS, updated, sealed int64
		var state string
		if err := rows.Scan(&wi.Window.Signal, &wi.Window.Tenant, &start, &wi.Window.Partition, &state, &wi.Rows, &minTS, &maxTS,
			&wi.LastAppendVersion, &wi.SealedVersion, &updated, &sealed); err != nil {
			return nil, err
		}
		wi.Window.Start, wi.State = fromUS(start), State(state)
		wi.MinTS, wi.MaxTS, wi.UpdatedAt, wi.SealedAt = fromUS(minTS), fromUS(maxTS), fromUS(updated), fromUS(sealed)
		out = append(out, wi)
	}
	return out, rows.Err()
}

const cols = `signal, tenant, start_us, partition, state, rows, min_ts_us, max_ts_us, last_append_version, sealed_version, updated_us, sealed_us`

func (m *SQLite) ListWindows(ctx context.Context, signal, tenant string, from, to time.Time) ([]WindowInfo, error) {
	if signal == "" {
		signal = "logs"
	}
	rows, err := m.db.QueryContext(ctx, `SELECT `+cols+` FROM windows
WHERE signal = ? AND tenant = ? AND max_ts_us >= ? AND min_ts_us < ? ORDER BY start_us, partition`, signal, tenant, us(from), us(to))
	if err != nil {
		return nil, err
	}
	return m.scan(rows)
}

func (m *SQLite) WindowsToSeal(ctx context.Context, cutoff time.Time) ([]WindowInfo, error) {
	rows, err := m.db.QueryContext(ctx, `SELECT `+cols+` FROM windows
WHERE (state = 'open' AND start_us + ? <= ?) OR state = 'dirty' ORDER BY start_us, partition`,
		storage.WindowSize.Microseconds(), us(cutoff))
	if err != nil {
		return nil, err
	}
	return m.scan(rows)
}

func (m *SQLite) OpenWindows(ctx context.Context) ([]WindowInfo, error) {
	rows, err := m.db.QueryContext(ctx, `SELECT `+cols+` FROM windows WHERE state = 'open' ORDER BY start_us, partition`)
	if err != nil {
		return nil, err
	}
	return m.scan(rows)
}

func (m *SQLite) MarkSealed(ctx context.Context, w storage.Window, v uint64, rows int64) error {
	_, err := m.db.ExecContext(ctx, `UPDATE windows
SET state = 'sealed', sealed_version = ?, rows = ?, sealed_us = ?, updated_us = ?
WHERE signal = ? AND tenant = ? AND start_us = ? AND partition = ? AND last_append_version <= ?`,
		v, rows, us(time.Now()), us(time.Now()), w.Sig(), w.Tenant, us(w.Start), w.Partition, v)
	return err
}

func (m *SQLite) Tenants(ctx context.Context) ([]string, error) {
	rows, err := m.db.QueryContext(ctx, `SELECT DISTINCT tenant FROM windows ORDER BY tenant`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var t string
		if err := rows.Scan(&t); err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

func (m *SQLite) Close() error { return m.db.Close() }
