// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

package metastore

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/linuxmanju/claritynxt-observe/internal/storage"
)

// Postgres is a metastore shared by many nodes (e.g. Aurora / RDS PostgreSQL).
type Postgres struct{ pool *pgxpool.Pool }

const pgSchema = `
CREATE TABLE IF NOT EXISTS windows (
  signal              TEXT    NOT NULL DEFAULT 'logs',
  tenant              TEXT    NOT NULL,
  start_us            BIGINT  NOT NULL,
  partition           INTEGER NOT NULL DEFAULT 0,
  state               TEXT    NOT NULL,
  rows                BIGINT  NOT NULL DEFAULT 0,
  min_ts_us           BIGINT  NOT NULL,
  max_ts_us           BIGINT  NOT NULL,
  last_append_version BIGINT  NOT NULL DEFAULT 0,
  sealed_version      BIGINT  NOT NULL DEFAULT 0,
  updated_us          BIGINT  NOT NULL,
  sealed_us           BIGINT  NOT NULL DEFAULT 0,
  PRIMARY KEY (signal, tenant, start_us, partition)
);
CREATE INDEX IF NOT EXISTS windows_unsealed ON windows (state) WHERE state <> 'sealed';
CREATE INDEX IF NOT EXISTS windows_range ON windows (signal, tenant, max_ts_us);
CREATE TABLE IF NOT EXISTS summaries (
  signal    TEXT    NOT NULL,
  tenant    TEXT    NOT NULL,
  start_us  BIGINT  NOT NULL,
  partition INTEGER NOT NULL,
  version   BIGINT  NOT NULL,
  data      BYTEA   NOT NULL,
  PRIMARY KEY (signal, tenant, start_us, partition)
);
CREATE TABLE IF NOT EXISTS nodes (
  addr         TEXT   PRIMARY KEY,
  heartbeat_us BIGINT NOT NULL
);
`

// schemaLockID serialises schema creation across nodes starting at the same time.
const schemaLockID = 7_280_001

// OpenPostgres connects to dsn (postgres://user:pass@host:5432/db?sslmode=…) and ensures
// the schema exists.
func OpenPostgres(ctx context.Context, dsn string) (*Postgres, error) {
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, fmt.Errorf("metastore: postgres: %w", err)
	}
	conn, err := pool.Acquire(ctx)
	if err != nil {
		pool.Close()
		return nil, fmt.Errorf("metastore: postgres connect: %w", err)
	}
	defer conn.Release()
	if _, err := conn.Exec(ctx, `SELECT pg_advisory_lock($1)`, schemaLockID); err != nil {
		pool.Close()
		return nil, err
	}
	_, err = conn.Exec(ctx, pgSchema)
	conn.Exec(ctx, `SELECT pg_advisory_unlock($1)`, schemaLockID)
	if err != nil {
		pool.Close()
		return nil, fmt.Errorf("metastore: postgres schema: %w", err)
	}
	return &Postgres{pool: pool}, nil
}

func (m *Postgres) RecordAppend(ctx context.Context, w storage.Window, rows int, minTS, maxTS time.Time, version uint64) error {
	_, err := m.pool.Exec(ctx, `
INSERT INTO windows (signal, tenant, start_us, partition, state, rows, min_ts_us, max_ts_us, last_append_version, updated_us)
VALUES ($1, $2, $3, $4, 'open', $5, $6, $7, $8, $9)
ON CONFLICT (signal, tenant, start_us, partition) DO UPDATE SET
  rows = windows.rows + excluded.rows,
  min_ts_us = LEAST(windows.min_ts_us, excluded.min_ts_us),
  max_ts_us = GREATEST(windows.max_ts_us, excluded.max_ts_us),
  last_append_version = GREATEST(windows.last_append_version, excluded.last_append_version),
  state = CASE WHEN windows.state = 'sealed' THEN 'dirty' ELSE windows.state END,
  updated_us = excluded.updated_us`,
		w.Sig(), w.Tenant, us(w.Start), w.Partition, rows, us(minTS), us(maxTS), int64(version), us(time.Now()))
	return err
}

func (m *Postgres) query(ctx context.Context, where string, args ...any) ([]WindowInfo, error) {
	rows, err := m.pool.Query(ctx, `SELECT `+cols+` FROM windows WHERE `+where+` ORDER BY start_us, partition`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []WindowInfo
	for rows.Next() {
		var wi WindowInfo
		var start, minTS, maxTS, updated, sealed, lastV, sealedV int64
		var state string
		if err := rows.Scan(&wi.Window.Signal, &wi.Window.Tenant, &start, &wi.Window.Partition, &state, &wi.Rows,
			&minTS, &maxTS, &lastV, &sealedV, &updated, &sealed); err != nil {
			return nil, err
		}
		wi.Window.Start, wi.State = fromUS(start), State(state)
		wi.MinTS, wi.MaxTS, wi.UpdatedAt, wi.SealedAt = fromUS(minTS), fromUS(maxTS), fromUS(updated), fromUS(sealed)
		wi.LastAppendVersion, wi.SealedVersion = uint64(lastV), uint64(sealedV)
		out = append(out, wi)
	}
	return out, rows.Err()
}

func (m *Postgres) ListWindows(ctx context.Context, signal, tenant string, from, to time.Time) ([]WindowInfo, error) {
	if signal == "" {
		signal = "logs"
	}
	return m.query(ctx, `signal = $1 AND tenant = $2 AND max_ts_us >= $3 AND min_ts_us < $4`, signal, tenant, us(from), us(to))
}

func (m *Postgres) WindowsToSeal(ctx context.Context, cutoff time.Time) ([]WindowInfo, error) {
	return m.query(ctx, `(state = 'open' AND start_us + $1 <= $2) OR state = 'dirty'`,
		storage.WindowSize.Microseconds(), us(cutoff))
}

func (m *Postgres) OpenWindows(ctx context.Context) ([]WindowInfo, error) {
	return m.query(ctx, `state = 'open'`)
}

func (m *Postgres) MarkSealed(ctx context.Context, w storage.Window, v uint64, rows int64) error {
	now := us(time.Now())
	_, err := m.pool.Exec(ctx, `UPDATE windows
SET state = 'sealed', sealed_version = $1, rows = $2, sealed_us = $3, updated_us = $3
WHERE signal = $4 AND tenant = $5 AND start_us = $6 AND partition = $7 AND last_append_version <= $1`,
		int64(v), rows, now, w.Sig(), w.Tenant, us(w.Start), w.Partition)
	return err
}

func (m *Postgres) PutSummary(ctx context.Context, w storage.Window, v uint64, data []byte) error {
	_, err := m.pool.Exec(ctx, `
INSERT INTO summaries (signal, tenant, start_us, partition, version, data) VALUES ($1, $2, $3, $4, $5, $6)
ON CONFLICT (signal, tenant, start_us, partition) DO UPDATE SET version = excluded.version, data = excluded.data`,
		w.Sig(), w.Tenant, us(w.Start), w.Partition, int64(v), data)
	return err
}

func (m *Postgres) SealedWithoutSummary(ctx context.Context, partition int) ([]WindowInfo, error) {
	return m.query(ctx, missingSummary("$1"), partition)
}

func (m *Postgres) Summary(ctx context.Context, w storage.Window, v uint64) ([]byte, error) {
	var data []byte
	err := m.pool.QueryRow(ctx, `SELECT data FROM summaries
WHERE signal = $1 AND tenant = $2 AND start_us = $3 AND partition = $4 AND version = $5`,
		w.Sig(), w.Tenant, us(w.Start), w.Partition, int64(v)).Scan(&data)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	return data, err
}

func (m *Postgres) Heartbeat(ctx context.Context, addr string) error {
	_, err := m.pool.Exec(ctx, `INSERT INTO nodes (addr, heartbeat_us) VALUES ($1, $2)
ON CONFLICT (addr) DO UPDATE SET heartbeat_us = excluded.heartbeat_us`, addr, us(time.Now()))
	return err
}

func (m *Postgres) LeaveCluster(ctx context.Context, addr string) error {
	_, err := m.pool.Exec(ctx, `DELETE FROM nodes WHERE addr = $1`, addr)
	return err
}

func (m *Postgres) Nodes(ctx context.Context, since time.Time) ([]string, error) {
	rows, err := m.pool.Query(ctx, `SELECT addr FROM nodes WHERE heartbeat_us >= $1 ORDER BY addr`, us(since))
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

func (m *Postgres) Tenants(ctx context.Context) ([]string, error) {
	rows, err := m.pool.Query(ctx, `SELECT DISTINCT tenant FROM windows ORDER BY tenant`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

func (m *Postgres) Close() error { m.pool.Close(); return nil }

// Open opens the metastore named by spec: a postgres:// or postgresql:// URL, or a local
// SQLite file path.
func Open(ctx context.Context, spec string) (Metastore, error) {
	if strings.HasPrefix(spec, "postgres://") || strings.HasPrefix(spec, "postgresql://") {
		return OpenPostgres(ctx, spec)
	}
	return OpenSQLite(spec)
}
