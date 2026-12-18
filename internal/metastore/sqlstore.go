// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

package metastore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/linuxmanju/claritynxt-observe/internal/storage"
)

// sqlStore implements Metastore on database/sql for both SQLite and Postgres; dialect holds
// the few differences.
type sqlStore struct {
	db *sql.DB
	d  dialect
}

type dialect struct {
	postgres bool
}

// q rewrites ?-placeholders to $1… for Postgres.
func (d dialect) q(query string) string {
	if !d.postgres {
		return query
	}
	var b strings.Builder
	n := 0
	for _, r := range query {
		if r == '?' {
			n++
			b.WriteString("$" + strconv.Itoa(n))
			continue
		}
		b.WriteRune(r)
	}
	return b.String()
}

func (d dialect) least() string {
	if d.postgres {
		return "LEAST"
	}
	return "MIN"
}

func (d dialect) greatest() string {
	if d.postgres {
		return "GREATEST"
	}
	return "MAX"
}

// schemaFor is the current schema. Windows are keyed by signal, tenant, start, partition and
// span (hourly windows have span_us = 3600000000).
func schemaFor(d dialect) string {
	blob := "BLOB"
	if d.postgres {
		blob = "BYTEA"
	}
	return `
CREATE TABLE IF NOT EXISTS windows (
  signal              TEXT    NOT NULL DEFAULT 'logs',
  tenant              TEXT    NOT NULL,
  start_us            BIGINT  NOT NULL,
  partition           INTEGER NOT NULL DEFAULT 0,
  span_us             BIGINT  NOT NULL DEFAULT 3600000000,
  state               TEXT    NOT NULL,
  rows                BIGINT  NOT NULL DEFAULT 0,
  min_ts_us           BIGINT  NOT NULL,
  max_ts_us           BIGINT  NOT NULL,
  last_append_version BIGINT  NOT NULL DEFAULT 0,
  sealed_version      BIGINT  NOT NULL DEFAULT 0,
  updated_us          BIGINT  NOT NULL,
  sealed_us           BIGINT  NOT NULL DEFAULT 0,
  PRIMARY KEY (signal, tenant, start_us, partition, span_us)
);
CREATE INDEX IF NOT EXISTS windows_unsealed ON windows (state) WHERE state <> 'sealed';
CREATE INDEX IF NOT EXISTS windows_range ON windows (signal, tenant, max_ts_us);
CREATE INDEX IF NOT EXISTS windows_partition ON windows (partition, span_us);
CREATE TABLE IF NOT EXISTS summaries (
  signal    TEXT    NOT NULL,
  tenant    TEXT    NOT NULL,
  start_us  BIGINT  NOT NULL,
  partition INTEGER NOT NULL,
  span_us   BIGINT  NOT NULL DEFAULT 3600000000,
  version   BIGINT  NOT NULL,
  data      ` + blob + ` NOT NULL,
  PRIMARY KEY (signal, tenant, start_us, partition, span_us)
);
CREATE TABLE IF NOT EXISTS nodes (
  addr         TEXT    PRIMARY KEY,
  partition    INTEGER NOT NULL DEFAULT -1,
  heartbeat_us BIGINT  NOT NULL
);
CREATE TABLE IF NOT EXISTS folded (
  signal       TEXT    NOT NULL,
  tenant       TEXT    NOT NULL,
  partition    INTEGER NOT NULL,
  hour_us      BIGINT  NOT NULL,
  dst_start_us BIGINT  NOT NULL,
  dst_span_us  BIGINT  NOT NULL,
  PRIMARY KEY (signal, tenant, partition, hour_us)
);
CREATE TABLE IF NOT EXISTS garbage (
  uri             TEXT    PRIMARY KEY,
  partition       INTEGER NOT NULL,
  delete_after_us BIGINT  NOT NULL
);
`
}

const hourUS = int64(3600_000_000)

func us(t time.Time) int64 { return t.UnixMicro() }
func fromUS(v int64) time.Time {
	if v == 0 {
		return time.Time{}
	}
	return time.UnixMicro(v).UTC()
}

func spanUS(w storage.Window) int64 { return w.SpanOrHour().Microseconds() }

// key is the WHERE clause and arguments identifying one window (table alias-free).
func key(w storage.Window) (string, []any) {
	return `signal = ? AND tenant = ? AND start_us = ? AND partition = ? AND span_us = ?`,
		[]any{w.Sig(), w.Tenant, us(w.Start), w.Partition, spanUS(w)}
}

const cols = `signal, tenant, start_us, partition, span_us, state, rows, min_ts_us, max_ts_us, last_append_version, sealed_version, updated_us, sealed_us`

type queryer interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

func (m *sqlStore) windows(ctx context.Context, qx queryer, where, order string, args ...any) ([]WindowInfo, error) {
	if order == "" {
		order = "start_us, partition, span_us"
	}
	rows, err := qx.QueryContext(ctx, m.d.q(`SELECT `+cols+` FROM windows WHERE `+where+` ORDER BY `+order), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []WindowInfo
	for rows.Next() {
		var wi WindowInfo
		var start, span, minTS, maxTS, updated, sealed, lastV, sealedV int64
		var state string
		if err := rows.Scan(&wi.Window.Signal, &wi.Window.Tenant, &start, &wi.Window.Partition, &span, &state, &wi.Rows,
			&minTS, &maxTS, &lastV, &sealedV, &updated, &sealed); err != nil {
			return nil, err
		}
		wi.Window.Start, wi.State = fromUS(start), State(state)
		wi.Window = wi.Window.WithSpan(time.Duration(span) * time.Microsecond)
		wi.MinTS, wi.MaxTS, wi.UpdatedAt, wi.SealedAt = fromUS(minTS), fromUS(maxTS), fromUS(updated), fromUS(sealed)
		wi.LastAppendVersion, wi.SealedVersion = uint64(lastV), uint64(sealedV)
		out = append(out, wi)
	}
	return out, rows.Err()
}

func (m *sqlStore) RecordAppend(ctx context.Context, w storage.Window, rows int, minTS, maxTS time.Time, version uint64) error {
	// INSERT … SELECT … WHERE NOT EXISTS: an hourly window folded into a longer one of the same
	// partition is never recreated (a late RecordAppend for data that was folded with it).
	_, err := m.db.ExecContext(ctx, m.d.q(`
INSERT INTO windows (signal, tenant, start_us, partition, span_us, state, rows, min_ts_us, max_ts_us, last_append_version, updated_us)
SELECT ?, ?, ?, ?, ?, 'open', ?, ?, ?, ?, ?
WHERE CAST(? AS BIGINT) > CAST(? AS BIGINT) OR NOT EXISTS (SELECT 1 FROM folded f WHERE f.signal = ? AND f.tenant = ?
  AND f.partition = ? AND f.hour_us = ?)
ON CONFLICT (signal, tenant, start_us, partition, span_us) DO UPDATE SET
  rows = windows.rows + excluded.rows,
  min_ts_us = `+m.d.least()+`(windows.min_ts_us, excluded.min_ts_us),
  max_ts_us = `+m.d.greatest()+`(windows.max_ts_us, excluded.max_ts_us),
  last_append_version = `+m.d.greatest()+`(windows.last_append_version, excluded.last_append_version),
  state = CASE WHEN windows.state = 'sealed' THEN 'dirty' ELSE windows.state END,
  updated_us = excluded.updated_us`),
		w.Sig(), w.Tenant, us(w.Start), w.Partition, spanUS(w), rows, us(minTS), us(maxTS), int64(version), us(time.Now()),
		spanUS(w), hourUS, w.Sig(), w.Tenant, w.Partition, us(w.Start))
	return err
}

func (m *sqlStore) ListWindows(ctx context.Context, signal, tenant string, from, to time.Time) ([]WindowInfo, error) {
	if signal == "" {
		signal = "logs"
	}
	return m.windows(ctx, m.db, `signal = ? AND tenant = ? AND max_ts_us >= ? AND min_ts_us < ?`, "", signal, tenant, us(from), us(to))
}

func (m *sqlStore) WindowsToSeal(ctx context.Context, cutoff time.Time) ([]WindowInfo, error) {
	return m.windows(ctx, m.db, `(state = 'open' AND start_us + span_us <= ?) OR state = 'dirty'`, "", us(cutoff))
}

func (m *sqlStore) OpenWindows(ctx context.Context) ([]WindowInfo, error) {
	return m.windows(ctx, m.db, `state = 'open'`, "")
}

func (m *sqlStore) PartitionWindows(ctx context.Context, partition int) ([]WindowInfo, error) {
	return m.windows(ctx, m.db, `partition = ?`, "tenant, signal, start_us, span_us", partition)
}

func (m *sqlStore) FoldedHours(ctx context.Context, partition int) ([]FoldedHour, error) {
	rows, err := m.db.QueryContext(ctx, m.d.q(`SELECT signal, tenant, hour_us, dst_start_us, dst_span_us FROM folded
WHERE partition = ? ORDER BY hour_us`), partition)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []FoldedHour
	for rows.Next() {
		var sig, tenant string
		var hour, dstStart, dstSpan int64
		if err := rows.Scan(&sig, &tenant, &hour, &dstStart, &dstSpan); err != nil {
			return nil, err
		}
		h := storage.Window{Tenant: tenant, Start: fromUS(hour), Signal: sig, Partition: partition}
		d := storage.Window{Tenant: tenant, Start: fromUS(dstStart), Signal: sig, Partition: partition}.WithSpan(time.Duration(dstSpan) * time.Microsecond)
		out = append(out, FoldedHour{Hour: h, Dst: d})
	}
	return out, rows.Err()
}

func (m *sqlStore) MarkSealed(ctx context.Context, w storage.Window, v uint64, rows int64) error {
	k, args := key(w)
	now := us(time.Now())
	_, err := m.db.ExecContext(ctx, m.d.q(`UPDATE windows
SET state = 'sealed', sealed_version = ?, rows = ?, sealed_us = ?, updated_us = ?
WHERE `+k+` AND last_append_version <= ?`), append(append([]any{int64(v), rows, now, now}, args...), int64(v))...)
	return err
}

func (m *sqlStore) FoldWindow(ctx context.Context, src storage.Window, dst WindowInfo, dstSummary []byte, g Garbage) error {
	tx, err := m.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	d := dst.Window
	now := us(time.Now())
	if _, err := tx.ExecContext(ctx, m.d.q(`
INSERT INTO windows (signal, tenant, start_us, partition, span_us, state, rows, min_ts_us, max_ts_us, last_append_version, sealed_version, updated_us, sealed_us)
VALUES (?, ?, ?, ?, ?, 'sealed', ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT (signal, tenant, start_us, partition, span_us) DO UPDATE SET
  rows = excluded.rows,
  min_ts_us = `+m.d.least()+`(windows.min_ts_us, excluded.min_ts_us),
  max_ts_us = `+m.d.greatest()+`(windows.max_ts_us, excluded.max_ts_us),
  last_append_version = `+m.d.greatest()+`(windows.last_append_version, excluded.last_append_version),
  sealed_version = excluded.sealed_version,
  state = CASE WHEN windows.last_append_version > excluded.sealed_version THEN 'dirty' ELSE 'sealed' END,
  updated_us = excluded.updated_us, sealed_us = excluded.sealed_us`),
		d.Sig(), d.Tenant, us(d.Start), d.Partition, spanUS(d), dst.Rows, us(dst.MinTS), us(dst.MaxTS),
		int64(dst.SealedVersion), int64(dst.SealedVersion), now, now); err != nil {
		return fmt.Errorf("fold: upsert %s: %w", d.Key(), err)
	}
	if dstSummary != nil {
		if err := m.putSummary(ctx, tx, d, dst.SealedVersion, dstSummary); err != nil {
			return err
		}
	}
	k, args := key(src)
	for _, table := range []string{"windows", "summaries"} {
		if _, err := tx.ExecContext(ctx, m.d.q(`DELETE FROM `+table+` WHERE `+k), args...); err != nil {
			return fmt.Errorf("fold: remove %s: %w", src.Key(), err)
		}
	}
	if _, err := tx.ExecContext(ctx, m.d.q(`INSERT INTO folded (signal, tenant, partition, hour_us, dst_start_us, dst_span_us)
VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT (signal, tenant, partition, hour_us) DO NOTHING`),
		src.Sig(), src.Tenant, src.Partition, us(src.Start), us(d.Start), spanUS(d)); err != nil {
		return fmt.Errorf("fold: record %s: %w", src.Key(), err)
	}
	if g.URI != "" {
		if _, err := tx.ExecContext(ctx, m.d.q(`INSERT INTO garbage (uri, partition, delete_after_us) VALUES (?, ?, ?)
ON CONFLICT (uri) DO UPDATE SET delete_after_us = excluded.delete_after_us`), g.URI, g.Partition, us(g.After)); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (m *sqlStore) DueGarbage(ctx context.Context, partition int, now time.Time) ([]string, error) {
	rows, err := m.db.QueryContext(ctx, m.d.q(`SELECT uri FROM garbage WHERE partition = ? AND delete_after_us <= ? ORDER BY uri`),
		partition, us(now))
	if err != nil {
		return nil, err
	}
	return collectStrings(rows)
}

func (m *sqlStore) RemoveGarbage(ctx context.Context, uri string) error {
	_, err := m.db.ExecContext(ctx, m.d.q(`DELETE FROM garbage WHERE uri = ?`), uri)
	return err
}

type execer interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

func (m *sqlStore) putSummary(ctx context.Context, x execer, w storage.Window, v uint64, data []byte) error {
	_, err := x.ExecContext(ctx, m.d.q(`
INSERT INTO summaries (signal, tenant, start_us, partition, span_us, version, data) VALUES (?, ?, ?, ?, ?, ?, ?)
ON CONFLICT (signal, tenant, start_us, partition, span_us) DO UPDATE SET version = excluded.version, data = excluded.data`),
		w.Sig(), w.Tenant, us(w.Start), w.Partition, spanUS(w), int64(v), data)
	return err
}

func (m *sqlStore) PutSummary(ctx context.Context, w storage.Window, v uint64, data []byte) error {
	return m.putSummary(ctx, m.db, w, v, data)
}

// missingSummary selects sealed logs windows of a partition (a ? parameter) without a rollup
// for their sealed version.
const missingSummary = `signal = 'logs' AND state = 'sealed' AND partition = ? AND NOT EXISTS (SELECT 1 FROM summaries s
WHERE s.signal = windows.signal AND s.tenant = windows.tenant AND s.start_us = windows.start_us
  AND s.partition = windows.partition AND s.span_us = windows.span_us AND s.version = windows.sealed_version)`

func (m *sqlStore) SealedWithoutSummary(ctx context.Context, partition int) ([]WindowInfo, error) {
	return m.windows(ctx, m.db, missingSummary, "start_us DESC", partition)
}

func (m *sqlStore) Summary(ctx context.Context, w storage.Window, v uint64) ([]byte, error) {
	k, args := key(w)
	var data []byte
	err := m.db.QueryRowContext(ctx, m.d.q(`SELECT data FROM summaries WHERE `+k+` AND version = ?`), append(args, int64(v))...).Scan(&data)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return data, err
}

func (m *sqlStore) Heartbeat(ctx context.Context, addr string, partition int) error {
	_, err := m.db.ExecContext(ctx, m.d.q(`INSERT INTO nodes (addr, partition, heartbeat_us) VALUES (?, ?, ?)
ON CONFLICT (addr) DO UPDATE SET partition = excluded.partition, heartbeat_us = excluded.heartbeat_us`), addr, partition, us(time.Now()))
	return err
}

func (m *sqlStore) LeaveCluster(ctx context.Context, addr string) error {
	_, err := m.db.ExecContext(ctx, m.d.q(`DELETE FROM nodes WHERE addr = ?`), addr)
	return err
}

func (m *sqlStore) Nodes(ctx context.Context, since time.Time) ([]Node, error) {
	rows, err := m.db.QueryContext(ctx, m.d.q(`SELECT addr, partition FROM nodes WHERE heartbeat_us >= ? ORDER BY addr`), us(since))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Node
	for rows.Next() {
		var n Node
		if err := rows.Scan(&n.Addr, &n.Partition); err != nil {
			return nil, err
		}
		out = append(out, n)
	}
	return out, rows.Err()
}

func (m *sqlStore) Tenants(ctx context.Context) ([]string, error) {
	rows, err := m.db.QueryContext(ctx, `SELECT DISTINCT tenant FROM windows ORDER BY tenant`)
	if err != nil {
		return nil, err
	}
	return collectStrings(rows)
}

func collectStrings(rows *sql.Rows) ([]string, error) {
	defer rows.Close()
	var out []string
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

func (m *sqlStore) Close() error { return m.db.Close() }
