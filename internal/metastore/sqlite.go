// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

package metastore

import (
	"database/sql"
	"fmt"
	"slices"
	"strings"

	_ "modernc.org/sqlite" // pure-Go SQLite driver (cgo-free)
)

// OpenSQLite opens (or creates) a single-node metastore in a local SQLite file.
func OpenSQLite(path string) (Metastore, error) {
	db, err := sql.Open("sqlite", "file:"+path+"?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=synchronous(NORMAL)")
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1) // SQLite: serialize writers
	d := dialect{}
	if err := migrateSQLite(db, d); err != nil {
		db.Close()
		return nil, fmt.Errorf("metastore: migrate: %w", err)
	}
	if _, err := db.Exec(schemaFor(d)); err != nil {
		db.Close()
		return nil, fmt.Errorf("metastore: init schema: %w", err)
	}
	return &sqlStore{db: db, d: d}, nil
}

func tableColumns(db *sql.DB, table string) ([]string, error) {
	rows, err := db.Query(`PRAGMA table_info(` + table + `)`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var cols []string
	for rows.Next() {
		var cid, notnull, pk int
		var name, typ string
		var dflt sql.NullString
		if err := rows.Scan(&cid, &name, &typ, &notnull, &dflt, &pk); err != nil {
			return nil, err
		}
		cols = append(cols, name)
	}
	return cols, rows.Err()
}

// migrateSQLite upgrades older metastores in place:
//   - v0.1: windows keyed by tenant+hour (logs only)          → signal 'logs', partition 0
//   - v0.2: windows keyed by signal+tenant+hour (no partition) → partition 0
//   - v0.3: no span (all windows hourly)                       → span 1 h
//
// Rollups and node heartbeats are regenerated, so their tables are simply recreated.
func migrateSQLite(db *sql.DB, d dialect) error {
	cols, err := tableColumns(db, "windows")
	if err != nil {
		return err
	}
	if len(cols) > 0 && !slices.Contains(cols, "span_us") {
		have := []string{"tenant", "start_us", "state", "rows", "min_ts_us", "max_ts_us", "last_append_version", "sealed_version", "updated_us", "sealed_us"}
		sel := slices.Clone(have)
		for _, c := range []string{"signal", "partition"} {
			if slices.Contains(cols, c) {
				have, sel = append(have, c), append(sel, c)
			} else if c == "signal" {
				have, sel = append(have, c), append(sel, "'logs'")
			}
		}
		createWindows := strings.SplitN(schemaFor(d), "CREATE INDEX", 2)[0]
		tx, err := db.Begin()
		if err != nil {
			return err
		}
		defer tx.Rollback()
		for _, stmt := range []string{
			`ALTER TABLE windows RENAME TO windows_old`,
			`DROP INDEX IF EXISTS windows_state`,
			createWindows,
			`INSERT INTO windows (` + strings.Join(have, ", ") + `) SELECT ` + strings.Join(sel, ", ") + ` FROM windows_old`,
			`DROP TABLE windows_old`,
		} {
			if _, err := tx.Exec(stmt); err != nil {
				return fmt.Errorf("%s: %w", strings.Fields(stmt)[0], err)
			}
		}
		if err := tx.Commit(); err != nil {
			return err
		}
	}
	for table, need := range map[string]string{"summaries": "span_us", "nodes": "partition"} {
		c, err := tableColumns(db, table)
		if err != nil {
			return err
		}
		if len(c) > 0 && !slices.Contains(c, need) {
			if _, err := db.Exec(`DROP TABLE ` + table); err != nil {
				return err
			}
		}
	}
	return nil
}
