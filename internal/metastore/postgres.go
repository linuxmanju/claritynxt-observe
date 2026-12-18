// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

package metastore

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	_ "github.com/jackc/pgx/v5/stdlib" // database/sql driver "pgx"
)

// schemaLockID serialises schema creation across nodes starting at the same time.
const schemaLockID = 7_280_001

// pgMigrate upgrades older Postgres metastores in place (see migrateSQLite). It runs before
// the schema, under the advisory lock.
const pgMigrate = `
DO $$ BEGIN
  IF to_regclass('windows') IS NOT NULL AND NOT EXISTS (SELECT 1 FROM information_schema.columns
      WHERE table_name = 'windows' AND column_name = 'span_us') THEN
    ALTER TABLE windows ADD COLUMN span_us BIGINT NOT NULL DEFAULT 3600000000;
    ALTER TABLE windows DROP CONSTRAINT windows_pkey;
    ALTER TABLE windows ADD PRIMARY KEY (signal, tenant, start_us, partition, span_us);
  END IF;
  IF to_regclass('summaries') IS NOT NULL AND NOT EXISTS (SELECT 1 FROM information_schema.columns
      WHERE table_name = 'summaries' AND column_name = 'span_us') THEN
    DROP TABLE summaries;
  END IF;
  IF to_regclass('nodes') IS NOT NULL AND NOT EXISTS (SELECT 1 FROM information_schema.columns
      WHERE table_name = 'nodes' AND column_name = 'partition') THEN
    DROP TABLE nodes;
  END IF;
END $$;`

// OpenPostgres connects to dsn (postgres://user:pass@host:5432/db?sslmode=…), a metastore
// shared by many nodes (e.g. Aurora / RDS PostgreSQL), and ensures the schema exists.
func OpenPostgres(ctx context.Context, dsn string) (Metastore, error) {
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return nil, fmt.Errorf("metastore: postgres: %w", err)
	}
	db.SetMaxOpenConns(32)
	db.SetMaxIdleConns(32)
	conn, err := db.Conn(ctx)
	if err != nil {
		db.Close()
		return nil, fmt.Errorf("metastore: postgres connect: %w", err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, `SELECT pg_advisory_lock($1)`, schemaLockID); err != nil {
		db.Close()
		return nil, err
	}
	d := dialect{postgres: true}
	_, err = conn.ExecContext(ctx, pgMigrate)
	if err == nil {
		_, err = conn.ExecContext(ctx, schemaFor(d))
	}
	conn.ExecContext(ctx, `SELECT pg_advisory_unlock($1)`, schemaLockID)
	if err != nil {
		db.Close()
		return nil, fmt.Errorf("metastore: postgres schema: %w", err)
	}
	return &sqlStore{db: db, d: d}, nil
}

// Open opens the metastore named by spec: a postgres:// or postgresql:// URL, or a local
// SQLite file path.
func Open(ctx context.Context, spec string) (Metastore, error) {
	if strings.HasPrefix(spec, "postgres://") || strings.HasPrefix(spec, "postgresql://") {
		return OpenPostgres(ctx, spec)
	}
	return OpenSQLite(spec)
}
