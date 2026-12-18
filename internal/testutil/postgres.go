// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

// Package testutil holds helpers shared by tests.
package testutil

import (
	"context"
	"net/url"
	"os"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
)

// PostgresDSN returns the test Postgres DSN (LOGSEARCH_TEST_POSTGRES) pointed at its own
// schema, so packages tested in parallel by `go test ./...` don't truncate each other's
// tables. It returns "" if no test Postgres is configured.
func PostgresDSN(t *testing.T, schema string) string {
	t.Helper()
	dsn := os.Getenv("LOGSEARCH_TEST_POSTGRES")
	if dsn == "" {
		return ""
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if _, err := pool.Exec(ctx, `CREATE SCHEMA IF NOT EXISTS `+schema); err != nil {
		t.Fatal(err)
	}
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	q := u.Query()
	q.Set("search_path", schema)
	u.RawQuery = q.Encode()
	return u.String()
}
