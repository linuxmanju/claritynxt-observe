// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

package server

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	searchpkg "github.com/linuxmanju/claritynxt-observe/internal/search"
	"github.com/linuxmanju/claritynxt-observe/internal/testutil"
)

// TestMultiNode runs three servers that share one Postgres metastore and one storage root,
// each writing its own partition, and checks that any node answers for all of them — both
// alone (each node reads every window) and clustered (windows spread over their owners).
// Requires LOGSEARCH_TEST_POSTGRES (e.g. postgres://postgres:test@127.0.0.1:55432/logsearch).
func TestMultiNode(t *testing.T) {
	t.Run("standalone", func(t *testing.T) { testMultiNode(t, false) })
	t.Run("clustered", func(t *testing.T) { testMultiNode(t, true) })
}

func testMultiNode(t *testing.T, clustered bool) {
	dsn := testutil.PostgresDSN(t, "logsearch_test_server")
	if dsn == "" {
		t.Skip("set LOGSEARCH_TEST_POSTGRES to run the multi-node test")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	pool.Exec(ctx, `TRUNCATE windows, summaries, nodes, folded, garbage`) // tables may not exist yet on a fresh database
	pool.Close()

	storageRoot := t.TempDir()
	const nodes = 3
	var bases []string
	var servers []*Server
	var stops []context.CancelFunc
	var errcs []<-chan error
	for i := 0; i < nodes; i++ {
		cfg := Config{Listen: "127.0.0.1:0", DataDir: t.TempDir(), StorageRoot: storageRoot, Metastore: dsn,
			Partition: i, SealInterval: time.Hour, SealGrace: time.Millisecond, CleanupGrace: time.Nanosecond, PrewarmWindow: -1}
		if clustered {
			cfg.Advertise, cfg.ClusterSecret = "127.0.0.1:0", "s3cret"
		}
		srv, err := New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		sctx, cancel := context.WithCancel(ctx)
		errc, err := srv.Start(sctx)
		if err != nil {
			t.Fatal(err)
		}
		servers, stops, errcs = append(servers, srv), append(stops, cancel), append(errcs, errc)
		bases = append(bases, "http://"+srv.Addr())
	}
	defer func() {
		for i := range stops {
			stops[i]()
			<-errcs[i]
		}
	}()

	// Each node ingests 300 records into the same (closed) past hour; timestamps interleave
	// across nodes, so the newest records of the hour are spread over all partitions.
	past := time.Now().UTC().Add(-2 * time.Hour).Truncate(time.Hour).Add(5 * time.Minute)
	type rec struct {
		ts time.Time
		id string
	}
	var all []rec
	for node := 0; node < nodes; node++ {
		var nd bytes.Buffer
		for i := 0; i < 300; i++ {
			n := i*nodes + node
			ts := past.Add(time.Duration(n) * time.Second)
			id := fmt.Sprintf("r%04d", n)
			all = append(all, rec{ts, id})
			fmt.Fprintf(&nd, `{"ts":%q,"service":"svc-%d","level":"INFO","message":"timeout id %s","trace_id":%q}`+"\n",
				ts.Format(time.RFC3339Nano), node, id, id)
		}
		resp, err := http.Post(bases[node]+"/api/v1/acme/ingest", "application/x-ndjson", &nd)
		if err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != 200 {
			t.Fatalf("node %d ingest: %d %s", node, resp.StatusCode, b)
		}
	}
	slices.SortFunc(all, func(a, b rec) int { return b.ts.Compare(a.ts) }) // newest first

	if clustered {
		// Wait until every node sees all three, then check the internal endpoint needs the secret.
		deadline := time.Now().Add(15 * time.Second)
		for _, srv := range servers {
			for len(srv.engine.Cluster.Nodes()) != nodes {
				if time.Now().After(deadline) {
					t.Fatalf("membership: %v", srv.engine.Cluster.Nodes())
				}
				time.Sleep(100 * time.Millisecond)
			}
		}
		resp, err := http.Post(bases[0]+"/internal/v1/leaf", "application/json", bytes.NewReader([]byte(`{}`)))
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusForbidden {
			t.Fatalf("leaf without secret: %d, want 403", resp.StatusCode)
		}
	}

	search := func(node int, q string, limit int) ([]string, int64, int) {
		t.Helper()
		v := url.Values{"q": {q}, "start": {"now-4h"}, "end": {"now"}, "limit": {fmt.Sprint(limit)}, "count": {"true"}}
		resp, err := http.Get(bases[node] + "/api/v1/acme/search?" + v.Encode())
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var sr struct {
			Hits []struct {
				TraceID string `json:"trace_id"`
			} `json:"hits"`
			NumHits      *int64 `json:"num_hits"`
			WindowsTotal int    `json:"windows_total"`
		}
		json.NewDecoder(resp.Body).Decode(&sr)
		var ids []string
		for _, h := range sr.Hits {
			ids = append(ids, h.TraceID)
		}
		return ids, *sr.NumHits, sr.WindowsTotal
	}
	check := func(stage string) {
		t.Helper()
		var want []string
		for _, r := range all[:25] {
			want = append(want, r.id)
		}
		for node := 0; node < nodes; node++ { // every node answers for the whole cluster
			for _, q := range []string{"*", "timeout"} {
				ids, total, windows := search(node, q, 25)
				if !slices.Equal(ids, want) || total != int64(len(all)) || windows != nodes {
					t.Fatalf("%s: node %d %q → %d hits of %d over %d windows, first %v; want %v… of %d over %d",
						stage, node, q, len(ids), total, windows, ids[:min(3, len(ids))], want[:3], len(all), nodes)
				}
			}
		}
	}
	check("before seal")

	// Each node seals only its own partition.
	for i, srv := range servers {
		n, err := srv.sealer.RunOnce(ctx)
		if err != nil || n != 1 {
			t.Fatalf("node %d sealed %d windows (err %v), want exactly its own partition", i, n, err)
		}
	}
	for i, srv := range servers {
		if n, _ := srv.sealer.RunOnce(ctx); n != 0 {
			t.Fatalf("node %d sealed %d more windows on a second pass", i, n)
		}
	}
	check("after seal")
	if !clustered {
		return
	}
	served, fallbacks := searchpkg.LeafStats()
	if served == 0 || fallbacks != 0 {
		t.Fatalf("leaf requests served %d, fallbacks %d: want remote work and no failures", served, fallbacks)
	}

	// A node dies: until the others notice, its windows fail over to the querying node.
	stops[2]()
	<-errcs[2]
	stops[2], errcs[2] = func() {}, closedErrc()
	ids, total, _ := search(0, "timeout", 25)
	if total != int64(len(all)) || len(ids) != 25 || ids[0] != all[0].id {
		t.Fatalf("after node loss: %d hits of %d, first %v", len(ids), total, ids[:min(1, len(ids))])
	}
}

func closedErrc() <-chan error {
	c := make(chan error)
	close(c)
	return c
}
