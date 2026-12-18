// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

// Command logsearch is the ClarityNxt Observe server and CLI.
//
//	logsearch serve     run the all-in-one server (ingest + search + sealer)
//	logsearch loggen    send synthetic logs to a server (quickstart / load testing)
//	logsearch tracegen  send synthetic multi-service traces with correlated logs
//	logsearch search    query a server from the terminal
//	logsearch version   print the version
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/linuxmanju/claritynxt-observe/internal/server"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "serve":
		err = serve(os.Args[2:])
	case "loggen":
		err = loggen(os.Args[2:])
	case "tracegen":
		err = tracegen(os.Args[2:])
	case "bench":
		err = bench(os.Args[2:])
	case "search":
		err = searchCmd(os.Args[2:])
	case "health":
		err = health(os.Args[2:])
	case "version", "--version", "-v":
		fmt.Println("logsearch", server.Version)
	case "help", "-h", "--help":
		usage()
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n\n", os.Args[1])
		usage()
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprint(os.Stderr, `ClarityNxt Observe `+server.Version+`

Usage:
  logsearch serve   [flags]   run the server (see 'logsearch serve -h')
  logsearch loggen  [flags]   send synthetic logs to a server
  logsearch tracegen [flags]  send synthetic multi-service traces (+ correlated logs)
  logsearch bench   [flags]   run the standard query suite against a server
  logsearch search  [flags]   query a server
  logsearch health  [-url]    exit 0 if the server is ready (for container health checks)
  logsearch version
`)
}

// env returns the LOGSEARCH_<NAME> environment variable or def.
func env(name, def string) string {
	if v := os.Getenv("LOGSEARCH_" + name); v != "" {
		return v
	}
	return def
}

func envDur(name string, def time.Duration) time.Duration {
	if d, err := time.ParseDuration(env(name, "")); err == nil {
		return d
	}
	return def
}

func envInt(name string, def int) int {
	if n, err := strconv.Atoi(env(name, "")); err == nil {
		return n
	}
	return def
}

func envBool(name string) bool { b, _ := strconv.ParseBool(env(name, "false")); return b }

func parseBytes(s string) (uint64, error) {
	s = strings.TrimSpace(strings.ToUpper(s))
	if s == "AUTO" || s == "" {
		return 0, nil // server picks from available memory
	}
	mult := uint64(1)
	for _, u := range []struct {
		suffix string
		m      uint64
	}{{"GIB", 1 << 30}, {"MIB", 1 << 20}, {"KIB", 1 << 10}, {"GB", 1e9}, {"MB", 1e6}, {"KB", 1e3}} {
		if strings.HasSuffix(s, u.suffix) {
			s, mult = strings.TrimSuffix(s, u.suffix), u.m
			break
		}
	}
	n, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
	if err != nil {
		return 0, fmt.Errorf("bad size %q", s)
	}
	return uint64(n * float64(mult)), nil
}

func health(args []string) error {
	fs := flag.NewFlagSet("health", flag.ExitOnError)
	target := fs.String("url", env("URL", "http://127.0.0.1:7280"), "server URL [LOGSEARCH_URL]")
	fs.Parse(args)
	c := http.Client{Timeout: 3 * time.Second}
	resp, err := c.Get(strings.TrimRight(*target, "/") + "/health/readyz")
	if err != nil {
		return err
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("not ready: %s", resp.Status)
	}
	return nil
}

func serve(args []string) error {
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	var c server.Config
	fs.StringVar(&c.Listen, "listen", env("LISTEN", ":7280"), "HTTP listen address [LOGSEARCH_LISTEN]")
	fs.StringVar(&c.DataDir, "data-dir", env("DATA_DIR", "./data"), "local state directory: metastore, caches [LOGSEARCH_DATA_DIR]")
	fs.StringVar(&c.StorageRoot, "storage-root", env("STORAGE_ROOT", ""), "where logs are stored: local path or s3://bucket/prefix (default <data-dir>/storage) [LOGSEARCH_STORAGE_ROOT]")
	fs.StringVar(&c.DefaultTenant, "default-tenant", env("DEFAULT_TENANT", "default"), "tenant for OTLP requests without an X-Tenant header [LOGSEARCH_DEFAULT_TENANT]")
	fs.StringVar(&c.S3Region, "s3-region", env("S3_REGION", os.Getenv("AWS_REGION")), "S3 region [LOGSEARCH_S3_REGION, AWS_REGION]")
	fs.StringVar(&c.S3Endpoint, "s3-endpoint", env("S3_ENDPOINT", ""), "S3-compatible endpoint URL, e.g. MinIO [LOGSEARCH_S3_ENDPOINT]")
	fs.BoolVar(&c.S3AllowHTTP, "s3-allow-http", envBool("S3_ALLOW_HTTP"), "allow plain HTTP to the S3 endpoint [LOGSEARCH_S3_ALLOW_HTTP]")
	fs.StringVar(&c.Metastore, "metastore", env("METASTORE", ""), "shared metastore postgres://user:pass@host:5432/db, or a SQLite path (default <data-dir>/metastore.db) [LOGSEARCH_METASTORE]")
	fs.IntVar(&c.Partition, "partition", envInt("PARTITION", 0), "partition this ingest node writes; give every ingest node a distinct one (e.g. its StatefulSet ordinal) [LOGSEARCH_PARTITION]")
	fs.DurationVar(&c.FlushInterval, "flush-interval", envDur("FLUSH_INTERVAL", 500*time.Millisecond), "max time a record waits before commit [LOGSEARCH_FLUSH_INTERVAL]")
	fs.DurationVar(&c.SealGrace, "seal-grace", envDur("SEAL_GRACE", 5*time.Minute), "wait after a window ends before sealing it [LOGSEARCH_SEAL_GRACE]")
	fs.DurationVar(&c.SealInterval, "seal-interval", envDur("SEAL_INTERVAL", 30*time.Second), "how often the sealer looks for work [LOGSEARCH_SEAL_INTERVAL]")
	fs.DurationVar(&c.CleanupGrace, "cleanup-grace", envDur("CLEANUP_GRACE", time.Hour), "keep old dataset versions this long for external readers [LOGSEARCH_CLEANUP_GRACE]")
	fs.DurationVar(&c.PrewarmWindow, "prewarm", envDur("PREWARM", 24*time.Hour), "preload indexes of sealed windows this recent into the index cache; 0 = default 24h, negative = off [LOGSEARCH_PREWARM]")
	fs.StringVar(&c.Advertise, "advertise", env("ADVERTISE", ""), "host:port other nodes reach this one at; set on every node sharing a metastore to spread queries over them (e.g. $(POD_IP):7280) [LOGSEARCH_ADVERTISE]")
	fs.StringVar(&c.ClusterSecret, "cluster-secret", env("CLUSTER_SECRET", ""), "shared secret for node-to-node requests [LOGSEARCH_CLUSTER_SECRET]")
	mergeSpan := fs.Duration("merge-span", envDur("MERGE_SPAN", 6*time.Hour), "fold closed hours into windows this long (whole hours dividing a day); 0 = keep hourly windows [LOGSEARCH_MERGE_SPAN]")
	fs.DurationVar(&c.GarbageDelay, "garbage-delay", envDur("GARBAGE_DELAY", 10*time.Minute), "keep a folded hour's dataset this long for readers that still have it open [LOGSEARCH_GARBAGE_DELAY]")
	hotTail := fs.Bool("hot-tail", envBool("HOT_TAIL") || os.Getenv("LOGSEARCH_HOT_TAIL") == "", "keep local copies of the open windows this node writes, so queries on the newest data read local disk (object storage only) [LOGSEARCH_HOT_TAIL]")
	disk := fs.String("disk-cache", env("DISK_CACHE", "auto"), "local disk cache of sealed windows (object storage only), under <data-dir>/cache; auto = half the free space, off = disabled [LOGSEARCH_DISK_CACHE]")
	cache := fs.String("index-cache", env("INDEX_CACHE", "auto"), "in-memory index cache size; auto = 15% of available memory (25% from 8GiB), ≤ 32GiB [LOGSEARCH_INDEX_CACHE]")
	pool := fs.String("lance-mem-pool", env("LANCE_MEM_POOL", "auto"), "Lance memory pool for index builds; auto = 25% of available memory, ≤ 4GiB [LOGSEARCH_LANCE_MEM_POOL]")
	level := fs.String("log-level", env("LOG_LEVEL", "info"), "debug|info|warn|error [LOGSEARCH_LOG_LEVEL]")
	fs.Parse(args)

	var err error
	if c.IndexCacheBytes, err = parseBytes(*cache); err != nil {
		return err
	}
	if c.LanceMemPool, err = parseBytes(*pool); err != nil {
		return err
	}
	c.NoHotTail = !*hotTail
	c.MergeSpan = *mergeSpan
	if c.MergeSpan == 0 {
		c.MergeSpan = -1 // off
	}
	if strings.EqualFold(strings.TrimSpace(*disk), "off") {
		c.DiskCacheBytes = -1
	} else {
		n, err := parseBytes(*disk)
		if err != nil {
			return err
		}
		c.DiskCacheBytes = int64(n)
	}
	var lv slog.Level
	if err := lv.UnmarshalText([]byte(*level)); err != nil {
		return fmt.Errorf("bad log level %q", *level)
	}
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: lv})))

	srv, err := server.New(c)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return srv.Run(ctx)
}
