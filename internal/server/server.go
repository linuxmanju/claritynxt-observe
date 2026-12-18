// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

// Package server wires ingest, search and sealing into one HTTP server.
package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/linuxmanju/claritynxt-observe/internal/esapi"
	"github.com/linuxmanju/claritynxt-observe/internal/ingest"
	"github.com/linuxmanju/claritynxt-observe/internal/jaeger"
	"github.com/linuxmanju/claritynxt-observe/internal/metastore"
	"github.com/linuxmanju/claritynxt-observe/internal/sealer"
	"github.com/linuxmanju/claritynxt-observe/internal/search"
	"github.com/linuxmanju/claritynxt-observe/internal/storage"
)

// Version is set at build time (-ldflags "-X .../internal/server.Version=v0.1.0").
var Version = "dev"

// Config configures the all-in-one server.
type Config struct {
	Listen        string
	DataDir       string // local state: metastore (SQLite), native-library cache
	Metastore     string // postgres:// URL for a shared metastore, or a SQLite path (default <DataDir>/metastore.db)
	StorageRoot   string // local path or s3://bucket/prefix (default <DataDir>/storage)
	DefaultTenant string

	S3Region    string
	S3Endpoint  string // for S3-compatible stores (MinIO etc.)
	S3AllowHTTP bool

	FlushInterval time.Duration
	Partition     int // partition this node writes; distinct per ingest node (e.g. StatefulSet ordinal)
	SealGrace     time.Duration
	SealInterval  time.Duration
	CleanupGrace  time.Duration

	IndexCacheBytes uint64 // 0 = auto (15% of available memory, 25% from 8 GiB; ≤ 32 GiB)
	// PrewarmWindow: load the indexes of sealed windows this recent into the index cache in
	// the background, so first queries don't fetch them from object storage (0 = 24h, <0 = off).
	PrewarmWindow time.Duration
	// MergeSpan folds each closed hour into the window of this length containing it (0 = 6 h,
	// negative = keep hourly windows); GarbageDelay keeps folded hours' datasets this long.
	MergeSpan    time.Duration
	GarbageDelay time.Duration
	// NoHotTail disables local copies of the open windows this node writes (used by queries
	// on the newest data; object storage roots only).
	NoHotTail bool
	// DiskCacheBytes bounds the local copies of sealed windows kept under <DataDir>/cache
	// (object-storage roots only). 0 = auto (half the free disk space), <0 = off.
	DiskCacheBytes int64

	// Advertise is the host:port other nodes reach this one at. Set it (e.g. to the pod IP)
	// on every node sharing a metastore to spread each query's windows over the nodes.
	// Empty = this node answers queries alone.
	Advertise string
	// ClusterSecret, if set, must accompany internal node-to-node requests (same on all nodes).
	ClusterSecret string
	LanceMemPool  uint64 // bytes for Lance's sort/index memory pool; 0 = auto (25%, ≤ 4 GiB)

	memorySource string
	memoryAvail  uint64
}

// Defaults fills unset fields.
func (c *Config) Defaults() {
	if c.Listen == "" {
		c.Listen = ":7280"
	}
	if c.DataDir == "" {
		c.DataDir = "./data"
	}
	if c.StorageRoot == "" {
		c.StorageRoot = filepath.Join(c.DataDir, "storage")
	}
	if c.DefaultTenant == "" {
		c.DefaultTenant = "default"
	}
	if c.FlushInterval == 0 {
		c.FlushInterval = 500 * time.Millisecond
	}
	if c.SealGrace == 0 {
		c.SealGrace = 5 * time.Minute
	}
	if c.SealInterval == 0 {
		c.SealInterval = 30 * time.Second
	}
	if c.CleanupGrace == 0 {
		c.CleanupGrace = time.Hour
	}
	if c.LanceMemPool == 0 || c.IndexCacheBytes == 0 {
		avail, source, ok := AvailableMemory()
		pool, cache := memoryBudget(avail, ok)
		if c.LanceMemPool == 0 {
			c.LanceMemPool = pool
		}
		if c.IndexCacheBytes == 0 {
			c.IndexCacheBytes = cache
		}
		c.memorySource = source
		c.memoryAvail = avail
	}
}

// prepareEnv applies the lance-go runtime guardrails. It must run before any Lance call.
func prepareEnv(c *Config) error {
	// lance-go unpacks its native library into the user cache dir; services often have no $HOME.
	if os.Getenv("HOME") == "" && os.Getenv("XDG_CACHE_HOME") == "" && os.Getenv("LANCE_LIB_PATH") == "" {
		dir := filepath.Join(c.DataDir, "cache")
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
		os.Setenv("XDG_CACHE_HOME", dir)
	}
	// The 1.2 GB native default fails index builds on large windows.
	if os.Getenv("LANCE_MEM_POOL_SIZE") == "" {
		os.Setenv("LANCE_MEM_POOL_SIZE", strconv.FormatUint(c.LanceMemPool, 10))
	}
	return nil
}

func (c *Config) storageOptions() map[string]string {
	if !strings.HasPrefix(c.StorageRoot, "s3://") {
		return nil
	}
	o := map[string]string{}
	set := func(k, v string) {
		if v != "" {
			o[k] = v
		}
	}
	set("aws_region", c.S3Region)
	set("aws_endpoint", c.S3Endpoint)
	if c.S3AllowHTTP {
		o["aws_allow_http"] = "true"
	}
	set("aws_access_key_id", os.Getenv("AWS_ACCESS_KEY_ID"))
	set("aws_secret_access_key", os.Getenv("AWS_SECRET_ACCESS_KEY"))
	set("aws_session_token", os.Getenv("AWS_SESSION_TOKEN"))
	return o
}

// Server is the running service.
type Server struct {
	cfg    Config
	store  *storage.Store
	meta   metastore.Metastore
	buffer *ingest.LogBuffer
	spans  *ingest.SpanBuffer
	sealer *sealer.Sealer
	engine *search.Engine
	http   *http.Server
	ln     net.Listener
}

// New opens storage and the metastore and builds the HTTP handler.
func New(cfg Config) (*Server, error) {
	cfg.Defaults()
	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		return nil, err
	}
	if err := prepareEnv(&cfg); err != nil {
		return nil, err
	}
	if strings.HasPrefix(cfg.StorageRoot, "s3://") && cfg.S3Region == "" && cfg.S3Endpoint == "" {
		if r := detectRegion(context.Background()); r != "" {
			cfg.S3Region = r
			slog.Info("detected AWS region from instance metadata", "region", r)
		}
	}
	if !strings.Contains(cfg.StorageRoot, "://") {
		if err := os.MkdirAll(cfg.StorageRoot, 0o755); err != nil {
			return nil, err
		}
	}
	store, err := storage.New(storage.Options{
		Root: cfg.StorageRoot, StorageOptions: cfg.storageOptions(),
		CleanupGrace: cfg.CleanupGrace, IndexCacheBytes: cfg.IndexCacheBytes,
		DiskCacheDir: filepath.Join(cfg.DataDir, "cache"), DiskCacheBytes: cfg.diskCacheBudget(),
		TailDir: cfg.tailDir(),
		// The time-order sort runs in Lance's memory pool: ~512 bytes per row, so a 4 GiB pool
		// sorts windows of up to ~8M rows, a 768 MiB one ~1.5M.
		SortMaxRows: max(cfg.LanceMemPool/512, 256<<10),
	})
	if err != nil {
		return nil, err
	}
	if cfg.Metastore == "" {
		cfg.Metastore = filepath.Join(cfg.DataDir, "metastore.db")
	}
	meta, err := metastore.Open(context.Background(), cfg.Metastore)
	if err != nil {
		store.Close()
		return nil, err
	}
	s := &Server{cfg: cfg, store: store, meta: meta}
	bopts := ingest.Options{FlushInterval: cfg.FlushInterval, Partition: cfg.Partition}
	s.buffer = ingest.NewBuffer(store, meta, bopts)
	s.spans = ingest.NewSpanBuffer(store, meta, bopts)
	if cfg.MergeSpan > 0 && (cfg.MergeSpan%time.Hour != 0 || (24*time.Hour)%cfg.MergeSpan != 0 || cfg.MergeSpan == time.Hour) {
		store.Close()
		return nil, fmt.Errorf("merge span %v: use whole hours that divide a day (2h, 3h, 4h, 6h, 8h, 12h, 24h)", cfg.MergeSpan)
	}
	// Appends for hours this partition already folded go to their longer window.
	folded, err := meta.FoldedHours(context.Background(), cfg.Partition)
	if err != nil {
		store.Close()
		return nil, fmt.Errorf("load folded hours: %w", err)
	}
	routes := make(map[storage.Window]storage.Window, len(folded))
	for _, f := range folded {
		routes[f.Hour] = f.Dst
	}
	store.SetFolded(routes)
	s.sealer = &sealer.Sealer{Store: store, Meta: meta, Interval: cfg.SealInterval, Grace: cfg.SealGrace, Partition: cfg.Partition,
		MergeSpan: cfg.MergeSpan, GarbageDelay: cfg.GarbageDelay}

	mux := http.NewServeMux()
	(&ingest.Handler{Buffer: s.buffer, Spans: s.spans, DefaultTenant: cfg.DefaultTenant}).Register(mux)
	engine := &search.Engine{Store: store, Meta: meta, Partition: cfg.Partition}
	s.engine = engine
	if cfg.Advertise != "" {
		engine.Cluster = &search.Cluster{Self: cfg.Advertise, Partition: cfg.Partition, Meta: meta, Secret: cfg.ClusterSecret,
			Client: &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 64, IdleConnTimeout: time.Minute}}}
		(&search.LeafHandler{Engine: engine, Secret: cfg.ClusterSecret}).Register(mux)
	}
	(&search.Handler{Engine: engine}).Register(mux)
	(&esapi.Handler{Engine: engine, Meta: meta, Version: Version}).Register(mux)
	(&jaeger.Handler{Engine: engine}).Register(mux)
	mux.HandleFunc("GET /health/livez", func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("ok\n")) })
	mux.HandleFunc("GET /health/readyz", s.ready)
	mux.HandleFunc("GET /api/v1/version", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]string{"version": Version, "data_storage_version": storage.DataStorageVersion})
	})
	mux.HandleFunc("GET /api/v1/tenants", s.tenants)
	s.http = &http.Server{
		Handler:           logRequests(mux),
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       2 * time.Minute,
	}
	return s, nil
}

func (s *Server) ready(w http.ResponseWriter, r *http.Request) {
	if _, err := s.meta.Tenants(r.Context()); err != nil {
		http.Error(w, "metastore unavailable: "+err.Error(), http.StatusServiceUnavailable)
		return
	}
	w.Write([]byte("ok\n"))
}

func (s *Server) tenants(w http.ResponseWriter, r *http.Request) {
	ts, err := s.meta.Tenants(r.Context())
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if ts == nil {
		ts = []string{}
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string][]string{"tenants": ts})
}

// Addr returns the listening address (after Start).
func (s *Server) Addr() string { return s.ln.Addr().String() }

// Run serves until ctx is cancelled, then shuts down gracefully: stop accepting
// requests, flush buffered records, stop the sealer, close storage.
func (s *Server) Run(ctx context.Context) error {
	ln, err := net.Listen("tcp", s.cfg.Listen)
	if err != nil {
		return err
	}
	s.ln = ln
	return s.serve(ctx)
}

// Start listens without blocking (used by tests); call Run-equivalent shutdown via ctx.
func (s *Server) Start(ctx context.Context) (<-chan error, error) {
	ln, err := net.Listen("tcp", s.cfg.Listen)
	if err != nil {
		return nil, err
	}
	s.ln = ln
	errc := make(chan error, 1)
	go func() { errc <- s.serve(ctx) }()
	return errc, nil
}

func (s *Server) serve(ctx context.Context) error {
	bgCtx, stopBG := context.WithCancel(context.Background())
	var bg sync.WaitGroup
	bg.Add(4)
	if c := s.engine.Cluster; c != nil {
		// An advertised port of 0 means "the port we're listening on" (tests, ephemeral ports).
		if host, port, err := net.SplitHostPort(c.Self); err == nil && port == "0" {
			_, lport, _ := net.SplitHostPort(s.ln.Addr().String())
			c.Self = net.JoinHostPort(host, lport)
		}
		bg.Add(1)
		go func() { defer bg.Done(); s.engine.Cluster.Run(bgCtx) }()
	}
	go func() { defer bg.Done(); s.buffer.Run(bgCtx) }()
	go func() { defer bg.Done(); s.spans.Run(bgCtx) }()
	go func() { defer bg.Done(); s.sealer.Run(bgCtx) }()
	go func() { defer bg.Done(); s.engine.RunWarmer(bgCtx, s.cfg.PrewarmWindow, time.Minute) }()

	slog.Info("ClarityNxt Observe started", "version", Version, "listen", s.ln.Addr().String(),
		"storage", s.cfg.StorageRoot, "data_dir", s.cfg.DataDir, "partition", s.cfg.Partition, "advertise", s.cfg.Advertise, "metastore", redactDSN(s.cfg.Metastore),
		"memory_available_mib", s.cfg.memoryAvail>>20, "memory_source", s.cfg.memorySource,
		"lance_mem_pool_mib", s.cfg.LanceMemPool>>20, "index_cache_mib", s.cfg.IndexCacheBytes>>20)
	errc := make(chan error, 1)
	go func() { errc <- s.http.Serve(s.ln) }()

	var serveErr error
	select {
	case <-ctx.Done():
	case serveErr = <-errc:
	}
	slog.Info("shutting down")
	shutCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := s.http.Shutdown(shutCtx); err != nil {
		slog.Warn("http shutdown", "err", err)
	}
	stopBG() // buffer.Run flushes everything still buffered before returning
	bg.Wait()
	s.meta.Close()
	s.store.Close()
	if serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
		return serveErr
	}
	return nil
}

type statusWriter struct {
	http.ResponseWriter
	code int
}

func (w *statusWriter) WriteHeader(c int) { w.code = c; w.ResponseWriter.WriteHeader(c) }

func logRequests(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		sw := &statusWriter{ResponseWriter: w, code: 200}
		next.ServeHTTP(sw, r)
		if strings.HasPrefix(r.URL.Path, "/health") {
			return
		}
		slog.Debug("http", "method", r.Method, "path", r.URL.Path, "status", sw.code, "took", time.Since(start).Round(time.Microsecond))
	})
}

// redactDSN hides the password in a postgres:// URL for logging.
func redactDSN(dsn string) string {
	u, err := url.Parse(dsn)
	if err != nil || u.User == nil {
		return dsn
	}
	if _, has := u.User.Password(); has {
		u.User = url.UserPassword(u.User.Username(), "xxxxx")
	}
	return u.String()
}

// String summarises the config (no secrets).
func (c Config) String() string {
	return fmt.Sprintf("listen=%s data_dir=%s storage=%s default_tenant=%s", c.Listen, c.DataDir, c.StorageRoot, c.DefaultTenant)
}
