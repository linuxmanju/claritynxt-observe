// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

package storage

import (
	"context"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/johannesboyne/gofakes3"
	"github.com/johannesboyne/gofakes3/backend/s3mem"
)

// fakeS3Store returns a Store on an in-process fake S3 with the disk cache enabled.
func fakeS3Store(t *testing.T, budget int64) *Store {
	t.Helper()
	backend := s3mem.New()
	if err := backend.CreateBucket("bench"); err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(gofakes3.New(backend).Server())
	t.Cleanup(srv.Close)
	opts := map[string]string{"aws_endpoint": srv.URL, "aws_allow_http": "true", "aws_region": "us-east-1",
		"aws_access_key_id": "k", "aws_secret_access_key": "s", "aws_virtual_hosted_style_request": "false"}
	s, err := New(Options{Root: "s3://bench/obs", StorageOptions: opts, CleanupGrace: time.Nanosecond,
		DiskCacheDir: filepath.Join(t.TempDir(), "cache"), DiskCacheBytes: budget})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func TestDiskCache(t *testing.T) {
	ctx := context.Background()
	s := fakeS3Store(t, 1<<30)
	if s.disk == nil {
		t.Fatal("disk cache not enabled for an s3 root")
	}
	base := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	var ws []Window
	var vs []uint64
	for h := 0; h < 2; h++ {
		w := WindowFor("acme", base.Add(time.Duration(h)*time.Hour))
		if _, err := s.Append(ctx, w, testRecords(200, w.Start)); err != nil {
			t.Fatal(err)
		}
		st, err := s.Seal(ctx, w)
		if err != nil {
			t.Fatal(err)
		}
		ws, vs = append(ws, w), append(vs, st.Version)
	}

	// Not cached yet: served from object storage.
	ds, release, err := s.AcquireSealed(ctx, ws[0], vs[0], false)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(ds.URI(), "s3://") {
		t.Fatalf("uncached window not read from object storage: %s", ds.URI())
	}
	release()
	if n, _ := s.DiskCacheStats(); n != 0 {
		t.Fatalf("non-owner read filled the cache (%d windows)", n)
	}
	if err := s.FetchSealed(ctx, ws[0], vs[0]); err != nil {
		t.Fatal(err)
	}
	n, used := s.DiskCacheStats()
	if n != 1 || used == 0 {
		t.Fatalf("after fetch: %d windows, %d bytes", n, used)
	}
	// Served from disk, same content, index usable (FTS on a sealed window).
	ds, release, err = s.AcquireSealed(ctx, ws[0], vs[0], true)
	if err != nil {
		t.Fatal(err)
	}
	if uri := ds.URI(); !strings.Contains(uri, s.opts.DiskCacheDir) {
		t.Fatalf("handle not local: %s", uri)
	}
	rows, err := ds.CountRows(ctx)
	release()
	if err != nil || rows != 200 {
		t.Fatalf("local copy rows %d (%v), want 200", rows, err)
	}

	// Restart: the finished copy is found again; an unfinished one is removed.
	junk := filepath.Join(s.opts.DiskCacheDir, "acme", ".tmp-123")
	os.MkdirAll(junk, 0o755)
	s2, err := New(s.opts)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	if n, _ := s2.DiskCacheStats(); n != 1 {
		t.Fatalf("reloaded %d windows, want 1", n)
	}
	if _, err := os.Stat(junk); !os.IsNotExist(err) {
		t.Fatal("unfinished copy not cleaned up")
	}

	// Budget for about one window: caching the second evicts the first.
	s2.disk.budget = used + used/2
	if err := s2.FetchSealed(ctx, ws[1], vs[1]); err != nil {
		t.Fatal(err)
	}
	if n, _ := s2.DiskCacheStats(); n != 1 {
		t.Fatalf("after eviction: %d windows, want 1", n)
	}
	if _, ok := s2.disk.entries[s2.entryKey(ws[1], vs[1])]; !ok {
		t.Fatal("newest window not kept")
	}
}

// TestDiskCacheNewVersionReusesFiles: caching a newer version of a window hard-links the
// files it shares with the cached older version and supersedes that version.
func TestDiskCacheNewVersionReusesFiles(t *testing.T) {
	ctx := context.Background()
	s := fakeS3Store(t, 1<<30)
	w := WindowFor("acme", time.Date(2026, 12, 16, 6, 0, 0, 0, time.UTC)).WithSpan(6 * time.Hour)
	if _, err := s.Append(ctx, w, testRecords(300, w.Start)); err != nil {
		t.Fatal(err)
	}
	st1, err := s.Seal(ctx, w)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.FetchSealed(ctx, w, st1.Version); err != nil {
		t.Fatal(err)
	}
	old := s.disk.entries[s.entryKey(w, st1.Version)].path
	if _, err := s.Append(ctx, w, testRecords(300, w.Start.Add(time.Hour))); err != nil {
		t.Fatal(err)
	}
	st2, err := s.Seal(ctx, w)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.FetchSealed(ctx, w, st2.Version); err != nil {
		t.Fatal(err)
	}
	if n, _ := s.DiskCacheStats(); n != 1 {
		t.Fatalf("%d cached versions, want only the newest", n)
	}
	nu := s.disk.entries[s.entryKey(w, st2.Version)].path
	shared := 0
	filepath.WalkDir(nu, func(p string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		rel, _ := filepath.Rel(nu, p)
		a, err1 := os.Stat(p)
		b, err2 := os.Stat(filepath.Join(old, rel))
		if err1 == nil && err2 == nil && os.SameFile(a, b) {
			shared++
		}
		return nil
	})
	if shared == 0 {
		t.Fatal("no files reused from the older cached version")
	}
	ds, release, err := s.AcquireSealed(ctx, w, st2.Version, true)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	if n, _ := ds.CountRows(ctx); n != 600 || !strings.Contains(ds.URI(), s.opts.DiskCacheDir) {
		t.Fatalf("new version from cache: %d rows at %s", n, ds.URI())
	}
}

// TestTailCopyFromS3: after a restart the writer's hot tail is rebuilt eagerly (EnsureTail) by
// copying the window's files, indexes included; tails of windows no longer open are pruned.
func TestTailCopyFromS3(t *testing.T) {
	ctx := context.Background()
	s := fakeS3Store(t, 1<<30)
	tailDir := t.TempDir()
	w := WindowFor("acme", time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC))
	if _, err := s.Append(ctx, w, testRecords(500, w.Start)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.IndexOpen(ctx, w, 1); err != nil { // the open window's S3 copy is indexed
		t.Fatal(err)
	}
	o := s.opts
	o.TailDir = tailDir
	s2, err := New(o) // "restart": no live state
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	stale := filepath.Join(tailDir, "acme", "2026-12-16T09", "logs.lance")
	os.MkdirAll(stale, 0o755)
	s2.EnsureTail(w)
	s2.PruneTails([]Window{w})
	deadline := time.Now().Add(20 * time.Second)
	for {
		ds, release, err := s2.AcquireTail(ctx, w, 500)
		if err != nil {
			t.Fatal(err)
		}
		if ds != nil {
			n, _ := ds.CountRows(ctx)
			idx, _ := ds.ListIndices()
			release()
			if n != 500 || len(idx) == 0 {
				t.Fatalf("copied tail: %d rows, %d indexes", n, len(idx))
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("tail not rebuilt")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if _, err := os.Stat(stale); !os.IsNotExist(err) {
		t.Fatal("stale tail not pruned")
	}
}
