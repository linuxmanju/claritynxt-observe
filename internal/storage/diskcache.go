// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

package storage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go/logging"
	lance "github.com/lance-format/lance-go"
)

// Local disk cache of sealed windows. Reading a window from object storage costs a round
// trip per request (an FTS slice ~50 ms, fetching 100 hits ~30 ms on S3); from local disk
// the same take 1–5 ms. A sealed window version never changes, so the node that owns a
// window (see search.Cluster) copies it to local disk once and queries open the copy,
// pinned to that version. Until the copy is complete, queries read object storage.
//
// Layout: <dir>/<tenant>/<hour>/<name>.lance@<version>/ holds a copy of the dataset's
// prefix; a ".complete" file marks a finished copy. Least recently used copies are
// evicted to stay within the byte budget.

const (
	completeMarker = ".complete"
	copyWorkers    = 16
	// evictDelay lets queries that opened a copy finish before its files are deleted.
	evictDelay = 2 * time.Minute
)

type diskEntry struct {
	path     string
	size     int64
	lastUsed time.Time
}

type diskCache struct {
	dir    string
	budget int64
	s3     *s3.Client
	bucket string
	prefix string // key prefix of Root inside the bucket ("" or "a/b/")

	mu       sync.Mutex
	entries  map[string]*diskEntry // key: "<window key>@<version>"
	used     int64
	inflight map[string]bool
	failedAt map[string]time.Time
}

// enableDiskCache sets up the cache for an s3:// root. It is a no-op for local roots.
func (s *Store) enableDiskCache(ctx context.Context) error {
	if s.opts.DiskCacheDir == "" || s.opts.DiskCacheBytes <= 0 || !strings.HasPrefix(s.opts.Root, "s3://") {
		return nil
	}
	u, err := url.Parse(s.opts.Root)
	if err != nil {
		return err
	}
	client, err := s3Client(ctx, s.opts.StorageOptions)
	if err != nil {
		return fmt.Errorf("storage: disk cache: %w", err)
	}
	prefix := strings.Trim(u.Path, "/")
	if prefix != "" {
		prefix += "/"
	}
	c := &diskCache{dir: s.opts.DiskCacheDir, budget: s.opts.DiskCacheBytes, s3: client, bucket: u.Host, prefix: prefix,
		entries: map[string]*diskEntry{}, inflight: map[string]bool{}, failedAt: map[string]time.Time{}}
	if err := c.load(); err != nil {
		return fmt.Errorf("storage: disk cache: %w", err)
	}
	s.disk = c
	slog.Info("disk cache enabled", "dir", c.dir, "budget_mib", c.budget>>20, "used_mib", c.used>>20, "windows", len(c.entries))
	return nil
}

// s3Client builds an S3 client from Lance-style storage options (region, endpoint, static
// keys); without keys it uses the standard AWS credential chain (instance role, IRSA, env).
func s3Client(ctx context.Context, o map[string]string) (*s3.Client, error) {
	var lo []func(*awsconfig.LoadOptions) error
	if r := o["aws_region"]; r != "" {
		lo = append(lo, awsconfig.WithRegion(r))
	}
	if k := o["aws_access_key_id"]; k != "" {
		lo = append(lo, awsconfig.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(k, o["aws_secret_access_key"], o["aws_session_token"])))
	}
	cfg, err := awsconfig.LoadDefaultConfig(ctx, lo...)
	if err != nil {
		return nil, err
	}
	return s3.NewFromConfig(cfg, func(so *s3.Options) {
		so.Logger = logging.Nop{} // the SDK logs a debug line per object without a checksum
		so.ResponseChecksumValidation = aws.ResponseChecksumValidationWhenRequired
		if ep := o["aws_endpoint"]; ep != "" {
			so.BaseEndpoint = aws.String(ep)
			so.UsePathStyle = true // MinIO and most S3-compatible stores
		}
	}), nil
}

// load indexes finished copies and deletes unfinished ones.
func (c *diskCache) load() error {
	if err := os.MkdirAll(c.dir, 0o755); err != nil {
		return err
	}
	var stale []string
	err := filepath.WalkDir(c.dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil || !d.IsDir() {
			return err
		}
		name := d.Name()
		if strings.HasPrefix(name, ".tmp-") {
			stale = append(stale, p)
			return filepath.SkipDir
		}
		at := strings.LastIndex(name, ".lance@")
		if at < 0 {
			return nil
		}
		if _, err := os.Stat(filepath.Join(p, completeMarker)); err != nil {
			stale = append(stale, p)
			return filepath.SkipDir
		}
		rel, _ := filepath.Rel(c.dir, p)
		size := dirSize(p)
		c.entries[filepath.ToSlash(rel)] = &diskEntry{path: p, size: size, lastUsed: time.Now()}
		c.used += size
		return filepath.SkipDir
	})
	// Keep only the newest version of each window (older ones are superseded; their deletion
	// may not have run before a restart).
	newest := map[string]string{}
	for k := range c.entries {
		base, v, _ := strings.Cut(k, "@")
		if cur, ok := newest[base]; ok {
			_, cv, _ := strings.Cut(cur, "@")
			a, _ := strconv.ParseUint(v, 10, 64)
			b, _ := strconv.ParseUint(cv, 10, 64)
			if a <= b {
				continue
			}
		}
		newest[base] = k
	}
	for k, e := range c.entries {
		base, _, _ := strings.Cut(k, "@")
		if newest[base] != k {
			delete(c.entries, k)
			c.used -= e.size
			stale = append(stale, e.path)
		}
	}
	for _, p := range stale {
		os.RemoveAll(p)
	}
	return err
}

func dirSize(p string) int64 {
	var n int64
	filepath.WalkDir(p, func(_ string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			if fi, err := d.Info(); err == nil {
				n += fi.Size()
			}
		}
		return nil
	})
	return n
}

// entryKey names a window version in the cache, e.g. "acme/2026-12-17T09/logs-p0001.lance@12".
func (s *Store) entryKey(w Window, v uint64) string {
	rel := strings.TrimPrefix(w.URI(""), "/")
	return rel + "@" + strconv.FormatUint(v, 10)
}

// AcquireSealed is Acquire for a sealed window at version v. With a disk cache, it opens the
// local copy if there is one, and otherwise reads object storage and starts copying the
// window in the background (cache=true; owners pass it, other nodes don't fill their disk).
func (s *Store) AcquireSealed(ctx context.Context, w Window, v uint64, cache bool) (*lance.Dataset, func(), error) {
	c := s.disk
	if c == nil || v == 0 {
		return s.Acquire(ctx, w, v)
	}
	key := s.entryKey(w, v)
	c.mu.Lock()
	e := c.entries[key]
	if e != nil {
		e.lastUsed = time.Now()
	}
	c.mu.Unlock()
	if e != nil {
		path := e.path
		return s.acquire(ctx, "file:"+path, v, func() (*lance.Dataset, error) {
			return lance.Open(ctx, path, lance.WithSession(s.session), lance.WithVersion(v))
		})
	}
	if cache {
		go s.FetchSealed(context.Background(), w, v)
	}
	return s.Acquire(ctx, w, v)
}

// FetchSealed copies window w (at version v) to the disk cache unless it's there or being
// copied. It returns once the copy is done (or skipped).
func (s *Store) FetchSealed(ctx context.Context, w Window, v uint64) error {
	c := s.disk
	if c == nil {
		return nil
	}
	key := s.entryKey(w, v)
	c.mu.Lock()
	if c.entries[key] != nil || c.inflight[key] || time.Since(c.failedAt[key]) < time.Minute {
		c.mu.Unlock()
		return nil
	}
	c.inflight[key] = true
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		delete(c.inflight, key)
		c.mu.Unlock()
	}()
	t0 := time.Now()
	size, path, err := c.copyPrefix(ctx, c.prefix+strings.TrimPrefix(w.URI(""), "/")+"/", key, c.seedFor(key))
	if err == nil {
		// The copy must hold version v (it may have been cleaned up after a re-seal).
		var ds *lance.Dataset
		if ds, err = lance.Open(ctx, path, lance.WithSession(s.session), lance.WithVersion(v)); err == nil {
			ds.Close()
		}
	}
	if err != nil {
		os.RemoveAll(path)
		c.mu.Lock()
		c.failedAt[key] = time.Now()
		c.mu.Unlock()
		return fmt.Errorf("disk cache %s: %w", key, err)
	}
	c.mu.Lock()
	c.entries[key] = &diskEntry{path: path, size: size, lastUsed: time.Now()}
	c.used += size
	victims := c.evictLocked(key)
	base, _, _ := strings.Cut(key, "@") // older versions of the same window are superseded
	for k, e := range c.entries {
		if b, _, _ := strings.Cut(k, "@"); b == base && k != key {
			delete(c.entries, k)
			c.used -= e.size
			victims = append(victims, e)
		}
	}
	c.mu.Unlock()
	for _, e := range victims {
		s.handles.retireKey("file:" + e.path)
		time.AfterFunc(evictDelay, func() { os.RemoveAll(e.path) })
	}
	slog.Debug("window cached on disk", "window", key, "mib", size>>20, "took", time.Since(t0).Round(time.Millisecond))
	return nil
}

// evictLocked removes least recently used entries (never keep) until the cache fits.
func (c *diskCache) evictLocked(keep string) []*diskEntry {
	if c.used <= c.budget {
		return nil
	}
	keys := make([]string, 0, len(c.entries))
	for k := range c.entries {
		if k != keep {
			keys = append(keys, k)
		}
	}
	sort.Slice(keys, func(i, j int) bool { return c.entries[keys[i]].lastUsed.Before(c.entries[keys[j]].lastUsed) })
	var out []*diskEntry
	for _, k := range keys {
		if c.used <= c.budget {
			break
		}
		e := c.entries[k]
		delete(c.entries, k)
		c.used -= e.size
		out = append(out, e)
	}
	return out
}

// seedFor returns the directory of the newest cached version of the same window as key, if
// any: a window that grows (a 6 h window gets a new version per folded hour) shares most of
// its files with its previous version, and Lance never changes a file once written.
func (c *diskCache) seedFor(key string) string {
	base, _, _ := strings.Cut(key, "@")
	c.mu.Lock()
	defer c.mu.Unlock()
	best, bestV := "", int64(-1)
	for k, e := range c.entries {
		b, v, _ := strings.Cut(k, "@")
		n, err := strconv.ParseInt(v, 10, 64)
		if b == base && err == nil && n > bestV {
			best, bestV = e.path, n
		}
	}
	return best
}

// copyPrefix copies every object under prefix into a fresh directory for key and marks it
// complete: files also present (same name and size) in seed, an older copy of the window,
// are hard-linked; the rest is downloaded. It returns the bytes copied and the directory.
func (c *diskCache) copyPrefix(ctx context.Context, prefix, key, seed string) (int64, string, error) {
	final := filepath.Join(c.dir, filepath.FromSlash(key))
	if err := os.MkdirAll(filepath.Dir(final), 0o755); err != nil {
		return 0, final, err
	}
	tmp, err := os.MkdirTemp(filepath.Dir(final), ".tmp-")
	if err != nil {
		return 0, final, err
	}
	defer os.RemoveAll(tmp) // no-op after the rename
	var objs []string
	var total int64
	sizes := map[string]int64{}
	p := s3.NewListObjectsV2Paginator(c.s3, &s3.ListObjectsV2Input{Bucket: &c.bucket, Prefix: &prefix})
	for p.HasMorePages() {
		page, err := p.NextPage(ctx)
		if err != nil {
			return 0, final, err
		}
		for _, o := range page.Contents {
			objs = append(objs, *o.Key)
			total += aws.ToInt64(o.Size)
			sizes[*o.Key] = aws.ToInt64(o.Size)
		}
	}
	if len(objs) == 0 {
		return 0, final, errors.New("no objects under " + prefix)
	}
	jobs := make(chan string)
	errc := make(chan error, copyWorkers)
	var wg sync.WaitGroup
	for range copyWorkers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for k := range jobs {
				rel := filepath.FromSlash(strings.TrimPrefix(k, prefix))
				dst := filepath.Join(tmp, rel)
				if seed != "" && sizes[k] > 0 {
					if fi, err := os.Stat(filepath.Join(seed, rel)); err == nil && fi.Size() == sizes[k] {
						if os.MkdirAll(filepath.Dir(dst), 0o755) == nil && os.Link(filepath.Join(seed, rel), dst) == nil {
							continue
						}
					}
				}
				if err := c.download(ctx, k, dst); err != nil {
					select {
					case errc <- err:
					default:
					}
				}
			}
		}()
	}
	for _, k := range objs {
		jobs <- k
	}
	close(jobs)
	wg.Wait()
	select {
	case err := <-errc:
		return 0, final, err
	default:
	}
	if err := os.WriteFile(filepath.Join(tmp, completeMarker), nil, 0o644); err != nil {
		return 0, final, err
	}
	os.RemoveAll(final)
	if err := os.Rename(tmp, final); err != nil {
		return 0, final, err
	}
	return total, final, nil
}

func (c *diskCache) download(ctx context.Context, key, dst string) error {
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return err
	}
	out, err := c.s3.GetObject(ctx, &s3.GetObjectInput{Bucket: &c.bucket, Key: &key})
	if err != nil {
		return err
	}
	defer out.Body.Close()
	f, err := os.Create(dst)
	if err != nil {
		return err
	}
	if _, err := io.Copy(f, out.Body); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

// DiskCacheStats returns the number of cached windows and bytes used (0, 0 when disabled).
func (s *Store) DiskCacheStats() (windows int, bytes int64) {
	if s.disk == nil {
		return 0, 0
	}
	s.disk.mu.Lock()
	defer s.disk.mu.Unlock()
	return len(s.disk.entries), s.disk.used
}
