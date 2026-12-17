// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

package storage

import (
	"context"
	"sync"
	"time"

	lance "github.com/lance-format/lance-go"
)

// Opening a dataset reads its manifest from object storage (tens of ms on S3). Queries reuse
// open handles instead: a handle is reused while it's at least at the version the metastore
// reports and younger than handleMaxAge. The age limit keeps handles well inside the version
// cleanup grace period, after which an old version's files may be deleted.
const (
	handleMaxAge     = 30 * time.Minute
	maxCachedHandles = 4096
)

type cachedHandle struct {
	ds       *lance.Dataset
	version  uint64
	opened   time.Time
	lastUsed time.Time
	refs     int
	stale    bool // replaced or evicted: close when the last user releases it
}

type handleCache struct {
	mu sync.Mutex
	m  map[string]*cachedHandle
}

// Acquire returns a read handle for w that includes at least minVersion (0 = any), and a
// release function the caller must call when done. Handles are shared by concurrent queries
// (a Lance dataset snapshot is safe for concurrent reads) and must not be closed by callers.
func (s *Store) Acquire(ctx context.Context, w Window, minVersion uint64) (*lance.Dataset, func(), error) {
	return s.acquire(ctx, w.URI(s.opts.Root), minVersion, func() (*lance.Dataset, error) { return s.Open(ctx, w) })
}

// acquire is Acquire for any dataset location: key names it, open opens it.
func (s *Store) acquire(ctx context.Context, key string, minVersion uint64, open func() (*lance.Dataset, error)) (*lance.Dataset, func(), error) {
	c := &s.handles
	c.mu.Lock()
	if c.m == nil {
		c.m = map[string]*cachedHandle{}
	}
	if h := c.m[key]; h != nil && !h.stale && h.version >= minVersion && time.Since(h.opened) < handleMaxAge {
		h.refs++
		h.lastUsed = time.Now()
		c.mu.Unlock()
		return h.ds, c.releaser(h), nil
	}
	c.mu.Unlock()

	ds, err := open()
	if err != nil {
		return nil, nil, err
	}
	v, err := ds.Version()
	if err != nil {
		ds.Close()
		return nil, nil, err
	}
	now := time.Now()
	h := &cachedHandle{ds: ds, version: v, opened: now, lastUsed: now, refs: 1}
	c.mu.Lock()
	if old := c.m[key]; old != nil {
		c.retireLocked(old)
	}
	c.m[key] = h
	if len(c.m) > maxCachedHandles {
		c.evictLocked(key)
	}
	c.mu.Unlock()
	return ds, c.releaser(h), nil
}

func (c *handleCache) releaser(h *cachedHandle) func() {
	var once sync.Once
	return func() {
		once.Do(func() {
			c.mu.Lock()
			h.refs--
			closeNow := h.stale && h.refs == 0
			c.mu.Unlock()
			if closeNow {
				h.ds.Close()
			}
		})
	}
}

// retireLocked marks h as replaced and closes it if nobody is using it.
func (c *handleCache) retireLocked(h *cachedHandle) {
	h.stale = true
	if h.refs == 0 {
		go h.ds.Close()
	}
}

// evictLocked drops the least recently used idle handles until the cache fits.
func (c *handleCache) evictLocked(keep string) {
	for len(c.m) > maxCachedHandles {
		var oldestKey string
		var oldest *cachedHandle
		for k, h := range c.m {
			if k == keep || h.refs > 0 {
				continue
			}
			if oldest == nil || h.lastUsed.Before(oldest.lastUsed) {
				oldestKey, oldest = k, h
			}
		}
		if oldest == nil {
			return // everything in use
		}
		delete(c.m, oldestKey)
		c.retireLocked(oldest)
	}
}

// retireKey drops the cached handle for key (closed once its users release it).
func (c *handleCache) retireKey(key string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if h := c.m[key]; h != nil {
		delete(c.m, key)
		c.retireLocked(h)
	}
}

// closeHandles closes every cached handle (on Store.Close).
func (c *handleCache) closeHandles() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for k, h := range c.m {
		delete(c.m, k)
		c.retireLocked(h)
	}
}
