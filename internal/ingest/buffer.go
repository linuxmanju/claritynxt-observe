// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

// Package ingest buffers incoming records per window and commits them to storage in
// groups. Callers are acknowledged only after their records are durably committed.
package ingest

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/linuxmanju/claritynxt-observe/internal/metastore"
	"github.com/linuxmanju/claritynxt-observe/internal/model"
	"github.com/linuxmanju/claritynxt-observe/internal/storage"
)

// ErrOverloaded is returned when buffered data exceeds MaxPendingBytes (HTTP 429).
var ErrOverloaded = errors.New("ingest: overloaded, retry later")

// Appender is the logs storage dependency (satisfied by *storage.Store).
type Appender interface {
	Append(ctx context.Context, w storage.Window, records []model.Record) (uint64, error)
}

// SpanAppender is the spans storage dependency (satisfied by *storage.Store).
type SpanAppender interface {
	AppendSpans(ctx context.Context, w storage.Window, spans []model.Span) (uint64, error)
}

// item is what the buffer needs from a record type (*model.Record, *model.Span).
type item[T any] interface {
	*T
	Time() time.Time
	SetTime(time.Time)
	ApproxSize() int
}

// Options configures a Buffer.
type Options struct {
	FlushInterval   time.Duration // max time a record waits before commit (default 500ms)
	FlushRows       int           // flush a window at this many rows (default 100k)
	FlushBytes      int           // ... or this many raw bytes (default 64 MiB)
	MaxPendingBytes int           // backpressure threshold across all windows (default 512 MiB)
	MaxAge          time.Duration // reject records older than this (default 7 days)
	MaxFuture       time.Duration // reject records further in the future (default 1h)
	// Partition is the partition this ingest node writes (default 0). Each tenant × hour is
	// split into one dataset per writer node so many indexers can ingest one tenant in
	// parallel; every node must use a distinct partition (e.g. its StatefulSet ordinal).
	// Within one node a single partition is fastest: group commits stay large.
	Partition int
}

func (o *Options) defaults() {
	if o.FlushInterval == 0 {
		o.FlushInterval = 500 * time.Millisecond
	}
	if o.FlushRows == 0 {
		o.FlushRows = 100_000
	}
	if o.FlushBytes == 0 {
		o.FlushBytes = 64 << 20
	}
	if o.MaxPendingBytes == 0 {
		o.MaxPendingBytes = 512 << 20
	}
	if o.MaxAge == 0 {
		o.MaxAge = 7 * 24 * time.Hour
	}
	if o.MaxFuture == 0 {
		o.MaxFuture = time.Hour
	}
}

type pending[T any] struct {
	w       storage.Window
	recs    []T
	bytes   int
	first   time.Time
	waiters []chan error
}

// Buffer groups records (logs or spans) by window and commits them.
type Buffer[T any, P item[T]] struct {
	opts   Options
	signal string
	// appendFn commits records and calls record (under the window's lock when the store
	// supports it) with the window written and the new version.
	appendFn func(ctx context.Context, w storage.Window, recs []T, record func(storage.Window, uint64) error) error
	meta     metastore.Metastore
	now      func() time.Time

	mu           sync.Mutex
	windows      map[string]*pending[T]
	pendingBytes int
	wg           sync.WaitGroup
}

// LogBuffer buffers log records; SpanBuffer buffers spans.
type (
	LogBuffer  = Buffer[model.Record, *model.Record]
	SpanBuffer = Buffer[model.Span, *model.Span]
)

// routedAppender / routedSpanAppender are implemented by *storage.Store: appends to an hour
// that was folded into a longer window go there, and the window actually written is returned
// so the metastore records the right one.
type routedAppender interface {
	AppendRouted(ctx context.Context, w storage.Window, records []model.Record, record ...func(storage.Window, uint64) error) (storage.Window, uint64, error)
}

type routedSpanAppender interface {
	AppendSpansRouted(ctx context.Context, w storage.Window, spans []model.Span, record ...func(storage.Window, uint64) error) (storage.Window, uint64, error)
}

// NewBuffer creates a log Buffer. Call Run to enable time-based flushing.
func NewBuffer(store Appender, meta metastore.Metastore, opts Options) *LogBuffer {
	opts.defaults()
	fn := func(ctx context.Context, w storage.Window, recs []model.Record, record func(storage.Window, uint64) error) error {
		v, err := store.Append(ctx, w, recs)
		if err != nil {
			return err
		}
		return record(w, v)
	}
	if r, ok := store.(routedAppender); ok {
		fn = func(ctx context.Context, w storage.Window, recs []model.Record, record func(storage.Window, uint64) error) error {
			_, _, err := r.AppendRouted(ctx, w, recs, record)
			return err
		}
	}
	return &LogBuffer{opts: opts, signal: model.SignalLogs, appendFn: fn, meta: meta,
		now: time.Now, windows: map[string]*pending[model.Record]{}}
}

// NewSpanBuffer creates a span Buffer. Call Run to enable time-based flushing.
func NewSpanBuffer(store SpanAppender, meta metastore.Metastore, opts Options) *SpanBuffer {
	opts.defaults()
	fn := func(ctx context.Context, w storage.Window, spans []model.Span, record func(storage.Window, uint64) error) error {
		v, err := store.AppendSpans(ctx, w, spans)
		if err != nil {
			return err
		}
		return record(w, v)
	}
	if r, ok := store.(routedSpanAppender); ok {
		fn = func(ctx context.Context, w storage.Window, spans []model.Span, record func(storage.Window, uint64) error) error {
			_, _, err := r.AppendSpansRouted(ctx, w, spans, record)
			return err
		}
	}
	return &SpanBuffer{opts: opts, signal: model.SignalSpans, appendFn: fn, meta: meta,
		now: time.Now, windows: map[string]*pending[model.Span]{}}
}

// Result reports what happened to a batch.
type Result struct {
	Accepted int `json:"accepted"`
	Rejected int `json:"rejected"` // outside the accepted time range
}

// Add buffers records for tenant and blocks until they are committed (or fail).
func (b *Buffer[T, P]) Add(ctx context.Context, tenant string, recs []T) (Result, error) {
	if err := storage.ValidateTenant(tenant); err != nil {
		return Result{}, err
	}
	now := b.now()
	oldest, newest := now.Add(-b.opts.MaxAge), now.Add(b.opts.MaxFuture)
	var res Result
	byWindow := map[string][]T{}
	size := 0
	partition := b.opts.Partition
	for _, r := range recs {
		p := P(&r)
		ts := p.Time()
		if ts.IsZero() {
			ts = now
		}
		ts = ts.UTC()
		p.SetTime(ts)
		if ts.Before(oldest) || ts.After(newest) {
			res.Rejected++
			continue
		}
		k := storage.SignalWindowFor(b.signal, tenant, ts).WithPartition(partition).Key()
		byWindow[k] = append(byWindow[k], r)
		size += p.ApproxSize()
		res.Accepted++
	}
	if res.Accepted == 0 {
		return res, nil
	}

	b.mu.Lock()
	if b.pendingBytes+size > b.opts.MaxPendingBytes {
		b.mu.Unlock()
		return Result{}, ErrOverloaded
	}
	var waits []chan error
	var full []*pending[T]
	for k, rs := range byWindow {
		p := b.windows[k]
		if p == nil {
			w, _ := storage.ParseWindowKey(k)
			p = &pending[T]{w: w, first: now}
			b.windows[k] = p
		}
		ch := make(chan error, 1)
		p.recs = append(p.recs, rs...)
		for i := range rs {
			p.bytes += P(&rs[i]).ApproxSize()
		}
		p.waiters = append(p.waiters, ch)
		waits = append(waits, ch)
		if len(p.recs) >= b.opts.FlushRows || p.bytes >= b.opts.FlushBytes {
			delete(b.windows, k)
			full = append(full, p)
		}
	}
	b.pendingBytes += size
	b.mu.Unlock()

	for _, p := range full {
		b.flushAsync(p)
	}
	for _, ch := range waits {
		select {
		case err := <-ch:
			if err != nil {
				return Result{}, err
			}
		case <-ctx.Done():
			// The records may still be committed; the client should retry idempotently.
			return Result{}, ctx.Err()
		}
	}
	return res, nil
}

func (b *Buffer[T, P]) flushAsync(p *pending[T]) {
	b.wg.Add(1)
	go func() {
		defer b.wg.Done()
		b.commit(p)
	}()
}

func (b *Buffer[T, P]) commit(p *pending[T]) {
	// Detached context: a client disconnect must not abort a shared group commit.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	err := b.commitOnce(ctx, p)
	if err != nil {
		slog.Error("ingest commit failed", "window", p.w.Key(), "rows", len(p.recs), "err", err)
	}
	b.mu.Lock()
	b.pendingBytes -= p.bytes
	b.mu.Unlock()
	for _, ch := range p.waiters {
		ch <- err
	}
}

func (b *Buffer[T, P]) commitOnce(ctx context.Context, p *pending[T]) error {
	minTS := P(&p.recs[0]).Time()
	maxTS := minTS
	for i := range p.recs[1:] {
		ts := P(&p.recs[i+1]).Time()
		if ts.Before(minTS) {
			minTS = ts
		}
		if ts.After(maxTS) {
			maxTS = ts
		}
	}
	return b.appendFn(ctx, p.w, p.recs, func(w storage.Window, v uint64) error {
		if err := b.meta.RecordAppend(ctx, w, len(p.recs), minTS, maxTS, v); err != nil {
			return fmt.Errorf("ingest: data committed at v%d but metastore update failed: %w", v, err)
		}
		return nil
	})
}

// Run flushes windows whose oldest record has waited FlushInterval, until ctx is done.
// On return, everything still buffered has been flushed.
func (b *Buffer[T, P]) Run(ctx context.Context) {
	tick := time.NewTicker(b.opts.FlushInterval / 4)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			b.FlushAll()
			return
		case <-tick.C:
			b.flushDue(b.now().Add(-b.opts.FlushInterval))
		}
	}
}

func (b *Buffer[T, P]) flushDue(cutoff time.Time) {
	b.mu.Lock()
	var due []*pending[T]
	for k, p := range b.windows {
		if !p.first.After(cutoff) {
			delete(b.windows, k)
			due = append(due, p)
		}
	}
	b.mu.Unlock()
	for _, p := range due {
		b.flushAsync(p)
	}
}

// FlushAll commits everything buffered and waits for in-flight commits.
func (b *Buffer[T, P]) FlushAll() {
	b.flushDue(b.now().Add(time.Hour))
	b.wg.Wait()
}
