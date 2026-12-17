// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

// Package metastore catalogs windows (datasets) and their lifecycle state.
// The Lance datasets themselves are self-describing; the metastore only makes
// pruning and sealing fast. It can be rebuilt from storage if lost.
package metastore

import (
	"context"
	"time"

	"github.com/linuxmanju/claritynxt-observe/internal/storage"
)

// State of a window.
type State string

const (
	StateOpen   State = "open"   // receiving appends, not indexed
	StateSealed State = "sealed" // compacted and indexed
	StateDirty  State = "dirty"  // sealed, then received late data: needs re-seal
)

// WindowInfo is the catalog entry for one window.
type WindowInfo struct {
	Window            storage.Window
	State             State
	Rows              int64 // rows appended (approximate after re-seal)
	MinTS, MaxTS      time.Time
	LastAppendVersion uint64
	SealedVersion     uint64
	UpdatedAt         time.Time
	SealedAt          time.Time
}

// Metastore is the window catalog.
type Metastore interface {
	// RecordAppend registers a committed append. A sealed window becomes dirty.
	RecordAppend(ctx context.Context, w storage.Window, rows int, minTS, maxTS time.Time, version uint64) error
	// ListWindows returns windows of one signal (logs/spans) of tenant whose data overlaps
	// [from, to), oldest first.
	ListWindows(ctx context.Context, signal, tenant string, from, to time.Time) ([]WindowInfo, error)
	// WindowsToSeal returns open windows that ended at or before cutoff, plus dirty windows.
	WindowsToSeal(ctx context.Context, cutoff time.Time) ([]WindowInfo, error)
	// OpenWindows returns all windows still receiving appends (state open), oldest first.
	OpenWindows(ctx context.Context) ([]WindowInfo, error)
	// MarkSealed records a completed seal at dataset version v. It is a no-op if an
	// append newer than v was recorded meanwhile (the window stays dirty).
	MarkSealed(ctx context.Context, w storage.Window, v uint64, rows int64) error
	// Tenants lists known tenants.
	Tenants(ctx context.Context) ([]string, error)
	Close() error
}
