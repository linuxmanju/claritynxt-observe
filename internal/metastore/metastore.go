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

// Node is a live search/ingest node.
type Node struct {
	Addr      string // host:port other nodes reach it at
	Partition int    // partition it writes (-1 = none)
}

// FoldedHour is an hourly window folded into a longer one; appends for it go to Dst.
type FoldedHour struct {
	Hour, Dst storage.Window
}

// Garbage is a dataset scheduled for deletion (after being folded into a longer window).
type Garbage struct {
	URI       string
	Partition int       // the partition whose writer deletes it
	After     time.Time // not before (readers may still have it open)
}

// Metastore is the window catalog.
type Metastore interface {
	// RecordAppend registers a committed append. A sealed window becomes dirty. An append to
	// an hourly window that has been folded is ignored (its data was folded with it: see
	// FoldWindow).
	RecordAppend(ctx context.Context, w storage.Window, rows int, minTS, maxTS time.Time, version uint64) error
	// ListWindows returns windows of one signal (logs/spans) of tenant whose data overlaps
	// [from, to), oldest first.
	ListWindows(ctx context.Context, signal, tenant string, from, to time.Time) ([]WindowInfo, error)
	// WindowsToSeal returns open windows that ended at or before cutoff, plus dirty windows.
	WindowsToSeal(ctx context.Context, cutoff time.Time) ([]WindowInfo, error)
	// OpenWindows returns all windows still receiving appends (state open), oldest first.
	OpenWindows(ctx context.Context) ([]WindowInfo, error)
	// PartitionWindows returns every window of a partition (all tenants and signals).
	PartitionWindows(ctx context.Context, partition int) ([]WindowInfo, error)
	// FoldedHours returns the hours of a partition that were folded, and where to.
	FoldedHours(ctx context.Context, partition int) ([]FoldedHour, error)
	// MarkSealed records a completed seal at dataset version v. It is a no-op if an
	// append newer than v was recorded meanwhile (the window stays dirty).
	MarkSealed(ctx context.Context, w storage.Window, v uint64, rows int64) error
	// FoldWindow atomically replaces hourly window src by dst, the longer window its data was
	// copied into: dst (with its new totals, sealed at dst.SealedVersion) and its rollup are
	// stored, src and its rollup are removed, src's hour is recorded as folded (appends for it
	// now go to dst), and src's dataset is scheduled for deletion.
	FoldWindow(ctx context.Context, src storage.Window, dst WindowInfo, dstSummary []byte, g Garbage) error
	// DueGarbage lists datasets of partition whose deletion time has come; RemoveGarbage
	// forgets one once deleted.
	DueGarbage(ctx context.Context, partition int, now time.Time) ([]string, error)
	RemoveGarbage(ctx context.Context, uri string) error
	// PutSummary stores the rollup of window w computed at dataset version v (replacing any
	// older one). It is only used while v equals the window's sealed version.
	PutSummary(ctx context.Context, w storage.Window, v uint64, data []byte) error
	// SealedWithoutSummary returns sealed logs windows of partition that have no rollup for
	// their sealed version (e.g. sealed by an older release), so the sealer can backfill them.
	SealedWithoutSummary(ctx context.Context, partition int) ([]WindowInfo, error)
	// Summary returns the rollup of w stored for version v, or nil if there is none.
	Summary(ctx context.Context, w storage.Window, v uint64) ([]byte, error)
	// Heartbeat records that the node at addr (host:port), writing partition, is alive.
	Heartbeat(ctx context.Context, addr string, partition int) error
	// LeaveCluster removes addr from the live nodes (on clean shutdown).
	LeaveCluster(ctx context.Context, addr string) error
	// Nodes returns the nodes that sent a heartbeat since `since`, sorted by address.
	Nodes(ctx context.Context, since time.Time) ([]Node, error)
	// Tenants lists known tenants.
	Tenants(ctx context.Context) ([]string, error)
	Close() error
}
