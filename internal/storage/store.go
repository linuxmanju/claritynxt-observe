// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/apache/arrow-go/v18/arrow/array"
	lance "github.com/lance-format/lance-go"
	"github.com/lance-format/lance-go/compaction"
	"github.com/lance-format/lance-go/index"

	"github.com/linuxmanju/claritynxt-observe/internal/model"
)

// DataStorageVersion pins the Lance file format so external readers stay compatible.
// Changing it is a format change and requires an RFC.
const DataStorageVersion = "2.2"

// IndexSpec describes one index built when a window is sealed.
type IndexSpec struct {
	Name   string
	Column string
	Type   index.ScalarType
	Params string
}

// BodyFTSParams configures the full-text index. Stemming and stop-word removal are OFF
// on purpose: open (unindexed) windows are searched without them, so enabling them here
// would make the same query return different results once a window is sealed
// ("timeout" would start matching "timeouts"; fuzzy matching would run against stems).
const BodyFTSParams = `{"with_position": true, "stem": false, "remove_stop_words": false}`

// SpanSealIndexes are built when a spans window is sealed.
var SpanSealIndexes = []IndexSpec{
	{"trace_id_bloom", model.ColTraceID, index.ScalarBloomFilter, ""},
	{"service_bitmap", model.ColService, index.ScalarBitmap, ""},
	{"name_bitmap", model.ColName, index.ScalarBitmap, ""},
	{"kind_bitmap", model.ColKind, index.ScalarBitmap, ""},
	{"status_bitmap", model.ColStatus, index.ScalarBitmap, ""},
	{"ts_zonemap", model.ColTimestamp, index.ScalarZoneMap, ""},
	{"duration_zonemap", model.ColDurationUS, index.ScalarZoneMap, ""},
}

// IndexesFor returns the seal-time index set of a signal.
func IndexesFor(signal string) []IndexSpec {
	if signal == model.SignalSpans {
		return SpanSealIndexes
	}
	return SealIndexes
}

// SealIndexes is the tuned index set validated by the 50M-row benchmark.
var SealIndexes = []IndexSpec{
	{"body_fts", model.ColBody, index.ScalarInverted, BodyFTSParams},
	{"service_bitmap", model.ColService, index.ScalarBitmap, ""},
	{"severity_bitmap", model.ColSeverity, index.ScalarBitmap, ""},
	{"host_bitmap", model.ColHost, index.ScalarBitmap, ""},
	{"trace_id_bloom", model.ColTraceID, index.ScalarBloomFilter, ""},
	{"ts_zonemap", model.ColTimestamp, index.ScalarZoneMap, ""},
}

// Options configures a Store.
type Options struct {
	// Root is a local directory or an object-store URI such as s3://bucket/prefix.
	Root string
	// StorageOptions are passed to Lance (e.g. aws_region, credentials, endpoint).
	StorageOptions map[string]string
	// CleanupGrace keeps old dataset versions this long after sealing, so external
	// readers in the middle of a query don't lose files. Default 1h.
	CleanupGrace time.Duration
	// IndexCacheBytes / MetadataCacheBytes size the shared Lance session cache.
	IndexCacheBytes    uint64
	MetadataCacheBytes uint64
	// DiskCacheDir / DiskCacheBytes enable the local disk cache of sealed windows (object
	// storage roots only; see diskcache.go). Empty dir or 0 bytes = off.
	DiskCacheDir   string
	DiskCacheBytes int64
	// TailDir enables hot tails: local copies of the open windows this store writes, which
	// queries on the newest data read instead of object storage (see live.go). "" = off.
	TailDir string
	// SortMaxRows: windows up to this many rows are rewritten in time order when sealed or
	// folded (an in-memory sort, guarded so it can't exhaust memory); larger ones keep arrival
	// order. 0 = 1M rows. Servers derive it from the Lance memory pool (~8M on 32 GB nodes).
	SortMaxRows uint64
}

// IndexCacheBytes is the size of the shared index cache.
func (s *Store) IndexCacheBytes() uint64 { return s.opts.IndexCacheBytes }

// Store reads and writes window datasets.
type Store struct {
	opts    Options
	session *lance.Session

	mu    sync.Mutex
	locks map[string]*sync.Mutex // per-window write lock (single writer per window)

	handles handleCache // shared read handles for queries
	disk    *diskCache  // local copies of sealed windows (nil = off)
	route   router      // folded hours → the longer window they were folded into
	live    liveState   // live rollups and hot tails of open windows this store writes

	objOnce sync.Once
	obj     *objects
	objErr  error
}

// New creates a Store.
func New(opts Options) (*Store, error) {
	if opts.Root == "" {
		return nil, errors.New("storage: empty root")
	}
	if opts.CleanupGrace == 0 {
		opts.CleanupGrace = time.Hour
	}
	if opts.IndexCacheBytes == 0 {
		opts.IndexCacheBytes = 2 << 30
	}
	if opts.MetadataCacheBytes == 0 {
		opts.MetadataCacheBytes = 256 << 20
	}
	sess, err := lance.NewSession(opts.IndexCacheBytes, opts.MetadataCacheBytes)
	if err != nil {
		return nil, fmt.Errorf("storage: new session: %w", err)
	}
	s := &Store{opts: opts, session: sess, locks: map[string]*sync.Mutex{}}
	if err := s.enableDiskCache(context.Background()); err != nil {
		sess.Close()
		return nil, err
	}
	return s, nil
}

// Close releases cached handles and the shared session.
func (s *Store) Close() error {
	s.handles.closeHandles()
	return s.session.Close()
}

// Root returns the configured storage root.
func (s *Store) Root() string { return s.opts.Root }

func (s *Store) lock(w Window) func() {
	s.mu.Lock()
	l, ok := s.locks[w.Key()]
	if !ok {
		l = &sync.Mutex{}
		s.locks[w.Key()] = l
	}
	s.mu.Unlock()
	l.Lock()
	return l.Unlock
}

func (s *Store) storageOpt() []lance.WriteOption {
	if len(s.opts.StorageOptions) == 0 {
		return nil
	}
	return []lance.WriteOption{lance.WithStorageOptions(s.opts.StorageOptions)}
}

// Append durably commits log records to the window's dataset (creating it if needed) and
// returns the new dataset version. When Append returns nil the data is on storage.
func (s *Store) Append(ctx context.Context, w Window, records []model.Record) (uint64, error) {
	if len(records) == 0 {
		return 0, nil
	}
	if w.Sig() != model.SignalLogs {
		return 0, fmt.Errorf("storage: Append(logs) on %s window", w.Sig())
	}
	_, v, err := s.AppendRouted(ctx, w, records)
	return v, err
}

// AppendRouted is Append that also returns the window the records went to: w, or the
// longer window w's hour was folded into. If record is set, it runs after the commit while
// the window is still locked (ingest records the append in the metastore there, so a fold,
// which holds the same lock, sees every committed append recorded).
func (s *Store) AppendRouted(ctx context.Context, w Window, records []model.Record, record ...func(Window, uint64) error) (Window, uint64, error) {
	if len(records) == 0 {
		return w, 0, nil
	}
	if w.Sig() != model.SignalLogs {
		return w, 0, fmt.Errorf("storage: Append(logs) on %s window", w.Sig())
	}
	live := func(w Window, created bool) { s.afterAppend(ctx, w, records, created) }
	return s.appendReader(ctx, w, func() (array.RecordReader, error) { return model.NewReader(records, 0) }, live, record...)
}

// AppendSpans durably commits spans to a spans window.
func (s *Store) AppendSpans(ctx context.Context, w Window, spans []model.Span) (uint64, error) {
	if len(spans) == 0 {
		return 0, nil
	}
	_, v, err := s.AppendSpansRouted(ctx, w, spans)
	return v, err
}

// AppendSpansRouted is AppendSpans that also returns the window the spans went to.
func (s *Store) AppendSpansRouted(ctx context.Context, w Window, spans []model.Span, record ...func(Window, uint64) error) (Window, uint64, error) {
	if len(spans) == 0 {
		return w, 0, nil
	}
	w.Signal = model.SignalSpans
	return s.appendReader(ctx, w, func() (array.RecordReader, error) { return model.NewSpanReader(spans, 0) }, nil, record...)
}

func (s *Store) appendReader(ctx context.Context, w Window, mk func() (array.RecordReader, error),
	live func(w Window, created bool), record ...func(Window, uint64) error) (Window, uint64, error) {
	// Route under w's lock: a fold of w's hour holds it until the fold is recorded, so every
	// append lands either before the fold (and is copied with it) or in the longer window.
	unlock := s.lock(w)
	defer unlock()
	if t := s.Route(w); t != w {
		unlockT := s.lock(t)
		defer unlockT()
		w = t
	}

	var lastErr error
	for attempt := 0; attempt < 5; attempt++ {
		rr, err := mk()
		if err != nil {
			return w, 0, err
		}
		opts := append(s.storageOpt(),
			lance.WithWriteMode(lance.WriteModeAppend),
			lance.WithWriteParams(lance.WriteParams{DataStorageVersion: DataStorageVersion}))
		ds, err := lance.Write(ctx, w.URI(s.opts.Root), rr, opts...)
		rr.Release()
		if err == nil {
			v, verr := ds.Version()
			ds.Close()
			if verr == nil {
				if live != nil {
					live(w, v == 1)
				}
				for _, fn := range record {
					if err := fn(w, v); err != nil {
						return w, v, err
					}
				}
			}
			return w, v, verr
		}
		lastErr = err
		if !errors.Is(err, lance.ErrCommitConflict) {
			break
		}
		time.Sleep(time.Duration(50*(attempt+1)) * time.Millisecond)
	}
	return w, 0, fmt.Errorf("storage: append %s: %w", w.Key(), lastErr)
}

// Open opens the window's latest version using the shared session cache.
// It returns lance.ErrNotFound (wrapped) if the dataset doesn't exist.
func (s *Store) Open(ctx context.Context, w Window) (*lance.Dataset, error) {
	opts := []lance.OpenOption{lance.WithSession(s.session)}
	if len(s.opts.StorageOptions) > 0 {
		opts = append(opts, lance.WithStorageOptions(s.opts.StorageOptions))
	}
	return lance.Open(ctx, w.URI(s.opts.Root), opts...)
}

// CompactIfFragmented merges small fragments of a window (typically an open one) when it
// has more than maxFragments. Each group commit adds one fragment, so busy open windows
// accumulate thousands; that slows every commit and search and inflates memory use.
// It returns the fragment counts before and after (equal if nothing was done).
func (s *Store) CompactIfFragmented(ctx context.Context, w Window, maxFragments uint64) (before, after uint64, err error) {
	unlock := s.lock(w)
	defer unlock()
	ds, err := s.Open(ctx, w)
	if err != nil {
		return 0, 0, err
	}
	defer func() { ds.Close() }()
	if before, err = ds.FragmentCount(); err != nil || before <= maxFragments {
		return before, before, err
	}
	nu, _, err := ds.CompactFiles(ctx, nil)
	if err != nil {
		return before, before, fmt.Errorf("storage: compact %s: %w", w.Key(), err)
	}
	ds.Close()
	ds = nu
	if _, err := ds.CleanupOldVersions(ctx, compaction.CleanupOldVersionsOptions{OlderThan: s.opts.CleanupGrace}); err != nil {
		return before, before, fmt.Errorf("storage: cleanup %s: %w", w.Key(), err)
	}
	after, err = ds.FragmentCount()
	return before, after, err
}

// SealStats summarises a seal.
type SealStats struct {
	Rows            uint64
	FragmentsBefore uint64
	FragmentsAfter  uint64
	Reindexed       bool // true if indexes were updated incrementally (late data)
	Duration        time.Duration
	Version         uint64
	Summary         []byte // encoded rollup (logs windows); nil for spans
}

// SealOptions tunes a seal.
type SealOptions struct {
	// Sort rewrites the window in time order instead of just compacting it (first seal):
	// time filters then prune exactly and newest-first reads touch a contiguous tail. Indexes
	// are rebuilt. Re-seals after late data stay incremental.
	Sort bool
}

// Seal compacts the window, builds (or incrementally updates) its indexes, and removes
// dataset versions older than the cleanup grace period.
func (s *Store) Seal(ctx context.Context, w Window) (SealStats, error) {
	return s.SealWith(ctx, w, SealOptions{})
}

// SealWith is Seal with options.
func (s *Store) SealWith(ctx context.Context, w Window, o SealOptions) (SealStats, error) {
	unlock := s.lock(w)
	defer unlock()
	start := time.Now()
	var st SealStats

	ds, err := s.Open(ctx, w)
	if err != nil {
		return st, fmt.Errorf("storage: seal %s: open: %w", w.Key(), err)
	}
	defer func() { ds.Close() }()
	swap := func(nu *lance.Dataset) {
		if nu != nil && nu != ds {
			ds.Close()
			ds = nu
		}
	}

	if st.FragmentsBefore, err = ds.FragmentCount(); err != nil {
		return st, err
	}
	if o.Sort {
		nu, err := s.writeSorted(ctx, ds, w.URI(s.opts.Root), lance.WriteModeOverwrite)
		if err != nil {
			return st, fmt.Errorf("storage: seal %s: sorted rewrite: %w", w.Key(), err)
		}
		swap(nu)
	} else if st.FragmentsBefore > 1 {
		// Keep sorted windows' small fragments (late data is merged into fragments of the
		// same size rather than into 1M-row ones).
		target := uint64(SortedFragmentRows)
		nu, _, err := ds.CompactFiles(ctx, &compaction.Options{TargetRowsPerFragment: &target})
		if err != nil {
			return st, fmt.Errorf("storage: seal %s: compact: %w", w.Key(), err)
		}
		swap(nu)
	}

	existing, err := ds.ListIndices()
	if err != nil {
		return st, err
	}
	have := map[string]bool{}
	for _, ix := range existing {
		have[ix.Name] = true
	}
	var missing []IndexSpec
	specs := IndexesFor(w.Sig())
	for _, spec := range specs {
		if !have[spec.Name] {
			missing = append(missing, spec)
		}
	}
	if len(missing) < len(specs) {
		// Re-seal after late data: fold new fragments into the existing indexes.
		nu, err := ds.OptimizeIndices(ctx, nil)
		if err != nil {
			return st, fmt.Errorf("storage: seal %s: optimize indices: %w", w.Key(), err)
		}
		swap(nu)
		st.Reindexed = true
	}
	for _, spec := range missing {
		var params json.RawMessage
		if spec.Params != "" {
			params = json.RawMessage(spec.Params)
		}
		nu, err := ds.CreateScalarIndex(ctx, spec.Column, spec.Type, params, index.ScalarOptions{},
			lance.WithIndexName(spec.Name), lance.WithIndexReplace(true))
		if err != nil {
			return st, fmt.Errorf("storage: seal %s: index %s: %w", w.Key(), spec.Name, err)
		}
		swap(nu)
	}

	if _, err := ds.CleanupOldVersions(ctx, compaction.CleanupOldVersionsOptions{OlderThan: s.opts.CleanupGrace}); err != nil {
		return st, fmt.Errorf("storage: seal %s: cleanup: %w", w.Key(), err)
	}
	if st.Rows, err = ds.CountRows(ctx); err != nil {
		return st, err
	}
	if st.FragmentsAfter, err = ds.FragmentCount(); err != nil {
		return st, err
	}
	if st.Version, err = ds.Version(); err != nil {
		return st, err
	}
	s.dropLive(w) // sealed: the live rollup and hot tail are no longer used
	if w.Sig() == model.SignalLogs {
		sum, err := computeSummary(ctx, ds)
		if err != nil {
			return st, fmt.Errorf("storage: seal %s: summary: %w", w.Key(), err)
		}
		if st.Summary, err = sum.Encode(); err != nil {
			return st, err
		}
	}
	st.Duration = time.Since(start)
	return st, nil
}
