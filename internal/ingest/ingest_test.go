// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

package ingest

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	collogs "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	coltrace "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/proto"

	"github.com/linuxmanju/claritynxt-observe/internal/metastore"
	"github.com/linuxmanju/claritynxt-observe/internal/model"
	"github.com/linuxmanju/claritynxt-observe/internal/storage"
)

func TestDecodeNDJSON(t *testing.T) {
	in := `{"@timestamp":"2026-12-16T10:00:00.5Z","level":"error","service.name":"payments","message":"db timeout","traceId":"ABC","user":"u1","n":3}

{"ts":1797415200123,"msg":"epoch millis","host":"h1"}
{"time":1797415200,"body":{"structured":true}}`
	recs, err := DecodeNDJSON(strings.NewReader(in))
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 3 {
		t.Fatalf("got %d records", len(recs))
	}
	r := recs[0]
	if r.Severity != "ERROR" || r.Service != "payments" || r.Body != "db timeout" || r.TraceID != "abc" ||
		!r.Timestamp.Equal(time.Date(2026, 12, 16, 10, 0, 0, 5e8, time.UTC)) {
		t.Fatalf("aliases: %+v", r)
	}
	var attrs map[string]any
	if err := json.Unmarshal([]byte(r.Attributes), &attrs); err != nil || attrs["user"] != "u1" || attrs["n"] != float64(3) {
		t.Fatalf("attributes %q", r.Attributes)
	}
	if got := recs[1].Timestamp.UnixMilli(); got != 1797415200123 {
		t.Fatalf("epoch ms: %d", got)
	}
	if recs[2].Body != `{"structured":true}` || recs[2].Timestamp.Unix() != 1797415200 {
		t.Fatalf("structured body / epoch s: %+v", recs[2])
	}
	if _, err := DecodeNDJSON(strings.NewReader("{\"ok\":1}\nnot json")); err == nil || !strings.Contains(err.Error(), "line 2") {
		t.Fatalf("expected line-2 error, got %v", err)
	}
}

func TestDecodeOTLP(t *testing.T) {
	str := func(s string) *commonpb.AnyValue {
		return &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: s}}
	}
	req := &collogs.ExportLogsServiceRequest{ResourceLogs: []*logspb.ResourceLogs{{
		Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{
			{Key: "service.name", Value: str("checkout")}, {Key: "host.name", Value: str("ip-1")}, {Key: "k8s.pod", Value: str("p1")},
		}},
		ScopeLogs: []*logspb.ScopeLogs{{LogRecords: []*logspb.LogRecord{{
			TimeUnixNano:   uint64(time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC).UnixNano()),
			SeverityNumber: logspb.SeverityNumber_SEVERITY_NUMBER_ERROR,
			Body:           str("payment declined"),
			TraceId:        []byte{0xab, 0xcd},
			Attributes:     []*commonpb.KeyValue{{Key: "order", Value: str("o-9")}},
		}}}},
	}}}
	raw, _ := proto.Marshal(req)
	recs, err := DecodeOTLP(raw, false)
	if err != nil {
		t.Fatal(err)
	}
	r := recs[0]
	if r.Service != "checkout" || r.Host != "ip-1" || r.Severity != "ERROR" || r.TraceID != "abcd" || r.Body != "payment declined" {
		t.Fatalf("mapping: %+v", r)
	}
	if !strings.Contains(r.Attributes, `"order":"o-9"`) || !strings.Contains(r.Attributes, `"k8s.pod":"p1"`) {
		t.Fatalf("attributes %s", r.Attributes)
	}
}

type fakeStore struct {
	mu      sync.Mutex
	commits [][]model.Record
	fail    atomic.Bool
	version atomic.Uint64
}

func (f *fakeStore) Append(_ context.Context, _ storage.Window, recs []model.Record) (uint64, error) {
	if f.fail.Load() {
		return 0, errors.New("s3 down")
	}
	f.mu.Lock()
	f.commits = append(f.commits, recs)
	f.mu.Unlock()
	return f.version.Add(1), nil
}

func TestBufferGroupCommitAndAck(t *testing.T) {
	meta, err := metastore.OpenSQLite(filepath.Join(t.TempDir(), "m.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer meta.Close()
	fs := &fakeStore{}
	b := NewBuffer(fs, meta, Options{FlushInterval: 50 * time.Millisecond, FlushRows: 1000})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { b.Run(ctx); close(done) }()

	now := time.Now().UTC()
	var wg sync.WaitGroup
	for i := 0; i < 10; i++ { // 10 concurrent clients → grouped into few commits
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := b.Add(context.Background(), "acme", []model.Record{{Timestamp: now, Body: "x"}, {Timestamp: now, Body: "y"}})
			if err != nil || res.Accepted != 2 {
				t.Errorf("add: %+v %v", res, err)
			}
		}()
	}
	wg.Wait() // every Add returned → its records are committed (ack after commit)
	fs.mu.Lock()
	total, commits := 0, len(fs.commits)
	for _, c := range fs.commits {
		total += len(c)
	}
	fs.mu.Unlock()
	if total != 20 || commits > 5 {
		t.Fatalf("got %d rows in %d commits; want 20 rows grouped into few commits", total, commits)
	}
	ws, _ := meta.ListWindows(context.Background(), "logs", "acme", now.Add(-time.Hour), now.Add(time.Hour))
	if len(ws) != 1 || ws[0].Rows != 20 {
		t.Fatalf("metastore: %+v", ws)
	}

	// Out-of-range timestamps are rejected, not stored.
	res, err := b.Add(context.Background(), "acme", []model.Record{{Timestamp: now.Add(-30 * 24 * time.Hour)}, {Timestamp: now.Add(48 * time.Hour)}})
	if err != nil || res.Accepted != 0 || res.Rejected != 2 {
		t.Fatalf("time range: %+v %v", res, err)
	}
	// Storage failure surfaces to the caller (no false ack).
	fs.fail.Store(true)
	if _, err := b.Add(context.Background(), "acme", []model.Record{{Timestamp: now}}); err == nil {
		t.Fatal("expected error when storage fails")
	}
	// Bad tenant rejected.
	if _, err := b.Add(context.Background(), "Bad/Tenant", []model.Record{{Timestamp: now}}); err == nil {
		t.Fatal("expected tenant validation error")
	}
	cancel()
	<-done
}

func TestBufferBackpressure(t *testing.T) {
	meta, _ := metastore.OpenSQLite(filepath.Join(t.TempDir(), "m.db"))
	defer meta.Close()
	b := NewBuffer(&fakeStore{}, meta, Options{MaxPendingBytes: 10})
	_, err := b.Add(context.Background(), "acme", []model.Record{{Timestamp: time.Now(), Body: strings.Repeat("x", 100)}})
	if !errors.Is(err, ErrOverloaded) {
		t.Fatalf("want ErrOverloaded, got %v", err)
	}
}

func TestDecodeOTLPTracesAndSpanBuffer(t *testing.T) {
	str := func(s string) *commonpb.AnyValue {
		return &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: s}}
	}
	start := time.Now().UTC().Truncate(time.Millisecond)
	req := &coltrace.ExportTraceServiceRequest{ResourceSpans: []*tracepb.ResourceSpans{{
		Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{{Key: "service.name", Value: str("orders")}, {Key: "k8s.pod", Value: str("p1")}}},
		ScopeSpans: []*tracepb.ScopeSpans{{Spans: []*tracepb.Span{{
			TraceId: []byte{0xab, 0xcd}, SpanId: []byte{1, 2}, ParentSpanId: []byte{3, 4},
			Name: "POST /orders", Kind: tracepb.Span_SPAN_KIND_SERVER,
			StartTimeUnixNano: uint64(start.UnixNano()), EndTimeUnixNano: uint64(start.Add(250 * time.Millisecond).UnixNano()),
			Status:     &tracepb.Status{Code: tracepb.Status_STATUS_CODE_ERROR, Message: "card declined"},
			Attributes: []*commonpb.KeyValue{{Key: "http.status_code", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: 502}}}},
			Events:     []*tracepb.Span_Event{{TimeUnixNano: uint64(start.Add(time.Millisecond).UnixNano()), Name: "retry"}},
		}}}},
	}}}
	raw, _ := proto.Marshal(req)
	spans, err := DecodeOTLPTraces(raw, false)
	if err != nil {
		t.Fatal(err)
	}
	s := spans[0]
	if s.Service != "orders" || s.Name != "POST /orders" || s.Kind != "SERVER" || s.Status != "ERROR" || s.StatusMessage != "card declined" ||
		s.TraceID != "abcd" || s.SpanID != "0102" || s.ParentSpanID != "0304" || s.Duration != 250*time.Millisecond || !s.Start.Equal(start) {
		t.Fatalf("mapping: %+v", s)
	}
	if !strings.Contains(s.Attributes, `"http.status_code":502`) || !strings.Contains(s.Attributes, `"k8s.pod":"p1"`) || !strings.Contains(s.Events, `"name":"retry"`) {
		t.Fatalf("attributes/events: %s %s", s.Attributes, s.Events)
	}

	meta, _ := metastore.OpenSQLite(filepath.Join(t.TempDir(), "m.db"))
	defer meta.Close()
	fs := &fakeSpanStore{}
	b := NewSpanBuffer(fs, meta, Options{FlushInterval: 20 * time.Millisecond})
	ctx, cancel := context.WithCancel(context.Background())
	go b.Run(ctx)
	defer cancel()
	res, err := b.Add(context.Background(), "acme", spans)
	if err != nil || res.Accepted != 1 || len(fs.got) != 1 || fs.w.Sig() != "spans" {
		t.Fatalf("span buffer: %+v %v window=%+v", res, err, fs.w)
	}
	ws, _ := meta.ListWindows(context.Background(), "spans", "acme", start.Add(-time.Hour), start.Add(time.Hour))
	if len(ws) != 1 || ws[0].Rows != 1 {
		t.Fatalf("spans metastore: %+v", ws)
	}
}

type fakeSpanStore struct {
	got []model.Span
	w   storage.Window
}

func (f *fakeSpanStore) AppendSpans(_ context.Context, w storage.Window, spans []model.Span) (uint64, error) {
	f.got, f.w = append(f.got, spans...), w
	return 1, nil
}

func TestBufferPartitions(t *testing.T) {
	meta, _ := metastore.OpenSQLite(filepath.Join(t.TempDir(), "m.db"))
	defer meta.Close()
	fs := &partitionStore{seen: map[int]int{}}
	b := NewBuffer(fs, meta, Options{FlushInterval: 10 * time.Millisecond, Partition: 3})
	ctx, cancel := context.WithCancel(context.Background())
	go b.Run(ctx)
	defer cancel()
	now := time.Now().UTC()
	for i := 0; i < 8; i++ {
		if _, err := b.Add(context.Background(), "acme", []model.Record{{Timestamp: now, Body: "x"}, {Timestamp: now, Body: "y"}}); err != nil {
			t.Fatal(err)
		}
	}
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if fs.seen[3] != 16 || len(fs.seen) != 1 { // every row goes to this node's partition
		t.Fatalf("partition distribution %v, want all 16 rows in partition 3", fs.seen)
	}
	ws, _ := meta.ListWindows(context.Background(), "logs", "acme", now.Add(-time.Hour), now.Add(time.Hour))
	if len(ws) != 1 || ws[0].Window.Partition != 3 {
		t.Fatalf("metastore windows: %+v, want one window in partition 3", ws)
	}
}

type partitionStore struct {
	mu   sync.Mutex
	seen map[int]int
}

func (p *partitionStore) Append(_ context.Context, w storage.Window, recs []model.Record) (uint64, error) {
	p.mu.Lock()
	p.seen[w.Partition] += len(recs)
	p.mu.Unlock()
	return 1, nil
}

func TestDecodeJSONArray(t *testing.T) {
	body := ` [{"@timestamp":"2026-12-18T10:00:00Z","message":"one","level":"warn","service":"api"},
	{"ts":"2026-12-18T10:00:01Z","log":"two","extra":1}] `
	recs, err := DecodeNDJSON(strings.NewReader(body))
	if err != nil || len(recs) != 2 {
		t.Fatalf("array: %d records, %v", len(recs), err)
	}
	if recs[0].Body != "one" || recs[0].Severity != "WARN" || recs[0].Service != "api" || recs[1].Body != "two" {
		t.Fatalf("decoded: %+v", recs)
	}
	if _, err := DecodeNDJSON(strings.NewReader(`[{"message":"a"}, 3]`)); err == nil || !strings.Contains(err.Error(), "element 2") {
		t.Fatalf("bad element: %v", err)
	}
	// NDJSON still works, including a leading blank line.
	recs, err = DecodeNDJSON(strings.NewReader("\n{\"message\":\"x\"}\n{\"message\":\"y\"}\n"))
	if err != nil || len(recs) != 2 {
		t.Fatalf("ndjson: %d, %v", len(recs), err)
	}
}
