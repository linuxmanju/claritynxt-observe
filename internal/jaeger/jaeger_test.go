// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

package jaeger

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/linuxmanju/claritynxt-observe/internal/metastore"
	"github.com/linuxmanju/claritynxt-observe/internal/model"
	"github.com/linuxmanju/claritynxt-observe/internal/search"
	"github.com/linuxmanju/claritynxt-observe/internal/storage"
)

var base = time.Date(2026, 12, 16, 10, 50, 0, 0, time.UTC)

// Three traces gateway → orders → payments. Trace 1 fails in payments; trace 2 is slow;
// trace 2 straddles the 11:00 window boundary. The 10:00 window is sealed.
func fixture(t *testing.T) *httptest.Server {
	t.Helper()
	ctx := context.Background()
	st, err := storage.New(storage.Options{Root: t.TempDir(), CleanupGrace: time.Nanosecond})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	meta, err := metastore.OpenSQLite(filepath.Join(t.TempDir(), "m.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { meta.Close() })

	starts := []time.Time{base, base.Add(5 * time.Minute), base.Add(9*time.Minute + 59*time.Second)}
	var spans []model.Span
	for i, s0 := range starts {
		tid := fmt.Sprintf("%032x", i+1)
		slow := time.Duration(1)
		if i == 2 {
			slow = 20
		}
		status := "OK"
		if i == 1 {
			status = "ERROR"
		}
		spans = append(spans,
			model.Span{Start: s0, Duration: 100 * time.Millisecond * slow, TraceID: tid, SpanID: fmt.Sprintf("%016x", i*10+1),
				Service: "gateway", Name: "GET /checkout", Kind: "SERVER", Status: "OK",
				Attributes: `{"http.status_code":200,"resource":{"host.name":"gw-1"}}`},
			model.Span{Start: s0.Add(5 * time.Millisecond), Duration: 80 * time.Millisecond * slow, TraceID: tid, SpanID: fmt.Sprintf("%016x", i*10+2),
				ParentSpanID: fmt.Sprintf("%016x", i*10+1), Service: "orders", Name: "POST /orders", Kind: "SERVER", Status: "OK"},
			model.Span{Start: s0.Add(10 * time.Millisecond).Add(time.Duration(i) * time.Second), Duration: 50 * time.Millisecond * slow, TraceID: tid,
				SpanID: fmt.Sprintf("%016x", i*10+3), ParentSpanID: fmt.Sprintf("%016x", i*10+2), Service: "payments", Name: "charge card",
				Kind: "CLIENT", Status: status, StatusMessage: map[bool]string{true: "card declined"}[status == "ERROR"],
				Attributes: fmt.Sprintf(`{"payment.method":"%s"}`, []string{"card", "card", "upi"}[i]),
				Events:     `[{"ts_us":1,"name":"retry","attributes":{"attempt":2}}]`},
		)
	}
	byWindow := map[string][]model.Span{}
	windows := map[string]storage.Window{}
	for _, s := range spans {
		w := storage.SignalWindowFor(model.SignalSpans, "acme", s.Start)
		byWindow[w.Key()] = append(byWindow[w.Key()], s)
		windows[w.Key()] = w
	}
	if len(windows) != 2 {
		t.Fatalf("fixture should span two windows, got %d", len(windows))
	}
	for k, ss := range byWindow {
		w := windows[k]
		v, err := st.AppendSpans(ctx, w, ss)
		if err != nil {
			t.Fatal(err)
		}
		if err := meta.RecordAppend(ctx, w, len(ss), ss[0].Start, ss[len(ss)-1].Start, v); err != nil {
			t.Fatal(err)
		}
		if w.Start.Hour() == 10 {
			if _, err := st.Seal(ctx, w); err != nil {
				t.Fatal(err)
			}
		}
	}
	mux := http.NewServeMux()
	(&Handler{Engine: &search.Engine{Store: st, Meta: meta}, Now: func() time.Time { return base.Add(time.Hour) }}).Register(mux)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

type envelope struct {
	Data   json.RawMessage `json:"data"`
	Total  int             `json:"total"`
	Errors []apiError      `json:"errors"`
}

func get(t *testing.T, srv *httptest.Server, path string, q url.Values) (int, envelope) {
	t.Helper()
	u := srv.URL + Prefix + "/acme/api" + path
	if q != nil {
		u += "?" + q.Encode()
	}
	resp, err := http.Get(u)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var e envelope
	if err := json.NewDecoder(resp.Body).Decode(&e); err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, e
}

func TestServicesAndOperations(t *testing.T) {
	srv := fixture(t)
	_, e := get(t, srv, "/services", nil)
	var svcs []string
	json.Unmarshal(e.Data, &svcs)
	if !slices.Equal(svcs, []string{"gateway", "orders", "payments"}) {
		t.Fatalf("services %v", svcs)
	}
	_, e = get(t, srv, "/services/payments/operations", nil)
	var ops []string
	json.Unmarshal(e.Data, &ops)
	if !slices.Equal(ops, []string{"charge card"}) {
		t.Fatalf("operations %v", ops)
	}
	_, e = get(t, srv, "/operations", url.Values{"service": {"orders"}, "spanKind": {"server"}})
	var typed []operation
	json.Unmarshal(e.Data, &typed)
	if len(typed) != 1 || typed[0] != (operation{"POST /orders", "server"}) {
		t.Fatalf("typed operations %+v", typed)
	}
}

func TestTraceByID(t *testing.T) {
	srv := fixture(t)
	code, e := get(t, srv, "/traces/2", nil) // short IDs are left-padded
	if code != 200 {
		t.Fatalf("status %d: %+v", code, e)
	}
	var trs []jtrace
	json.Unmarshal(e.Data, &trs)
	tr := trs[0]
	if len(tr.Spans) != 3 || len(tr.Processes) != 3 {
		t.Fatalf("trace: %d spans, %d processes", len(tr.Spans), len(tr.Processes))
	}
	byOp := map[string]jspan{}
	for _, s := range tr.Spans {
		byOp[s.OperationName] = s
	}
	charge := byOp["charge card"]
	if len(charge.References) != 1 || charge.References[0].SpanID != byOp["POST /orders"].SpanID {
		t.Fatalf("parent reference: %+v", charge.References)
	}
	tags := map[string]any{}
	for _, kv := range charge.Tags {
		tags[kv.Key] = kv.Value
	}
	if tags["error"] != true || tags["otel.status_description"] != "card declined" || tags["span.kind"] != "client" || tags["payment.method"] != "card" {
		t.Fatalf("tags %v", tags)
	}
	if len(charge.Logs) != 1 || charge.Logs[0].Fields[0].Value != "retry" {
		t.Fatalf("logs %+v", charge.Logs)
	}
	gw := tr.Processes[byOp["GET /checkout"].ProcessID]
	if gw.ServiceName != "gateway" || len(gw.Tags) != 1 || gw.Tags[0].Key != "host.name" {
		t.Fatalf("process %+v", gw)
	}
	// Trace 3 straddles the hour boundary: both windows contribute.
	_, e = get(t, srv, "/traces/3", nil)
	json.Unmarshal(e.Data, &trs)
	if len(trs[0].Spans) != 3 {
		t.Fatalf("cross-window trace has %d spans", len(trs[0].Spans))
	}
	if code, _ := get(t, srv, "/traces/ffff", nil); code != 404 {
		t.Fatalf("unknown trace: %d", code)
	}
}

func TestSearchTraces(t *testing.T) {
	srv := fixture(t)
	search := func(q url.Values) []string {
		t.Helper()
		code, e := get(t, srv, "/traces", q)
		if code != 200 {
			t.Fatalf("%v: %d %+v", q, code, e.Errors)
		}
		var trs []jtrace
		json.Unmarshal(e.Data, &trs)
		var ids []string
		for _, tr := range trs {
			ids = append(ids, tr.TraceID[len(tr.TraceID)-1:])
		}
		return ids
	}
	if got := search(url.Values{"service": {"gateway"}}); !slices.Equal(got, []string{"3", "2", "1"}) {
		t.Fatalf("all traces newest first: %v", got)
	}
	if got := search(url.Values{"service": {"gateway"}, "limit": {"2"}}); !slices.Equal(got, []string{"3", "2"}) {
		t.Fatalf("limit: %v", got)
	}
	if got := search(url.Values{"service": {"payments"}, "tags": {`{"error":"true"}`}}); !slices.Equal(got, []string{"2"}) {
		t.Fatalf("errors: %v", got)
	}
	if got := search(url.Values{"service": {"payments"}, "tags": {`{"payment.method":"upi"}`}}); !slices.Equal(got, []string{"3"}) {
		t.Fatalf("attribute tag: %v", got)
	}
	if got := search(url.Values{"service": {"gateway"}, "minDuration": {"1s"}}); !slices.Equal(got, []string{"3"}) {
		t.Fatalf("minDuration: %v", got)
	}
	if got := search(url.Values{"service": {"orders"}, "operation": {"POST /orders"}, "maxDuration": {"100ms"}}); !slices.Equal(got, []string{"2", "1"}) {
		t.Fatalf("operation + maxDuration: %v", got)
	}
	start := base.Add(4 * time.Minute).UnixMicro()
	end := base.Add(6 * time.Minute).UnixMicro()
	if got := search(url.Values{"service": {"gateway"}, "start": {fmt.Sprint(start)}, "end": {fmt.Sprint(end)}}); !slices.Equal(got, []string{"2"}) {
		t.Fatalf("time range: %v", got)
	}
	if code, _ := get(t, srv, "/traces", nil); code != 400 {
		t.Fatalf("missing service: %d", code)
	}
}

func TestDependencies(t *testing.T) {
	srv := fixture(t)
	_, e := get(t, srv, "/dependencies", url.Values{"endTs": {fmt.Sprint(base.Add(time.Hour).UnixMilli())}, "lookback": {"7200000"}})
	var deps []dependency
	json.Unmarshal(e.Data, &deps)
	want := []dependency{{"gateway", "orders", 3}, {"orders", "payments", 3}}
	if !slices.Equal(deps, want) {
		t.Fatalf("dependencies %+v, want %+v", deps, want)
	}
}
