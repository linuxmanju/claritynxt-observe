// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

package server

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	collogs "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	"google.golang.org/protobuf/proto"
)

type searchResp struct {
	Hits []struct {
		TS       time.Time       `json:"ts"`
		Service  string          `json:"service"`
		Severity string          `json:"severity"`
		Body     string          `json:"body"`
		Attrs    json.RawMessage `json:"attributes"`
	} `json:"hits"`
	NumHits      *int64 `json:"num_hits"`
	WindowsTotal int    `json:"windows_total"`
}

func TestEndToEnd(t *testing.T)            { testEndToEnd(t, 0) }
func TestEndToEndPartitioned(t *testing.T) { testEndToEnd(t, 2) } // node writing partition 2

func testEndToEnd(t *testing.T, partition int) {
	dir := t.TempDir()
	srv, err := New(Config{Listen: "127.0.0.1:0", DataDir: dir, SealInterval: time.Hour, SealGrace: time.Millisecond,
		CleanupGrace: time.Nanosecond, Partition: partition})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	errc, err := srv.Start(ctx)
	if err != nil {
		t.Fatal(err)
	}
	base := "http://" + srv.Addr()

	// 1. NDJSON ingest into a window that has already closed (2h ago).
	past := time.Now().UTC().Add(-2 * time.Hour).Truncate(time.Hour).Add(10 * time.Minute)
	// Sent as 5 requests (all land in this node's partition).
	nds := make([]bytes.Buffer, 5)
	for i := 0; i < 500; i++ {
		sev := "INFO"
		msg := fmt.Sprintf("request %d completed", i)
		if i%10 == 0 {
			sev, msg = "ERROR", fmt.Sprintf("payment gateway timeout after %dms", i)
		}
		fmt.Fprintf(&nds[i/100], `{"ts":%q,"service":"payments","level":%q,"message":%q,"order":"o-%d"}`+"\n",
			past.Add(time.Duration(i)*time.Second).Format(time.RFC3339Nano), sev, msg, i)
	}
	for i := range nds {
		resp, err := http.Post(base+"/api/v1/acme/ingest", "application/x-ndjson", &nds[i])
		if err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != 200 || !strings.Contains(string(b), `"accepted":100`) {
			t.Fatalf("ndjson ingest %d: %d %s", i, resp.StatusCode, b)
		}
	}
	pastWindows := 1

	// 2. OTLP/HTTP protobuf ingest (now), tenant via header.
	str := func(s string) *commonpb.AnyValue {
		return &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: s}}
	}
	otlp := &collogs.ExportLogsServiceRequest{ResourceLogs: []*logspb.ResourceLogs{{
		Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{{Key: "service.name", Value: str("checkout")}}},
		ScopeLogs: []*logspb.ScopeLogs{{LogRecords: []*logspb.LogRecord{{
			TimeUnixNano: uint64(time.Now().UnixNano()), SeverityText: "error", Body: str("checkout timeout talking to payments"),
		}}}},
	}}}
	raw, _ := proto.Marshal(otlp)
	req, _ := http.NewRequest("POST", base+"/v1/logs", bytes.NewReader(raw))
	req.Header.Set("Content-Type", "application/x-protobuf")
	req.Header.Set("X-Tenant", "acme")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("otlp ingest: %d", resp.StatusCode)
	}

	search := func(q string) searchResp {
		t.Helper()
		v := url.Values{"q": {q}, "start": {"now-3h"}, "end": {"now"}, "limit": {"1000"}, "count": {"true"}}
		resp, err := http.Get(base + "/api/v1/acme/search?" + v.Encode())
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var sr searchResp
		body, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != 200 {
			t.Fatalf("search %q: %d %s", q, resp.StatusCode, body)
		}
		if err := json.Unmarshal(body, &sr); err != nil {
			t.Fatal(err)
		}
		return sr
	}
	check := func(stage string) {
		t.Helper()
		if sr := search("timeout"); *sr.NumHits != 51 || len(sr.Hits) != 51 || sr.Hits[0].Service != "checkout" {
			t.Fatalf("%s: timeout → %d hits (num %d), first %+v", stage, len(sr.Hits), *sr.NumHits, sr.Hits[0])
		}
		if sr := search("timeout service:payments severity:ERROR"); *sr.NumHits != 50 {
			t.Fatalf("%s: filtered → %d", stage, *sr.NumHits)
		}
		if sr := search(`"payment gateway"`); *sr.NumHits != 50 || !strings.Contains(string(sr.Hits[0].Attrs), `"order"`) {
			t.Fatalf("%s: phrase → %d, attrs %s", stage, *sr.NumHits, sr.Hits[0].Attrs)
		}
		if sr := search("*"); *sr.NumHits != 501 || sr.WindowsTotal != pastWindows+1 {
			t.Fatalf("%s: all → %d in %d windows", stage, *sr.NumHits, sr.WindowsTotal)
		}
	}
	check("before seal (unindexed)")

	// 3. Seal the closed window; results must be identical on the indexed path.
	n, err := srv.sealer.RunOnce(context.Background())
	if err != nil || n != pastWindows {
		t.Fatalf("seal: n=%d err=%v", n, err)
	}
	check("after seal (indexed)")

	// 4. Bad requests are 400s with a message.
	for _, path := range []string{"/api/v1/acme/search?q=body:x", "/api/v1/Bad!/search?q=x", "/api/v1/acme/search?start=yesterday"} {
		resp, _ := http.Get(base + path)
		resp.Body.Close()
		if resp.StatusCode != 400 {
			t.Errorf("%s: status %d, want 400", path, resp.StatusCode)
		}
	}

	cancel()
	if err := <-errc; err != nil {
		t.Fatalf("shutdown: %v", err)
	}
}

func TestMemoryBudget(t *testing.T) {
	for _, tc := range []struct {
		avail       uint64
		ok          bool
		pool, cache uint64
	}{
		{2 << 30, true, 512 << 20, 2 << 30 * 15 / 100}, // 2 GiB container: 512 MiB pool, ~307 MiB cache
		{32 << 30, true, 4 << 30, 8 << 30},             // 32 GiB node: pool capped, 25% cache
		{256 << 30, true, 4 << 30, 32 << 30},           // huge machine: both capped
		{512 << 20, true, 256 << 20, 128 << 20},        // tiny: floors
		{0, false, 1 << 30, 512 << 20},                 // unknown (macOS): conservative
	} {
		pool, cache := memoryBudget(tc.avail, tc.ok)
		if pool != tc.pool || cache != tc.cache {
			t.Errorf("avail=%d ok=%v: pool=%d cache=%d, want %d %d", tc.avail, tc.ok, pool, cache, tc.pool, tc.cache)
		}
	}
}

func TestDetectRegion(t *testing.T) {
	var gotToken string
	imds := http.NewServeMux()
	imds.HandleFunc("PUT /latest/api/token", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-aws-ec2-metadata-token-ttl-seconds") == "" {
			w.WriteHeader(400)
			return
		}
		w.Write([]byte("tok-123"))
	})
	imds.HandleFunc("GET /latest/meta-data/placement/region", func(w http.ResponseWriter, r *http.Request) {
		gotToken = r.Header.Get("X-aws-ec2-metadata-token")
		w.Write([]byte("ap-south-1\n"))
	})
	srv := httptest.NewServer(imds)
	defer srv.Close()
	old := imdsBase
	defer func() { imdsBase = old }()

	imdsBase = srv.URL
	if r := detectRegion(context.Background()); r != "ap-south-1" || gotToken != "tok-123" {
		t.Fatalf("region %q token %q", r, gotToken)
	}
	imdsBase = "http://127.0.0.1:1" // not on EC2: fast empty answer
	start := time.Now()
	if r := detectRegion(context.Background()); r != "" || time.Since(start) > 2*time.Second {
		t.Fatalf("off-EC2: %q after %v", r, time.Since(start))
	}
}
