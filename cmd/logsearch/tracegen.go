// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	coltrace "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/proto"
)

// genSpan is a span under construction plus the log lines it emits.
type genSpan struct {
	service string
	span    *tracepb.Span
	logs    []map[string]any
}

type traceBuilder struct {
	r       *rand.Rand
	traceID []byte
	spans   []*genSpan
}

func (b *traceBuilder) id(n int) []byte {
	out := make([]byte, n)
	for i := range out {
		out[i] = byte(b.r.UintN(256))
	}
	return out
}

func strAttr(k, v string) *commonpb.KeyValue {
	return &commonpb.KeyValue{Key: k, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: v}}}
}

func intAttr(k string, v int64) *commonpb.KeyValue {
	return &commonpb.KeyValue{Key: k, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: v}}}
}

// add creates a span starting at start lasting d; parent may be nil (root).
func (b *traceBuilder) add(parent *genSpan, service, name string, kind tracepb.Span_SpanKind, start time.Time, d time.Duration,
	attrs ...*commonpb.KeyValue) *genSpan {
	s := &tracepb.Span{
		TraceId: b.traceID, SpanId: b.id(8), Name: name, Kind: kind,
		StartTimeUnixNano: uint64(start.UnixNano()), EndTimeUnixNano: uint64(start.Add(d).UnixNano()),
		Attributes: attrs, Status: &tracepb.Status{Code: tracepb.Status_STATUS_CODE_OK},
	}
	if parent != nil {
		s.ParentSpanId = parent.span.SpanId
	}
	g := &genSpan{service: service, span: s}
	b.spans = append(b.spans, g)
	return g
}

func (g *genSpan) end() time.Time { return time.Unix(0, int64(g.span.EndTimeUnixNano)) }

func (g *genSpan) fail(msg string) {
	g.span.Status = &tracepb.Status{Code: tracepb.Status_STATUS_CODE_ERROR, Message: msg}
}

func (g *genSpan) log(at time.Time, severity, msg string) {
	g.logs = append(g.logs, map[string]any{
		"ts": at.UTC().Format(time.RFC3339Nano), "service": g.service, "severity": severity,
		"trace_id": hex.EncodeToString(g.span.TraceId), "span_id": hex.EncodeToString(g.span.SpanId), "message": msg,
	})
}

func jitter(r *rand.Rand, lo, hi time.Duration) time.Duration {
	return lo + time.Duration(r.Int64N(int64(hi-lo)+1))
}

// checkout: gateway → auth, orders → (inventory, payments → ledger).
func buildCheckout(b *traceBuilder, t0 time.Time) {
	r := b.r
	order := 100000 + r.IntN(900000)
	gw := b.add(nil, "gateway", "POST /checkout", tracepb.Span_SPAN_KIND_SERVER, t0, 0,
		strAttr("http.method", "POST"), strAttr("http.route", "/checkout"))
	auth := b.add(gw, "auth", "POST /auth/verify", tracepb.Span_SPAN_KIND_SERVER, t0.Add(jitter(r, time.Millisecond, 3*time.Millisecond)),
		jitter(r, 4*time.Millisecond, 15*time.Millisecond), strAttr("http.route", "/auth/verify"))
	auth.log(auth.end(), "INFO", "token verified for user u-"+fmt.Sprint(r.IntN(5000)))

	ordStart := auth.end().Add(jitter(r, time.Millisecond, 2*time.Millisecond))
	ord := b.add(gw, "orders", "POST /orders", tracepb.Span_SPAN_KIND_SERVER, ordStart, 0,
		strAttr("http.route", "/orders"), intAttr("order.id", int64(order)))
	db := b.add(ord, "orders", "INSERT orders", tracepb.Span_SPAN_KIND_CLIENT, ordStart.Add(time.Millisecond),
		jitter(r, 2*time.Millisecond, 12*time.Millisecond), strAttr("db.system", "postgresql"), strAttr("db.operation", "INSERT"))
	inv := b.add(ord, "inventory", "GET /stock", tracepb.Span_SPAN_KIND_SERVER, db.end(), jitter(r, 5*time.Millisecond, 30*time.Millisecond),
		strAttr("http.route", "/stock"))
	if r.IntN(100) < 2 {
		inv.log(inv.end(), "WARN", fmt.Sprintf("low stock for sku-%d: %d left", r.IntN(900), r.IntN(5)))
	}
	payDur := jitter(r, 40*time.Millisecond, 250*time.Millisecond)
	if r.IntN(100) < 4 { // occasional slow payment provider
		payDur = jitter(r, 2*time.Second, 5*time.Second)
	}
	pay := b.add(ord, "payments", "POST /charge", tracepb.Span_SPAN_KIND_SERVER, inv.end(), payDur,
		strAttr("http.route", "/charge"), strAttr("payment.method", []string{"card", "upi", "wallet"}[r.IntN(3)]),
		strAttr("payment.currency", []string{"INR", "USD"}[r.IntN(2)]))
	led := b.add(pay, "ledger", "INSERT ledger_entries", tracepb.Span_SPAN_KIND_CLIENT, pay.end().Add(-payDur/5),
		jitter(r, 2*time.Millisecond, 20*time.Millisecond), strAttr("db.system", "postgresql"))
	_ = led
	failed := r.IntN(100) < 3
	if failed {
		pay.fail("card declined by issuer")
		pay.log(pay.end(), "ERROR", fmt.Sprintf("payment for order %d failed: card declined by issuer", order))
	} else if payDur > time.Second {
		pay.log(pay.end(), "WARN", fmt.Sprintf("payment provider slow: %dms for order %d", payDur.Milliseconds(), order))
	} else {
		pay.log(pay.end(), "INFO", fmt.Sprintf("payment authorised for order %d", order))
	}
	ord.span.EndTimeUnixNano = uint64(pay.end().Add(jitter(r, time.Millisecond, 4*time.Millisecond)).UnixNano())
	gw.span.EndTimeUnixNano = uint64(ord.end().Add(jitter(r, time.Millisecond, 3*time.Millisecond)).UnixNano())
	code := int64(201)
	if failed {
		ord.fail("payment failed")
		gw.fail("upstream error")
		code = 502
		ord.log(ord.end(), "ERROR", fmt.Sprintf("order %d not created: payment failed", order))
		gw.log(gw.end(), "ERROR", fmt.Sprintf("POST /checkout -> 502 in %dms", gw.end().Sub(t0).Milliseconds()))
	} else {
		ord.log(ord.end(), "INFO", fmt.Sprintf("order %d created", order))
		gw.log(gw.end(), "INFO", fmt.Sprintf("POST /checkout -> 201 in %dms", gw.end().Sub(t0).Milliseconds()))
	}
	gw.span.Attributes = append(gw.span.Attributes, intAttr("http.status_code", code))
}

// browse: gateway → search → redis.
func buildBrowse(b *traceBuilder, t0 time.Time) {
	r := b.r
	gw := b.add(nil, "gateway", "GET /products", tracepb.Span_SPAN_KIND_SERVER, t0, 0,
		strAttr("http.method", "GET"), strAttr("http.route", "/products"))
	srch := b.add(gw, "search", "GET /search", tracepb.Span_SPAN_KIND_SERVER, t0.Add(time.Millisecond), 0, strAttr("http.route", "/search"))
	hit := r.IntN(100) < 70
	cache := b.add(srch, "search", "GET cache", tracepb.Span_SPAN_KIND_CLIENT, t0.Add(2*time.Millisecond),
		jitter(r, 300*time.Microsecond, 2*time.Millisecond), strAttr("db.system", "redis"))
	end := cache.end()
	if !hit {
		q := b.add(srch, "search", "query index", tracepb.Span_SPAN_KIND_INTERNAL, end, jitter(r, 20*time.Millisecond, 120*time.Millisecond))
		end = q.end()
		srch.log(end, "DEBUG", "cache miss for query q-"+fmt.Sprint(r.IntN(10000)))
	}
	srch.span.EndTimeUnixNano = uint64(end.Add(time.Millisecond).UnixNano())
	gw.span.EndTimeUnixNano = uint64(srch.end().Add(time.Millisecond).UnixNano())
	gw.span.Attributes = append(gw.span.Attributes, intAttr("http.status_code", 200))
	gw.log(gw.end(), "INFO", fmt.Sprintf("GET /products -> 200 in %dms", gw.end().Sub(t0).Milliseconds()))
}

// otlpRequest groups spans by service into one export request.
func otlpRequest(spans []*genSpan) *coltrace.ExportTraceServiceRequest {
	byService := map[string][]*tracepb.Span{}
	var order []string
	for _, g := range spans {
		if _, ok := byService[g.service]; !ok {
			order = append(order, g.service)
		}
		byService[g.service] = append(byService[g.service], g.span)
	}
	req := &coltrace.ExportTraceServiceRequest{}
	for _, svc := range order {
		req.ResourceSpans = append(req.ResourceSpans, &tracepb.ResourceSpans{
			Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{
				strAttr("service.name", svc), strAttr("deployment.environment", "demo"), strAttr("host.name", svc+"-1"),
			}},
			ScopeSpans: []*tracepb.ScopeSpans{{Spans: byService[svc]}},
		})
	}
	return req
}

func post(client *http.Client, u, ctype, tenant string, body []byte) error {
	req, _ := http.NewRequest("POST", u, bytes.NewReader(body))
	req.Header.Set("Content-Type", ctype)
	req.Header.Set("X-Tenant", tenant)
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	io.Copy(io.Discard, resp.Body)
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%s returned %s", u, resp.Status)
	}
	return nil
}

func tracegen(args []string) error {
	fs := flag.NewFlagSet("tracegen", flag.ExitOnError)
	target := fs.String("url", env("URL", "http://localhost:7280"), "server URL [LOGSEARCH_URL]")
	tenant := fs.String("tenant", env("TENANT", "default"), "tenant [LOGSEARCH_TENANT]")
	rate := fs.Int("rate", 20, "traces per second")
	logs := fs.Bool("logs", true, "also send correlated logs (same trace_id/span_id)")
	duration := fs.Duration("duration", 0, "stop after this long (0 = run until interrupted)")
	count := fs.Int64("count", 0, "stop after sending this many traces (0 = no limit)")
	inflightN := fs.Int("senders", 4, "concurrent requests in flight")
	seed := fs.Uint64("seed", 0, "with -count: generate the same traces every run (batch i uses seed i and its own time slice)")
	backfill := fs.Duration("backfill", 0, "with -seed: spread trace start times evenly over this long before -end")
	endFlag := fs.String("end", "", "with -backfill: end of the time range (RFC3339; default now)")
	batch := fs.Int("batch", 20, "with -seed: traces per request")
	urls := fs.String("urls", "", "with -seed: comma-separated server URLs, round-robin (overrides -url)")
	format := fs.String("format", "logsearch", "with -seed: logsearch | quickwit (OTLP at /api/v1/otlp/v1/traces, logs to -logs-index)")
	logsIndex := fs.String("logs-index", "logs", "with -format quickwit: index for correlated logs")
	fs.Parse(args)
	if *seed != 0 {
		if *count <= 0 {
			return fmt.Errorf("-seed needs -count")
		}
		bases := []string{*target}
		if *urls != "" {
			bases = strings.Split(*urls, ",")
		}
		end := time.Now()
		if *endFlag != "" {
			t, err := time.Parse(time.RFC3339, *endFlag)
			if err != nil {
				return fmt.Errorf("bad -end: %w", err)
			}
			end = t
		}
		return tracegenSeeded(bases, *tenant, *format, *logsIndex, *logs, *count, *batch, *inflightN, *seed, end, *backfill)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if *duration > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, *duration)
		defer cancel()
	}
	base := strings.TrimRight(*target, "/")
	tracesURL, logsURL := base+"/v1/traces", base+"/api/v1/"+url.PathEscape(*tenant)+"/ingest"
	client := &http.Client{Timeout: 30 * time.Second}
	r := rand.New(rand.NewPCG(uint64(time.Now().UnixNano()), 11))
	tick := time.NewTicker(500 * time.Millisecond)
	defer tick.Stop()
	perTick := max(1, *rate/2)
	var sentTraces, sentSpans, skipped atomic.Int64
	var wg sync.WaitGroup
	inflight := make(chan struct{}, *inflightN)
	started := time.Now()
	var queued int64
	fmt.Fprintf(os.Stderr, "sending %d traces/s to %s (tenant %q, correlated logs: %v)\n", *rate, tracesURL, *tenant, *logs)
	for {
		if *count > 0 && queued >= *count {
			wg.Wait()
			fmt.Fprintf(os.Stderr, "sent %d traces (%d spans) in %v\n", sentTraces.Load(), sentSpans.Load(), time.Since(started).Round(time.Second))
			return nil
		}
		select {
		case <-ctx.Done():
			wg.Wait()
			fmt.Fprintf(os.Stderr, "sent %d traces (%d spans) in %v; %d batches skipped (server busy)\n",
				sentTraces.Load(), sentSpans.Load(), time.Since(started).Round(time.Second), skipped.Load())
			return nil
		case <-tick.C:
		}
		var all []*genSpan
		now := time.Now()
		n := perTick
		if *count > 0 {
			n = int(min(int64(perTick), *count-queued))
		}
		for i := 0; i < n; i++ {
			b := &traceBuilder{r: r}
			b.traceID = b.id(16)
			t0 := now.Add(-time.Duration(r.Int64N(int64(500 * time.Millisecond))))
			if r.IntN(100) < 60 {
				buildCheckout(b, t0)
			} else {
				buildBrowse(b, t0)
			}
			all = append(all, b.spans...)
		}
		// Each request blocks until committed; send in the background (bounded) to keep the rate.
		if *count > 0 { // exact count: wait for a free slot instead of skipping
			select {
			case inflight <- struct{}{}:
			case <-ctx.Done():
				continue
			}
		} else {
			select {
			case inflight <- struct{}{}:
			default:
				skipped.Add(1) // server slower than the requested rate
				continue
			}
		}
		queued += int64(n)
		wg.Add(1)
		go func(all []*genSpan, n int) {
			defer wg.Done()
			defer func() { <-inflight }()
			raw, _ := proto.Marshal(otlpRequest(all))
			var err error
			for attempt := 0; attempt < 5; attempt++ {
				if err = post(client, tracesURL, "application/x-protobuf", *tenant, raw); err == nil {
					break
				}
				time.Sleep(time.Duration(attempt+1) * 200 * time.Millisecond)
			}
			if err != nil {
				fmt.Fprintln(os.Stderr, "send traces failed after retries:", err)
				return
			}
			sentTraces.Add(int64(n))
			sentSpans.Add(int64(len(all)))
			if *logs {
				var buf bytes.Buffer
				enc := json.NewEncoder(&buf)
				for _, g := range all {
					for _, l := range g.logs {
						enc.Encode(l)
					}
				}
				if buf.Len() > 0 {
					if err := post(client, logsURL, "application/x-ndjson", *tenant, buf.Bytes()); err != nil {
						fmt.Fprintln(os.Stderr, "send logs failed:", err)
					}
				}
			}
		}(all, n)
	}
}

// tracegenSeeded sends exactly count traces, generated deterministically: batch k uses its own
// random stream and its own slice of [end-backfill, end), so every run (and every target
// system) receives identical traces and logs, whatever the concurrency.
func tracegenSeeded(bases []string, tenant, format, logsIndex string, withLogs bool, count int64, batch, senders int,
	seed uint64, end time.Time, backfill time.Duration) error {
	type target struct{ traces, logs string }
	var targets []target
	for _, b := range bases {
		b = strings.TrimRight(strings.TrimSpace(b), "/")
		switch format {
		case "logsearch":
			targets = append(targets, target{b + "/v1/traces", b + "/api/v1/" + url.PathEscape(tenant) + "/ingest"})
		case "quickwit":
			targets = append(targets, target{b + "/api/v1/otlp/v1/traces", b + "/api/v1/" + url.PathEscape(logsIndex) + "/ingest"})
		default:
			return fmt.Errorf("unknown -format %q", format)
		}
	}
	client := &http.Client{Timeout: 60 * time.Second}
	batches := (count + int64(batch) - 1) / int64(batch)
	step := time.Duration(0)
	if backfill > 0 {
		step = backfill / time.Duration(count)
	}
	start := end.Add(-backfill)
	now := time.Now()
	work := make(chan int64)
	var sentTraces, sentSpans, sentLogs atomic.Int64
	var wg sync.WaitGroup
	started := time.Now()
	for range senders {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for k := range work {
				r := rand.New(rand.NewPCG(seed, uint64(k)))
				n := int(min(int64(batch), count-k*int64(batch)))
				var all []*genSpan
				for j := 0; j < n; j++ {
					g := k*int64(batch) + int64(j)
					t0 := now.Add(-time.Duration(r.Int64N(int64(500 * time.Millisecond))))
					if backfill > 0 {
						t0 = start.Add(time.Duration(g) * step)
					}
					b := &traceBuilder{r: r}
					b.traceID = b.id(16)
					if r.IntN(100) < 60 {
						buildCheckout(b, t0)
					} else {
						buildBrowse(b, t0)
					}
					all = append(all, b.spans...)
				}
				t := targets[int(k)%len(targets)]
				raw, _ := proto.Marshal(otlpRequest(all))
				var err error
				for attempt := 0; attempt < 5; attempt++ {
					if err = post(client, t.traces, "application/x-protobuf", tenant, raw); err == nil {
						break
					}
					time.Sleep(time.Duration(attempt+1) * 300 * time.Millisecond)
				}
				if err != nil {
					fmt.Fprintln(os.Stderr, "send traces failed after retries:", err)
					continue
				}
				sentTraces.Add(int64(n))
				sentSpans.Add(int64(len(all)))
				if !withLogs {
					continue
				}
				var buf bytes.Buffer
				enc := json.NewEncoder(&buf)
				nl := 0
				for _, g := range all {
					for _, l := range g.logs {
						if format == "quickwit" {
							l["body"] = l["message"]
							delete(l, "message")
						}
						enc.Encode(l)
						nl++
					}
				}
				if nl == 0 {
					continue
				}
				for attempt := 0; attempt < 5; attempt++ {
					if err = post(client, t.logs, "application/x-ndjson", tenant, buf.Bytes()); err == nil {
						break
					}
					time.Sleep(time.Duration(attempt+1) * 300 * time.Millisecond)
				}
				if err != nil {
					fmt.Fprintln(os.Stderr, "send logs failed after retries:", err)
					continue
				}
				sentLogs.Add(int64(nl))
			}
		}()
	}
	for k := int64(0); k < batches; k++ {
		work <- k
	}
	close(work)
	wg.Wait()
	fmt.Fprintf(os.Stderr, "sent %d traces (%d spans, %d correlated logs) in %v\n",
		sentTraces.Load(), sentSpans.Load(), sentLogs.Load(), time.Since(started).Round(time.Millisecond))
	return nil
}
