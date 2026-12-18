// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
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
)

var (
	genServices   = []string{"api-gateway", "auth", "payments", "orders", "inventory", "search", "notifications", "billing", "users", "ledger"}
	genSeverities = []string{"INFO", "INFO", "INFO", "INFO", "INFO", "INFO", "WARN", "WARN", "ERROR", "DEBUG"}
	genTemplates  = []string{
		"GET /api/v1/%s/%d completed status=200 latency_ms=%d",
		"POST /api/v1/%s created id=%d in %dms",
		"cache miss for key %s:%d ttl=%d",
		"upstream %s responded in %dms retries=%d",
		"connection refused to %s:%d after %d attempts",
		"request timeout calling %s after %dms (attempt %d)",
		"db query on %s took %dms rows=%d",
		"payment %d authorised amount=%d currency=%s",
		"failed to parse payload from %s: unexpected token at %d (len %d)",
	}
	genWords = []string{"orders", "users", "carts", "invoices", "products", "redis", "postgres", "kafka", "INR", "USD"}
)

func genMessage(r *rand.Rand) string {
	if r.IntN(20_000) == 0 {
		return fmt.Sprintf("java.lang.OutOfMemoryError: GC overhead limit exceeded in worker pool %d", r.IntN(64))
	}
	t := genTemplates[r.IntN(len(genTemplates))]
	var args []any
	for i := 0; i < len(t)-1; i++ {
		if t[i] != '%' {
			continue
		}
		switch t[i+1] {
		case 's':
			args = append(args, genWords[r.IntN(len(genWords))])
		case 'd':
			args = append(args, r.IntN(100_000))
		}
	}
	return fmt.Sprintf(t, args...)
}

func loggen(args []string) error {
	fs := flag.NewFlagSet("loggen", flag.ExitOnError)
	target := fs.String("url", env("URL", "http://localhost:7280"), "server URL [LOGSEARCH_URL]")
	urls := fs.String("urls", "", "comma-separated server URLs; batches go round-robin (overrides -url)")
	tenant := fs.String("tenant", env("TENANT", "default"), "tenant [LOGSEARCH_TENANT]")
	rate := fs.Int("rate", 1000, "logs per second")
	batch := fs.Int("batch", 500, "logs per request")
	duration := fs.Duration("duration", 0, "stop after this long (0 = run until interrupted)")
	workers := fs.Int("senders", 8, "concurrent senders")
	count := fs.Int64("count", 0, "stop after sending this many logs (0 = no limit)")
	backfill := fs.Duration("backfill", 0, "with -count: spread timestamps evenly over this long before -end, instead of now")
	endFlag := fs.String("end", "", "with -backfill: end of the time range (RFC3339; default now)")
	seed := fs.Uint64("seed", 0, "with -count: generate the same documents every run (batch i uses seed i and its own time slice), whatever -senders or -urls")
	format := fs.String("format", "logsearch", "logsearch | quickwit (POST /api/v1/<index>/ingest, message in \"body\")")
	index := fs.String("index", "logs", "with -format quickwit: index id")
	fs.Parse(args)
	if *backfill > 0 && *count <= 0 {
		return fmt.Errorf("-backfill needs -count")
	}
	if *seed != 0 && *count <= 0 {
		return fmt.Errorf("-seed needs -count")
	}
	backEnd := time.Now()
	if *endFlag != "" {
		t, err := time.Parse(time.RFC3339, *endFlag)
		if err != nil {
			return fmt.Errorf("bad -end: %w", err)
		}
		backEnd = t
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if *duration > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, *duration)
		defer cancel()
	}
	bases := []string{*target}
	if *urls != "" {
		bases = strings.Split(*urls, ",")
	}
	var endpoints []string
	for _, b := range bases {
		b = strings.TrimRight(strings.TrimSpace(b), "/")
		if *format == "quickwit" {
			endpoints = append(endpoints, b+"/api/v1/"+url.PathEscape(*index)+"/ingest")
		} else {
			endpoints = append(endpoints, b+"/api/v1/"+url.PathEscape(*tenant)+"/ingest")
		}
	}
	bodyField := "message"
	if *format == "quickwit" {
		bodyField = "body"
	} else if *format != "logsearch" {
		return fmt.Errorf("unknown -format %q", *format)
	}
	interval := time.Duration(float64(time.Second) * float64(*batch) / float64(*rate))
	// Each request blocks until its records are committed (~flush interval), so use
	// concurrent senders like a real collector would.
	work := make(chan int64, *workers) // batch numbers
	var sent, dropped, throttled atomic.Int64
	backStart := backEnd.Add(-*backfill)
	baseSeed := *seed
	if baseSeed == 0 {
		baseSeed = uint64(time.Now().UnixNano())
	}
	tsFor := func(r *rand.Rand, b int64) func(int) time.Time {
		if *backfill > 0 { // batch b covers its own contiguous slice of the range
			first := b * int64(*batch)
			step := float64(*backfill) / float64(*count)
			return func(i int) time.Time { return backStart.Add(time.Duration(float64(first+int64(i)) * step)) }
		}
		now := time.Now().UTC()
		return func(int) time.Time { return now.Add(-time.Duration(r.IntN(int(interval) + 1))) }
	}
	var wg sync.WaitGroup
	for w := 0; w < *workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for b := range work {
				n := *batch
				if *count > 0 {
					n = int(min(int64(n), *count-b*int64(*batch)))
				}
				var err error
				// Retry, so -count is exact. Back-pressure (429/503: a busy server or saturated
				// ingest shards) is retried for up to ~5 minutes; other errors 5 times.
				for attempt, other := 0, 0; ; attempt++ {
					r := rand.New(rand.NewPCG(baseSeed, uint64(b))) // same documents on every attempt
					if err = sendBatch(endpoints[(int(b)+attempt)%len(endpoints)], r, n, tsFor(r, b), bodyField); err == nil {
						break
					}
					if !errors.Is(err, errBackpressure) {
						if other++; other >= 5 {
							break
						}
					} else if attempt >= 150 {
						break
					}
					throttled.Add(1)
					time.Sleep(min(time.Duration(attempt+1)*200*time.Millisecond, 2*time.Second))
				}
				if err != nil {
					fmt.Fprintln(os.Stderr, "send failed after retries:", err)
					continue
				}
				sent.Add(int64(n))
			}
		}()
	}
	tick := time.NewTicker(interval)
	defer tick.Stop()
	report := time.NewTicker(10 * time.Second)
	defer report.Stop()
	started := time.Now()
	var next int64 // next batch number
	fmt.Fprintf(os.Stderr, "sending %d logs/s to %s (%s format, %d senders)\n", *rate, strings.Join(endpoints, ","), *format, *workers)
	for {
		if *count > 0 && next*int64(*batch) >= *count {
			close(work)
			wg.Wait()
			fmt.Fprintf(os.Stderr, "sent %d logs in %v (%.0f/s); %d retries\n",
				sent.Load(), time.Since(started).Round(time.Millisecond), float64(sent.Load())/time.Since(started).Seconds(), throttled.Load())
			return nil
		}
		select {
		case <-ctx.Done():
			close(work)
			wg.Wait()
			fmt.Fprintf(os.Stderr, "sent %d logs in %v (%.0f/s); %d batches skipped because senders were busy\n",
				sent.Load(), time.Since(started).Round(time.Second), float64(sent.Load())/time.Since(started).Seconds(), dropped.Load())
			return nil
		case <-report.C:
			fmt.Fprintf(os.Stderr, "sent %d logs (%.0f/s)\n", sent.Load(), float64(sent.Load())/time.Since(started).Seconds())
		case <-tick.C:
			if *count > 0 { // exact count: wait for a free sender instead of skipping
				select {
				case work <- next:
					next++
				case <-ctx.Done():
				}
				continue
			}
			select {
			case work <- next:
				next++
			default:
				dropped.Add(1) // all senders busy: server is slower than the requested rate
			}
		}
	}
}

func sendBatch(endpoint string, r *rand.Rand, n int, ts func(int) time.Time, bodyField string) error {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	for i := 0; i < n; i++ {
		enc.Encode(map[string]any{
			"ts":       ts(i).UTC().Format(time.RFC3339Nano),
			"service":  genServices[r.IntN(len(genServices))],
			"severity": genSeverities[r.IntN(len(genSeverities))],
			"host":     fmt.Sprintf("ip-10-0-%d-%d", r.IntN(4), r.IntN(20)),
			"trace_id": fmt.Sprintf("%016x%016x", r.Uint64(), r.Uint64()),
			bodyField:  genMessage(r),
		})
	}
	resp, err := http.Post(endpoint, "application/x-ndjson", &buf)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	switch resp.StatusCode {
	case http.StatusOK:
		return nil
	case http.StatusTooManyRequests, http.StatusServiceUnavailable:
		return fmt.Errorf("%w: %s: %s", errBackpressure, resp.Status, bytes.TrimSpace(b))
	}
	return fmt.Errorf("server returned %s: %s", resp.Status, bytes.TrimSpace(b))
}

// errBackpressure marks responses asking the client to slow down and retry.
var errBackpressure = errors.New("back-pressure")

func searchCmd(args []string) error {
	fs := flag.NewFlagSet("search", flag.ExitOnError)
	target := fs.String("url", env("URL", "http://localhost:7280"), "server URL [LOGSEARCH_URL]")
	tenant := fs.String("tenant", env("TENANT", "default"), "tenant [LOGSEARCH_TENANT]")
	start := fs.String("start", "now-1h", "start time (RFC3339, Unix seconds, now-15m)")
	end := fs.String("end", "now", "end time")
	limit := fs.Int("limit", 20, "max hits")
	sortBy := fs.String("sort", "time", "time|score")
	count := fs.Bool("count", true, "also print the total number of matches")
	raw := fs.Bool("json", false, "print the raw JSON response")
	fs.Parse(args)
	q := strings.Join(fs.Args(), " ")
	if q == "" {
		q = "*"
	}
	v := url.Values{"q": {q}, "start": {*start}, "end": {*end}, "limit": {fmt.Sprint(*limit)}, "sort": {*sortBy}, "count": {fmt.Sprint(*count)}}
	resp, err := http.Get(strings.TrimRight(*target, "/") + "/api/v1/" + url.PathEscape(*tenant) + "/search?" + v.Encode())
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%s: %s", resp.Status, strings.TrimSpace(string(body)))
	}
	if *raw {
		os.Stdout.Write(body)
		return nil
	}
	var out struct {
		Hits []struct {
			TS       time.Time `json:"ts"`
			Service  string    `json:"service"`
			Severity string    `json:"severity"`
			Body     string    `json:"body"`
		} `json:"hits"`
		NumHits        *int64 `json:"num_hits"`
		WindowsScanned int    `json:"windows_scanned"`
		TookMS         int64  `json:"took_ms"`
	}
	if err := json.Unmarshal(body, &out); err != nil {
		return err
	}
	for _, h := range out.Hits {
		fmt.Printf("%s  %-5s  %-14s %s\n", h.TS.Local().Format("15:04:05.000"), h.Severity, h.Service, h.Body)
	}
	total := ""
	if out.NumHits != nil {
		total = fmt.Sprintf(" of %d", *out.NumHits)
	}
	fmt.Fprintf(os.Stderr, "\n%d hits%s · %d windows scanned · %d ms\n", len(out.Hits), total, out.WindowsScanned, out.TookMS)
	return nil
}
