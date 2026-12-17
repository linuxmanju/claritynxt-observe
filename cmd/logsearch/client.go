// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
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
	tenant := fs.String("tenant", env("TENANT", "default"), "tenant [LOGSEARCH_TENANT]")
	rate := fs.Int("rate", 1000, "logs per second")
	batch := fs.Int("batch", 500, "logs per request")
	duration := fs.Duration("duration", 0, "stop after this long (0 = run until interrupted)")
	workers := fs.Int("senders", 8, "concurrent senders")
	count := fs.Int64("count", 0, "stop after sending this many logs (0 = no limit)")
	backfill := fs.Duration("backfill", 0, "with -count: spread timestamps evenly over this long before now (e.g. 14h), instead of now")
	fs.Parse(args)
	if *backfill > 0 && *count <= 0 {
		return fmt.Errorf("-backfill needs -count")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if *duration > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, *duration)
		defer cancel()
	}
	endpoint := strings.TrimRight(*target, "/") + "/api/v1/" + url.PathEscape(*tenant) + "/ingest"
	interval := time.Duration(float64(time.Second) * float64(*batch) / float64(*rate))
	// Each request blocks until its records are committed (~flush interval), so use
	// concurrent senders like a real collector would.
	work := make(chan struct{}, *workers)
	var sent, dropped, seq atomic.Int64
	backStart := time.Now().Add(-*backfill)
	tsFor := func(r *rand.Rand, n int) func(int) time.Time {
		if *backfill > 0 { // contiguous slice of the backfill range for this batch
			first := seq.Add(int64(n)) - int64(n)
			step := float64(*backfill) / float64(*count)
			return func(i int) time.Time { return backStart.Add(time.Duration(float64(first+int64(i)) * step)) }
		}
		now := time.Now().UTC()
		return func(int) time.Time { return now.Add(-time.Duration(r.IntN(int(interval) + 1))) }
	}
	var wg sync.WaitGroup
	for w := 0; w < *workers; w++ {
		wg.Add(1)
		go func(seed uint64) {
			defer wg.Done()
			r := rand.New(rand.NewPCG(seed, 7))
			for range work {
				var err error
				ts := tsFor(r, *batch)
				for attempt := 0; attempt < 5; attempt++ { // retry, so -count is exact
					if err = sendBatch(endpoint, r, *batch, ts); err == nil {
						break
					}
					time.Sleep(time.Duration(attempt+1) * 200 * time.Millisecond)
				}
				if err != nil {
					fmt.Fprintln(os.Stderr, "send failed after retries:", err)
					continue
				}
				sent.Add(int64(*batch))
			}
		}(uint64(time.Now().UnixNano()) + uint64(w))
	}
	tick := time.NewTicker(interval)
	defer tick.Stop()
	report := time.NewTicker(10 * time.Second)
	defer report.Stop()
	started := time.Now()
	var queued int64
	fmt.Fprintf(os.Stderr, "sending %d logs/s to %s (tenant %q, %d senders)\n", *rate, endpoint, *tenant, *workers)
	for {
		if *count > 0 && queued >= *count {
			close(work)
			wg.Wait()
			fmt.Fprintf(os.Stderr, "sent %d logs in %v (%.0f/s)\n",
				sent.Load(), time.Since(started).Round(time.Second), float64(sent.Load())/time.Since(started).Seconds())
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
				case work <- struct{}{}:
					queued += int64(*batch)
				case <-ctx.Done():
				}
				continue
			}
			select {
			case work <- struct{}{}:
				queued += int64(*batch)
			default:
				dropped.Add(1) // all senders busy: server is slower than the requested rate
			}
		}
	}
}

func sendBatch(endpoint string, r *rand.Rand, n int, ts func(int) time.Time) error {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	for i := 0; i < n; i++ {
		enc.Encode(map[string]any{
			"ts":       ts(i).UTC().Format(time.RFC3339Nano),
			"service":  genServices[r.IntN(len(genServices))],
			"severity": genSeverities[r.IntN(len(genSeverities))],
			"host":     fmt.Sprintf("ip-10-0-%d-%d", r.IntN(4), r.IntN(20)),
			"trace_id": fmt.Sprintf("%016x%016x", r.Uint64(), r.Uint64()),
			"message":  genMessage(r),
		})
	}
	resp, err := http.Post(endpoint, "application/x-ndjson", &buf)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	io.Copy(io.Discard, resp.Body)
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("server returned %s", resp.Status)
	}
	return nil
}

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
