// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

// Package storage manages Lance datasets on object storage: one dataset per tenant × hour
// ("window"), appended while open and compacted + indexed once when sealed.
package storage

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/linuxmanju/claritynxt-observe/internal/model"
)

// WindowSize is the time span covered by one dataset.
const WindowSize = time.Hour

const windowLayout = "2006-01-02T15"

var tenantRE = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,62}$`)

// ValidateTenant reports whether a tenant ID is safe to use in paths.
func ValidateTenant(tenant string) error {
	if !tenantRE.MatchString(tenant) {
		return fmt.Errorf("invalid tenant %q: use 1-63 chars of [a-z0-9_-], starting with a letter or digit", tenant)
	}
	return nil
}

// Window identifies one dataset: a signal (logs or spans), a tenant, the start of its time
// span (UTC), a partition and the span's length. An empty Signal means logs. An hour is split
// into partitions so one tenant can be written by many writers in parallel; each partition
// has a single writer. Data is written to hourly windows (Span 0 = one hour); the writer of a
// partition later folds its sealed hours into longer windows (e.g. 6 h) to keep the number of
// datasets per query small.
type Window struct {
	Tenant    string
	Start     time.Time
	Signal    string
	Partition int
	Span      time.Duration // 0 = WindowSize
}

// SpanOrHour returns the window's length.
func (w Window) SpanOrHour() time.Duration {
	if w.Span <= 0 {
		return WindowSize
	}
	return w.Span
}

// Merged reports whether the window spans more than one hour (the result of folding hours).
func (w Window) Merged() bool { return w.SpanOrHour() != WindowSize }

// WithSpan returns the same window with span d (0 or WindowSize = hourly).
func (w Window) WithSpan(d time.Duration) Window {
	if d == WindowSize {
		d = 0
	}
	w.Span = d
	return w
}

// spanSuffix is "" for hourly windows and e.g. "6h" for longer ones.
func (w Window) spanSuffix() string {
	if !w.Merged() {
		return ""
	}
	return fmt.Sprintf("%dh", int(w.SpanOrHour()/time.Hour))
}

// WithPartition returns the same window in partition p.
func (w Window) WithPartition(p int) Window { w.Partition = p; return w }

// Hour identifies the time slice a window starts at (all partitions of an hour share it).
func (w Window) Hour() string {
	return w.Tenant + "/" + w.Start.UTC().Format(windowLayout) + "/" + w.Sig()
}

// Overlaps reports whether w and o cover overlapping time.
func (w Window) Overlaps(o Window) bool { return w.Start.Before(o.End()) && o.Start.Before(w.End()) }

// WindowFor returns the logs window containing ts for tenant.
func WindowFor(tenant string, ts time.Time) Window {
	return Window{Tenant: tenant, Start: ts.UTC().Truncate(WindowSize), Signal: model.SignalLogs}
}

// SignalWindowFor returns the window of signal containing ts for tenant.
func SignalWindowFor(signal, tenant string, ts time.Time) Window {
	return Window{Tenant: tenant, Start: ts.UTC().Truncate(WindowSize), Signal: normSignal(signal)}
}

func normSignal(s string) string {
	if s == "" {
		return model.SignalLogs
	}
	return s
}

// Sig returns the window's signal (logs if unset).
func (w Window) Sig() string { return normSignal(w.Signal) }

// End is the exclusive end of the window.
func (w Window) End() time.Time { return w.Start.Add(w.SpanOrHour()) }

// Key is a stable string form, e.g. "acme/2026-12-16T10/logs" (partition 0),
// "acme/2026-12-16T10/logs/p3", or "acme/2026-12-16T06/logs/p3/6h" for a 6 h window.
func (w Window) Key() string {
	k := w.Hour()
	if w.Partition > 0 {
		k = fmt.Sprintf("%s/p%d", k, w.Partition)
	}
	if sfx := w.spanSuffix(); sfx != "" {
		k += "/" + sfx
	}
	return k
}

// URI returns the dataset URI under root (local path or s3://bucket/prefix). Partition 0 keeps
// the original name (<root>/acme/2026-12-16T10/logs.lance) so existing data stays readable;
// other partitions are .../logs-p0003.lance.
func (w Window) URI(root string) string {
	name := w.Sig()
	if w.Partition > 0 {
		name = fmt.Sprintf("%s-p%04d", name, w.Partition)
	}
	if sfx := w.spanSuffix(); sfx != "" {
		name += "-" + sfx
	}
	return strings.TrimRight(root, "/") + "/" + w.Tenant + "/" + w.Start.UTC().Format(windowLayout) + "/" + name + ".lance"
}

// ParseWindowKey parses the output of Key ("tenant/hour" without a signal means logs).
func ParseWindowKey(key string) (Window, error) {
	parts := strings.Split(key, "/")
	var span time.Duration
	if n := len(parts); n >= 4 && strings.HasSuffix(parts[n-1], "h") && !strings.HasPrefix(parts[n-1], "p") {
		h, err := strconv.Atoi(strings.TrimSuffix(parts[n-1], "h"))
		if err != nil || h <= 1 {
			return Window{}, fmt.Errorf("bad span in window key %q", key)
		}
		span, parts = time.Duration(h)*time.Hour, parts[:n-1]
	}
	if len(parts) < 2 || len(parts) > 4 {
		return Window{}, fmt.Errorf("bad window key %q", key)
	}
	start, err := time.Parse(windowLayout, parts[1])
	if err != nil {
		return Window{}, fmt.Errorf("bad window key %q: %w", key, err)
	}
	w := Window{Tenant: parts[0], Start: start.UTC(), Signal: model.SignalLogs}
	if len(parts) >= 3 {
		w.Signal = parts[2]
	}
	if len(parts) == 4 {
		var p int
		if _, err := fmt.Sscanf(parts[3], "p%d", &p); err != nil || p <= 0 {
			return Window{}, fmt.Errorf("bad partition in window key %q", key)
		}
		w.Partition = p
	}
	w.Span = span
	return w, nil
}

// WindowsBetween lists the window starts overlapping [from, to).
func WindowsBetween(tenant string, from, to time.Time) []Window {
	var out []Window
	for s := from.UTC().Truncate(WindowSize); s.Before(to); s = s.Add(WindowSize) {
		out = append(out, Window{Tenant: tenant, Start: s, Signal: model.SignalLogs})
	}
	return out
}
