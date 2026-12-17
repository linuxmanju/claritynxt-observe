// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

// Package storage manages Lance datasets on object storage: one dataset per tenant × hour
// ("window"), appended while open and compacted + indexed once when sealed.
package storage

import (
	"fmt"
	"regexp"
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

// Window identifies one dataset: a signal (logs or spans), a tenant and the start of its
// hour (UTC). An empty Signal means logs.
type Window struct {
	Tenant string
	Start  time.Time
	Signal string
}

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
func (w Window) End() time.Time { return w.Start.Add(WindowSize) }

// Key is a stable string form, e.g. "acme/2026-12-16T10/logs".
func (w Window) Key() string {
	return w.Tenant + "/" + w.Start.UTC().Format(windowLayout) + "/" + w.Sig()
}

// URI returns the dataset URI under root (local path or s3://bucket/prefix), e.g.
// <root>/acme/2026-12-16T10/logs.lance and .../spans.lance.
func (w Window) URI(root string) string {
	return strings.TrimRight(root, "/") + "/" + w.Tenant + "/" + w.Start.UTC().Format(windowLayout) + "/" + w.Sig() + ".lance"
}

// ParseWindowKey parses the output of Key ("tenant/hour" without a signal means logs).
func ParseWindowKey(key string) (Window, error) {
	parts := strings.Split(key, "/")
	if len(parts) < 2 || len(parts) > 3 {
		return Window{}, fmt.Errorf("bad window key %q", key)
	}
	start, err := time.Parse(windowLayout, parts[1])
	if err != nil {
		return Window{}, fmt.Errorf("bad window key %q: %w", key, err)
	}
	w := Window{Tenant: parts[0], Start: start.UTC(), Signal: model.SignalLogs}
	if len(parts) == 3 {
		w.Signal = parts[2]
	}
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
