// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

package storage

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"
)

// The catalog lets tools outside the platform (pylance, DuckDB, Spark, …) read exactly the
// live datasets without the metastore. Each partition's writer publishes, per tenant and
// signal, the datasets it currently has:
//
//	<root>/_catalog/<tenant>/<signal>/p0003.json
//
// A reader lists the files of a tenant/signal, takes the union of their "datasets" and opens
// each path (relative to the root) with Lance. When hours are folded into a longer window,
// the catalog switches to the longer window in the same pass; the folded hour's dataset is
// deleted a few minutes later. Reading via the catalog therefore never counts a row twice,
// whereas globbing *.lance might during those minutes.

// CatalogVersion is the catalog file format version.
const CatalogVersion = 1

// CatalogEntry is one dataset.
type CatalogEntry struct {
	Path  string    `json:"path"`  // relative to the storage root, e.g. acme/2026-12-17T06/logs-p0003-6h.lance
	Start time.Time `json:"start"` // time span the dataset covers [start, end)
	End   time.Time `json:"end"`
	State string    `json:"state"` // open (being written) | sealed | dirty (sealed, then late data)
	Rows  int64     `json:"rows"`
	MinTS time.Time `json:"min_ts"` // data time range
	MaxTS time.Time `json:"max_ts"`
}

// Catalog is one partition's datasets of one tenant and signal.
type Catalog struct {
	Version   int            `json:"version"`
	Tenant    string         `json:"tenant"`
	Signal    string         `json:"signal"`
	Partition int            `json:"partition"`
	Datasets  []CatalogEntry `json:"datasets"`
}

// Encode returns the catalog as JSON (deterministic: datasets in time order).
func (c Catalog) Encode() ([]byte, error) {
	c.Version = CatalogVersion
	if c.Datasets == nil {
		c.Datasets = []CatalogEntry{}
	}
	sort.Slice(c.Datasets, func(i, j int) bool {
		a, b := c.Datasets[i], c.Datasets[j]
		if !a.Start.Equal(b.Start) {
			return a.Start.Before(b.Start)
		}
		return a.Path < b.Path
	})
	return json.MarshalIndent(c, "", "  ")
}

// CatalogURI is where a partition's catalog of tenant/signal lives.
func (s *Store) CatalogURI(tenant, signal string, partition int) string {
	return fmt.Sprintf("%s/_catalog/%s/%s/p%04d.json", strings.TrimRight(s.opts.Root, "/"), tenant, normSignal(signal), partition)
}

// WriteCatalog publishes c.
func (s *Store) WriteCatalog(ctx context.Context, c Catalog) error {
	if err := ValidateTenant(c.Tenant); err != nil {
		return err
	}
	body, err := c.Encode()
	if err != nil {
		return err
	}
	return s.writeFile(ctx, s.CatalogURI(c.Tenant, c.Signal, c.Partition), body, "application/json")
}

// URI returns w's dataset URI under the store's root.
func (s *Store) URI(w Window) string { return w.URI(s.opts.Root) }

// RelPath returns w's dataset path relative to the storage root.
func (s *Store) RelPath(w Window) string { return strings.TrimPrefix(w.URI(""), "/") }
