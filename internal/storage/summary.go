// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

package storage

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/apache/arrow-go/v18/arrow/array"
	lance "github.com/lance-format/lance-go"

	"github.com/linuxmanju/claritynxt-observe/internal/model"
)

// SummaryRow is the number of log records in one minute for one service and severity.
type SummaryRow struct {
	MinuteMS int64
	Service  string
	Severity string
	Count    int64
}

// Summary is a sealed window's rollup: per-minute counts by service × severity. Counts and
// count aggregations over sealed hours are answered from it without reading the data.
type Summary struct {
	Rows []SummaryRow
}

type summaryKey struct {
	minute            int64
	service, severity string
}

// computeSummary scans ts, service and severity of a (sealed) logs dataset.
func computeSummary(ctx context.Context, ds *lance.Dataset) (*Summary, error) {
	sc, err := ds.Scan(lance.WithColumns(model.ColTimestamp, model.ColService, model.ColSeverity))
	if err != nil {
		return nil, err
	}
	defer sc.Close()
	counts := map[summaryKey]*int64{}
	for rec, err := range sc.Records(ctx) {
		if err != nil {
			return nil, err
		}
		ts := rec.Column(0).(*array.Timestamp)
		svc := rec.Column(1).(*array.String)
		sev := rec.Column(2).(*array.String)
		for i := 0; i < int(rec.NumRows()); i++ {
			minute := int64(ts.Value(i)) / 1000 / 60_000 * 60_000
			// Arrow strings alias the borrowed batch: look up with them, clone on insert.
			k := summaryKey{minute, svc.Value(i), sev.Value(i)}
			if p, ok := counts[k]; ok {
				*p++
				continue
			}
			n := int64(1)
			counts[summaryKey{minute, strings.Clone(k.service), strings.Clone(k.severity)}] = &n
		}
	}
	s := &Summary{Rows: make([]SummaryRow, 0, len(counts))}
	for k, n := range counts {
		s.Rows = append(s.Rows, SummaryRow{k.minute, k.service, k.severity, *n})
	}
	return s, nil
}

// Summarize computes the rollup of a logs window at dataset version v. It returns nil if the
// dataset has moved past v (late data: the window will be re-sealed with a fresh rollup).
func (s *Store) Summarize(ctx context.Context, w Window, v uint64) ([]byte, error) {
	ds, err := s.Open(ctx, w)
	if err != nil {
		return nil, err
	}
	defer ds.Close()
	if cur, err := ds.Version(); err != nil || cur != v {
		return nil, err
	}
	sum, err := computeSummary(ctx, ds)
	if err != nil {
		return nil, err
	}
	return sum.Encode()
}

// Encode serialises a summary (gzip-compressed JSON rows: [minute_ms, service, severity, count]).
func (s *Summary) Encode() ([]byte, error) {
	rows := make([][]any, len(s.Rows))
	for i, r := range s.Rows {
		rows[i] = []any{r.MinuteMS, r.Service, r.Severity, r.Count}
	}
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if err := json.NewEncoder(zw).Encode(map[string]any{"v": 1, "rows": rows}); err != nil {
		return nil, err
	}
	if err := zw.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// DecodeSummary parses the output of Encode.
func DecodeSummary(b []byte) (*Summary, error) {
	zr, err := gzip.NewReader(bytes.NewReader(b))
	if err != nil {
		return nil, err
	}
	raw, err := io.ReadAll(io.LimitReader(zr, 64<<20))
	if err != nil {
		return nil, err
	}
	var doc struct {
		V    int                 `json:"v"`
		Rows [][]json.RawMessage `json:"rows"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, err
	}
	if doc.V != 1 {
		return nil, fmt.Errorf("summary version %d not supported", doc.V)
	}
	s := &Summary{Rows: make([]SummaryRow, 0, len(doc.Rows))}
	for _, r := range doc.Rows {
		if len(r) != 4 {
			return nil, fmt.Errorf("bad summary row")
		}
		var row SummaryRow
		if json.Unmarshal(r[0], &row.MinuteMS) != nil || json.Unmarshal(r[1], &row.Service) != nil ||
			json.Unmarshal(r[2], &row.Severity) != nil || json.Unmarshal(r[3], &row.Count) != nil {
			return nil, fmt.Errorf("bad summary row")
		}
		s.Rows = append(s.Rows, row)
	}
	return s, nil
}

// MinuteTime returns a summary row's minute as a time.
func (r SummaryRow) MinuteTime() time.Time { return time.UnixMilli(r.MinuteMS).UTC() }
