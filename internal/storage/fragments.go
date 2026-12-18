// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

package storage

import (
	"context"
	"fmt"

	"github.com/apache/arrow-go/v18/arrow/array"
	lance "github.com/lance-format/lance-go"

	"github.com/linuxmanju/claritynxt-observe/internal/model"
)

// SortedFragmentRows is the fragment size of datasets written in time order (sealed hours
// and folded windows): about 9 minutes of a busy partition. A time slice of a sorted window
// then touches one or two fragments, which queries read directly (see FragmentSpans). These
// are ordinary Lance fragments: external readers see a standard dataset, and their time
// filters skip more data too.
const SortedFragmentRows = 128 * 1024

// FragmentSpan is the time range of one fragment's rows (Unix microseconds, inclusive).
type FragmentSpan struct {
	ID       uint64
	Min, Max int64
}

// FragmentSpans returns the time range of every fragment of ds, in fragment order. It reads
// the timestamp column once; callers cache the result per dataset version.
func FragmentSpans(ctx context.Context, ds *lance.Dataset) ([]FragmentSpan, error) {
	sc, err := ds.Scan(lance.WithColumns(model.ColTimestamp), lance.WithRowAddress(true))
	if err != nil {
		return nil, err
	}
	defer sc.Close()
	byID := map[uint64]*FragmentSpan{}
	var order []uint64
	for rec, err := range sc.Records(ctx) {
		if err != nil {
			return nil, err
		}
		var ts *array.Timestamp
		var addr *array.Uint64
		for i, f := range rec.Schema().Fields() {
			switch f.Name {
			case model.ColTimestamp:
				ts, _ = rec.Column(i).(*array.Timestamp)
			case "_rowaddr":
				addr, _ = rec.Column(i).(*array.Uint64)
			}
		}
		if ts == nil || addr == nil {
			return nil, fmt.Errorf("fragment spans: missing timestamp or row address column")
		}
		for i := 0; i < ts.Len(); i++ {
			id, v := addr.Value(i)>>32, int64(ts.Value(i))
			s := byID[id]
			if s == nil {
				s = &FragmentSpan{ID: id, Min: v, Max: v}
				byID[id] = s
				order = append(order, id)
				continue
			}
			s.Min, s.Max = min(s.Min, v), max(s.Max, v)
		}
	}
	out := make([]FragmentSpan, len(order))
	for i, id := range order {
		out[i] = *byID[id]
	}
	return out, nil
}
