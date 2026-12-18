// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/encoding/protowire"
)

// jaegerGRPC calls the Jaeger remote-storage gRPC API (jaeger.storage.v1), which Quickwit
// serves on its gRPC port: a Jaeger query service (and through it Grafana) reads Quickwit
// traces this way. The few messages involved are encoded by hand with protowire, to avoid
// depending on Jaeger's generated code.
type jaegerGRPC struct{ conn *grpc.ClientConn }

// rawCodec passes pre-encoded protobuf bytes through gRPC.
type rawCodec struct{}

func (rawCodec) Marshal(v any) ([]byte, error) { return *(v.(*[]byte)), nil }
func (rawCodec) Unmarshal(b []byte, v any) error {
	*(v.(*[]byte)) = append([]byte(nil), b...)
	return nil
}
func (rawCodec) Name() string { return "proto" }

func dialJaeger(addr string) (*jaegerGRPC, func(), error) {
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(256<<20), grpc.ForceCodec(rawCodec{})))
	if err != nil {
		return nil, nil, err
	}
	return &jaegerGRPC{conn}, func() { conn.Close() }, nil
}

func pbTimestamp(t time.Time) []byte {
	var b []byte
	b = protowire.AppendTag(b, 1, protowire.VarintType)
	b = protowire.AppendVarint(b, uint64(t.Unix()))
	b = protowire.AppendTag(b, 2, protowire.VarintType)
	b = protowire.AppendVarint(b, uint64(t.Nanosecond()))
	return b
}

func appendMsg(b []byte, field protowire.Number, msg []byte) []byte {
	b = protowire.AppendTag(b, field, protowire.BytesType)
	return protowire.AppendBytes(b, msg)
}

// streamSpans calls a server-streaming method returning SpansResponseChunk messages
// (field 1: repeated jaeger.api_v2.Span; Span field 1: trace_id) and counts spans and traces.
func (j *jaegerGRPC) streamSpans(ctx context.Context, method string, req []byte) ([]byte, error) {
	s, err := j.conn.NewStream(ctx, &grpc.StreamDesc{ServerStreams: true}, method)
	if err != nil {
		return nil, err
	}
	if err := s.SendMsg(&req); err != nil {
		return nil, err
	}
	if err := s.CloseSend(); err != nil {
		return nil, err
	}
	traces := map[string]bool{}
	spans := 0
	for {
		var chunk []byte
		err := s.RecvMsg(&chunk)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, err
		}
		for len(chunk) > 0 {
			num, typ, n := protowire.ConsumeTag(chunk)
			if n < 0 {
				return nil, fmt.Errorf("bad chunk")
			}
			chunk = chunk[n:]
			if num != 1 || typ != protowire.BytesType {
				n = protowire.ConsumeFieldValue(num, typ, chunk)
				chunk = chunk[n:]
				continue
			}
			span, n := protowire.ConsumeBytes(chunk)
			chunk = chunk[n:]
			spans++
			for len(span) > 0 {
				fnum, ftyp, m := protowire.ConsumeTag(span)
				span = span[m:]
				if fnum == 1 && ftyp == protowire.BytesType {
					id, _ := protowire.ConsumeBytes(span)
					traces[hex.EncodeToString(id)] = true
					break
				}
				span = span[protowire.ConsumeFieldValue(fnum, ftyp, span):]
			}
		}
	}
	return json.Marshal(map[string]int{"traces": len(traces), "spans": spans})
}

func (j *jaegerGRPC) timed(fn func(ctx context.Context) ([]byte, error)) (int, []byte, time.Duration, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	t0 := time.Now()
	b, err := fn(ctx)
	d := time.Since(t0)
	if err != nil {
		return 0, []byte(err.Error()), d, nil // reported as a failed query, not a bench error
	}
	return http.StatusOK, b, d, nil
}

// getTrace: SpanReaderPlugin.GetTrace(GetTraceRequest{trace_id = 1}).
func (j *jaegerGRPC) getTrace(id string) (int, []byte, time.Duration, error) {
	return j.timed(func(ctx context.Context) ([]byte, error) {
		raw, err := hex.DecodeString(id)
		if err != nil {
			return nil, err
		}
		var req []byte
		req = protowire.AppendTag(req, 1, protowire.BytesType)
		req = protowire.AppendBytes(req, raw)
		return j.streamSpans(ctx, "/jaeger.storage.v1.SpanReaderPlugin/GetTrace", req)
	})
}

// findTraces: SpanReaderPlugin.FindTraces(FindTracesRequest{query = 1: TraceQueryParameters{
// service_name = 1, tags = 3 (map), start_time_min = 4, start_time_max = 5, num_traces = 8}}).
func (j *jaegerGRPC) findTraces(service string, tags map[string]string, from, to time.Time, n int) (int, []byte, time.Duration, error) {
	return j.timed(func(ctx context.Context) ([]byte, error) {
		var q []byte
		q = protowire.AppendTag(q, 1, protowire.BytesType)
		q = protowire.AppendString(q, service)
		for k, v := range tags {
			var e []byte
			e = protowire.AppendTag(e, 1, protowire.BytesType)
			e = protowire.AppendString(e, k)
			e = protowire.AppendTag(e, 2, protowire.BytesType)
			e = protowire.AppendString(e, v)
			q = appendMsg(q, 3, e)
		}
		q = appendMsg(q, 4, pbTimestamp(from))
		q = appendMsg(q, 5, pbTimestamp(to))
		q = protowire.AppendTag(q, 8, protowire.VarintType)
		q = protowire.AppendVarint(q, uint64(n))
		return j.streamSpans(ctx, "/jaeger.storage.v1.SpanReaderPlugin/FindTraces", appendMsg(nil, 1, q))
	})
}

// dependencies: DependenciesReaderPlugin.GetDependencies(GetDependenciesRequest{start_time = 1,
// end_time = 2}) → GetDependenciesResponse{dependencies = 1 (repeated)}.
func (j *jaegerGRPC) dependencies(from, to time.Time) (int, []byte, time.Duration, error) {
	return j.timed(func(ctx context.Context) ([]byte, error) {
		req := appendMsg(appendMsg(nil, 1, pbTimestamp(from)), 2, pbTimestamp(to))
		var resp []byte
		if err := j.conn.Invoke(ctx, "/jaeger.storage.v1.DependenciesReaderPlugin/GetDependencies", &req, &resp); err != nil {
			return nil, err
		}
		edges := 0
		for len(resp) > 0 {
			num, typ, n := protowire.ConsumeTag(resp)
			resp = resp[n:]
			if num == 1 {
				edges++
			}
			resp = resp[protowire.ConsumeFieldValue(num, typ, resp):]
		}
		return json.Marshal(map[string]int{"edges": edges})
	})
}
