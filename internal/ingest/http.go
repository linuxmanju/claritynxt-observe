// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

package ingest

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"

	collogs "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/linuxmanju/claritynxt-observe/internal/model"
)

// MaxBodyBytes caps a single ingest request (after decompression).
const MaxBodyBytes = 64 << 20

// TenantHeader selects the tenant for OTLP requests.
const TenantHeader = "X-Tenant"

// Handler serves the ingest endpoints.
type Handler struct {
	Buffer        *LogBuffer
	Spans         *SpanBuffer // nil disables /v1/traces
	DefaultTenant string
}

// Register mounts the endpoints on mux.
//
//	POST /api/v1/{tenant}/ingest   NDJSON
//	POST /v1/logs                  OTLP/HTTP logs (protobuf or JSON); tenant from X-Tenant header
//	POST /v1/traces                OTLP/HTTP traces (protobuf or JSON); tenant from X-Tenant header
func (h *Handler) Register(mux *http.ServeMux) {
	mux.HandleFunc("POST /api/v1/{tenant}/ingest", h.ndjson)
	mux.HandleFunc("POST /v1/logs", h.otlp)
	mux.HandleFunc("POST /v1/traces", h.traces)
}

func readBody(r *http.Request) ([]byte, error) {
	var rd io.Reader = r.Body
	if strings.EqualFold(r.Header.Get("Content-Encoding"), "gzip") {
		gz, err := gzip.NewReader(r.Body)
		if err != nil {
			return nil, err
		}
		defer gz.Close()
		rd = gz
	}
	body, err := io.ReadAll(io.LimitReader(rd, MaxBodyBytes+1))
	if err != nil {
		return nil, err
	}
	if len(body) > MaxBodyBytes {
		return nil, errTooLarge
	}
	return body, nil
}

var errTooLarge = errors.New("request body too large")

func (h *Handler) ndjson(w http.ResponseWriter, r *http.Request) {
	body, err := readBody(r)
	if err != nil {
		writeError(w, statusFor(err), err)
		return
	}
	recs, err := DecodeNDJSON(bytes.NewReader(body))
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	h.add(w, r, r.PathValue("tenant"), recs, func(res Result) {
		writeJSON(w, http.StatusOK, res)
	})
}

func (h *Handler) otlp(w http.ResponseWriter, r *http.Request) {
	isJSON := strings.HasPrefix(r.Header.Get("Content-Type"), "application/json")
	body, err := readBody(r)
	if err != nil {
		writeError(w, statusFor(err), err)
		return
	}
	recs, err := DecodeOTLP(body, isJSON)
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	tenant := r.Header.Get(TenantHeader)
	if tenant == "" {
		tenant = h.DefaultTenant
	}
	h.add(w, r, tenant, recs, func(res Result) {
		resp := &collogs.ExportLogsServiceResponse{}
		if res.Rejected > 0 {
			resp.PartialSuccess = &collogs.ExportLogsPartialSuccess{
				RejectedLogRecords: int64(res.Rejected),
				ErrorMessage:       "records outside the accepted time range",
			}
		}
		var out []byte
		if isJSON {
			out, _ = protojson.Marshal(resp)
			w.Header().Set("Content-Type", "application/json")
		} else {
			out, _ = proto.Marshal(resp)
			w.Header().Set("Content-Type", "application/x-protobuf")
		}
		w.WriteHeader(http.StatusOK)
		w.Write(out)
	})
}

func (h *Handler) add(w http.ResponseWriter, r *http.Request, tenant string, recs []model.Record, ok func(Result)) {
	h.respond(w, ok)(h.Buffer.Add(r.Context(), tenant, recs))
}

func (h *Handler) respond(w http.ResponseWriter, ok func(Result)) func(Result, error) {
	return func(res Result, err error) {
		h.finish(w, res, err, ok)
	}
}

func (h *Handler) finish(w http.ResponseWriter, res Result, err error, ok func(Result)) {
	if err != nil {
		if errors.Is(err, ErrOverloaded) {
			w.Header().Set("Retry-After", "1")
		}
		writeError(w, statusFor(err), err)
		return
	}
	ok(res)
}

func statusFor(err error) int {
	switch {
	case errors.Is(err, ErrOverloaded):
		return http.StatusTooManyRequests
	case errors.Is(err, errTooLarge):
		return http.StatusRequestEntityTooLarge
	case strings.HasPrefix(err.Error(), "invalid tenant"):
		return http.StatusBadRequest
	case errors.Is(err, gzip.ErrHeader):
		return http.StatusBadRequest
	default:
		return http.StatusInternalServerError
	}
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, code int, err error) {
	if code >= 500 {
		slog.Error("ingest request failed", "err", err)
	}
	writeJSON(w, code, map[string]string{"error": err.Error()})
}
