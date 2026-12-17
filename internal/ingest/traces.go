// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

package ingest

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	coltrace "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/linuxmanju/claritynxt-observe/internal/model"
)

// DecodeOTLPTraces parses an OTLP/HTTP traces export request (protobuf or JSON).
func DecodeOTLPTraces(body []byte, isJSON bool) ([]model.Span, error) {
	var req coltrace.ExportTraceServiceRequest
	var err error
	if isJSON {
		err = protojson.Unmarshal(body, &req)
	} else {
		err = proto.Unmarshal(body, &req)
	}
	if err != nil {
		return nil, fmt.Errorf("invalid OTLP traces payload: %w", err)
	}
	var out []model.Span
	for _, rs := range req.GetResourceSpans() {
		resAttrs := attrMap(rs.GetResource().GetAttributes())
		service := asString(resAttrs["service.name"])
		delete(resAttrs, "service.name")
		for _, ss := range rs.GetScopeSpans() {
			for _, sp := range ss.GetSpans() {
				s := model.Span{
					Service: service,
					Name:    sp.GetName(),
					Kind:    spanKind(sp.GetKind()),
					Status:  spanStatus(sp.GetStatus().GetCode()),
				}
				s.StatusMessage = sp.GetStatus().GetMessage()
				start, end := sp.GetStartTimeUnixNano(), sp.GetEndTimeUnixNano()
				if start != 0 {
					s.Start = time.Unix(0, int64(start)).UTC()
				}
				if end > start {
					s.Duration = time.Duration(end - start)
				}
				if len(sp.GetTraceId()) > 0 {
					s.TraceID = hex.EncodeToString(sp.GetTraceId())
				}
				if len(sp.GetSpanId()) > 0 {
					s.SpanID = hex.EncodeToString(sp.GetSpanId())
				}
				if len(sp.GetParentSpanId()) > 0 {
					s.ParentSpanID = hex.EncodeToString(sp.GetParentSpanId())
				}
				attrs := attrMap(sp.GetAttributes())
				if len(resAttrs) > 0 {
					attrs["resource"] = resAttrs
				}
				if len(attrs) > 0 {
					b, _ := json.Marshal(attrs)
					s.Attributes = string(b)
				}
				if evs := sp.GetEvents(); len(evs) > 0 {
					arr := make([]map[string]any, 0, len(evs))
					for _, ev := range evs {
						e := map[string]any{"ts_us": int64(ev.GetTimeUnixNano() / 1000), "name": ev.GetName()}
						if a := attrMap(ev.GetAttributes()); len(a) > 0 {
							e["attributes"] = a
						}
						arr = append(arr, e)
					}
					b, _ := json.Marshal(arr)
					s.Events = string(b)
				}
				out = append(out, s)
			}
		}
	}
	return out, nil
}

func spanKind(k tracepb.Span_SpanKind) string {
	switch k {
	case tracepb.Span_SPAN_KIND_SERVER:
		return "SERVER"
	case tracepb.Span_SPAN_KIND_CLIENT:
		return "CLIENT"
	case tracepb.Span_SPAN_KIND_INTERNAL:
		return "INTERNAL"
	case tracepb.Span_SPAN_KIND_PRODUCER:
		return "PRODUCER"
	case tracepb.Span_SPAN_KIND_CONSUMER:
		return "CONSUMER"
	}
	return "UNSPECIFIED"
}

func spanStatus(c tracepb.Status_StatusCode) string {
	switch c {
	case tracepb.Status_STATUS_CODE_OK:
		return "OK"
	case tracepb.Status_STATUS_CODE_ERROR:
		return "ERROR"
	}
	return "UNSET"
}

// traces handles POST /v1/traces (OTLP/HTTP). Tenant from the X-Tenant header.
func (h *Handler) traces(w http.ResponseWriter, r *http.Request) {
	if h.Spans == nil {
		writeError(w, http.StatusNotFound, fmt.Errorf("trace ingestion is disabled"))
		return
	}
	isJSON := strings.HasPrefix(r.Header.Get("Content-Type"), "application/json")
	body, err := readBody(r)
	if err != nil {
		writeError(w, statusFor(err), err)
		return
	}
	spans, err := DecodeOTLPTraces(body, isJSON)
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	tenant := r.Header.Get(TenantHeader)
	if tenant == "" {
		tenant = h.DefaultTenant
	}
	res, err := h.Spans.Add(r.Context(), tenant, spans)
	h.finish(w, res, err, func(res Result) {
		resp := &coltrace.ExportTraceServiceResponse{}
		if res.Rejected > 0 {
			resp.PartialSuccess = &coltrace.ExportTracePartialSuccess{
				RejectedSpans: int64(res.Rejected), ErrorMessage: "spans outside the accepted time range",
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
