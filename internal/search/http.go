// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

package search

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// Handler serves the search endpoint.
//
//	GET  /api/v1/{tenant}/search?q=&start=&end=&limit=&sort=time|score&count=true
//	POST /api/v1/{tenant}/search   {"q": ..., "start": ..., "end": ..., "limit": ..., "sort": ..., "count": ...}
//
// start/end accept RFC3339, Unix seconds, or "now", "now-15m", "now-2h".
type Handler struct{ Engine *Engine }

// Register mounts the endpoints on mux.
func (h *Handler) Register(mux *http.ServeMux) {
	mux.HandleFunc("GET /api/v1/{tenant}/search", h.get)
	mux.HandleFunc("POST /api/v1/{tenant}/search", h.post)
}

type body struct {
	Q     string `json:"q"`
	Start string `json:"start"`
	End   string `json:"end"`
	Limit int    `json:"limit"`
	Sort  string `json:"sort"`
	Count bool   `json:"count"`
	// Profile adds per-round and per-window timings to the response (for diagnosing).
	Profile bool `json:"profile"`
}

func (h *Handler) get(w http.ResponseWriter, r *http.Request) {
	v := r.URL.Query()
	b := body{Q: v.Get("q"), Start: v.Get("start"), End: v.Get("end"), Sort: v.Get("sort")}
	if l := v.Get("limit"); l != "" {
		n, err := strconv.Atoi(l)
		if err != nil {
			writeError(w, http.StatusBadRequest, fmt.Errorf("bad limit %q", l))
			return
		}
		b.Limit = n
	}
	b.Count = v.Get("count") == "true" || v.Get("count") == "1"
	b.Profile = v.Get("profile") == "true" || v.Get("profile") == "1"
	h.run(w, r, b)
}

func (h *Handler) post(w http.ResponseWriter, r *http.Request) {
	var b body
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&b); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Errorf("invalid JSON body: %w", err))
		return
	}
	h.run(w, r, b)
}

func (h *Handler) run(w http.ResponseWriter, r *http.Request, b body) {
	now := time.Now()
	start, err := ParseTimeParam(b.Start, now)
	if err != nil {
		writeError(w, http.StatusBadRequest, fmt.Errorf("start: %w", err))
		return
	}
	end, err := ParseTimeParam(b.End, now)
	if err != nil {
		writeError(w, http.StatusBadRequest, fmt.Errorf("end: %w", err))
		return
	}
	resp, err := h.Engine.Search(r.Context(), Request{
		Tenant: r.PathValue("tenant"), Query: b.Q, Start: start, End: end,
		Limit: b.Limit, Sort: b.Sort, Count: b.Count, Profile: b.Profile,
	})
	if err != nil {
		code := http.StatusInternalServerError
		if errors.Is(err, ErrBadRequest) {
			code = http.StatusBadRequest
		}
		writeError(w, code, err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

// ParseTimeParam parses "", RFC3339, Unix seconds, "now" or "now-<duration>".
// An empty string returns the zero time (the engine applies defaults).
func ParseTimeParam(s string, now time.Time) (time.Time, error) {
	s = strings.TrimSpace(s)
	switch {
	case s == "":
		return time.Time{}, nil
	case s == "now":
		return now, nil
	case strings.HasPrefix(s, "now-"):
		d, err := time.ParseDuration(s[4:])
		if err != nil {
			return time.Time{}, fmt.Errorf("bad relative time %q", s)
		}
		return now.Add(-d), nil
	}
	if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
		return t, nil
	}
	if n, err := strconv.ParseInt(s, 10, 64); err == nil {
		return time.Unix(n, 0), nil
	}
	return time.Time{}, fmt.Errorf("bad time %q (use RFC3339, Unix seconds or now-15m)", s)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, code int, err error) {
	if code >= 500 {
		slog.Error("search request failed", "err", err)
	}
	writeJSON(w, code, map[string]string{"error": err.Error()})
}
