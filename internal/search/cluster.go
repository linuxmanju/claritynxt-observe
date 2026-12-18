// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

package search

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/linuxmanju/claritynxt-observe/internal/metastore"
	"github.com/linuxmanju/claritynxt-observe/internal/model"
	"github.com/linuxmanju/claritynxt-observe/internal/storage"
)

// Distributed search. Every node serving queries heartbeats into the metastore. Each window
// has one owner among the live nodes (rendezvous hashing on the window key), so a window's
// handle, indexes and rollup are cached on one node only and the cluster's memory adds up
// instead of every node caching everything. The node that receives a query (the root) plans
// it as before; at each step it sends every owner the windows it owns (one request per node)
// and merges the answers. If a node fails, the root runs that node's windows itself.

const (
	heartbeatEvery = 5 * time.Second
	nodeTTL        = 20 * time.Second // a node missing heartbeats this long is dropped
	leafPath       = "/internal/v1/leaf"
	secretHeader   = "X-Logsearch-Cluster-Secret"
)

// Cluster is this node's view of the search cluster.
type Cluster struct {
	Self      string // address other nodes reach this one at (host:port)
	Partition int    // partition this node writes (-1 = none)
	Meta      metastore.Metastore
	Secret    string // shared secret for internal requests ("" = none; keep the port private)
	Client    *http.Client

	mu    sync.Mutex
	nodes []metastore.Node // live nodes, sorted by address; always includes Self
}

// Run heartbeats and refreshes the live node list until ctx is done, then leaves the cluster.
func (c *Cluster) Run(ctx context.Context) {
	c.refresh(ctx)
	t := time.NewTicker(heartbeatEvery)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			leaveCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			c.Meta.LeaveCluster(leaveCtx, c.Self)
			cancel()
			return
		case <-t.C:
			c.refresh(ctx)
		}
	}
}

func (c *Cluster) refresh(ctx context.Context) {
	if err := c.Meta.Heartbeat(ctx, c.Self, c.Partition); err != nil {
		slog.Warn("cluster heartbeat failed", "err", err)
	}
	nodes, err := c.Meta.Nodes(ctx, time.Now().Add(-nodeTTL))
	if err != nil {
		slog.Warn("cluster membership refresh failed", "err", err)
		return
	}
	if !slices.ContainsFunc(nodes, func(n metastore.Node) bool { return n.Addr == c.Self }) {
		nodes = append(nodes, metastore.Node{Addr: c.Self, Partition: c.Partition})
		slices.SortFunc(nodes, func(a, b metastore.Node) int { return strings.Compare(a.Addr, b.Addr) })
	}
	c.mu.Lock()
	changed := !slices.Equal(c.nodes, nodes)
	c.nodes = nodes
	c.mu.Unlock()
	if changed {
		slog.Info("cluster membership", "nodes", nodes)
	}
}

// Nodes returns the live nodes.
func (c *Cluster) Nodes() []metastore.Node {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.nodes) == 0 {
		return []metastore.Node{{Addr: c.Self, Partition: c.Partition}}
	}
	return slices.Clone(c.nodes)
}

// ownerOf picks wi's owner among nodes. A window still being written (open or dirty) belongs
// to the live node writing its partition, which holds its live rollup and local copy. Sealed
// windows are spread by rendezvous hashing: highest hash of (node, window).
func ownerOf(nodes []metastore.Node, wi metastore.WindowInfo) string {
	if wi.State != metastore.StateSealed {
		for _, n := range nodes {
			if n.Partition == wi.Window.Partition {
				return n.Addr
			}
		}
	}
	key := wi.Window.Key()
	var best string
	var bestScore uint64
	for _, node := range nodes {
		n := node.Addr
		h := fnv.New64a()
		io.WriteString(h, n)
		h.Write([]byte{0})
		io.WriteString(h, key)
		if s := mix64(h.Sum64()); best == "" || s > bestScore {
			best, bestScore = n, s
		}
	}
	return best
}

// mix64 is the splitmix64 finalizer. FNV alone spreads similar keys badly (6/15/21 windows
// of 42 over three nodes); mixed, the split is even.
func mix64(x uint64) uint64 {
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	return x ^ x>>31
}

// owns reports whether this node owns wi (always true without a cluster).
func (e *Engine) owns(wi metastore.WindowInfo) bool {
	return e.Cluster == nil || ownerOf(e.Cluster.Nodes(), wi) == e.Cluster.Self
}

// ---- leaf operations ----

// leafOp is one step of a query, run on a set of windows.
type leafOp struct {
	Kind  string    `json:"kind"` // "time" | "score" | "count" | "summary"
	Query Query     `json:"query"`
	Start time.Time `json:"start"`
	End   time.Time `json:"end"`
	Need  int       `json:"need"` // time: matches wanted per window; score: top-k per window
	Asc   bool      `json:"asc,omitempty"`
	// Sparse (time): earlier rounds found fewer matches than needed, so search each window
	// whole instead of slice by slice.
	Sparse bool `json:"sparse,omitempty"`
}

// leafResult is a leaf's answer for one window.
type leafResult struct {
	Micros  int64                `json:"us,omitempty"`   // time spent on this window (profiling)
	Node    string               `json:"node,omitempty"` // node that ran it (profiling)
	Hits    []Hit                `json:"hits,omitempty"`
	Count   uint64               `json:"count,omitempty"`
	Summary []storage.SummaryRow `json:"summary,omitempty"` // kind summary: the window's exact rollup
	HasSum  bool                 `json:"has_summary,omitempty"`
}

type leafRequest struct {
	Op      leafOp                 `json:"op"`
	Windows []metastore.WindowInfo `json:"windows"`
}

// runWindows runs op on every window and returns the results in window order, spreading
// the windows over their owners when clustered.
func (e *Engine) runWindows(ctx context.Context, op leafOp, windows []metastore.WindowInfo) ([]leafResult, error) {
	out := make([]leafResult, len(windows))
	if e.Cluster == nil {
		err := e.runLocal(ctx, op, windows, out)
		e.recordWindows(ctx, op, windows, out, "local")
		return out, err
	}
	nodes := e.Cluster.Nodes()
	byNode := map[string][]int{}
	for i, wi := range windows {
		n := ownerOf(nodes, wi)
		byNode[n] = append(byNode[n], i)
	}
	var wg sync.WaitGroup
	var mu sync.Mutex
	var first error
	for node, idx := range byNode {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ws := make([]metastore.WindowInfo, len(idx))
			for j, i := range idx {
				ws[j] = windows[i]
			}
			res := make([]leafResult, len(ws))
			var err error
			if node == e.Cluster.Self {
				err = e.runLocal(ctx, op, ws, res)
			} else if res, err = e.Cluster.call(ctx, node, op, ws); err != nil && ctx.Err() == nil {
				leafFallbacks.Add(1)
				slog.Warn("leaf request failed; running its windows locally", "node", node, "windows", len(ws), "err", err)
				res = make([]leafResult, len(ws))
				err = e.runLocal(ctx, op, ws, res)
			}
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				if first == nil {
					first = err
				}
				return
			}
			for j, i := range idx {
				out[i] = res[j]
				out[i].Node = node
			}
		}()
	}
	wg.Wait()
	e.recordWindows(ctx, op, windows, out, "")
	return out, first
}

// recordWindows adds per-window timings to the query's profile, if it has one.
func (e *Engine) recordWindows(ctx context.Context, op leafOp, windows []metastore.WindowInfo, out []leafResult, node string) {
	p := profileFrom(ctx)
	if p == nil {
		return
	}
	for i, wi := range windows {
		n := out[i].Node
		if n == "" {
			n = node
		}
		hits := len(out[i].Hits)
		if op.Kind == "count" {
			hits = int(out[i].Count)
		}
		p.addWindow(ProfileWindow{Op: op.Kind, Window: wi.Window.Key(), Node: n, MS: float64(out[i].Micros) / 1000, Hits: hits})
	}
}

// runLocal runs op on windows on this node, writing out[i] for windows[i].
func (e *Engine) runLocal(ctx context.Context, op leafOp, windows []metastore.WindowInfo, out []leafResult) error {
	return e.forEach(ctx, windows, func(i int, wi metastore.WindowInfo) error {
		var err error
		t0 := time.Now()
		defer func() { out[i].Micros = time.Since(t0).Microseconds() }()
		switch op.Kind {
		case "time":
			out[i].Hits, err = e.windowByTime(ctx, op.Query, op.Start, op.End, wi, op.Need, op.Asc, op.Sparse)
		case "score":
			out[i].Hits, err = e.windowByScore(ctx, op.Query, op.Start, op.End, wi, op.Need)
		case "count":
			out[i].Count, err = e.windowCount(ctx, op.Query, op.Start, op.End, wi)
		case "summary":
			var sum *storage.Summary
			if sum, err = e.windowSummary(ctx, wi); sum != nil {
				out[i].Summary, out[i].HasSum = sum.Rows, true
			}
		default:
			err = badRequest("unknown leaf operation %q", op.Kind)
		}
		return err
	})
}

func (c *Cluster) call(ctx context.Context, node string, op leafOp, ws []metastore.WindowInfo) ([]leafResult, error) {
	body, err := json.Marshal(leafRequest{Op: op, Windows: ws})
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+node+leafPath, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if c.Secret != "" {
		req.Header.Set(secretHeader, c.Secret)
	}
	client := c.Client
	if client == nil {
		client = http.DefaultClient
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return nil, fmt.Errorf("%s: %s", resp.Status, bytes.TrimSpace(msg))
	}
	var res []leafResult
	if err := json.NewDecoder(resp.Body).Decode(&res); err != nil {
		return nil, err
	}
	if len(res) != len(ws) {
		return nil, fmt.Errorf("leaf returned %d results for %d windows", len(res), len(ws))
	}
	return res, nil
}

var leafServed, leafFallbacks atomic.Int64

// LeafStats returns how many leaf requests this process served for other nodes, and how
// many times it ran a failed node's windows itself.
func LeafStats() (served, fallbacks int64) { return leafServed.Load(), leafFallbacks.Load() }

// LeafHandler serves internal leaf requests from other nodes.
type LeafHandler struct {
	Engine *Engine
	Secret string
}

// Register mounts the internal endpoint.
func (h *LeafHandler) Register(mux *http.ServeMux) { mux.HandleFunc("POST "+leafPath, h.serve) }

func (h *LeafHandler) serve(w http.ResponseWriter, r *http.Request) {
	if h.Secret != "" && subtle.ConstantTimeCompare([]byte(r.Header.Get(secretHeader)), []byte(h.Secret)) != 1 {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	var req leafRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<20)).Decode(&req); err != nil {
		http.Error(w, "invalid leaf request: "+err.Error(), http.StatusBadRequest)
		return
	}
	for _, wi := range req.Windows {
		if err := storage.ValidateTenant(wi.Window.Tenant); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if sig := wi.Window.Sig(); sig != model.SignalLogs && sig != model.SignalSpans || wi.Window.Partition < 0 {
			http.Error(w, "bad window", http.StatusBadRequest)
			return
		}
	}
	out := make([]leafResult, len(req.Windows))
	if err := h.Engine.runLocal(r.Context(), req.Op, req.Windows, out); err != nil {
		code := http.StatusInternalServerError
		if errors.Is(err, ErrBadRequest) {
			code = http.StatusBadRequest
		}
		http.Error(w, err.Error(), code)
		return
	}
	leafServed.Add(1)
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(out)
}
