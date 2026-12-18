# logsearch vs Quickwit 0.9.3 — same cluster, same logs (2026-12-17)

Both engines ran on the same 3 × m7g.2xlarge nodes (one at a time, the other stopped), with
the same Postgres host as metastore and the same S3 bucket (ap-south-1). Both got identical
documents: `logsearch loggen -seed 42 -count 50000000 -backfill 14h -end <now>`, round-robin to
the 3 nodes (`-format quickwit` for Quickwit, index config `quickwit/logs-index.yaml`; Quickwit
searcher caches set to match ours: 8 GB fast-field cache, 29 GB split cache). Queries:
`logsearch bench -logs-only` (`-engine quickwit` for Quickwit), same trace ID and 10 s window
for both. Numbers are warm p50 of the second pass (steady state).

| Query | logsearch, current hour unindexed | logsearch, current hour indexed | Quickwit |
|---|---|---|---|
| FTS rare term + count | 965 ms | 307 ms | 69 ms |
| FTS common term, top 100 newest | 221 ms | 96 ms | 17 ms |
| Phrase | 225 ms | 97 ms | 18 ms |
| FTS + service + severity | 429 ms | 165 ms | 48 ms |
| trace_id lookup | 94 ms | 43 ms | 4 ms |
| 10 s window, all rows (9,921) | 40 ms | **25 ms** | 131 ms |
| COUNT severity:ERROR | 119 ms | 92 ms | 4 ms |
| count by service (ES terms) | 421 ms | 81 ms | 2 ms |

| Ingest / storage | logsearch | Quickwit |
|---|---|---|
| 50M logs sent in | 3 m 27 s (241k/s) — acked = searchable | 2 m 25 s (344k/s) — acked = in its WAL |
| Searchable at the end | **50,000,000** | 46,425,000 (130k refused with "index not found", ~3.45M acked but never indexed; ~4,000 indexing-pipeline restarts) |
| S3 bytes | 7.7 GB (incl. old versions kept 1 h) | 10.2 GB |

Caveats: Quickwit searched ~7% less data, and was benchmarked ~40 min after its data ended
(merges settled); logsearch 6 min after, with the current hour (1.06M rows) still open. On data
whose hours are all sealed, logsearch measured 4–53 ms on the same queries
(`docs/scaling-plan.md`).

## After folding, live rollups, hot tails and sorted writes (2026-12-18)

Same cluster, same seeded 50M logs ending at the time of the run, same queries; warm p50 on a
quiet cluster (the first run after a restart overlapped with nodes filling their disk caches).
12 datasets per query instead of 45 (three 6 h windows and the open hour per partition); all
closed hours folded 45–56 s after ingest finished.

| Query | logsearch, Dec 17 | **logsearch, Dec 18** | Quickwit |
|---|---|---|---|
| FTS rare term + count | 307 ms | **137 ms** | 69 ms |
| FTS common term, top 100 newest | 96 ms | **58 ms** | 17 ms |
| Phrase | 97 ms | **21 ms** | 18 ms |
| FTS + service + severity | 165 ms | 172 ms | 48 ms |
| trace_id lookup | 43 ms | **9 ms** | 4 ms |
| 10 s window, all rows | 25 ms | 53 ms | 131 ms |
| COUNT severity:ERROR | 92 ms | **10 ms** | 4 ms |
| count by service (ES terms) | 81 ms | **13 ms** | 2 ms |

Then: newest-first slices read only the fragments holding their rows (sorted data is written
in ~128k-row fragments; each fragment's time range is mapped once per sealed version, in
memory). Same setup, after disk caches settled:

| Query | logsearch, Dec 18 (above) | **+ fragment-limited slices** | Quickwit |
|---|---|---|---|
| FTS rare term + count | 137 ms | 222 ms | 69 ms |
| FTS common term, top 100 newest | 58 ms | **8 ms** | 17 ms |
| Phrase | 21 ms | **7 ms** | 18 ms |
| FTS + service + severity | 172 ms | **12 ms** | 48 ms |
| trace_id lookup | 9 ms | 10 ms | 4 ms |
| 10 s window, all rows | 53 ms | 54 ms | 131 ms |
| COUNT severity:ERROR | 10 ms | **9 ms** | 4 ms |
| count by service (ES terms) | 13 ms | **7 ms** | 2 ms |

Open: the rare term regressed: it finds nothing in the 1/4/15-minute slices, and
fragment-restricted full-text scans appear to bypass the index (not yet confirmed). Planned
fix: skip straight to the rest of the window after an empty slice.

## Why logsearch is slower here

1. **Many small datasets per query**: 45 (14 h × 3 partitions), each with a fixed cost;
   Quickwit had merged 46M docs into 12 splits.
2. **The current hour is read from S3**: every time-sorted query starts with it; an FTS step
   costs ~50 ms on S3 vs ~5 ms from local disk (measured with a probe on one window).
3. **No rollups for the current hour**: COUNT and terms counts scan it.
4. **Two round trips per result** (find matches, then fetch rows): ~30 ms each on S3.

## Plan (same footprint as Quickwit: no extra infrastructure)

Status 2026-12-18: all four built and tested locally (folding into 6 h windows per partition,
with routing of late data, a published catalog and delayed deletion; live rollups for the open
hour plus rollup-and-edge counting for any range; hot tails; sorted writes). Not yet re-measured
on the cluster.

1. **Merge sealed windows**: the partitions of a sealed hour into one dataset, later 6 h
   datasets (Quickwit's split merging). 45 → 15 → ~3 datasets per query.
   Expect common term ~96 → ~35 ms, rare + count ~307 → ~120 ms, trace_id ~43 → ~15 ms.
2. **Live rollups for the open hour**, kept in memory by the writing node as it appends.
   Expect COUNT / count by service ~85 ms → ~5 ms.
3. **Hot tail on local disk**: the writer keeps a local copy of what it commits to S3 and
   serves the open hour from it (S3 stays the durable copy; ack still after the S3 commit).
   Expect another 2–3× on FTS.
4. **Sort by time at seal** (compaction rewrites anyway): exact time slices, newest-first
   reads a contiguous tail, one round trip for small results. Aim: parity on FTS.

After 1–3: expected FTS 15–35 ms (common/phrase/trace_id), counts ~5 ms, FTS + filter
~60–80 ms, rare + count ~100–150 ms. Re-run this comparison after each step.

## Reproducing

- Phases: (1) logsearch, (2) Quickwit, (3) logsearch with open-window indexing — each resets
  its storage and metastore, ingests with the command above, waits until closed hours are
  sealed (logsearch) or all documents are searchable and merges settle (Quickwit), then runs
  the bench twice. Quickwit node config: REST 7380, gRPC 7381, peers on 7380, Postgres
  metastore, S3 index root, `searcher.split_cache` 29 GB, `fast_field_cache_capacity` 8G.
- Quickwit's Jaeger API is the remote-storage gRPC plugin (`jaeger.storage.v1`) on its gRPC
  port; it has no dependencies API. Its traces index in 0.9 is `otel-traces-v0_9`.
