# Scaling plan: 1 PB/day

Status: **in progress** on branch `feature/petabyte-scale`.

## Decisions
| Topic | Decision |
|---|---|
| Target | **1 PB/day ingest** (~100M log rows/s average, ~2× at peak), 30-day retention |
| Tenancy | One organisation. Tenants are internal namespaces (e.g. `prod`, `staging`, or business units) for retention, quotas and access; expect **few, very large tenants** |
| Write-ahead log | **AutoMQ** (S3-backed Kafka, no cross-AZ replication), provided it stays cheap |
| Platform | **AWS + Kubernetes (EKS)** |

## Sizing (from measured single-node numbers)
- ~229k rows/s per 8-vCPU indexer (≈ 5.1 MB/s per vCPU) → **~3,500–4,500 indexing vCPU** at 1 PB/day.
- One tenant produces ~9B rows/hour at 1 PB/day → each hour must be split into **~100 partitions** of ~100M rows.
- ~1,000 new datasets per hour (logs + spans), ~700k per month.
- Storage: 30 PB raw → 6–22 PB on S3, depending on compression.

## What changes, and the order

| # | Today | Change | Phase |
|---|---|---|---|
| 1 | One dataset per tenant × hour, one writer | **Partitioned windows**: tenant × hour × partition, each with one writer holding a lease | A |
| 2 | SQLite metastore | **Postgres** (Aurora/RDS Multi-AZ) behind the same interface; leases, assignments, per-dataset summaries | A |
| 3 | One process does everything | Separate **roles**: ingest router, indexer, compactor/sealer, root and leaf searchers | A |
| 4 | Ack after Lance commit | **AutoMQ** write-ahead log; idempotent batch IDs; exactly-once (offsets committed with the Lance commit) | C |
| 5 | One big index build at seal | **Incremental index segments** per batch, merged at seal; seal worker pool | C |
| 6 | Sequential window search | **Distributed search**: root fans out to leaves by consistent hashing on dataset ID | B |
| 7 | Every window in range is opened | **Dataset skipping** with per-dataset summaries (time, services, severities, term and trace-ID blooms) | B |
| 8 | 10–400 S3 requests per cold query | **RAM + NVMe page cache**, prewarming of recent hours | B |
| 9 | Aggregations scan raw rows | **Rollups at ingest**: per-minute counts; span RED with latency sketches (DDSketch) | B |
| 10 | Trace lookup scans 24 h | **Trace locator** (trace-ID hash → datasets); service/operation **catalogs** | B |
| 11 | Retention = version cleanup | Drop whole datasets; S3 lifecycle tiering; per-tenant retention | D |
| 12 | No limits | Quotas, rate limits, query cost caps, cost accounting | D |

## Phases and exit criteria
| Phase | Scope | Exit criteria |
|---|---|---|
| **A. Multi-node foundation** | #1, #2, #3, idempotent ingest, Helm chart, self-metrics | 1 → 25 TB/day with linear per-node scaling |
| **B. Query at scale** | #6–#10 | 7-day dashboards < 2 s (rollups); search p95 < 1 s warm, < 3 s cold over 24 h at 25 TB/day |
| **C. Ingest at scale** | #4, #5, autoscaling on lag | 100 TB/day; seal lag < 1 window; no cross-AZ replication cost |
| **D. Operations** | #11, #12, multi-AZ and chaos tests, runbooks | Survives loss of one AZ or 30% of indexers with no data loss |
| **E. PB validation** | 1 PB/day burst, multi-PB retention simulation, cost audit | Cost within ±20% of model; SLOs met |
| **F. Multi-region** | One cluster per region + global search router ([design](multi-region.md)); bucket replication for DR | Merged results across 3 regions match a single cluster (ground truth); one region down → marked partial results within the timeout |

## Phase A, step 1: partitioned windows ✅ (this branch)
- A window is **tenant × hour × signal × partition**. Partition 0 keeps the existing path
  (`<tenant>/<hour>/logs.lance`) so existing data stays readable; others are `logs-p0003.lance` etc.
- **Each ingest node writes its own partition** (`--partition`, e.g. the StatefulSet ordinal), so
  N indexers write one tenant in parallel with one writer per dataset. Leases (step 3) will
  enforce uniqueness.
- Search treats all partitions of an hour as one time slice. They overlap in time, so newest-first
  queries all partitions of an hour in parallel, merges, and stops early only at hour boundaries
  (ground-truth tested; the test fails if the merge is removed).
- The metastore key gains `partition`; v0.1 and v0.2 metastores migrate in place.

**Measured on one laptop (14 cores, local disk, ingest only, no indexing):**

| Setup | Throughput |
|---|---|
| 1 partition, 16 senders | 128k logs/s (sender-latency bound: 16 × 5,000 rows ÷ ~0.63 s per ack) |
| 1 partition, 64 senders | **1.30M logs/s**, 5.7 cores |
| 4 partitions round-robin per request, 64 senders | 0.52M logs/s |

Splitting one node's traffic across partitions *hurts*: each partition fills its 100k-row flush
threshold 4× slower, so commits wait for the 500 ms timer and acks slow down. Partitions are for
spreading load across nodes, one per node, not within a node. The single writer isn't the
bottleneck on one node; clients need enough concurrency to cover ack-after-commit latency.

## Phase A, step 2: shared Postgres metastore ✅ (this branch)
- `--metastore postgres://…` (or `LOGSEARCH_METASTORE`) selects a shared Postgres metastore; a
  file path keeps SQLite. Schema creation is serialised with an advisory lock so many nodes can
  start at once.
- One test suite runs against both SQLite and Postgres (`LOGSEARCH_TEST_POSTGRES`), so their
  behaviour can't drift; CI runs it against a Postgres service.
- Each node seals and compacts **only its own partition**, so no two nodes touch one dataset.
  (A dead node's partition stays unsealed until leases let another node take it over: step 3.)
- **Multi-node test:** three servers share one Postgres and one storage root, each writing its own
  partition of the same tenant and hour. Every node returns the exact newest-first results for
  all nodes' data, before and after sealing; each node seals exactly its own partition. The test
  fails if the sealer's partition filter is removed.

## Query performance on AWS ✅ (this branch)
Measured on 3 × m7g.2xlarge search/ingest nodes, Postgres metastore, S3 (ap-south-1):
50.0M logs over 14 h (45 hour × partition windows) plus 300k traces / 1.66M spans. Ingest: 50M
in 85 s (~590k logs/s for the cluster); all closed hours sealed and indexed 93 s after the start.

Warm p50 (first run in brackets), `logsearch bench` from a separate host:

| Query | Before | After | Quickwit 0.9.3 (1 node, Dec 16) |
|---|---|---|---|
| FTS rare term + count | 909 ms (7.2 s) | **53 ms** (60 ms) | 160 ms |
| FTS common term, top 100 | 282 ms | **23 ms** | 36 ms |
| Phrase | 291 ms | **16 ms** | 33 ms |
| FTS + service + severity | 218 ms | **51 ms** | 136 ms |
| trace_id in logs | 299 ms (3.6 s) | **15 ms** | 33 ms |
| 10 s window, all rows | 74 ms | **34 ms** | 124 ms |
| COUNT severity:ERROR | 1.07 s | **26 ms** | 2 ms |
| count by service (ES terms) | 6.5 s (9.8 s) | **4 ms** | 2 ms |
| Jaeger trace by ID | 81 ms | **4 ms** | – |
| Jaeger error-trace search | 396 ms | **46 ms** | – |
| spans p95 per minute | 254 ms | **41 ms** | – |
| Jaeger dependencies (3 h) | 1.0 s | 787 ms | – |

What made the difference, in order of effect:
1. **Distributed search + local disk cache of sealed windows.** Every search node heartbeats into
   the metastore; each window has one owner (rendezvous hashing over live nodes). The node that
   receives a query sends every owner its windows for each step (time-sorted rounds, score
   top-k, counts) and merges; if a node fails, the root runs its windows. Owners copy their
   sealed windows to local disk (`--disk-cache`, default half the free space) and read them
   pinned to the sealed version: an FTS slice costs 5 ms instead of 50 ms, fetching 100 hits
   1 ms instead of 30 ms. Membership is advisory (any node can read any window from S3), so a
   stale view costs cache hits, never correctness.
2. **Seal-time rollups**: per-minute counts by service × severity stored in the metastore at
   seal (backfilled for older windows). Counts and count aggregations over sealed hours read no
   data, only when that is exact (no text, filters only on service/severity, hour inside range).
3. **Index prewarm + right-sized cache**: owners preload the indexes of the last 24 h
   (`--prewarm`); the index cache is 25% of memory on 8 GiB+ machines (~52 MB per 1.1M-row hour).
4. Newest-first time slices (1, 4, 15 min, rest) inside each hour for time-sorted search, except
   ID lookups; parallel hour rounds; shared dataset handles; no time predicate for hours wholly
   inside the range.

Still to do: Jaeger dependencies (scans every span in the lookback) — seal-time edge rollups;
aggregations (`ScanColumns`) still run on the receiving node.

## Next steps (Phase A)
3. **Leases**: an ingest node must hold the lease for its partition before writing.
4. **Roles**: split ingest / seal+compact / search into separately scalable processes; Helm chart.
5. Idempotent ingest (batch IDs), self-metrics, then the 25 TB/day trial.
