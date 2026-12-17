# Lance (lance-go v0.3.1) vs Quickwit 0.9.3 — log search benchmark

Run 2026-12-16 on one m7g.2xlarge (8 vCPU / 32 GB, ap-south-1), data on S3 Standard
in the same region. Synthetic logs (~111 B/row): ts, service, severity, host, trace_id, body.
The benchmark harness (Lance driver and the side-by-side EC2 runner) will be published under `bench/`.

Cold = Lance: fresh `Open` (new session); Quickwit: fresh process. Warm = median of 5.
Every hit count matched across the two engines (ground truth checked).

## 50M rows (5.57 GB raw)

| Query | Lance cold | QW cold | Lance warm | QW warm |
|---|---|---|---|---|
| FTS rare term | 2.57 s | **843 ms** | **110 ms** | 160 ms |
| FTS common term top100 | 1.38 s | **197 ms** | 31 ms | 36 ms |
| FTS phrase | 1.39 s | **299 ms** | 103 ms | **33 ms** |
| FTS + filter (Lance prefilter) | 3.32 s | **750 ms** | 145 ms | 136 ms |
| trace_id lookup | 632 ms | **365 ms** | 29 ms | 33 ms |
| 10 s time range (10k rows) | **412 ms** | 429 ms | **32 ms** | 124 ms |
| COUNT severity=ERROR | **244 ms** | 464 ms | 9 ms | **2 ms** |
| count by service (Lance: Go loop) | 1.48 s | **404 ms** | 1.19 s | **2 ms** |

| Write path / storage | Lance | Quickwit |
|---|---|---|
| Ingest → searchable | 254 s (ingest 99 + compact 8 + indexes 147) = **197k rows/s** | 194 s = **258k rows/s** |
| S3 bytes (after Lance cleanup) | 6.10 GB = **1.03× raw** (data 2.78, indexes 3.32) | 4.41 GB = **0.76× raw** |
| Index update after +500k rows | OptimizeIndices 3 m 56 s | n/a (new split) |

## Tuned Lance, 50M rows (phases `tindex,cleanup,tquery`)

Tuning: shared `lance.Session` (8 GB index cache) + dataset opened once + `PrewarmIndex`
on all indexes; trace_id BTree→BloomFilter, ts BTree→ZoneMap; aggregation as 20 parallel
bitmap-index counts. Dataset has 50.5M rows here (the +500k freshness append), so
counts are ~1% higher than Quickwit's 50M.

Prewarm: 23.7 s, session cache 4.2 GB (body FTS index 20.3 s of that).

| Query | Tuned Lance 1st (after prewarm) | Tuned Lance warm | Baseline Lance warm | QW warm |
|---|---|---|---|---|
| FTS rare term | 437 ms | **110 ms** | 110 ms | 160 ms |
| FTS common term | 109 ms | 36 ms | 31 ms | 36 ms |
| FTS phrase | 103 ms | 100 ms | 103 ms | **33 ms** |
| FTS + filter (prefilter) | 199 ms | 128 ms | 145 ms | 136 ms |
| trace_id lookup (bloom) | 61 ms | 33 ms | 29 ms | 33 ms |
| 10 s time range (zone map) | 50 ms | **33 ms** | 32 ms | 124 ms |
| COUNT severity=ERROR | 9 ms | 8 ms | 9 ms | **2 ms** |
| count by service | 67 ms | 53 ms | 1.19 s | **2 ms** |

Storage after tuning + cleanup: **4.42 GB = 0.75× raw** (data 2.78 + indexes 1.64) vs Quickwit 4.41 GB = 0.76× raw.
Index build for bloom + zone map: 3 s (vs 37 s for the two BTrees).

## 2M rows (223 MB raw)

| Query | Lance cold | QW cold | Lance warm | QW warm |
|---|---|---|---|---|
| FTS rare term | 617 ms | 362 ms | 56 ms | 66 ms |
| FTS common term | 551 ms | 115 ms | 31 ms | 37 ms |
| FTS phrase | 650 ms | 180 ms | 31 ms | 38 ms |
| FTS + filter (prefilter) | 779 ms | 231 ms | 45 ms | 109 ms |
| trace_id lookup | 271 ms | 250 ms | 31 ms | 26 ms |
| 10 s time range | 251 ms | 305 ms | 33 ms | 152 ms |
| COUNT severity=ERROR | 197 ms | 136 ms | 1 ms | 1 ms |
| count by service | 352 ms | 110 ms | 99 ms | 2 ms |

## Gotchas found
- FTS + SQL filter post-filters top-k by default → silently wrong (0 vs 851 rows). Use `WithVectorPrefilter(true)`.
- arrow-go `String.Value()` aliases the borrowed batch; `m[v]++` overwrites the stored map key in Go. Clone keys.
- BTree index build on 50M rows fails with the default 1.2 GB pool → set `LANCE_MEM_POOL_SIZE`.
- lance-go needs `$HOME`/`$XDG_CACHE_HOME` (or `LANCE_LIB_PATH`) to unpack its native lib (SSM/systemd have none).
- Old versions must be cleaned (`CleanupOldVersions`): 13.4 GB → 6.1 GB at 50M.
