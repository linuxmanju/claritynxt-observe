# ClarityNxt Observe vs Quickwit

Quickwit is an excellent, proven engine. Its published reference deployment runs at 1.6 PB/day.
This page compares the two honestly, **including where Quickwit wins**, so you can choose the right
tool. Every number below comes from our open benchmark harness. Please reproduce it.

*Last updated: 2026-12-16. Quickwit version tested: 0.9.3.*

## When to choose which

| Choose **ClarityNxt Observe** if you want… | Choose **Quickwit** if you want… |
|---|---|
| Logs as an open dataset you can read from Python, DuckDB or Spark without the engine | The fastest cold keyword search on object storage |
| SQL analytics over raw logs *(planned)* | Very fast aggregations (terms, histograms) today |
| Semantic "similar error" search and AI-agent access via MCP *(planned)* | A mature system proven at PB/day |
| Row-level edits, PII redaction, column backfills *(planned)* | Mature Elasticsearch API compatibility and Grafana plugin |
| Time travel over retained versions | Fewer components to build or operate |

## Capability comparison

| Capability | ClarityNxt Observe | Quickwit |
|---|---|---|
| Storage format | Open Lance format, readable by pylance, DuckDB, Spark, LanceDB | Proprietary splits (Tantivy), readable only via Quickwit |
| Direct data access without the service | ✅ verified (pylance 15.0.0 + DuckDB) | ✗ |
| Full-text search | ✅ (Lance inverted index) | ✅ (Tantivy) |
| SQL | *planned* (Postgres-protocol gateway) | ✗ (Elasticsearch-style aggregations) |
| Vector / semantic search | *planned* (Lance vector, MinHash indexes) | ✗ |
| AI-agent access (MCP server) | *planned v0.2* (read-only search, trace and spike tools; semantic tools v0.5) | Verify current status |
| Freshness after ingest | ~0.5 s commit, searchable before indexing *(to be proven under load)* | After commit timeout (tens of seconds by default) |
| Updates / deletes | *planned* (Lance row-level delete/update, add columns) | Delete tasks; verify current limits |
| Time travel | ✅ retained versions | ✗ |
| Implementation | Go (+ Lance native library) | Rust |
| Licence | Apache-2.0 | Verify current licence |
| Production scale proven | Benchmarked to 50M rows | 1.6 PB/day (vendor case study) |

## Benchmark: 50M rows, 1 × m7g.2xlarge, S3 same region

| Query | Ours, warm (tuned) | Quickwit, warm | Ours, cold | Quickwit, cold |
|---|---|---|---|---|
| Full-text, common term | 36 ms | 36 ms | 1.38 s | **197 ms** |
| Full-text, rare term | **110 ms** | 160 ms | 2.57 s | **843 ms** |
| Phrase | 100 ms | **33 ms** | 1.39 s | **299 ms** |
| Full-text + filter | 128 ms | 136 ms | 3.32 s | **750 ms** |
| trace_id lookup | 33 ms | 33 ms | 632 ms | **365 ms** |
| 10k-row time window | **33 ms** | 124 ms | **412 ms** | 429 ms |
| Count by service | 53 ms | **2 ms** | 1.48 s | **404 ms** |

| Write path / storage | Ours | Quickwit |
|---|---|---|
| Ingest → searchable, per node | ~229k rows/s | **258k rows/s** |
| Storage vs raw | 0.75× | 0.76× |

**Where we lose today:** cold queries (Quickwit's hotcache), aggregations, phrase search, ingest
throughput. Our cold numbers improve to 50–440 ms with index prewarming, at a RAM cost of
~84 MB per 1M rows. An NVMe cache is on the roadmap.

## Methodology
- Synthetic logs (~111 B/row): `ts, service, severity, host, trace_id, body`. Identical data for both engines.
- Cold: ours = fresh dataset open with an empty cache; Quickwit = fresh process. Warm = median of 5 runs.
- Hit counts verified identical across engines and against ground truth.
- Harness: to be published under `bench/`.
- Caveat: synthetic data compresses worse than real logs; ratios on real logs will differ for both.
