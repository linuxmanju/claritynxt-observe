# ClarityNxt Observe vs Quickwit: the benchmark

**Same hardware. Same 50 million logs. Same queries.**
ClarityNxt Observe is faster on 5 of the 8 log searches, kept every log it accepted, and
leaves your data in an open format you can query with DuckDB or pylance, with no export job.

| | ClarityNxt Observe | Quickwit 0.9.3 |
|---|---|---|
| Log searches won (warm latency) | **5 of 8** | 3 of 8 |
| Logs searchable after ingest | **50,000,000 of 50,000,000** | 46,425,000 of 50,000,000 |
| Monthly cost at 1 TB/day, 30-day retention | about $1,400 | about $1,400 |
| Query the stored data with DuckDB, pylance, Spark | **Yes, directly on S3** | No: Quickwit splits (Tantivy) have no DuckDB, pylance or Spark reader |

![Query latency: ClarityNxt Observe vs Quickwit](charts/latency.svg)

## Results

Warm latency, median of 5 runs, in steady state (lower is better).

| Query | What it answers | ClarityNxt Observe | Quickwit 0.9.3 |
|---|---|---|---|
| FTS rare term + count | Find the out-of-memory crashes, and how many | **21 ms** | 69 ms |
| FTS common term | Show me the latest timeouts | **15 ms** | 17 ms |
| Phrase | Where are connections being refused? | **10 ms** | 18 ms |
| FTS + filters | Payment errors that mention a timeout | **28 ms** | 48 ms |
| trace_id lookup | Every log line of this request | 12 ms | **4 ms** |
| 10-second window | Everything in these 10 seconds (~10,000 logs) | **52 ms** | 131 ms |
| COUNT | How many errors in the last 16 hours? | 10 ms | **4 ms** |
| Count by service | Which services log the most? (Grafana aggregation) | 11 ms | **2 ms** |

Both engines returned the same result sizes: 100 hits for each top-100 search, 9,921 rows in the
10-second window, one log line for the trace ID, 10 services. Quickwit's totals (rare-term and
error counts) are about 7% lower because 3.6 million of the logs it acknowledged never became
searchable (see [Ingest and reliability](#ingest-and-reliability)).

## The queries

Every query runs over the last 16 hours (all 50M logs) unless noted, and asks for results newest
first, as a log viewer does.

1. **FTS rare term**: *"Find the out-of-memory crashes, and how many there were."* Full-text
   search for a word that appears in about 1 in 20,000 logs, the 100 newest hits plus the total
   count. Tests the needle-in-a-haystack case across every hour of data.
   ClarityNxt: `OutOfMemoryError` with `count=true` · Quickwit: `body:OutOfMemoryError`
2. **FTS common term**: *"Show me the latest timeouts."* A word in about 1 in 6 logs, the 100
   newest. Tests how fast an engine stops once it has enough results.
   ClarityNxt: `timeout` · Quickwit: `body:timeout`
3. **Phrase**: *"Where are connections being refused?"* Two words in that exact order.
   ClarityNxt: `"connection refused"` · Quickwit: `body:"connection refused"`
4. **FTS + filters**: *"Payment errors that mention a timeout."* Full text combined with two
   field filters, the typical on-call query.
   ClarityNxt: `timeout service:payments severity:ERROR` ·
   Quickwit: `body:timeout AND service:payments AND severity:ERROR`
5. **trace_id lookup**: *"Every log line of this request."* One exact ID among 50 million, the
   jump from a trace to its logs. ClarityNxt: `trace_id:<id>` · Quickwit: `trace_id:<id>`
6. **10-second window**: *"Everything that happened between 21:47:50 and 21:48:00."* All ~10,000
   logs of a 10-second slice, 8 hours back. Tests raw time-range reads.
   ClarityNxt: `*` with start/end · Quickwit: `*` with `start_timestamp`/`end_timestamp`
7. **COUNT**: *"How many errors in the last 16 hours?"* A filtered count over all data (about 5
   million matches). ClarityNxt: `severity:ERROR` with `count=true` · Quickwit: `severity:ERROR`
8. **Count by service**: *"Which services log the most?"* The Grafana-style aggregation: an
   Elasticsearch `terms` aggregation on `service` over all data, sent to each engine's
   Elasticsearch-compatible `_msearch` endpoint (same query and aggregation; Quickwit takes the
   time bounds as RFC 3339 instead of epoch milliseconds).

## Ingest and reliability

| | ClarityNxt Observe | Quickwit 0.9.3 |
|---|---|---|
| Time to send 50M logs (3 nodes) | 3 min 13 s (259k logs/s) | 2 min 25 s |
| When is a log searchable? | **When its write is acknowledged** | After the next commit (10 s), once indexed |
| Logs searchable at the end | **50,000,000** | 46,425,000 |
| Logs refused or lost | **0** | 130,000 refused, ~3.45M acknowledged but never indexed |
| Closed hours compacted, sorted and indexed | within 72 s of the end of ingest | merges settled after ~30 min |

**Ingest throughput:** 240–260k logs/s for the three nodes in our runs (80–87k per node, ≈ 50 MB/s
of raw NDJSON, ≈ 4.7 TB/day), measured **without a queue or topic in front**. Every batch is
committed to S3 before it's acknowledged, so throughput is bound by S3 commit latency (about 0.5 s
per group commit) times the batches in flight. With a queue or write-ahead log in front (Kafka or
AutoMQ, as planned), writes would be acknowledged as soon as the queue has them and committed to S3
in larger batches in the background, which could raise ingest throughput substantially; we have
not measured that yet.

Quickwit's indexing pipelines restarted about 4,000 times during the load and the count stopped
at 46,425,000. We did not find the root cause; treat Quickwit's ingest numbers as one run.

## Cost

Both engines run on the same infrastructure, so **the bill is about the same**: at 1 TB of logs per
day kept 30 days, about **$1,400 a month** on AWS (ap-south-1, on-demand) for three m7g.2xlarge
nodes, a small PostgreSQL metastore and S3 storage. Both store logs compactly on S3 and need no
local disks for durability, no replicas and no message queue.

What the bill doesn't show is what you get for it: faster search on most queries, every
acknowledged log searchable, and data that analysts query directly with DuckDB or Spark. With
Quickwit, analytics on raw logs means an export pipeline and a second copy of the data.

## Why it's fast

- **Each node searches its share.** Every hour of data has one owner node; a query fans out to
  all owners in parallel and merges the newest results.
- **Recent data on local disk.** Sealed data is cached on its owner's disk, and the hour being
  written is mirrored locally by the node writing it. S3 remains the only durable copy.
- **Fewer, sorted datasets.** Closed hours are folded into 6-hour datasets per node, written in
  time order. A newest-first search reads only the few fragments holding the newest rows.
- **Counts without scanning.** Per-minute counts by service and severity are kept as data is
  written, so counts and dashboards over many hours don't read the logs at all.

## Open data

Every dataset is a standard [Lance](https://lancedb.github.io/lance/) dataset on your own
bucket, listed in a published catalog. No running service is needed to read it:

```python
import lance, duckdb
logs = lance.dataset("s3://my-bucket/observe/acme/2026-12-18T00/logs-p0001-6h.lance").to_table()
duckdb.sql("SELECT service, count(*) FROM logs WHERE severity = 'ERROR' GROUP BY ALL")
```

See [external-access.md](../external-access.md) for the catalog and a full example.

## Environment

| | |
|---|---|
| Nodes | 3 × m7g.2xlarge (8 vCPU Graviton3, 32 GB, 60 GB gp3), one engine running at a time |
| Storage | S3 Standard, same region (ap-south-1), same bucket for both |
| Metastore | PostgreSQL 16 on a separate m7g.2xlarge, used by both engines |
| Load generator | separate c6g.4xlarge |
| ClarityNxt Observe | branch `feature/petabyte-scale`, defaults: 6 h folding, disk cache, hot tail, prewarm |
| Quickwit | 0.9.3, 3-node cluster, Postgres metastore, S3 index root; searcher split cache 29 GB and fast-field cache 8 GB, matching ClarityNxt's disk and index caches |
| Data | 50,000,000 synthetic logs (209 bytes each as NDJSON, 10.5 GB raw) over 14 hours, ending at the start of the run: identical documents for both (seeded generator) |

## How we ran it

1. **Same documents for both.** The generator is seeded: batch *i* always has the same logs and
   the same 14-hour time slice, however many senders and nodes receive it:
   ```sh
   logsearch loggen -urls http://n1:7280,http://n2:7280,http://n3:7280 \
     -count 50000000 -backfill 14h -end <time> -seed 42 -senders 48 -batch 5000
   logsearch loggen -format quickwit -index logs -urls http://n1:7380,... (same flags)
   ```
2. **One engine at a time** on the three nodes, each with a fresh metastore and an empty S3
   prefix. Quickwit's index config is [quickwit/logs-index.yaml](quickwit/logs-index.yaml): the
   same fields, raw tokenizer for exact-match fields, positions on the message for phrases.
3. **Wait for steady state.** ClarityNxt Observe: all closed hours folded, nodes restarted, indexes
   preloaded and disk caches settled. Quickwit: all documents searchable (it stopped at 46.4M) and
   the split count stable for 3 minutes.
4. **Run the same suite** with the same trace ID and the same absolute 10-second window:
   ```sh
   logsearch bench -logs-only -url http://n1:7280 -start now-16h -window-at <time> -trace-id <id> -warm 5
   logsearch bench -logs-only -engine quickwit -url http://n1:7380 -logs-index logs (same flags)
   ```
   Each query runs once, then 5 more times; the table shows the median of the 5. We ran the suite
   twice and report the second pass.

The data ends at the start of each run, so the newest hour is still being written while the
queries run, as in production. Quickwit and ClarityNxt Observe were measured on consecutive
days on the same machines.

*Not affiliated with or endorsed by Quickwit, Inc. Quickwit is a trademark of its owners.*
