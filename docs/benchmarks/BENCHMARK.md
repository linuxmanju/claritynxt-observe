# ClarityNxt Observe vs Quickwit: the benchmark

**Same hardware. Same 50 million logs. Same queries. Same day.**
ClarityNxt Observe is faster on 4 of the 8 log searches, 3–5× faster on common terms,
phrases and filtered full-text searches, kept every log it accepted, and leaves your data in an open format
you can query with DuckDB or pylance, with no export job.

| | ClarityNxt Observe | Quickwit 0.9.3 |
|---|---|---|
| Log searches won (warm latency) | **4 of 8** | 4 of 8 |
| Logs searchable after ingest | **50,000,000 of 50,000,000** | 46,385,000 of 50,000,000 |
| Monthly cost at 1 TB/day, 30-day retention | about $1,400 | about $1,400 |
| Query the stored data with DuckDB, pylance, Spark | **Yes, directly on S3** | No: Quickwit splits (Tantivy) have no DuckDB, pylance or Spark reader |

![Query latency: ClarityNxt Observe vs Quickwit](charts/latency.svg)

## Results

Warm latency, median of 5 runs, in steady state (lower is better). Measured 2026-12-21.

| Query | What it answers | ClarityNxt Observe | Quickwit 0.9.3 |
|---|---|---|---|
| FTS rare term + count | Find the out-of-memory crashes, and how many | 189 ms | **64 ms** |
| FTS common term | Show me the latest timeouts | **11 ms** | 43 ms |
| Phrase | Where are connections being refused? | **8 ms** | 40 ms |
| FTS + filters | Payment errors that mention a timeout | **20 ms** | 97 ms |
| trace_id lookup | Every log line of this request | 5 ms | **3 ms** |
| 10-second window | Everything in these 10 seconds (~10,000 logs; Quickwit returned 4,921) | **52 ms** | 160 ms |
| COUNT | How many errors in the last 16 hours? | 10 ms | **4 ms** |
| Count by service | Which services log the most? (Grafana aggregation) | 9 ms | **2 ms** |

Both engines returned 100 hits for each top-100 search, one log line for the trace ID and 10
services. Two results differ because of the logs Quickwit lost (see
[Quickwit's missing logs](#quickwits-missing-logs)):

- **10-second window**: ClarityNxt Observe returned all 9,921 logs of the window; Quickwit
  returned 4,921. Quickwit read half as many rows here, so its latency on this query is not
  like-for-like.
- **Totals** (rare-term and error counts) are about 7% lower on Quickwit: 2,252 vs 2,414
  out-of-memory errors and 4,637,167 vs 4,997,915 errors.

**Where Quickwit is faster.** Quickwit wins the rare-term search with a total count, the trace ID
lookup and both counts. The rare-term search is ClarityNxt Observe's weakest query: most of its 189 ms
goes to the hour still being written (about 1.2 million logs), where counting matches costs more
than in sealed, folded hours. Counts and aggregations are fast on both (2–10 ms).

**First query after a restart** (process restarted, OS page cache dropped, local caches kept):
ClarityNxt Observe answered in 7–239 ms, Quickwit in 93–632 ms. Full-text searches showed the
biggest gap: 12 vs 157 ms for the common term, 10 vs 212 ms for the phrase, 21 vs 258 ms with
filters.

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
6. **10-second window**: *"Everything that happened in these 10 seconds."* All ~10,000 logs of a
   10-second slice, 8 hours back. Tests raw time-range reads.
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
| Time to send 50M logs (3 nodes) | 3 min 25 s (243k logs/s), no retries | 1 min 58 s (422k logs/s), 2,166 requests retried after back-pressure |
| Requests acknowledged | 10,000 of 10,000 | 10,000 of 10,000 |
| When is a log searchable? | **When its write is acknowledged** | After the next commit (10 s), once indexed |
| All acknowledged logs searchable | **20 s after the last write** | Never: stopped at 46,385,000, 18 min after the last write |
| Logs acknowledged but never searchable | **0** | **3,615,000 (7.2%)** |
| Closed hours compacted, sorted and indexed | within 64 s of the end of ingest | split merges settled before queries started (30 min after the data's end) |
| Size on S3 | 8.0 GB | 4.9 GB (for 7% fewer logs) |

**Ingest throughput:** about 243k logs/s for the three nodes (81k per node, ≈ 50 MB/s of raw
NDJSON, ≈ 4.4 TB/day), measured **without a queue or topic in front**. Every batch is committed to
S3 before it's acknowledged, so throughput is bound by S3 commit latency (about 0.5 s per group
commit) times the batches in flight. Quickwit acknowledges once a batch is in its replicated
ingest queue on local disk, so it accepts writes faster. With a queue or write-ahead log in front
of ClarityNxt Observe (Kafka or AutoMQ, as planned), writes would be acknowledged as soon as the
queue has them, which could raise ingest throughput substantially; we have not measured that yet.

## Quickwit's missing logs

Quickwit acknowledged all 50,000,000 logs (every request returned 200 OK) but only 46,385,000
ever became searchable. We saw the same loss on an earlier run on Dec 17 (46,425,000 of 50M), so
it is reproducible on this setup, not a one-off.

**What the evidence shows** (systemd and Quickwit logs from all three nodes, kept with the results):

| Per node, during ingest and indexing | Node 1 | Node 2 | Node 3 |
|---|---|---|---|
| Quickwit process restarts | **0** | **0** | **0** |
| Indexing pipelines spawned for the `logs` index | 1,118 | 1,200 | 1,143 |
| Indexing actors killed | 16,419 | 17,122 | 16,692 |
| "no indexing capacity available, cannot schedule an indexing plan" | 17 | 30 | 30 |
| Errors logged | 213 | 293 | 146 |

- **The servers did not crash or restart.** Each Quickwit process ran from start to the planned
  restart with no OOM kill and no systemd restart. What churned was *inside* the servers: the
  control plane tore down and respawned indexing pipelines over a thousand times per node, and
  logged "no ready indexer available, falling back to retiring indexers for shard draining" 148
  times across the cluster.
- **The losses are whole requests.** 3,615,000 missing logs is exactly 723 batches of 5,000.
  Quickwit didn't drop documents at random; entire acknowledged requests never reached an index.
  That is why one 10-second window came back half empty.
- **Ingest shards went missing while being read.** Indexers logged "failed to open fetch stream
  from ingester: shard not found", "fetch stream ended before reaching end of shard" and "failed
  to truncate shard: shard is no longer assigned", and 96 shards were closed as idle (cluster-wide counts).
- **No disk-full or queue-full errors.** We found no out-of-space, write-ahead-log-full or
  rate-limit errors. The 2,166 back-pressure retries were answered and retried by the client, and
  none of them failed.

**Possible causes (not confirmed).** The pattern fits data being acknowledged into ingest
shards that were then closed, reassigned or dropped before an indexing pipeline read them to the
end, while the control plane repeatedly rescheduled pipelines because it saw no indexing capacity.
We did not find the root cause in Quickwit's code and have not reported it upstream yet.

**A configuration warning we did not fix.** Every Quickwit node logged *"data dir volume too
small"*: Quickwit's default split store (100 GiB) plus ingest queue (4 GiB) plus the 27 GiB split
cache we configured add up to more than the 60 GB disk. Quickwit's actual disk use stayed far
below that (the whole index is 4.9 GB) and it logged no disk errors, so we don't think this caused
the loss, but we can't rule it out. A run with a smaller split store, so the warning goes away,
would settle it.

## Cost

Both engines run on the same infrastructure, so **the bill is about the same**: at 1 TB of logs per
day kept 30 days, about **$1,400 a month** on AWS (ap-south-1, on-demand) for three m7g.2xlarge
nodes, a small PostgreSQL metastore and S3 storage. Both store logs compactly on S3 and need no
local disks for durability, no replicas and no message queue.

What the bill doesn't show is what you get for it: faster full-text search, every acknowledged log
searchable, and data that analysts query directly with DuckDB or Spark. With Quickwit, analytics on
raw logs means an export pipeline and a second copy of the data.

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
| Date | 2026-12-21, both engines back to back on the same machines |
| Nodes | 3 × m7g.2xlarge (8 vCPU Graviton3, 32 GB, 60 GB gp3), one engine running at a time |
| Storage | S3 Standard, same region (ap-south-1), same bucket for both; emptied before each run |
| Metastore | PostgreSQL 16 on a separate m7g.2xlarge, used by both engines; recreated before each run |
| Load generator | separate c6g.4xlarge |
| ClarityNxt Observe | commit `57f8cef`, defaults: 6 h folding, disk cache, hot tail, prewarm |
| Quickwit | 0.9.3 (latest release on the day), 3-node cluster, Postgres metastore, S3 index root; searcher split cache 29 GB and fast-field cache 8 GB, matching ClarityNxt's disk and index caches ([node config](cluster/qw-node-start.sh)) |
| Data | 50,000,000 synthetic logs (209 bytes each as NDJSON, 10.5 GB raw) over 14 hours, ending at the start of the run: identical documents for both (seeded generator) |

## How we ran it

The whole run is scripted in [cluster/run.sh](cluster/run.sh); raw outputs (ingest logs,
searchable-count samples, both bench passes, per-node CPU samples and engine logs) are in
`results/2026-12-21-*`.

1. **Clean start for each engine.** Both engines stopped, local data and caches deleted, the S3
   prefixes emptied and the metastore databases recreated. For Quickwit, the index
   ([quickwit/logs-index.yaml](quickwit/logs-index.yaml): the same fields, raw tokenizer for
   exact-match fields, positions on the message for phrases) is created and visible on all three
   nodes before the first write.
2. **Same documents for both.** The generator is seeded: batch *i* always has the same logs and
   the same 14-hour time slice, however many senders and nodes receive it. Failed or throttled
   batches are retried with the same documents.
   ```sh
   logsearch loggen -urls http://n1:7280,http://n2:7280,http://n3:7280 \
     -count 50000000 -backfill 14h -end <time> -seed 42 -senders 48 -batch 5000
   logsearch loggen -format quickwit -index logs -urls http://n1:7380,... (same flags)
   ```
3. **Same steady-state rule for both.** The searchable count is sampled every 30 s. Queries start
   no earlier than 30 minutes after the data's end, once nothing has changed for 3 minutes
   (ClarityNxt: sealed and folded windows; Quickwit: published splits and documents). Then each
   engine is restarted on all nodes, the OS page cache is dropped, and both get 2 minutes to settle.
4. **Run the same suite** with the same trace ID and the 10-second window at the same position
   (8 hours before the data's end):
   ```sh
   logsearch bench -logs-only -url http://n1:7280 -start now-16h -window-at <time> -trace-id <id> -warm 5
   logsearch bench -logs-only -engine quickwit -url http://n1:7380 -logs-index logs (same flags)
   ```
   Each query runs once (the first-query numbers above), then 5 more times; the table shows the
   median of the 5. We ran the suite twice and report the second pass.

The data ends at the start of each run, so at query time the newest hour holds about 20 minutes
of logs on both engines and is still open for writes, as in production.

*Not affiliated with or endorsed by Quickwit, Inc. Quickwit is a trademark of its owners.*
