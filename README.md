# ClarityNxt Observe

**Low-cost logs and traces on object storage, in an open format.** Search them from Grafana,
and read the same files from Python, DuckDB or Spark. Your data is a standard
[Lance](https://lance.org/) dataset in your own bucket, not a black box.

[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)
![Status](https://img.shields.io/badge/status-v0.2%20dev-orange)
[![CI](https://github.com/linuxmanju/claritynxt-observe/actions/workflows/ci.yml/badge.svg)](https://github.com/linuxmanju/claritynxt-observe/actions/workflows/ci.yml)

> **Status: v0.2 in development, single node, not production-ready yet.** What's listed below works
> today unless it's marked *planned*. See the [roadmap](#roadmap).

![Traces & spans dashboard in Grafana](docs/images/traces-overview.png)
<sub>*Traces & spans* dashboard (Grafana 13.4, built-in Jaeger and Elasticsearch data sources): request rate, errors,
p50/p95/p99 latency, service graph, error and slow traces, and a failed checkout's waterfall next to its logs.</sub>

---

## Why ClarityNxt Observe

| | |
|---|---|
| 💸 **Built for object-storage economics** | Stateless compute and **all data on S3** (or any S3-compatible store). There are no SSD replicas or hot/warm tiers to size. Measured storage is **0.75× raw** and modelled cost about **$0.025 per GB** ingested, including 30 days of retention ([details](#cost)). |
| 🔓 **Your data stays open** | Every dataset is a standard Lance dataset, listed in a published catalog. Query it directly with pylance, DuckDB, Spark or Polars, with no running service and no export job. |
| 📊 **Works with Grafana today** | Grafana's **built-in** Elasticsearch and Jaeger data sources work unchanged, with no plugin: Explore, logs, log volume, breakdowns, variables, trace view, service graph. |
| 🧵 **Logs and traces together** | OTLP logs and traces in the same bucket and format, with one-click trace ↔ logs, span metrics and latency percentiles. |
| ⚡ **Searchable in about a second** | Each batch is searchable as soon as it's committed to S3 (~0.5 s measured), before indexing finishes. |
| 🔤 **Typo-tolerant search** | `conection~` finds "connection". Phrases, field filters, any-of and exclusion work too. |
| 🕰️ **Time travel** | Lance versions every commit, so you can read a dataset exactly as it was. Versions are kept for the cleanup grace period (default 1 h, `--cleanup-grace`); raise it for longer audit windows. |
| 🤖 **Agent-ready (MCP)** *(planned)* | A read-only MCP server so AI agents can investigate incidents ([design](docs/mcp.md)). |
| 🔎 **SQL endpoint** · 🧠 **semantic search** *(planned)* | Postgres-protocol SQL for Superset and Metabase; "find similar errors" via Lance vector and MinHash indexes. |

<table>
<tr>
<td width="50%"><img src="docs/images/logs-overview.png" alt="Logs overview dashboard"><br><sub><b>Logs overview</b>: log volume by severity, errors by service, live logs.</sub></td>
<td width="50%"><img src="docs/images/explore-logs.png" alt="Grafana Explore with a typo-tolerant query"><br><sub><b>Explore</b>: <code>severity:ERROR AND conection~</code>, a typo-tolerant search over 10k errors.</sub></td>
</tr>
</table>

---

## ClarityNxt Observe vs Quickwit

[Quickwit](https://quickwit.io/) is an excellent, proven search engine on object storage; its
published reference deployment ingests 1.6 PB/day. Both projects keep data on object storage,
which is what makes them inexpensive, but they make different trade-offs. We benchmarked both on
**identical data** (50M log rows, one m7g.2xlarge, S3 in the same region) and publish the results
**including where we lose**.

### Where ClarityNxt Observe wins, and why

| | ClarityNxt Observe | Quickwit | Why |
|---|---|---|---|
| **Open data format** | ✅ Lance datasets, readable by pylance, DuckDB, Spark, Polars, LanceDB | Splits readable only through Quickwit | Lance is an open columnar format with its own readers. Your logs aren't locked inside a search engine |
| **Analytics on raw logs** | ✅ Join logs with business tables in DuckDB or Spark, directly on S3 | Through the search API and its aggregations | Columnar files make analytics a normal SQL job, with no export pipeline |
| **Bulk retrieval** (10k-row time window, warm) | ✅ **33 ms** | 124 ms | Columnar storage reads a contiguous time range cheaply |
| **Rare-term search** (warm) | ✅ **110 ms** | 160 ms | Inverted index plus fast row lookup by ID |
| **Freshness** | ✅ Searchable ~0.5 s after commit | After the split is published (commit timeout, tens of seconds by default) | Unindexed batches are searched by scanning until their hour is sealed and indexed |
| **Time travel** | ✅ Read any retained version (default retention 1 h, configurable) | — | Lance versions every commit |
| **Storage** | 0.75× raw | 0.76× raw | Tie: both compress well |

### Where Quickwit wins today

| | ClarityNxt Observe | Quickwit |
|---|---|---|
| Cold queries (first query from S3) | 0.4–3.3 s (50–440 ms after prewarm) | **0.2–0.8 s** (hotcache) |
| Aggregations (count by service) | 53 ms | **2 ms** |
| Phrase search (warm) | 100 ms | **33 ms** |
| Ingest per node | ~229k rows/s (estimated, tuned) | **258k rows/s** |
| Scale and maturity | Single node, v0.2 | **Distributed, proven at PB/day** |
| Elasticsearch API coverage | The subset Grafana uses | Broader |

### Which one to choose

- **Choose ClarityNxt Observe** if you want logs and traces as **open data** you can analyse with
  your existing data tools, **cheap object-storage retention**, Grafana without plugins, and
  near-real-time freshness, and you're comfortable with an early-stage project.
- **Choose Quickwit** if you need a **mature, distributed** engine at very high volume today, the
  fastest cold search and aggregations, or broad Elasticsearch API compatibility.

### Side by side

**1. "Error rate by service for the last week, joined with our customer tiers."**

ClarityNxt Observe, a plain DuckDB job on the files, with no service in the path (`datasets()`
reads the published catalog of live datasets: see [docs/external-access.md](docs/external-access.md)):
```python
import duckdb, lance, pyarrow as pa
logs = pa.concat_tables([lance.dataset(p).to_table(columns=["ts", "service", "severity"])
                         for p in datasets("default", "logs", last_week_start, now)])
duckdb.sql("""
  SELECT t.tier, l.service, count(*) FILTER (WHERE l.severity = 'ERROR') * 100.0 / count(*) AS error_pct
  FROM logs l JOIN 'customer_tiers.parquet' t USING (service)
  GROUP BY ALL ORDER BY error_pct DESC""")
```
With Quickwit, you'd run an aggregation through its search API, export the results, then join them elsewhere.

**2. "Show me the logs of this failed checkout."** Both engines support this flow in Grafana. Here,
click **Related logs** on the trace (or **View trace** on a log line). It runs `trace_id:"<id>"`
against the logs data source:
```
POST /checkout -> 502 in 289ms
payment for order 436088 failed: card declined by issuer
order 436088 not created: payment failed
```

**3. "Did we just break it?"** Deploy, send a request, search. New logs show up in about a
second, because each batch is searchable as soon as it's committed:
```sh
logsearch search -start now-1m 'service:checkout severity:ERROR'
```

**4. "Find it even though I can't spell it."**
```
severity:ERROR AND conection~        # "connection", up to 2 typos for long words
postgress~1 service:payments         # exactly 1 typo allowed
```

**5. "What did this hour look like before the late data arrived?"** Read an earlier retained version
of its dataset (kept for `--cleanup-grace`, default 1 h; paths are in the catalog):
```python
lance.dataset("s3://bucket/default/2026-12-16T06/logs-6h.lance", version=12).to_table(...)
```

Full numbers, methodology and caveats: [docs/comparison-quickwit.md](docs/comparison-quickwit.md) and
[docs/RESULTS.md](docs/RESULTS.md). *Not affiliated with or endorsed by Quickwit, Datadog or the Lance project.*

---

## Cost

All data lives on object storage, and compute is stateless and sized only for ingest and query
load. Modelled from our measurements (AWS on-demand prices, ap-south-1, Dec 2026):

| | Cost |
|---|---|
| Ingest (indexing compute + S3 writes) | ≈ **$0.004–0.007 per GB** |
| Storage on S3, per month retained | ≈ **$0.019 per GB** (0.75× raw at $0.025/GB-month) |
| **All-in, 30-day retention** | ≈ **$0.025 per GB ingested** |
| Example: 1 TB/day, 30 days | ≈ **$1,300 / month** (2 indexers, 2 searchers, S3, metastore) |

**What lowers it further:**
- Real logs usually compress much better than our synthetic test data (Quickwit's published Binance
  case study reports ~0.2×), and storage is the largest line.
- Savings Plans or Spot cut compute 30–60%.
- No per-seat or per-GB licence fees; it's Apache-2.0.

**Assumptions to check for your workload:**
- These are estimates from a single-node benchmark, not a production bill.
- Query-heavy workloads add S3 GET costs.
- Avoid NAT gateways on S3 traffic and cross-AZ replication.

---

## How it works

```
OTLP / NDJSON ──► ingest (ack after commit) ──► S3: Lance datasets per tenant × hour
                                                      logs.lance · spans.lance
                                                      sealed: full-text, bitmap, bloom, zone maps
Grafana ──► Elasticsearch-compatible API ─┐
Grafana ──► Jaeger-compatible API ────────┼──► search engine ──► S3
AI agents ─► MCP server (planned) ────────┘
Notebooks / DuckDB / Spark ──► read the Lance files directly
```

Design: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) · Grafana: [docs/grafana.md](docs/grafana.md) ·
Traces: [docs/traces.md](docs/traces.md) · API: [docs/api.md](docs/api.md)

## Quickstart

Requires Docker (give it 3–4 GB of memory to build the image).

```sh
git clone https://github.com/linuxmanju/claritynxt-observe
cd claritynxt-observe
docker compose up -d                    # server + synthetic logs and traces + Grafana on :3300
# docker compose --profile otel up -d   # also: OpenTelemetry Collector + telemetrygen (OTLP path)
```

Open **Grafana at http://localhost:3300**, then *Dashboards → ClarityNxt Observe* for **Logs overview**
and **Traces & spans**, or *Explore* with the **ClarityNxt Logs** / **ClarityNxt Traces** data sources.

Search from the terminal ([query syntax](docs/api.md)):

```sh
curl 'http://localhost:7280/api/v1/default/search?q=timeout+service:payments&start=now-15m&count=true'
curl 'http://localhost:7280/api/v1/default/search?q="connection+refused"+severity:ERROR,WARN&limit=5'
```

Send your own data as NDJSON, or from any OpenTelemetry SDK or Collector (OTLP/HTTP `:7280/v1/logs`
and `:7280/v1/traces`, see [`examples/otel-collector`](examples/otel-collector/config.yaml)):

```sh
echo '{"service":"checkout","level":"error","message":"card declined: timeout"}' |
  curl -X POST http://localhost:7280/api/v1/default/ingest --data-binary @-
```

Read the data directly, with no server ([`examples/direct-access/query.py`](examples/direct-access/query.py)):

```python
import lance, duckdb
from lance.query import MatchQuery
ds = lance.dataset("./data/storage/default/2026-12-17T10/logs.lance")   # or s3://…
ds.to_table(full_text_query=MatchQuery("timeout", "body"), limit=10)
duckdb.sql("SELECT service, count(*) FROM ds WHERE severity = 'ERROR' GROUP BY 1")
```

### Without Docker

```sh
make build
./bin/logsearch serve --data-dir ./data                        # local disk
./bin/logsearch serve --storage-root s3://my-bucket/logs       # S3 (AWS_* credentials from env)
# several nodes: shared Postgres metastore, one distinct partition per node
./bin/logsearch serve --storage-root s3://my-bucket/logs --metastore postgres://… --partition 1
./bin/logsearch loggen --rate 1000 &                           # synthetic logs
./bin/logsearch tracegen --rate 20 &                           # synthetic traces + correlated logs
./bin/logsearch search timeout service:payments                # terminal client
```

## Roadmap

- [x] **v0.1**: OTLP + NDJSON ingest, sealed hourly windows, full-text + filters, typo-tolerant search, docker-compose quickstart
- [ ] **v0.2** *(in progress)*: ✅ Elasticsearch-compatible API (Grafana 13.4) · ✅ traces (OTLP → Lance, Jaeger API,
      span metrics, dashboards) · ⏳ rollups for long-range histograms · ⏳ read-only MCP server ([design](docs/mcp.md))
- [ ] **v0.3**: Postgres-protocol SQL gateway (Superset, Metabase); MCP `run_sql`
- [ ] **v0.4**: multi-node (per-partition windows, separate ingest/search roles, Postgres metastore), NVMe page cache, Helm chart
- [ ] **v0.5**: semantic "similar errors" search; MCP semantic tools
- [ ] **v1.0**: production hardening, multi-AZ, idempotent ingest, format-compatibility guarantees

## Contributing

Issues, docs, benchmarks and code are welcome. See [CONTRIBUTING.md](CONTRIBUTING.md) (commits need a
DCO sign-off) and the [Code of Conduct](CODE_OF_CONDUCT.md). Report security issues privately per
[SECURITY.md](SECURITY.md).

## License and trademarks

Code is licensed under the [Apache License 2.0](LICENSE). Copyright 2026 ClarityNxt.
"ClarityNxt" is a trademark of ClarityNxt; see [TRADEMARKS.md](TRADEMARKS.md).
