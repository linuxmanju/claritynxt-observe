# ClarityNxt Observe

**Open log search on an open format.** Full-text, SQL and semantic search over logs stored on
object storage, and your data stays a [Lance](https://lance.org/) dataset that any tool can read.

[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)
![Status](https://img.shields.io/badge/status-v0.1%20dev-orange)

> **Status: v0.1 in development.** Single-node server with OTLP and NDJSON ingest, full-text
> search and filters, and sealed time windows on local disk or S3 works today (see
> [Quickstart](#quickstart)). Items marked *planned* are on the [roadmap](#roadmap), not available yet.
> Not production-ready.

---

## Why ClarityNxt Observe

| | |
|---|---|
| 🔓 **Your logs are a dataset, not a black box** | Logs are stored as standard Lance datasets on S3. Query them from Python, DuckDB, Spark or Polars directly, with no running service required. |
| 📊 **Works with Grafana today** | Grafana's built-in Elasticsearch data source works unchanged: Explore, logs, log volume, breakdowns, variables. See [docs/grafana.md](docs/grafana.md). |
| 🧵 **Logs and traces together** | OTLP traces stored in Lance beside logs. Grafana's built-in Jaeger data source shows trace waterfalls, search and the service graph; span metrics (rate, errors, p50/p95/p99) and one-click trace ↔ logs. See [docs/traces.md](docs/traces.md). |
| 🔎 **SQL** *(planned)* | A Postgres-protocol SQL endpoint for Superset, Metabase and notebooks. |
| 🤖 **Agent-ready (MCP)** *(planned)* | An MCP server lets AI agents (Claude Code, Claude Desktop, custom agents) search logs, follow traces and spot error spikes, read-only and tenant-scoped. See [docs/mcp.md](docs/mcp.md). |
| 🧠 **Semantic search** *(planned)* | "Find similar errors" and error-pattern grouping via vector and MinHash indexes. |
| ⚡ **Fresh data in about a second** | Batches are searchable right after their S3 commit (~0.5 s measured), before indexing completes. |
| ✏️ **Edit logs in place** *(planned)* | Row-level deletes (GDPR), PII redaction and new enriched columns without re-indexing. |
| 🕰️ **Time travel** | Query logs as they were at any retained version, for audits and incident forensics. |
| 💸 **Object-storage economics** | Stateless Go services; storage measured at 0.75× raw on S3. |

## How it works

```
OTLP / HTTP ──► Ingest API ──► Indexers ──► S3: Lance dataset per tenant × hour
                                                   │ sealed windows: full-text, bitmap,
                                                   │ bloom-filter and zone-map indexes
Grafana ──► ES-compatible API ─┐                   │
Superset ─► SQL (Postgres) ────┤                   │
AI agents ► MCP server ────────┼──► Root searcher ─┴─► Leaf searchers (RAM + NVMe cache)
Notebooks ─► read Lance files on S3 directly (pylance, DuckDB, Spark)
```

See [ARCHITECTURE.md](docs/ARCHITECTURE.md) for the full design.

## Quickstart

Requires Docker.

```sh
git clone https://github.com/linuxmanju/claritynxt-observe
cd claritynxt-observe
docker compose up -d                    # server + synthetic logs and traces + Grafana on :3300
# docker compose --profile otel up -d   # also: OpenTelemetry Collector + telemetrygen (OTLP path)
```

Search (API reference: [docs/api.md](docs/api.md)):

```sh
curl 'http://localhost:7280/api/v1/default/search?q=timeout+service:payments&start=now-15m&count=true'
curl 'http://localhost:7280/api/v1/default/search?q="connection+refused"+severity:ERROR,WARN&limit=5'
```

Open **Grafana at http://localhost:3300** → *Dashboards → ClarityNxt Observe → Logs overview* or
*Traces & spans*,
or *Explore* with the **ClarityNxt Logs** data source. It uses Grafana's built-in
Elasticsearch data source against our Elasticsearch-compatible API ([docs/grafana.md](docs/grafana.md)).

> Docker Desktop needs about 3–4 GB of memory to build the image. With 2 GB, stop the stack first
> (`docker compose stop`) or build with `docker compose build --build-arg BUILD_PARALLELISM=1`.

Send your own logs, as NDJSON or from any OpenTelemetry SDK/Collector (OTLP/HTTP → `:7280/v1/logs`,
see [`examples/otel-collector`](examples/otel-collector/config.yaml)):

```sh
echo '{"service":"checkout","level":"error","message":"card declined: timeout"}' |
  curl -X POST http://localhost:7280/api/v1/default/ingest --data-binary @-
```

### Your logs are open data
Every tenant × hour is a standard Lance dataset. Read it with no server involved
([`examples/direct-access/query.py`](examples/direct-access/query.py)):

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
./bin/logsearch loggen --rate 1000 &                           # synthetic traffic
./bin/logsearch search timeout service:payments                # terminal client
```

## Benchmarks

50M rows, one m7g.2xlarge, S3 in the same region. The harness is open, so please reproduce it.
We publish the results where we lose, too.

| Warm query | ClarityNxt Observe (tuned) | Quickwit 0.9.3 |
|---|---|---|
| Full-text, common term | 36 ms | 36 ms |
| Full-text, rare term | **110 ms** | 160 ms |
| Phrase search | 100 ms | **33 ms** |
| 10k-row time window | **33 ms** | 124 ms |
| Count by service | 53 ms | **2 ms** |
| Storage vs raw | 0.75× | 0.76× |

Quickwit is currently faster on cold queries, aggregations and ingest. Full results,
methodology and caveats are in [docs/comparison-quickwit.md](docs/comparison-quickwit.md).

## Roadmap

- [ ] v0.1 *(in progress)*: ✅ OTLP/HTTP + NDJSON ingest · ✅ sealed hourly windows · ✅ full-text + filters ·
      ✅ docker-compose quickstart · ⏳ per-partition windows for high volume · ⏳ idempotent ingest · ⏳ first tagged release
- [ ] v0.2: ✅ Elasticsearch-compatible API (Grafana 13.4 tested) · ✅ traces (OTLP → Lance, Jaeger-compatible API, span metrics, Traces & spans dashboard) · ⏳ rollups for long-range histograms ·
      **MCP server (read-only)** with `search_logs`, `get_log_context`, `get_trace_logs`, `count_logs`, `find_spikes` ([design](docs/mcp.md))
- [ ] v0.3: Postgres-protocol SQL gateway (Superset, Metabase), `match()` full-text function,
      MCP `run_sql` / `describe_table` tools (read-only, time-bounded)
- [ ] v0.4: NVMe page cache, prewarm scheduling, Helm chart, remote MCP over Streamable HTTP with OAuth
- [ ] v0.5: vector / similar-error search; MCP `find_similar_errors`, `group_error_patterns`, `whats_new`;
      incident-investigation prompts and agent evaluation suite
- [ ] v1.0: production hardening, multi-AZ, idempotent ingest, format-compatibility guarantees

## Contributing

We welcome issues, docs, benchmarks and code. Read [CONTRIBUTING.md](CONTRIBUTING.md) (commits need a
DCO sign-off) and our [Code of Conduct](CODE_OF_CONDUCT.md). Report security issues privately per
[SECURITY.md](SECURITY.md).

## License and trademarks

Code is licensed under the [Apache License 2.0](LICENSE). Copyright 2026 ClarityNxt.
"ClarityNxt" is a trademark of ClarityNxt; see [TRADEMARKS.md](TRADEMARKS.md) for permitted use.
