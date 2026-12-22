# ClarityNxt Observe

**Logs and traces at object-storage prices, in a format you own.**
ClarityNxt Observe is a complete log and trace search platform: send logs and traces over OTLP or
NDJSON, then search them in milliseconds through its built-in APIs, from Grafana, `curl` or your
own tools. Everything is stored on your own S3 bucket as open [Lance](https://lance.org/)
datasets, so if you ever need the raw data without the platform, DuckDB, pylance or Spark can
read the same files directly: no export job, no lock-in.

[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)
![Status](https://img.shields.io/badge/status-pre--1.0%2C%20cluster%20mode-orange)
[![CI](https://github.com/linuxmanju/claritynxt-observe/actions/workflows/ci.yml/badge.svg)](https://github.com/linuxmanju/claritynxt-observe/actions/workflows/ci.yml)
[![Funding](https://img.shields.io/badge/looking%20for-funding%20%26%20design%20partners-brightgreen)](#were-looking-for-funding)

![Traces & spans dashboard in Grafana](docs/images/traces-overview.png)

---

## Why we're building this

Observability data is some of the most valuable data a company has, and today most of it lives
in someone else's format, behind someone else's API, priced per gigabyte.

The open-source alternatives built on object storage proved that logs don't need expensive
clusters. But in January 2025, Datadog announced it was acquiring Quickwit, the best-known of them.
Whatever happens to any single product, the lesson is clear: **if your data is only readable
through one vendor's engine, your history depends on that vendor's plans.**

ClarityNxt Observe is built on the opposite principle. Your logs and traces are stored as
**standard Lance datasets in your own bucket**, listed in a published catalog. Any Lance reader
can open them, today and in ten years, with or without us. If this project ever disappeared, your
data would still be there, fully readable by DuckDB, pylance, Spark and LanceDB.

Day to day you don't touch the files at all: ClarityNxt Observe indexes, searches and aggregates
them for you behind its APIs. The open format is your safety net and an option for other
integrations, not something you have to use.

## What you get

| | |
|---|---|
| 🔎 **Search built in** | Full-text, phrase, field-filter and trace-ID search, counts and aggregations through the [search API](docs/api.md) and Elasticsearch- and Jaeger-compatible APIs. Indexing, sealing and caching happen automatically after ingest. |
| 💸 **Object-storage cost** | All data on S3; nodes are stateless. No SSD replicas, no hot/warm tiers, no message queue. From about **$0.02 per GB ingested, 30 days of retention included** ([cost](#cost)). No licence fees: Apache-2.0. |
| ⚡ **Fast search** | Faster than Quickwit on **4 of 8** log searches on the same hardware and data, 3–5× faster on common terms, phrases, full text with filters and time ranges ([benchmark](docs/benchmarks/BENCHMARK.md)). |
| 🔓 **Open data, no lock-in** | Stored as standard Lance datasets in your bucket. Use the APIs for search; when you need raw data for other tools (a data lake, Spark jobs, ML), or the platform isn't running, read the files directly with DuckDB, pylance or Spark, no export pipeline ([how](docs/external-access.md)). |
| ✅ **Nothing lost** | A write is acknowledged once it's durable on S3, and searchable from that moment. 50,000,000 of 50,000,000 logs searchable in the benchmark. |
| 📈 **Scales out** | Add nodes for more ingest or more queries: each node writes its own partition and searches its share, coordinated through PostgreSQL. |
| 📊 **Works with Grafana today** | Grafana's built-in Elasticsearch and Jaeger data sources, no plugin: Explore, dashboards, trace view, service graph. |
| 🧵 **Logs and traces together** | OTLP logs and traces in one bucket and format, with one-click trace ↔ logs. |
| 🔤 **Typo-tolerant search** | `conection~` finds "connection". Phrases, field filters, any-of, exclusion. |

<table>
<tr>
<td width="50%"><img src="docs/images/logs-overview.png" alt="Logs overview dashboard"><br><sub><b>Logs overview</b>: volume by severity, errors by service, live logs.</sub></td>
<td width="50%"><img src="docs/images/explore-logs.png" alt="Grafana Explore with a typo-tolerant query"><br><sub><b>Explore</b>: <code>severity:ERROR AND conection~</code>, typo-tolerant search.</sub></td>
</tr>
</table>

---

## Benchmark: same hardware, same 50M logs, vs Quickwit

Three m7g.2xlarge nodes, data on S3, identical seeded logs, the same queries through each engine's
own API. Warm latency, median of 5 runs; lower is better.

![Query latency: ClarityNxt Observe vs Quickwit](docs/benchmarks/charts/latency.svg)

| Query | ClarityNxt Observe | Quickwit 0.9.3 |
|---|---|---|
| Rare term + total count | 189 ms | **64 ms** |
| Common term, newest 100 | **11 ms** | 43 ms |
| Phrase | **8 ms** | 40 ms |
| Full text + field filters | **20 ms** | 97 ms |
| All logs in a 10-second window | **52 ms** | 160 ms (returned 4,921 of 9,921 logs) |
| trace_id lookup | 5 ms | **3 ms** |
| Count of errors | 10 ms | **4 ms** |
| Count by service | 9 ms | **2 ms** |
| Ingest (3 nodes, ack after commit to S3, no queue) | 243k logs/s | 422k logs/s (ack on its write-ahead log) |
| Logs searchable after ingest | **50.0M of 50.0M** | 46.4M of 50.0M (3.6M acknowledged, never indexed) |
| Query the data with DuckDB / Spark | **Yes** | No |

Ingest is measured without a queue or topic in front: every batch is durable on S3 before it's
acknowledged. A queue or write-ahead log in front (planned: Kafka or AutoMQ) acknowledges on the
queue and batches the S3 writes, which could raise ingest throughput substantially; not yet measured.

We publish where we lose too. Full write-up, query definitions and how to reproduce:
**[docs/benchmarks/BENCHMARK.md](docs/benchmarks/BENCHMARK.md)**.
*Not affiliated with or endorsed by Quickwit, Datadog or the Lance project.*

---

## Cost

You pay for a few compute nodes, a small PostgreSQL database and S3: nothing else. Measured on
3 × m7g.2xlarge with data on S3 (AWS ap-south-1, on-demand prices):

| Per GB of logs ingested | Cost |
|---|---|
| Ingest + search compute (3 nodes at their measured 4.7 TB/day capacity) | ≈ **$0.007** |
| S3 storage, per month retained (logs stored at 0.41× their raw size) | ≈ **$0.010** |
| PostgreSQL metastore | ≈ $0.0004 |
| **All-in, 30 days of retention included** | **≈ $0.02 per GB** |

At smaller volumes the three-node minimum dominates: **1 TB a day kept 30 days is about $1,400 a
month** (nodes ≈ $1,020, S3 ≈ $310, metastore ≈ $60), with room to grow 4× on the same nodes.

It goes lower still:

- **Graviton Savings Plans or Spot** cut the compute line by 30–60%.
- **Real logs compress better** than our synthetic benchmark data, which lowers the storage line.
- **Longer retention is cheap:** each extra month costs ≈ $0.010 per GB of S3, not more nodes.
- **No second copy for analytics:** the data your search runs on is the data your analysts query.

Avoid NAT gateways on S3 traffic (use a free S3 gateway endpoint) and cross-AZ data transfer.

---

## Two ways to read your data

| | Use it for | How |
|---|---|---|
| **APIs (preferred)** | Everything day to day: search, dashboards, alerts, trace ↔ logs, your own tools | [Search API](docs/api.md), Elasticsearch- and Jaeger-compatible APIs (Grafana), behind tenant checks, rollups, caching and distributed search |
| **Direct Lance reads (optional)** | The platform isn't running (outage, decommissioned, or the project is gone), or you need raw data in other systems: a data lake, Spark or DuckDB jobs, ML pipelines | Any Lance reader on the bucket, with S3 credentials, using the published catalog |

Once data is ingested you don't have to touch the files: the APIs cover search and analytics.
Direct reads exist so your data is never locked behind this platform:

```python
import lance, duckdb
logs = lance.dataset("s3://my-bucket/observe/acme/2026-12-18T00/logs-p0001-6h.lance").to_table()
duckdb.sql("""
  SELECT service, count(*) FILTER (WHERE severity = 'ERROR') * 100.0 / count(*) AS error_pct
  FROM logs GROUP BY ALL ORDER BY error_pct DESC""")
```

Every partition publishes the list of its live datasets to `s3://…/_catalog/`, so external
readers always see exactly the current data, never a row twice. See
[docs/external-access.md](docs/external-access.md).

---

## How it works

```
OTLP / NDJSON ──► any node ──► acknowledged once durable on S3 (searchable from then on)
                    │
   node-0  node-1  node-2 …     each writes its own partition, owns a share for queries,
     │       │       │          keeps recent data on local disk (a cache: S3 is the only copy)
     └───────┼───────┘
             ▼
   S3: Lance datasets ◄──── optional: DuckDB / pylance / Spark read them directly
   PostgreSQL: catalog, rollups, membership

Grafana ──► Elasticsearch- and Jaeger-compatible APIs ──► any node ──► fan-out to owners
```

Closed hours are folded into 6-hour datasets per partition, sorted by time, with full-text,
bitmap, bloom and zone-map indexes. Per-minute counts are kept as data arrives, so dashboards
over many hours don't read the logs at all. Design: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) ·
scaling: [docs/scaling-plan.md](docs/scaling-plan.md) · Grafana: [docs/grafana.md](docs/grafana.md) ·
API: [docs/api.md](docs/api.md)

---

## Quickstart

| Setup | For | Guide |
|---|---|---|
| **Local, single node** | trying it: server, synthetic data, Grafana | below, and [docs/deploy/local.md](docs/deploy/local.md) |
| **Local, 3-node cluster** | cluster mode on a laptop: Postgres metastore, partitions, distributed search, folding | `docker compose -f docker-compose.cluster.yml up -d --build`, see [docs/deploy/local.md](docs/deploy/local.md#local-cluster) |
| **AWS on EC2 (simple)** | 3 EC2 nodes + S3 + RDS PostgreSQL, systemd, no Kubernetes | [docs/deploy/aws-ec2.md](docs/deploy/aws-ec2.md) |
| **Production on Kubernetes (AWS)** | EKS + S3 + RDS PostgreSQL, Helm chart | [docs/deploy/production.md](docs/deploy/production.md) |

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
and `:7280/v1/traces`), Vector, Fluent Bit or Logstash: tested configs for each are in
[docs/ingest.md](docs/ingest.md).

```sh
echo '{"service":"checkout","level":"error","message":"card declined: timeout"}' |
  curl -X POST http://localhost:7280/api/v1/default/ingest --data-binary @-
```

Optional: read the same data without the server, e.g. for another integration or if the platform
is down ([`examples/direct-access/query.py`](examples/direct-access/query.py)). For normal use,
the search API above is the way in:

```python
import lance, duckdb
from lance.query import MatchQuery
ds = lance.dataset("./data/storage/default/2026-12-17T06/logs-6h.lance")  # or s3://…; paths: _catalog/
ds.to_table(full_text_query=MatchQuery("timeout", "body"), limit=10)
duckdb.sql("SELECT service, count(*) FROM ds WHERE severity = 'ERROR' GROUP BY 1")
```

### Without Docker

```sh
make build
./bin/logsearch serve --data-dir ./data                        # local disk
./bin/logsearch serve --storage-root s3://my-bucket/logs       # S3 (AWS_* credentials from env)
# cluster mode: shared Postgres metastore, a distinct partition per node, an address peers reach
./bin/logsearch serve --storage-root s3://my-bucket/logs --metastore postgres://… --partition 1 \
  --advertise 10.0.0.12:7280 --cluster-secret "$SECRET"
./bin/logsearch loggen --rate 1000 &                           # synthetic logs
./bin/logsearch tracegen --rate 20 &                           # synthetic traces + correlated logs
./bin/logsearch search timeout service:payments                # terminal client
```

## Roadmap

- [x] **v0.1**: OTLP + NDJSON ingest, hourly windows, full-text + filters, typo-tolerant search
- [x] **v0.2**: Elasticsearch-compatible API (Grafana) · traces (OTLP, Jaeger API, span metrics) · rollups
- [x] **Cluster mode**: Postgres metastore, partitions per node, distributed search, 6 h folding,
      local disk cache and hot tail, published catalog, Helm chart, benchmark vs Quickwit
- [ ] **Next**: partition leases (automatic handover when a node leaves), idempotent ingest,
      self-metrics, a 25 TB/day trial
- [ ] Read-only MCP server for AI agents ([design](docs/mcp.md)) · Postgres-protocol SQL gateway
      (Superset, Metabase) · semantic "similar errors" search
- [ ] **Multi-region / multi-cluster search**: one cluster per region, a global router that fans
      queries out and merges them, like OpenSearch cross-cluster search ([design](docs/multi-region.md))
- [ ] **v1.0**: production hardening, multi-AZ, format-compatibility guarantees

## We're looking for funding

ClarityNxt Observe is an early-stage project, and we're looking for **funding and design
partners** to take it to v1.0: production hardening, a managed offering, and support for teams
running petabyte-scale observability on their own cloud accounts.

If you invest in infrastructure or developer tools, or you run large log volumes and want an open,
low-cost alternative, we'd love to talk: open an issue titled **"Funding"** or **"Design partner"**
on this repository, or reach the maintainer through their GitHub profile.

## Contributing

Issues, docs, benchmarks and code are welcome. See [CONTRIBUTING.md](CONTRIBUTING.md) (commits need a
DCO sign-off) and the [Code of Conduct](CODE_OF_CONDUCT.md). Report security issues privately per
[SECURITY.md](SECURITY.md).

## License and trademarks

Code is licensed under the [Apache License 2.0](LICENSE). Copyright 2026 ClarityNxt.
"ClarityNxt" is a trademark of ClarityNxt; see [TRADEMARKS.md](TRADEMARKS.md).
