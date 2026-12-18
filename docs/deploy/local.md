# Run it locally (Docker)

Two ready-made setups, both with synthetic logs, traces and Grafana. You need Docker with about
4 GB of memory for the single node and 6 GB for the cluster.

| | Single node | Local cluster |
|---|---|---|
| Start | `docker compose up -d --build` | `docker compose -f docker-compose.cluster.yml up -d --build` |
| What runs | 1 node, data on a local volume | 3 nodes + Postgres, shared storage volume (stands in for S3) |
| Good for | trying the product, Grafana, the APIs | cluster mode: partitions, distributed search, folding, failover |
| Grafana | http://localhost:3300 | http://localhost:3300 |
| API | http://localhost:7280 | http://localhost:7280, :7281, :7282 (any node answers for all data) |
| Stop and delete data | `docker compose down -v` | `docker compose -f docker-compose.cluster.yml down -v` |

Both use ports 7280 and 3300, so run one at a time.

## Single node

```sh
git clone https://github.com/linuxmanju/claritynxt-observe && cd claritynxt-observe
docker compose up -d --build                   # server, 1,000 logs/s, 20 traces/s, Grafana
docker compose --profile otel up -d            # optional: OpenTelemetry Collector + telemetrygen
```

Then:

```sh
curl 'http://localhost:7280/api/v1/default/search?q=timeout&start=now-15m'
docker compose exec logsearch logsearch search -start now-15m 'severity:ERROR timeout'
```

Open Grafana at http://localhost:3300: **Explore → ClarityNxt Logs**, or **Dashboards →
ClarityNxt Observe**. Click **View trace** on a log line, or **Related logs** on a span.

## Local cluster

```sh
docker compose -f docker-compose.cluster.yml up -d --build
```

This starts:

- **postgres**: the shared metastore.
- **logsearch, node1, node2**: three nodes writing partitions 0, 1 and 2 to one shared storage
  root (`/shared/storage`), with a shared cluster secret. Each node answers queries for all the
  data by asking the others for their share.
- **backfill**: sends 1 million logs spread over the last 6 hours, once. Closed hours are folded
  into 6-hour datasets a few minutes after start (the demo uses a 2-minute grace period).
- **loggen, tracegen**: live logs and traces, spread over the nodes.
- **grafana**: pointed at node 0.

Things to try:

```sh
F=docker-compose.cluster.yml

# The three nodes see each other, with their partitions:
docker compose -f $F logs logsearch | grep "cluster membership" | tail -1

# Hours being folded into 6 h datasets:
docker compose -f $F logs logsearch node1 node2 | grep "window folded"

# Any node answers for everything (compare the totals):
for p in 7280 7281 7282; do curl -s "http://localhost:$p/api/v1/default/search?q=*&start=now-7h&limit=1&count=true" | jq .num_hits; done

# Stop a node: the others take over its share of queries.
docker compose -f $F stop node2
curl -s 'http://localhost:7280/api/v1/default/search?q=timeout&start=now-7h&count=true' | jq .num_hits
docker compose -f $F start node2

# The published catalog of live datasets (what DuckDB / pylance read):
docker compose -f $F exec logsearch ls /shared/storage/_catalog/default/logs
```

Reading the data from Python, straight from the shared volume:

```sh
docker run --rm -v claritynxt-logsearch_shared:/shared:ro python:3.12-slim \
  sh -c 'pip -q install pylance duckdb && python - <<EOF
import json, glob, lance, duckdb, pyarrow as pa
paths = [d["path"] for f in glob.glob("/shared/storage/_catalog/default/logs/*.json") for d in json.load(open(f))["datasets"]]
logs = pa.concat_tables(lance.dataset("/shared/storage/" + p).to_table(columns=["service", "severity"]) for p in paths)
print(duckdb.sql("SELECT service, count(*) n FROM logs GROUP BY ALL ORDER BY n DESC"))
EOF'
```

The local cluster differs from production in one way: storage is a shared volume, not S3, so
the disk cache and hot tail (which only apply to object storage) are off. Everything else is the
same code path: Postgres metastore, partitions, distributed search, folding, rollups, catalog.

## Configuration

Every server flag has an environment variable `LOGSEARCH_<NAME>`; see `logsearch serve -h`. The
ones the demos set:

| Variable | Meaning |
|---|---|
| `LOGSEARCH_STORAGE_ROOT` | where data lives: a local path or `s3://bucket/prefix` |
| `LOGSEARCH_METASTORE` | `postgres://…` (shared, for clusters) or a SQLite file path (single node, the default) |
| `LOGSEARCH_PARTITION` | the partition this node writes; distinct per node |
| `LOGSEARCH_ADVERTISE` | `host:port` other nodes reach this one at; enables cluster mode |
| `LOGSEARCH_CLUSTER_SECRET` | shared secret for node-to-node requests |
| `LOGSEARCH_SEAL_GRACE` | wait this long after an hour ends before sealing and folding it |
