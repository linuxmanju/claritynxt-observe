# Grafana (Elasticsearch-compatible API)

ClarityNxt Observe exposes the subset of the Elasticsearch API that Grafana's **built-in
Elasticsearch data source** uses. No plugin is needed. Tested with **Grafana 13.4.0**.

## Quickstart
`docker compose up -d` starts Grafana at **http://localhost:3300** (anonymous admin, demo only) with:
- the data source **ClarityNxt Logs**, provisioned from `examples/grafana/provisioning/datasources/logsearch.yaml`;
- the dashboard **ClarityNxt Observe → Logs overview** (log volume by severity, errors by service, logs).

## Configure your own Grafana
*Connections → Data sources → Add → Elasticsearch*

| Setting | Value |
|---|---|
| URL | `http://<logsearch-host>:7280/api/v1/_elastic` |
| Index name | your tenant, e.g. `default` (one data source per tenant) |
| Time field name | `ts` |
| Message field name (Logs) | `body` |
| Level field name (Logs) | `severity` |
| Max concurrent shard requests | `5` (any value works) |

Fields: `ts` (date), `service`, `severity`, `host`, `trace_id`, `span_id` (keyword), `body` (text),
`attributes` (object, returned in log details).

## Query bar (Lucene subset)

| Works | Example |
|---|---|
| Words (all must match) | `timeout redis`, `timeout AND redis` |
| Phrases | `"connection refused"` |
| Typo-tolerant words | `timout~`, `postgress~1` |
| Field filters, incl. ad-hoc filters and multi-value variables | `service:payments`, `level:"error"`, `service:(payments OR ledger)` |
| OR between values of the same field | `service:payments OR service:ledger` |
| Exclusion on fields | `NOT service:auth`, `-host:h1` |
| Everything | `*` |

**Differences from Elasticsearch**
- Words are combined with **AND** by default (Elasticsearch's `query_string` defaults to OR).
- Not supported yet (clear error in Grafana): OR between words or across different fields,
  NOT on words, wildcards (`time*`), regular expressions, ranges on fields other than the time, phrase proximity.

## Panels and aggregations

| Works | Notes |
|---|---|
| Logs (Explore, Logs panel), newest or oldest first | "Load more" via `search_after`; rows at a page boundary can repeat but share the same `_id` |
| Count metric | The only metric for now |
| `date_histogram` | Fixed intervals (`auto`, `30s`, `5m`, `1h`, `1d`…). Calendar months/years not supported |
| `terms` on `service`, `severity`, `host`, `trace_id`, `span_id` | Order by count or key; any nesting with `date_histogram` |
| Template variables | `{"find": "terms", "field": "service"}` |

Not supported yet: avg/sum/min/max/percentiles/cardinality metrics (there are no numeric fields
yet), highlighting of matched words, searching several tenants in one query.

## Performance note
Aggregations currently scan the matching rows' `ts` (and grouped) columns. That's fine for
dashboards over minutes or hours. Pre-aggregated rollups for long ranges are on the roadmap.
