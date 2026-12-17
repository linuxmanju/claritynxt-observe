# Traces

Spans are stored in Lance next to logs: one `spans.lance` dataset per tenant × hour, beside
`logs.lance`. They're queryable from Grafana's built-in **Jaeger** data source (trace view, search,
service graph) and **Elasticsearch** data source (span metrics), and readable directly with
pylance / DuckDB like the logs.

## Sending traces
OTLP/HTTP `POST /v1/traces` (protobuf or JSON), tenant in the `X-Tenant` header. Spans are
acknowledged after they're durably committed, like logs. With the OpenTelemetry Collector, add a
traces pipeline with the same `otlp_http` exporter
([`examples/otel-collector/config.yaml`](../examples/otel-collector/config.yaml)).

Demo data: `logsearch tracegen --rate 20` sends multi-service traces (gateway → auth, orders →
inventory, payments → ledger; product search → redis) with ~3% card-decline errors, occasional
slow payments, and **correlated logs** carrying the same `trace_id`/`span_id`. It runs by default in
docker-compose.

## Storage

| Column | Type | Index (on seal) |
|---|---|---|
| `ts` (span start) | timestamp µs | ZoneMap |
| `duration_us` | int64 | ZoneMap |
| `trace_id`, `span_id`, `parent_span_id` | string (hex) | BloomFilter on `trace_id` |
| `service`, `name`, `kind`, `status` | string | Bitmap |
| `status_message` | string | — |
| `attributes` | JSON (span attributes; resource attributes under `"resource"`) | — |
| `events` | JSON array `[{"ts_us", "name", "attributes"}]` | — |

Open hours are compacted continuously; hours are sealed (indexed) after they end, as for logs.

## Grafana

Provisioned in the quickstart (`examples/grafana/provisioning/datasources/logsearch.yaml`):

| Data source | Type | URL | Use |
|---|---|---|---|
| ClarityNxt Traces | Jaeger | `http://<host>:7280/api/v1/_jaeger/<tenant>` | Trace view, trace search, service graph, trace → logs |
| ClarityNxt Spans | Elasticsearch | `http://<host>:7280/api/v1/_elastic`, index `<tenant>.spans`, time field `ts` | Rates, errors, latency percentiles |
| ClarityNxt Logs | Elasticsearch | index `<tenant>` | Logs, with a "View trace" link on `trace_id` |

**Dashboard *Traces & spans*:** request rate and errors by service, p50/p95/p99 latency, service
graph, operations table (count / avg / max), recent error traces, slow traces (> 1 s), and for a
selected trace (click a trace ID) its waterfall and its logs.

### Jaeger API (subset)
`GET /api/services`, `/api/services/{service}/operations`, `/api/operations?service=&spanKind=`,
`/api/traces/{id}`, `/api/traces?service=&operation=&tags={json}&minDuration=&maxDuration=&limit=&start=&end=&lookback=`,
`/api/dependencies?endTs=&lookback=`. Tags match span attributes, plus `error=true`, `span.kind`, `otel.status_code`.

### Spans index query syntax
`service:payments`, `name:"POST /charge"`, `status:error`, `kind:server`, `trace_id:…`,
`duration:>500ms` or `duration_us:>=500000` (also `<`, `<=`). Metrics on `duration_us`:
`avg`, `min`, `max`, `sum`, `value_count`, `percentiles`. Full-text search applies to logs only.

## Limits (v0.2)
- Trace lookup and the services list default to the **last 24 h** (send `start`/`end` to look further back).
- Trace search and the dependency graph scan matching spans; the dependency graph is bounded
  (5M spans), so keep its lookback short on busy systems.
- No TraceQL / Tempo API yet, and no span-metric rollups (long-range latency panels scan spans).
