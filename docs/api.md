# HTTP API (v0.1)

Base URL: `http://<host>:7280`. All responses are JSON. Errors are `{"error": "..."}` with a 4xx/5xx status.

## Ingest

Records are acknowledged **only after they are durably committed** to storage (typically
0.5–1 s). On `429 Too Many Requests` (backpressure) or `5xx`, retry with backoff. Retries after
a timeout may create duplicates (idempotency keys are planned).

### `POST /api/v1/{tenant}/ingest`: NDJSON
One JSON object per line. Optional `Content-Encoding: gzip`. Max 64 MiB per request.

| Field (aliases) | Meaning |
|---|---|
| `ts` (`timestamp`, `@timestamp`, `time`) | RFC3339 or Unix epoch (s/ms/µs/ns, inferred). Default: now |
| `service` (`service.name`, `app`) | Service name |
| `severity` (`level`, `severity_text`, `lvl`) | Upper-cased |
| `host` (`hostname`, `host.name`) | Host |
| `trace_id` (`traceId`, `trace.id`), `span_id` (`spanId`, `span.id`) | Lower-cased |
| `body` (`message`, `msg`, `log`) | Log text (full-text indexed). Objects are stored as JSON |
| *anything else* | Kept in `attributes` (JSON) |

Records older than 7 days or more than 1 h in the future are rejected (counted, not stored).

```sh
curl -X POST localhost:7280/api/v1/acme/ingest --data-binary @- <<'EOF'
{"ts":"2026-12-17T10:00:00Z","service":"payments","level":"error","message":"gateway timeout","order":"o-1"}
EOF
# {"accepted":1,"rejected":0}
```

### `POST /v1/logs`: OTLP/HTTP
Standard OpenTelemetry logs export, `application/x-protobuf` or `application/json`. Tenant from the
`X-Tenant` header (default: `--default-tenant`). Mapping: `service.name` → `service`,
`host.name` → `host`, severity text (or number) → `severity`, body → `body`, log and resource
attributes → `attributes` (resource attributes under `"resource"`). See
[`examples/otel-collector/config.yaml`](../examples/otel-collector/config.yaml).

## Search

### `GET /api/v1/{tenant}/search`
### `POST /api/v1/{tenant}/search` (same fields as a JSON body)

| Param | Default | Meaning |
|---|---|---|
| `q` | `*` | Query (syntax below) |
| `start`, `end` | `now-1h`, `now` | RFC3339, Unix seconds, `now`, `now-15m`, `now-2h`… |
| `limit` | 100 | Max hits (≤ 10,000) |
| `sort` | `time` | `time`: newest first, exact. `score`: BM25 relevance (merged per window, approximate across windows) |
| `count` | `false` | Also return `num_hits`, the total matches in range (scans all windows) |
| `profile` | `false` | Also return `profile`: metastore time, each newest-first round (windows, hits, time), the count's time, and each window's node and time. For diagnosing slow queries |

**Query syntax**

| Example | Meaning |
|---|---|
| `timeout payments` | Body contains all words |
| `"connection refused"` | Phrase |
| `service:payments` | Equality on `service`, `severity`, `host`, `trace_id`, `span_id` |
| `severity:ERROR,WARN` | Any of |
| `-host:ip-10-0-0-1` | Exclude |
| `timout~` | Typo-tolerant word: allows 1 edit for 3–5-letter words, 2 for longer (exact for ≤ 2) |
| `postgress~1` | Typo-tolerant word with exactly N edits (0–2). An edit is an insertion, deletion or substitution; swapped letters count as 2 |
| `*` | Everything (filters only) |

Words match exactly (case-insensitive): there is no stemming, so `timeout` does not match `timeouts`.
Use `timeout~1` to catch both. Fuzzy matching applies to message words, not to field filters.

```sh
curl 'localhost:7280/api/v1/acme/search?q=timeout+service:payments+severity:ERROR&start=now-15m&count=true'
```
```json
{"hits":[{"ts":"2026-12-17T10:00:00Z","service":"payments","severity":"ERROR","body":"gateway timeout",
  "attributes":{"order":"o-1"}}],"num_hits":1,"windows_total":1,"windows_scanned":1,"sort":"time","took_ms":12}
```

## Operations

| Endpoint | Purpose |
|---|---|
| `GET /health/livez` | Process is up |
| `GET /health/readyz` | Metastore reachable |
| `GET /api/v1/version` | Server version and pinned Lance data format |
| `GET /api/v1/tenants` | Known tenants |

## Elasticsearch-compatible API (for Grafana)

Mounted at `/api/v1/_elastic`. Index names are tenants (`<tenant>.spans` for spans). Supported: `GET /`, `GET /_cluster/health`, `GET /_resolve/index/{expr}`,
`GET /{index}/_mapping`, `GET /{index}/_field_caps`, `GET|POST /{index}/_search`,
`GET|POST /_msearch` and `/{index}/_msearch`. Query DSL: `bool` (`must`, `filter`, `must_not`),
`range` on the timestamp, `query_string` (Lucene subset), `term`, `terms`, `match`, `match_phrase`,
`match_all`, `exists`. Aggregations: `date_histogram`, `terms`, nested. Details and limits:
[grafana.md](grafana.md).
