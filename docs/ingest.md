# Sending data

ClarityNxt Observe accepts logs and traces over HTTP. A write is acknowledged once it is durable
on object storage, and it is searchable from that moment.

| Endpoint | Accepts | Tenant |
|---|---|---|
| `POST /v1/logs` | OTLP/HTTP logs, protobuf or JSON | `X-Tenant` header (default: `--default-tenant`) |
| `POST /v1/traces` | OTLP/HTTP traces, protobuf or JSON | `X-Tenant` header |
| `POST /api/v1/<tenant>/ingest` | NDJSON (one JSON object per line), or a JSON array of objects | in the path |

All endpoints accept `Content-Encoding: gzip`. OTLP over gRPC is not supported: use OTLP/HTTP.

## Field mapping (NDJSON)

The first matching field is used; everything else is kept as attributes (searchable as fields).

| Column | Field names read |
|---|---|
| timestamp | `ts`, `timestamp`, `@timestamp`, `time` (RFC 3339, or Unix seconds / milliseconds); missing = time received |
| message | `body`, `message`, `msg`, `log` |
| severity | `severity`, `level`, `severity_text`, `lvl` (case-insensitive) |
| service | `service`, `service.name`, `app` |
| host | `host`, `hostname`, `host.name` |
| trace / span | `trace_id`, `traceId`, `trace.id` · `span_id`, `spanId`, `span.id` |

## Examples

| Shipper | Config | Notes |
|---|---|---|
| **OpenTelemetry SDKs** (apps, traces + logs) | [examples/shippers/otel-sdk](../examples/shippers/otel-sdk/README.md) | Environment variables only; logs in a span link to their trace |
| **OpenTelemetry Collector** | [examples/otel-collector/config.yaml](../examples/otel-collector/config.yaml) | Gateway: OTLP in, OTLP/HTTP out |
| **OpenTelemetry Collector on Kubernetes** | [examples/otel-collector/k8s-agent.yaml](../examples/otel-collector/k8s-agent.yaml) | DaemonSet: container logs + pod metadata + traces |
| **Vector** | [examples/shippers/vector/vector.yaml](../examples/shippers/vector/vector.yaml) | HTTP sink, NDJSON, end-to-end acknowledgements |
| **Fluent Bit** | [examples/shippers/fluent-bit/fluent-bit.conf](../examples/shippers/fluent-bit/fluent-bit.conf) | HTTP output, `json_lines` |
| **Fluent Bit on Kubernetes** | [examples/shippers/fluent-bit/fluent-bit-k8s.conf](../examples/shippers/fluent-bit/fluent-bit-k8s.conf) | Container logs, pod metadata, container name → service |
| **Logstash** | [examples/shippers/logstash/pipeline.conf](../examples/shippers/logstash/pipeline.conf) | HTTP output, `json_batch`; maps ECS fields |
| **curl** | below | |

```sh
curl -X POST http://localhost:7280/api/v1/default/ingest --data-binary @- <<'EOF2'
{"ts":"2026-12-18T10:00:03Z","service":"payments","level":"error","msg":"card declined","trace_id":"0af7651916cd43dd8448eb211c80319c"}
{"ts":"2026-12-18T10:00:04Z","service":"orders","level":"info","msg":"order created"}
EOF2
```

Vector 0.43, Fluent Bit 3.2 and Logstash 8.17 were each run end to end against a local server
with these configs (every field arrived as expected); both Collector configs pass
`otelcol-contrib validate` (0.167.0). The shipper examples read [examples/shippers/sample/app.log](../examples/shippers/sample/app.log),
so you can try any of them against the local quickstart (`docker compose up -d`) on the
`claritynxt-logsearch_default` Docker network, where the server is `logsearch:7280`.

## Throughput and reliability

- The server acknowledges a request after its records are committed to S3, so shippers should
  keep **retries on** and use **batches of a few thousand records** with several requests in
  flight; each node sustained 80–87k logs/s this way in the [benchmark](benchmarks/BENCHMARK.md).
- If a node is overloaded it answers **429**; shippers retry with back-off.
- Each node writes what it receives to its own partition, so put a load balancer (the Kubernetes
  Service) in front and ingest scales with the number of nodes.
- These numbers are without a queue in front. A queue or write-ahead log (planned: Kafka or AutoMQ)
  would acknowledge on the queue and batch the S3 writes, which could raise throughput
  substantially.
