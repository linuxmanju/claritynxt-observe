# Applications → ClarityNxt Observe with OpenTelemetry (no collector)

Any OpenTelemetry SDK can send traces and logs straight to ClarityNxt Observe over OTLP/HTTP.
Set these environment variables on the application:

```sh
OTEL_EXPORTER_OTLP_ENDPOINT=http://logsearch:7280      # the SDK appends /v1/traces and /v1/logs
OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf              # http/json also works; gRPC isn't supported
OTEL_EXPORTER_OTLP_HEADERS=X-Tenant=default            # the tenant to write to
OTEL_EXPORTER_OTLP_COMPRESSION=gzip
OTEL_SERVICE_NAME=checkout
OTEL_TRACES_EXPORTER=otlp
OTEL_LOGS_EXPORTER=otlp
OTEL_METRICS_EXPORTER=none                              # metrics aren't stored (yet)
```

For example, a Python service with auto-instrumentation:

```sh
pip install opentelemetry-distro opentelemetry-exporter-otlp
opentelemetry-bootstrap -a install
OTEL_SERVICE_NAME=checkout OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:7280 \
OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf OTEL_EXPORTER_OTLP_HEADERS=X-Tenant=default \
OTEL_LOGS_EXPORTER=otlp OTEL_METRICS_EXPORTER=none OTEL_PYTHON_LOGGING_AUTO_INSTRUMENTATION_ENABLED=true \
  opentelemetry-instrument python app.py
```

Logs written inside a span carry its `trace_id` and `span_id`, so Grafana links traces and logs
both ways. In production, a [Collector](../../otel-collector/config.yaml) in front of the
applications adds batching, retries and Kubernetes metadata.
