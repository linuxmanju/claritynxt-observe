# Changelog

All notable changes are documented here. The format follows [Keep a Changelog](https://keepachangelog.com/)
and the project uses [Semantic Versioning](https://semver.org/).

## [Unreleased]: v0.2.0 (in progress)

### Added
- Elasticsearch-compatible API at `/api/v1/_elastic` for Grafana's built-in Elasticsearch data source
  (tested with Grafana 13.4.0): cluster info and health, mappings, field caps, `_search`, `_msearch`;
  Lucene `query_string` subset; `bool`/`range`/`term`/`terms`/`match`/`match_phrase` filters;
  `date_histogram` and `terms` aggregations with nesting; `search_after` pagination with stable `_id`s.
- **Traces**: OTLP/HTTP `POST /v1/traces`; spans stored as `spans.lance` per tenant × hour beside logs
  (bloom filter on trace_id, bitmaps on service/name/kind/status, zone maps on ts and duration).
- Jaeger-compatible query API at `/api/v1/_jaeger/{tenant}` (services, operations, trace by ID, search
  with tags/durations, dependency graph) for Grafana's built-in Jaeger data source.
- Spans on the Elasticsearch API as index `<tenant>.spans`, with `avg`/`min`/`max`/`sum`/`value_count`/
  `percentiles` on `duration_us`, `duration:>500ms` comparisons, and slowest-first sorting.
- `logsearch tracegen`: realistic multi-service traces with correlated logs; runs in docker-compose.
- Grafana "Traces & spans" dashboard; Jaeger and spans data sources; trace ↔ logs links.
- README screenshots (Traces & spans, Logs overview, Explore), cost model and Quickwit comparison.
- Metastore migration from v0.1 (windows gain a `signal` column; existing rows become logs).
- Oldest-first search (`Ascending`) for Grafana's log context.
- Grafana in the docker-compose quickstart (port 3300) with a provisioned data source and "Logs overview" dashboard.

### Fixed
- Grafana Explore showed "Failed to load indices": added `GET /_resolve/index/{expr}` (lists tenants and
  `<tenant>.spans`) for Grafana's index picker.
- Trace → logs and logs → trace links in the provisioned Grafana data sources were blank: Grafana
  expands `${…}` as environment variables in provisioning files, so `${__trace.traceId}` became empty.
  Template variables are now escaped as `$${…}`.
- Empty date_histogram buckets now list every requested percentile as null (Grafana reads the
  percentile names from the first bucket, so latency panels were blank).
- Server was OOM-killed after a few hours on a small (2 GB) machine: open windows accumulated
  thousands of tiny fragments (one per group commit), slowing commits to 2–8 s, and memory defaults
  (4 GiB pool + 2 GiB cache) exceeded the machine. Open windows are now compacted when they exceed
  64 fragments, and memory defaults are sized from the cgroup limit / host memory (25% / 15%).
- Cancelled client requests (e.g. Grafana refreshing a panel) are reported as 499 and no longer logged as errors.

### Changed
- docker-compose restarts the server automatically (`restart: unless-stopped`); demo dashboard refreshes every 30 s.
- Dockerfile limits compile parallelism (`BUILD_PARALLELISM`, default 2) for low-memory Docker VMs.

## [Unreleased]: v0.1.0

### Fixed
- Full-text index now disables stemming and stop-word removal, so a query returns the same results
  before and after its window is sealed (previously `timeout` also matched `timeouts` once sealed,
  and fuzzy matching ran against stems).

### Added
- All-in-one server `logsearch serve`: ingest, search and background sealing in one binary.
- Ingest: NDJSON (`POST /api/v1/{tenant}/ingest`) and OTLP/HTTP logs (`POST /v1/logs`, protobuf + JSON),
  group commit with acknowledgement after durable commit, backpressure (429), time-range validation.
- Storage: one Lance dataset per tenant × hour; Lance data format pinned to 2.2; local disk or S3.
- Sealing: compaction + full-text (with positions), bitmap, bloom-filter and zone-map indexes;
  incremental re-seal for late data; version cleanup with a grace period.
- Search: full-text terms and phrases, field filters, any-of and exclusion; exact newest-first
  ordering with early termination across windows; BM25 sort; optional total counts.
  Prefilter is always on (guards against silently dropped matches).
- Typo-tolerant search: `word~` (edits by word length) and `word~N` (N = 0–2), on open and sealed windows.
- SQLite metastore (pure Go) with a late-data race guard.
- CLI: `loggen` (synthetic traffic), `search` (terminal client), `health`.
- Docker image (distroless/cc, non-root), docker-compose quickstart with an OpenTelemetry Collector profile.
- Direct-access example: read the datasets with pylance and DuckDB, no server needed.
