# Reading the data from outside: pylance, DuckDB, Spark

Every dataset ClarityNxt Observe writes is a standard [Lance](https://lancedb.github.io/lance/)
dataset on your object store (or local disk). You can read it with any Lance reader, with no
running service in the path. This page explains which datasets exist and how to read exactly
the live ones.

## Layout

```
<root>/<tenant>/<hour>/<signal>[-pNNNN][-<N>h].lance     a dataset
<root>/_catalog/<tenant>/<signal>/pNNNN.json             the live datasets of one partition
```

- `<signal>` is `logs` or `spans`. `-pNNNN` is the partition (one per ingest node; partition 0
  has no suffix).
- Data is first written to **hourly** datasets, e.g. `acme/2026-12-17T09/logs-p0003.lance`.
- Once an hour has closed, its writer **folds** it into a longer dataset covering several hours
  (6 h by default, `--merge-span`), e.g. `acme/2026-12-17T06/logs-p0003-6h.lance` for
  06:00–12:00. Rows are written in time order. The hourly dataset is deleted
  `--garbage-delay` later (default 10 minutes).

So the set of datasets changes over time. **Don't glob `*.lance`**: in the minutes between
a fold and the deletion of the folded hour, a glob sees the same rows twice. Read the catalog
instead.

## The catalog

Each partition's writer publishes, per tenant and signal, the datasets it currently has. It
updates the file in the same pass that folds an hour, so the catalog never lists a row twice:

```json
{
  "version": 1, "tenant": "acme", "signal": "logs", "partition": 3,
  "datasets": [
    {"path": "acme/2026-12-17T06/logs-p0003-6h.lance", "start": "2026-12-17T06:00:00Z",
     "end": "2026-12-17T12:00:00Z", "state": "sealed", "rows": 7140000, ...},
    {"path": "acme/2026-12-17T12/logs-p0003.lance", "start": "2026-12-17T12:00:00Z",
     "end": "2026-12-17T13:00:00Z", "state": "open", "rows": 412000, ...}
  ]
}
```

`state` is `open` (being written; read its latest version), `sealed` (complete and indexed)
or `dirty` (sealed, then received late data). `start`/`end` is the time span a dataset
covers. To read a time range, take the datasets of all partition files whose span overlaps
it, and filter on `ts`.

## Python (pylance + DuckDB)

```python
import json, duckdb, lance, pyarrow as pa, pyarrow.fs as pafs
from datetime import datetime, timezone

ROOT = "s3://my-bucket/observe"          # --storage-root
fs, base = pafs.FileSystem.from_uri(ROOT)

def datasets(tenant, signal, start, end):
    """Paths of the live datasets of tenant/signal overlapping [start, end)."""
    sel = pafs.FileSelector(f"{base}/_catalog/{tenant}/{signal}")
    for info in fs.get_file_info(sel):
        with fs.open_input_stream(info.path) as f:
            for d in json.load(f)["datasets"]:
                s = datetime.fromisoformat(d["start"]); e = datetime.fromisoformat(d["end"])
                if s < end and start < e:
                    yield f"{ROOT}/{d['path']}"

start = datetime(2026, 12, 10, tzinfo=timezone.utc); end = datetime(2026, 12, 17, tzinfo=timezone.utc)
logs = pa.concat_tables(
    lance.dataset(p).to_table(columns=["ts", "service", "severity"],
                              filter=f"ts >= timestamp '{start:%Y-%m-%d %H:%M:%S}' AND ts < timestamp '{end:%Y-%m-%d %H:%M:%S}'")
    for p in datasets("acme", "logs", start, end))
duckdb.sql("""
  SELECT service, count(*) FILTER (WHERE severity = 'ERROR') * 100.0 / count(*) AS error_pct
  FROM logs GROUP BY ALL ORDER BY error_pct DESC""")
```

Full-text search from Python uses the same index the server built:
`lance.dataset(p).to_table(full_text_query="connection refused", filter=...)`.

## Things to know

- **Old versions are kept for `--cleanup-grace`** (default 1 h). A reader that holds a
  dataset open longer than that can find files gone; reopen it.
- **A folded hour's dataset disappears after `--garbage-delay`.** Readers that opened it
  before the fold keep working until then; new readers find it gone from the catalog.
- **Indexes are Lance indexes.** pylance uses them (full-text, bitmap, bloom, zone map);
  DuckDB reads the columns and filters without them.
- **Sealed and folded datasets are sorted by `ts`**, in fragments of about 128k rows. Time
  filters in pylance or DuckDB therefore skip most of a dataset; nothing else about the
  layout is special.
- **Rollups live in the metastore**, not on object storage. Compute counts from the data, or
  query the server.
- Your reader's Lance version must be at least as new as the one the server writes with
  (see `logsearch version`).
