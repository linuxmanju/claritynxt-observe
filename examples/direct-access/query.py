# Copyright 2026 ClarityNxt
# SPDX-License-Identifier: Apache-2.0
"""Read ClarityNxt Observe data directly. No server needed.

Each tenant x hour is a standard Lance dataset:
    <storage-root>/<tenant>/<YYYY-MM-DDTHH>/logs.lance

Usage:
    pip install pylance duckdb
    python query.py <storage-root> <tenant> [term]

    # S3: set AWS credentials in the environment, storage-root = s3://bucket/prefix
"""
import os
import sys

import duckdb
import lance
import pyarrow as pa
from lance.query import MatchQuery


def windows(root: str, tenant: str) -> list[str]:
    if root.startswith("s3://"):
        import pyarrow.fs as pafs
        fs, path = pafs.FileSystem.from_uri(f"{root.rstrip('/')}/{tenant}")
        infos = fs.get_file_info(pafs.FileSelector(path))
        return sorted(f"s3://{i.path}/logs.lance" for i in infos if i.type == pafs.FileType.Directory)
    base = os.path.join(root, tenant)
    return sorted(os.path.join(base, d, "logs.lance") for d in os.listdir(base))


def main() -> None:
    root, tenant = sys.argv[1], sys.argv[2]
    term = sys.argv[3] if len(sys.argv) > 3 else "timeout"
    uris = windows(root, tenant)
    print(f"{len(uris)} window(s) for tenant {tenant!r}")

    newest = lance.dataset(uris[-1])
    print(f"newest: {uris[-1]}\n  rows={newest.count_rows()} version={newest.version} "
          f"format={newest.data_storage_version} indexes={[i['name'] for i in newest.list_indices()]}")

    # Full-text search. Name the column explicitly: open (not yet sealed) windows have no
    # inverted index yet, and a bare query string requires one.
    hits = newest.to_table(columns=["ts", "service", "severity", "body"],
                           full_text_query=MatchQuery(term, "body"), limit=5)
    print(f"\nfull-text '{term}' (top 5 by relevance):")
    for row in hits.to_pylist():
        print(f"  {row['ts']}  {row['severity']:<5} {row['service']:<14} {row['body'][:70]}")

    # SQL across every window with DuckDB.
    logs = pa.concat_tables([lance.dataset(u).to_table(columns=["ts", "service", "severity"]) for u in uris])
    print("\nerrors and warnings by service (DuckDB over all windows):")
    print(duckdb.sql("""
        SELECT service, count(*) FILTER (WHERE severity = 'ERROR') AS errors,
               count(*) FILTER (WHERE severity = 'WARN') AS warnings, count(*) AS total
        FROM logs GROUP BY service ORDER BY errors DESC LIMIT 10
    """))


if __name__ == "__main__":
    main()
