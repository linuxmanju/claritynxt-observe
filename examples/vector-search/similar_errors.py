# Copyright 2026 ClarityNxt
# SPDX-License-Identifier: Apache-2.0
"""Semantic "find similar errors" over ClarityNxt Observe data. No server needed.

A preview of the planned v0.5 feature, built only on the open Lance files:

  1. Read log bodies from the tenant's window datasets.
  2. Collapse them into templates (numbers, hex IDs, quoted values masked) so only distinct
     message shapes are embedded, not every line.
  3. Embed templates locally (fastembed, BAAI/bge-small-en-v1.5, 384 dims, CPU; no data leaves the machine).
  4. Store templates + vectors as a Lance dataset and build a vector index when large enough.
  5. Answer natural-language queries with nearest-neighbour search.

Usage:
    pip install pylance fastembed pyarrow
    python similar_errors.py <storage-root> <tenant> [out.lance] -- "query one" "query two" ...
"""
import os
import re
import sys
import time
from collections import Counter, defaultdict

import lance
import pyarrow as pa
from fastembed import TextEmbedding

MODEL = "BAAI/bge-small-en-v1.5"
MASKS = [
    (re.compile(r"\b[0-9a-fA-F]{12,}\b"), "<HEX>"),
    (re.compile(r"\b\d+(\.\d+)?(ms|s|kb|mb|gb)?\b", re.I), "<N>"),
    (re.compile(r'"[^"]*"'), "<STR>"),
]


def template(body: str) -> str:
    for rx, repl in MASKS:
        body = rx.sub(repl, body)
    return body


def windows(root: str, tenant: str) -> list[str]:
    base = os.path.join(root, tenant)
    return sorted(os.path.join(base, d, "logs.lance") for d in os.listdir(base) if not d.startswith("_"))


def build(root: str, tenant: str, out: str, model: TextEmbedding) -> lance.LanceDataset:
    counts: Counter = Counter()
    services: dict = defaultdict(Counter)
    severities: dict = defaultdict(Counter)
    example: dict = {}
    rows = 0
    t0 = time.time()
    for uri in windows(root, tenant):
        for batch in lance.dataset(uri).to_batches(columns=["service", "severity", "body"]):
            for svc, sev, body in zip(*(batch.column(c).to_pylist() for c in ("service", "severity", "body"))):
                t = template(body)
                counts[t] += 1
                services[t][svc] += 1
                severities[t][sev] += 1
                example.setdefault(t, body)
                rows += 1
    print(f"{rows:,} log lines → {len(counts):,} templates ({time.time() - t0:.1f}s)")

    tmpls = list(counts)
    t0 = time.time()
    vecs = [v.tolist() for v in model.embed(tmpls)]
    print(f"embedded {len(tmpls)} templates with {MODEL} ({time.time() - t0:.1f}s)")

    dim = len(vecs[0])
    table = pa.table({
        "template": tmpls,
        "example": [example[t] for t in tmpls],
        "count": [counts[t] for t in tmpls],
        "top_services": [", ".join(s for s, _ in services[t].most_common(3)) for t in tmpls],
        "severities": [", ".join(f"{s}:{n}" for s, n in severities[t].most_common()) for t in tmpls],
        "vector": pa.array(vecs, type=pa.list_(pa.float32(), dim)),
    })
    ds = lance.write_dataset(table, out, mode="overwrite")
    # IVF_PQ needs enough vectors to train; small template sets use exact (flat) search.
    if len(tmpls) >= 1024:
        ds.create_index("vector", index_type="IVF_PQ", metric="cosine",
                        num_partitions=max(1, int(len(tmpls) ** 0.5)), num_sub_vectors=dim // 16)
        print("built IVF_PQ vector index")
    else:
        print(f"{len(tmpls)} templates: using exact search (index pays off from ~1k+ templates)")
    return ds


def main() -> None:
    args = sys.argv[1:]
    queries = args[args.index("--") + 1:] if "--" in args else ["database is down", "out of memory"]
    args = args[: args.index("--")] if "--" in args else args
    root, tenant = args[0], args[1]
    out = args[2] if len(args) > 2 else "templates.lance"

    model = TextEmbedding(MODEL)
    ds = build(root, tenant, out, model)
    for q in queries:
        qv = next(iter(model.embed([q]))).tolist()
        hits = ds.to_table(nearest={"column": "vector", "q": qv, "k": 3, "metric": "cosine"},
                           columns=["template", "count", "top_services", "severities", "example"])
        print(f'\n🔎 "{q}"')
        for r in hits.to_pylist():
            print(f"  sim={1 - r['_distance']:.2f}  ×{r['count']:<6} {r['template'][:70]}")
            print(f"           services: {r['top_services']} | {r['severities']}")
            print(f"           e.g. {r['example'][:90]}")


if __name__ == "__main__":
    main()
