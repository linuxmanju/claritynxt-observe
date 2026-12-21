# Multi-region and multi-cluster search (design)

**Status: planned.** Not built yet. Roadmap: [README](../README.md#roadmap) ·
phase F in the [scaling plan](scaling-plan.md#phases-and-exit-criteria).

Goal: one search across several ClarityNxt Observe clusters, typically one per region, like
OpenSearch cross-cluster search. Each region keeps its data in its own region; users and Grafana
query one endpoint and get merged results.

## How one cluster works today

See `internal/search/cluster.go`.

- **A cluster** is a set of nodes that share one PostgreSQL metastore and one storage root
  (bucket and prefix).
- **Membership:** every node heartbeats into the metastore every 5 s and is dropped after 20 s
  without a heartbeat.
- **Window ownership:** each window has one owner among the live nodes, chosen by rendezvous
  hashing on the window key.
- **Query path:** the node that receives a query is the *root*. It sends each owner the windows
  it owns over `POST /internal/v1/leaf` (protected by a shared cluster secret) and merges the
  answers: newest-first top-k, summed counts, aggregations.
- **Failure handling:** if an owner fails, the root reads that owner's windows from S3 itself.
  Membership is advisory: any node can read any window, so a stale view costs cache hits, never
  correctness.

## Options

### A. Stretch one cluster across regions: not recommended

It would run unchanged, but:

- **Metastore latency:** every heartbeat, ingest commit and window lookup goes to one Postgres
  in one region, adding 100–250 ms per round trip for remote regions.
- **Cross-region reads:** rendezvous hashing ignores location, so a node in one region can own
  a window stored in another region's bucket. Queries then read across regions and pay
  cross-region egress.
- **Single point of failure:** losing the metastore's region stops ingest everywhere.
- **Data residency:** you can't keep EU data in the EU.

### B. One cluster per region plus a global search layer: recommended

Each region runs a normal cluster with its own bucket and Postgres, so data stays in its region
and ingest stays local. A **global router** (a new role in the same binary) fans each query out
to every region's public search API and merges the results. The same merge already runs inside
one cluster, one level down.

```
                      Grafana / API clients
                               │
                       global router (stateless, any region)
              ┌────────────────┼────────────────┐
              ▼                ▼                ▼
      cluster ap-south-1   cluster eu-west-1   cluster us-east-1
      (own S3, Postgres)   (own S3, Postgres)  (own S3, Postgres)
```

### C. Replicate buckets to a central search cluster: for DR and central analytics

Copy each region's bucket with S3 cross-region replication, and run a read-only cluster on the
replicas, discovered through the published catalog (`_catalog/`).

- **Simple to run**, but you pay for a second copy of storage plus replication transfer, and
  results lag by minutes.
- **Needs code:** replication doesn't preserve order, so a catalog file can arrive before the
  datasets it lists. Readers must tolerate missing datasets.

## Work for option B

| Piece | Status | Notes |
|---|---|---|
| Cluster registry | New | Config listing each cluster: name, endpoint, credentials, tenants it holds |
| Fan-out and merge | New, reuses the in-cluster merge | Newest-first top-k is exact (k from each cluster suffices); counts and rollups sum exactly |
| Skipping clusters | New | Ask each cluster for its tenants and data time range, and skip clusters with no data in the query window |
| Partial results | New | Per-cluster timeouts; the response says which clusters answered (like Elasticsearch's `_clusters`), so one slow region doesn't block the others |
| Auth between clusters | New | mTLS or per-cluster tokens; the internal shared secret only fits inside one cluster |
| `search_after` paging | Change | The sort key must include the cluster, e.g. `(ts, cluster, _id)`, to stay stable |
| Elasticsearch API: terms aggregations | Caveat | Approximate across clusters unless each returns enough buckets, the same limit Elasticsearch has (`shard_size`) |
| Elasticsearch API: percentiles | Change | Can't be merged from per-cluster numbers; needs mergeable sketches (DDSketch, scaling plan #9) |
| Relevance (BM25) sort | Caveat | Scores aren't comparable across clusters (local term statistics), as in OpenSearch. Time-sorted search, the log-viewer default, is unaffected |
| Jaeger API | Change | Trace by ID queries every cluster and merges spans, since one trace can cross regions; services, operations and dependencies are unions |
| Grafana | No change | Point the data sources at the router's Elasticsearch and Jaeger APIs |
| Observability | New | Per-cluster latency, timeouts and partial-result counts at the router |

**Estimated size:** weeks, not months. The router, registry and merge are new code, and the
Elasticsearch and Jaeger merge paths need changes and tests. The in-cluster merge logic carries
over.

**Exit criteria (proposed):**

- A query over 3 regions returns the same newest-first results and exact counts as one cluster
  holding all the data (ground-truth test).
- One region down or slow returns partial results within the timeout, clearly marked.
- No cross-region data reads except the merged results.

## Works today, without code

In Grafana, add one data source per region and use a **Mixed** data source panel to query them
together. You get no merged paging and no exact merged top-k, but it's a usable global view now.

## Open questions

- Should the router also route ingest (e.g. by tenant to its home region), or stay query-only?
- Where do tenants live: one home region per tenant, or a tenant spread across regions?
- Should there be a global catalog of which tenant and time range lives where, or a fan-out to
  every cluster with skipping?
- Should cross-region trace stitching be on by default (cost: every trace lookup fans out)?
