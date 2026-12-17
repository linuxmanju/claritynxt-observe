# ClarityNxt Observe — Architecture

A Quickwit-style log search engine: stateless Go services, all data on S3 in the
[Lance](https://lance.org/) format via [`lance-go`](https://github.com/lance-format/lance-go).
Design choices are backed by the 50M-row benchmark in [`RESULTS.md`](RESULTS.md) where marked ✅;
items marked 🧪 are proposed but not yet validated.

## 1. System overview

```mermaid
flowchart LR
    subgraph Sources
        OTLP[OTLP / HTTP]
        KIN[Kafka / Kinesis]
    end

    subgraph Ingest["Ingest path (Go)"]
        API[Ingest API<br/>validate · map schema · route by tenant]
        WAL[(WAL<br/>Kafka)]
        IDX[Indexers<br/>lance-go<br/>buffer → append fragment]
        SEAL[Sealer<br/>compact → build indexes<br/>→ cleanup old versions]
        ROLL[Rollup writer<br/>per-minute counts]
    end

    subgraph Control["Control plane (Go)"]
        CP[Scheduler<br/>window assignment · sealing<br/>retention · rendezvous hashing]
        META[(Metastore<br/>Postgres)]
    end

    subgraph Storage["S3 (Lance datasets)"]
        OPEN[(Open windows<br/>unindexed tail)]
        SEALED[(Sealed windows<br/>FTS · bitmap · bloom · zonemap)]
        ROLLUPS[(Rollup tables)]
    end

    subgraph Query["Query path (Go)"]
        QAPI[Query API<br/>ES-compatible subset · SQL]
        MCPS[MCP server<br/>read-only agent tools]
        ROOT[Root searcher<br/>parse · prune · fan-out · merge top-k/aggs]
        LEAF[Leaf searchers<br/>lance-go · shared Session<br/>RAM + NVMe cache]
    end

    OTLP --> API
    KIN --> API
    API --> WAL --> IDX
    IDX -->|append ~0.5s commits| OPEN
    IDX --> ROLL --> ROLLUPS
    CP -->|seal window| SEAL
    SEAL -->|read| OPEN
    SEAL -->|write| SEALED
    IDX & SEAL -->|register / update window| META
    CP <--> META

    QAPI --> ROOT
    AGENTS([AI agents<br/>Claude Code · custom]) -->|MCP: stdio / HTTP| MCPS --> ROOT
    ROOT -->|prune by tenant + time| META
    ROOT -->|Arrow Flight / gRPC| LEAF
    LEAF --> OPEN
    LEAF --> SEALED
    ROOT -->|dashboards / histograms| ROLLUPS
    CP -.->|assign windows + prewarm| LEAF
```

<details>
<summary>Plain-text version (for Slack / email)</summary>

```
 OTLP/HTTP, Kafka/Kinesis
          │
   ┌──────▼──────┐     ┌──────────┐
   │ Ingest API  │────►│ WAL      │
   └─────────────┘     │ (Kafka)  │
                       └────┬─────┘
                  ┌─────────▼─────────┐        ┌───────────────────────┐
                  │ Indexers (Go)     │───────►│ Rollup writer         │
                  │ append ~0.5s      │        │ per-minute counts     │
                  └─────────┬─────────┘        └──────────┬────────────┘
                            │                             │
  ┌─────────────────────────▼─────────────────────────────▼──────────┐
  │ S3 · Lance datasets per tenant × hour                            │
  │   open windows (unindexed tail) │ sealed windows (indexed) │ rollups│
  └───────▲──────────────────────────────▲───────────────────────────┘
          │ seal: compact → index →      │ read
          │ cleanup                      │
   ┌──────┴──────┐   ┌──────────────┐   ┌┴─────────────────────────┐
   │ Sealer      │◄──│ Control plane│──►│ Leaf searchers (Go)      │
   └─────────────┘   │ + Postgres   │   │ shared Session           │
                     │ metastore    │   │ RAM (hot) · NVMe (warm)  │
                     └──────▲───────┘   └────────────▲─────────────┘
                            │ prune by tenant+time   │ Arrow Flight
                     ┌──────┴────────────────────────┴──┐
                     │ Root searcher: fan-out · merge   │
                     └───────────────▲──────────────────┘
                                     │
              Query API (ES subset · SQL)  ·  MCP server (AI agents)
```

</details>

## 2. Storage layout

One Lance dataset per **tenant × time window** (e.g. 1 hour). Small, immutable-once-sealed
datasets keep commits uncontended, make retention a prefix delete, and avoid expensive
index updates on large datasets.

```
s3://<bucket>/
├── <tenant>/
│   ├── 2026-12-16T09/logs.lance      # sealed: compacted + indexed, never modified again
│   ├── 2026-12-16T10/logs.lance      # open: appended every flush, no indexes yet
│   └── ...
└── <tenant>/_rollups/minute.lance    # per-minute counts by service × severity
```

| Column | Type | Index (on seal) | Why |
|---|---|---|---|
| `ts` | timestamp(µs) | **ZoneMap** ✅ | time-sorted → pruning is enough; 1 s build at 50M |
| `service`, `severity`, `host` | string | **Bitmap** ✅ | filters + parallel bitmap counts |
| `trace_id` | string | **BloomFilter** ✅ | same lookup latency as BTree, ~half the index storage |
| `body` | string | **Inverted** (positions) ✅ | full-text + phrase search |
| `attributes` | JSON / map | — | promote hot keys to real columns |

## 3. Window lifecycle

```mermaid
stateDiagram-v2
    [*] --> Open: first flush for tenant+hour
    Open --> Open: append fragment (~0.5 s commit)
    Open --> Sealing: window closed + grace period
    Sealing --> Sealed: compact → build indexes → CleanupOldVersions
    Sealed --> Hot: assigned to leaf, indexes prewarmed in RAM
    Hot --> Warm: ages out of hot tier (NVMe cache only)
    Warm --> Deleted: retention expires (drop dataset prefix)
    Deleted --> [*]

    note right of Open
        Searchable immediately:
        queries scan the unindexed tail ✅
    end note
    note right of Sealing
        Index once, never OptimizeIndices
        on big datasets (4 min at 50M) ✅
    end note
```

## 4. Query path

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant R as Root searcher
    participant M as Metastore
    participant L as Leaf searchers
    participant S as S3

    C->>R: search(query, tenant, time range)
    R->>M: windows for tenant ∩ time range
    M-->>R: window list (+ open/sealed state)
    R->>L: sub-queries, windows assigned by rendezvous hash
    alt hot window (RAM, prewarmed)
        L->>L: FTS / filter on cached indexes
    else warm window
        L->>L: NVMe page cache 🧪
        L->>S: misses only
    else open window
        L->>S: scan unindexed fragments
    end
    L->>S: fetch matching rows (take)
    L-->>R: partial top-k / partial aggs (Arrow)
    R-->>C: merged results
```

## 5. Caching tiers on leaf searchers

| Tier | What | Sizing (measured) | Status |
|---|---|---|---|
| RAM — shared `lance.Session` | Prewarmed indexes for the hottest windows | ~84 MB per 1M rows (4.2 GB at 50M) | ✅ first query 50–440 ms |
| Local NVMe | Index + data pages for warm windows | — | 🧪 next experiment |
| S3 | Everything | 10–400 GETs per cold query | ✅ baseline |

Prewarming all data doesn't scale (1 TB/day ≈ 750 GB RAM per day of data), so only the last
1–2 hours stay in RAM.

## 6. Technology

| Layer | Choice |
|---|---|
| Services | Go |
| Storage engine | `lance-go` v0.3.x (cgo-free, calls the Rust `lance-c` ABI) |
| In-memory data | Apache Arrow (`arrow-go`) |
| Root ↔ leaf | gRPC + Arrow Flight |
| Agent access | MCP server (official Go SDK `modelcontextprotocol/go-sdk`), read-only, tenant-scoped; see `docs/mcp.md` |
| Metastore | Postgres |
| WAL | Kafka |
| Object storage | S3 (ap-south-1) |
| Fallback | Rust leaf searcher (Lance + DataFusion) if a Go hot path bottlenecks |

## 7. Benchmark summary (50M rows, m7g.2xlarge, same-region S3)

| | Lance (tuned) | Quickwit 0.9.3 |
|---|---|---|
| Warm FTS (common / rare / phrase) | 36 / 110 / 100 ms | 36 / 160 / 33 ms |
| Warm time range, 10k rows | **33 ms** | 124 ms |
| Warm trace_id lookup | 33 ms | 33 ms |
| Count by service | 53 ms | **2 ms** |
| First query after prewarm / cold | 50–440 ms | 200–840 ms |
| Ingest → searchable | 197k rows/s | **258k rows/s** |
| Storage vs raw | 0.75× | 0.76× |
| Infra cost, 1 TB/day × 30 d | ≈ $1,320/mo + more RAM | ≈ $1,320/mo |

## 8. Guardrails (learned the hard way)

1. **Always set `WithVectorPrefilter(true)` on filtered full-text queries.** The default post-filters
   the top-k and silently drops matches (0 vs 851 rows).
2. **Set `LANCE_MEM_POOL_SIZE`** on sealers. The 1.2 GB default fails building a BTree at 50M rows.
3. **Run `CleanupOldVersions` after sealing.** Without it storage was 2.2× (13.4 GB vs 6.1 GB).
4. **Never keep `arrow-go` `String.Value()` past the batch.** Clone it before storing; `m[v]++` overwrites map keys.
5. **Set `$HOME` or `LANCE_LIB_PATH`** in systemd/containers. `lance-go` unpacks its native lib there.
6. **Use Debian/distroless images, not Alpine.** There's no musl build.

## 9. Open questions

- NVMe page cache: does it bring cold rare-term queries (≈400 GETs) near Quickwit? 🧪
- MCP tool design: output size limits and agent evaluations on seeded incidents. 🧪
- Native aggregation (`WithSubstraitAggregate`) vs rollups for ad-hoc group-bys. 🧪
- Phrase search is 3× slower than Quickwit. Is it fixable with tokenizer or index settings? 🧪
- Build vs buy: roughly equal infra cost. Building is justified only for SQL, vector search,
  updates or Python/DuckDB access, which Quickwit doesn't offer.
