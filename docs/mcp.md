# MCP server and agent tools (design)

**Status: planned.** v0.2 ships read-only search tools; v0.5 adds semantic tools.

Lets AI agents (Claude Code, Claude Desktop, IDE assistants, custom agents built with the Claude
Agent SDK or any MCP client) investigate incidents in ClarityNxt Observe: search logs, pull
context around an error, follow a trace, spot spikes, and (v0.5) find similar errors.

## Why
- **Agents need small, structured answers, not log dumps.** The tools return compact, truncated
  results with counts and pointers to fetch more, so agents stay within their context.
- **It's a launch differentiator:** "Ask your AI agent what broke at 03:12." It needs only the search
  API, so it can ship early (v0.2).
- **Open data plus agents:** agents can also run SQL (v0.3) over the same open Lance datasets.

## Architecture

```
Agent (Claude Code / Desktop / custom) ──MCP──► claritynxt-observe-mcp ──► Root searcher (same API as Grafana/SQL)
                                    stdio | Streamable HTTP      │
                                                                 └─ tenant-scoped, read-only credentials
```

- Built with the official Go SDK: `github.com/modelcontextprotocol/go-sdk` (v1.7+, Apache-2.0/MIT).
- Shipped as one Go binary: `claritynxt-observe-mcp`. It can also be embedded in the root searcher.
- Transports: **stdio** (local, per user) and **Streamable HTTP** (shared, remote, with OAuth).
  Verify transport and OAuth support in the SDK version adopted.
- Talks to the root searcher's API only. It never touches S3 or the metastore directly, so the same
  tenant checks, limits and audit apply as for every other client.

## Tools

### v0.2: read-only search (no new engine features needed)

| Tool | Purpose | Key inputs | Returns |
|---|---|---|---|
| `list_sources` | Discover tenants, services, fields and time coverage | `tenant?` | services, severities, field list, earliest/latest timestamp |
| `search_logs` | Full-text + filter search | `query`, `start`, `end`, `service?`, `severity?`, `limit≤200` | matching rows (truncated bodies), total hit count, `next_cursor` |
| `get_log_context` | Lines before/after one log row on the same service and host | `row_ref`, `before≤50`, `after≤50` | ordered rows around the event |
| `get_trace_logs` | All logs for a trace | `trace_id`, `start?`, `end?` | rows ordered by time, grouped by service |
| `count_logs` | Counts grouped by a field over time | `query?`, `group_by` (service / severity / host), `interval`, `start`, `end` | small table (from rollups / bitmap counts) |
| `find_spikes` | Where error volume deviates from baseline | `start`, `end`, `baseline_window`, `severity=ERROR` | top-N (service, minute, ratio vs baseline) |

### v0.3: SQL (with the SQL gateway)

| Tool | Purpose | Guardrails |
|---|---|---|
| `run_sql` | Read-only SQL over the `logs` table and rollups | `SELECT` only; mandatory time-range predicate; row cap 500; timeout 30 s |
| `describe_table` | Schema of `logs` and rollup tables | — |

### v0.5: semantic (needs vector / MinHash indexes)

| Tool | Purpose |
|---|---|
| `find_similar_errors` | Nearest log templates to a given message or `row_ref`, with counts and first/last seen |
| `group_error_patterns` | Cluster messages in a window into templates (Drain-style) with counts |
| `whats_new` | Error templates that appear in this window but not in the baseline |

### Resources and prompts
- **Resources:** `logsearch://schema`, `logsearch://saved-queries/{name}`, `logsearch://runbooks/{service}`.
- **Prompts:** `investigate_incident(service, start, end)` and `explain_error(row_ref)`. These are
  structured starting points that chain the tools above.

## Safety and limits (non-negotiable)
1. **Read-only.** No delete, update or ingest tools. Edits go through the normal API with human approval.
2. **Tenant-scoped authentication:** stdio uses a per-user token; HTTP uses OAuth with per-tenant scopes.
   Agents see only what their user can see.
3. **Bounded output:** hard caps on rows, bytes per field (bodies truncated to ~500 chars) and total
   response size; pagination via cursors.
4. **Mandatory time range** on every query (default last 1 h, max 7 days) to protect cost and latency.
5. **PII redaction** applied before results leave the service (configurable patterns).
6. **Rate limits and timeouts** per token; **audit log** of every tool call (who, which tool, parameters, rows returned).
7. **Prompt-injection hygiene:** log content is returned as data in clearly delimited fields, never as
   instructions; tool descriptions warn clients that log text is untrusted.

## Connecting an agent (target UX)

Claude Code:
```sh
claude mcp add claritynxt-logs -- claritynxt-observe-mcp --endpoint https://logs.example.internal --tenant acme
```

Any MCP client (JSON config):
```json
{
  "mcpServers": {
    "claritynxt-logs": {
      "command": "claritynxt-observe-mcp",
      "args": ["--endpoint", "https://logs.example.internal", "--tenant", "acme"],
      "env": { "CLARITYNXT_LOGSEARCH_TOKEN": "${LOGSEARCH_TOKEN}" }
    }
  }
}
```

Remote (Streamable HTTP): `https://logs.example.internal/mcp` with OAuth.

## Example agent session
> **User:** Why did checkout fail around 03:10?
> 1. `find_spikes(start=03:00, end=03:30)` → `payments` errors 14× baseline at 03:12
> 2. `search_logs(query="timeout", service="payments", start=03:10, end=03:15)` → 2,104 hits, top messages
> 3. `get_trace_logs(trace_id=…)` → gateway → payments → ledger; ledger connection refused
> 4. `find_similar_errors(row_ref=…)` (v0.5) → same pattern on 2026-11-28 during a DB failover
> **Agent:** "Ledger's Postgres connection pool was exhausted at 03:12. It matches the 28 Nov failover pattern…"

## Testing
- Contract tests for every tool's input and output schema.
- Golden tests on the benchmark dataset (hit counts known).
- Agent evaluations: scripted incident scenarios on seeded data; measure tool-call count, tokens used and answer correctness.
