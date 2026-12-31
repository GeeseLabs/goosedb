---
title: Daily Playbook · Application & AI Agent Developer
description: Embedding GooseDB in Rust, C11, and Python services, calling the stateless HTTP Jobs API from TypeScript, Go, or AI agents, and confining untrusted workspaces safely.
---

# Daily Playbook · Application & AI Agent Developer

Applications and AI agents need predictable latency, machine-readable diagnostics, zero hidden global state, and hard security boundaries around untrusted user or model-generated SQL. GooseDB is built for both **in-process embedding** and **stateless HTTP job automation**.

## 1. Pick the Right Integration Surface

| Your runtime | Recommended surface | Key advantage |
| --- | --- | --- |
| **Rust service** | `goosedb` (`goose-dataframe`) | Multiple isolated `Arc<Database>` instances per process, copy-on-write `Session`, lock-free `progress()`/`cancel()`. |
| **C / C++ / Zig / Go (cgo) / FFI** | 16-symbol C11 ABI (`goose.h`) | Stable `struct_size` structs, zero-copy Arrow C Stream, structured JSON errors via `goose_session_last_error_json`. |
| **Python service or agent tool** | `pygoose` (`sql` + lazy `Relation`) | Zero mandatory dependencies (`ctypes` + `PyCapsule`), immutable `Relation` builder, works identically locally or against a remote coordinator. |
| **Claude Desktop / Cursor / MCP host** | `goose mcp` (`2025-03-26`) | Built-in stdio MCP server with 8 bounded catalog, statistics, plan, and SQL tools plus tool safety annotations. |
| **TypeScript / Go / shell / AI agent** | HTTP Jobs API (`/api/v1/jobs`) or `goose --format jsonl` | Stateless requests, strict JSON envelopes, scoped Bearer tokens, no native binary needed in the caller. |

## 2. Agent-Ready CLI Automation (`--format json` & `goose workspace`)

When driving GooseDB from scripts or AI coding/data agents, always use machine-readable JSON outputs (or default headerless piped TSV) and explicit workspace validation so parsing never breaks on terminal formatting:

```sh
# Validate a generated Goosefile under RemoteUntrusted posture before submitting
goose workspace check ./Goosefile.toml --posture remote --format json

# Run a bounded query and emit a structured JSON envelope (rows + columns + wall_ms)
goose --format json -c "SELECT region, COUNT(*) AS n FROM sales GROUP BY 1 LIMIT 20"

# Inspect schema metadata programmatically before writing SQL
goose --format json -c "SUMMARIZE './dataset/*.parquet'"

# Expose GooseDB directly to MCP-compatible AI agents over stdio (local or remote coordinator)
goose mcp -w ./Goosefile.toml --max-scan-bytes 64MiB
goose mcp -C "$GOOSE_CONNECT" --token-file /run/secrets/agent-token
```

To register GooseDB in Claude Desktop (`claude_desktop_config.json`) or Cursor (`.cursor/mcp.json`), configure `goose mcp` under `mcpServers` with an **absolute** path to `Goosefile.toml` (desktop hosts do not guarantee the process working directory; omitting `--workspace` enables current-directory discovery and otherwise starts with an in-memory workspace) — exposing `workspace_status`, `list_catalogs`, `list_tables`, `describe_table`, `summarize_table`, `sample_table`, `explain_query`, and `query` (read-only by default unless `--allow-writes` is passed):

```json
{
  "mcpServers": {
    "goosedb": {
      "command": "goose",
      "args": ["mcp", "--workspace", "/absolute/path/to/Goosefile.toml", "--max-scan-bytes", "64MiB"]
    }
  }
}
```

Always enforce tight limits (`LIMIT`, `--max-scan-bytes`, or query timeouts) on model-generated SQL so an exploratory agent query never scans an unbounded bucket.

## 3. Stateless HTTP Jobs API Pattern (3-Request Loop)

Every remote job carries its own scoped token and optional validated workspace overlay—no session affinity required:

```sh
export GOOSE_CONNECT="http://127.0.0.1:8080"
export GOOSE_TOKEN="goose-dev-token"

# 1. Submit a parameterized read-only job with an explicit timeout
JOB_ID=$(curl -fsS -X POST "$GOOSE_CONNECT/api/v1/jobs" \
  -H "Authorization: Bearer $GOOSE_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "sql": "SELECT r_regionkey, r_name FROM sample.tpch.region WHERE r_regionkey < $max_key ORDER BY 1",
    "params": { "max_key": 3 },
    "limits": { "timeout_ms": 15000 }
  }' | python3 -c 'import sys, json; print(json.load(sys.stdin)["job_id"])')

# 2. Long-poll in a loop until terminal state (SUCCEEDED / FAILED / CANCELLED)
while true; do
  STATUS_JSON=$(curl -fsS -H "Authorization: Bearer $GOOSE_TOKEN" \
    "$GOOSE_CONNECT/api/v1/jobs/$JOB_ID?wait_ms=5000")
  STATE=$(printf '%s' "$STATUS_JSON" | python3 -c 'import sys, json; print(json.load(sys.stdin)["state"])')
  case "$STATE" in
    SUCCEEDED|FAILED|CANCELLED) break ;;
  esac
done

# 3. Fetch lossless NDJSON only on SUCCEEDED (or print the error record on failure)
if [ "$STATE" = "SUCCEEDED" ]; then
  curl -fsS -H "Authorization: Bearer $GOOSE_TOKEN" \
    -H "Accept: application/x-ndjson" \
    "$GOOSE_CONNECT/api/v1/jobs/$JOB_ID/results"
else
  printf '%s\n' "$STATUS_JSON" >&2
  exit 1
fi
```

Need low-latency streaming for large result sets without coordinator materialization? Set `"result_mode": "stream_arrow"` and attach once to `/api/v1/jobs/{id}/results`—GooseDB withholds the Arrow EOS marker until the job's terminal state commits so your client never mistakes a mid-stream failure for a clean end-of-stream.

## 4. Isolate Multi-Tenant & Untrusted Callers Properly

When your app or AI agent executes SQL on behalf of end users:

- **Least-privilege Bearer scopes:** grant read-only tenants strictly `query:read` (omit `query:write`, `workspace:override`, and `cluster:admin`).
- **Per-tenant fair scheduling:** tag each caller with a `tenant` label and `PrincipalQuota` so one heavy customer hits `429` or yields WFQ quanta instead of degrading other users.
- **Trust posture confinement:** on a coordinator, client workspaces always run as `RemoteUntrusted`—host environment variables, local host files, and internal/metadata IPs (SSRF) are unconditionally blocked. In embedded Rust/Python apps opening untrusted project repos, select `UntrustedProject` to confine file reads inside the repo root.
- **Structured error handling:** parse byte-exact `span` ranges from HTTP error responses or `goose_session_last_error_json` to underline the exact offending SQL token in your UI or feed targeted self-correction back to an AI agent.

## Related Guides & Reference

- [Rust & C11 ABI Guide](../embed/c-abi-and-rust.md) · [Python (`pygoose`)](../embed/python.md) · [HTTP, TypeScript & Go SDKs](../embed/sdks.md)
- [HTTP Jobs API, Metrics & Console Reference](../../reference/api/protocols-and-console.md)
- [C11 ABI Reference](../../reference/clients/c-abi.md) · [Security Architecture](../../architecture/security.md)
