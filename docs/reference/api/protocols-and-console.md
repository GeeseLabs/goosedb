---
title: HTTP API & Web Console
description: Reference for GooseDB's stateless HTTP/1.1 /api/v1 control and data planes, SHA-256 verified uploads, result negotiation, Prometheus /metrics, and embedded 4-tab Web Console.
---

# HTTP API & Web Console

`goose serve` exposes an HTTP/1.1 query, jobs, and uploads API (`/api/v1/*`), a Prometheus `/metrics` endpoint, health probes (`/healthz`, `/readyz`), and an air-gapped single-file Web Console (`SQL ⌘1`, `Jobs ⌘2`, `Cluster ⌘3`, `Profile ⌘4`).

## 3-Request Quickstart

Add `-H "Authorization: Bearer $GOOSE_TOKEN"` when client authentication is enabled:

```sh
base=${GOOSE_CONNECT:-http://127.0.0.1:8080}

# 1. Service manifest & active limits
curl -fsS "$base/api/v1"

# 2. Ephemeral catalog discovery over read-only system.* views
curl -fsS "$base/api/v1/query" -H 'Content-Type: application/json' \
  -d '{"sql":"SELECT catalog_name, schema_name, table_name, format FROM system.tables ORDER BY 1, 2, 3","ephemeral":true}'

# 3. Parameterized analytical SQL query
curl -fsS "$base/api/v1/query" -H 'Content-Type: application/json' \
  -d '{"sql":"SELECT r_name FROM sample.tpch.region ORDER BY 1 LIMIT $n","params":{"n":3}}'
```

## Route Inventory & Required Scopes

Each connection enforces a `15 s` socket I/O timeout, `64 KiB` header cap, and `16 MiB` JSON body cap (streaming `POST /api/v1/uploads` accepts up to `4 GiB` with scratch or shared state storage). JSON `POST` and `PATCH` routes require `Content-Type: application/json` (`415` otherwise). Foreign browser `Origin` headers and mismatched loopback `Host` headers return `403`.

| Method & Path | Required Scope / Auth | Purpose |
| --- | --- | --- |
| `GET /`, `GET /index.html`, `GET /favicon.ico` | Unauthenticated (`GET /` with `Accept: application/json` uses manifest auth) | Serves the single-file HTML Web Console (`crates/goose-control/assets/console.html`). |
| `GET /healthz` | Unauthenticated | Liveness probe: `{"status":"ok","draining":bool}`. |
| `GET /readyz` | Unauthenticated | Readiness probe: `200` (`"ok"`) when accepting work, `503` (`"draining"`) during `SIGTERM` drain. |
| `GET /metrics` | `metrics:read` or `cluster:admin` | Prometheus text exposition (`0.0.4`). |
| `GET /api/v1` | `query:read`, `query:maintain`, `query:write`, or `cluster:admin` | Service manifest (`service`, `version`, `dialect`, `read_only`, `dry_run`, `endpoints`, `limits`). |
| `POST /api/v1/query` | `query:read`, `query:maintain`, or `query:write` | Plan preview (`dry_run: true`), synchronous inline JSON query (`200`), or bounded short-poll handoff (`202`). |
| `POST /api/v1/jobs` | `query:read`, `query:maintain`, or `query:write` | Submit an async or streaming job; returns `200` / `202` `JobRecord` metadata (never inline rows). |
| `GET /api/v1/jobs` | `query:read`, `query:maintain`, `query:write`, or `cluster:admin` | Cursor-paginated job history (`?state=...&limit=50&cursor=...`; `?include_internal=true` includes `ephemeral` jobs). Scoped to caller `owner_subject` unless `cluster:admin`. |
| `GET /api/v1/jobs/{id}` | `query:read`, `query:maintain`, `query:write`, or `cluster:admin` | Fetch or long-poll (`?wait_ms=0..5000`) a job's `JobRecord` (`404` across non-admin callers). |
| `DELETE /api/v1/jobs/{id}` | `query:read`, `query:maintain`, `query:write`, or `cluster:admin` | Idempotently cancel a running or queued job and return its updated `JobRecord`. |
| `GET /api/v1/jobs/{id}/results` | `query:read`, `query:maintain`, `query:write`, or `cluster:admin` | Stream a live cursor or paginate materialized results (`?offset=0&limit=100` or `?chunk=0`) in the `Accept`-negotiated format. |
| `GET /api/v1/jobs/{id}/profile` | `query:read`, `query:maintain`, `query:write`, or `cluster:admin` | Download the job's [`goose-profile-v1`](../profile-format.md) `.gprof.jsonl` profile (`?redacted=true&max_bytes=...`). |
| `POST /api/v1/uploads?format=<fmt>` | `query:write` (`403` on read-only servers) | Stream-stage a client file (`parquet`, `arrow`, `csv`, `tsv`, `json`, `jsonl`, `ndjson`, `goose`) with optional `X-Content-SHA256` check (`201 Created`). |
| `DELETE /api/v1/uploads/{id}` | `query:write` | Release a staged upload handle (`upl_...`). |
| `GET /api/v1/cluster` | `cluster:admin` | Coordinator posture, worker inventory, cluster metrics, and L1/L2 object cache statistics. |
| `POST /api/v1/cluster/reload` | `cluster:admin` | Atomically reload the server `Goosefile.toml` and credentials (`{}` or empty body). |
| `GET /api/v1/workers/{id}` | `cluster:admin` | Inspect worker slot occupancy, WFQ drivers, and event log (`?after=<seq>`). |
| `PATCH /api/v1/workers/{id}` | `cluster:admin` | Drain or undrain a worker (`{"state":"draining","generation":"..."}`). |
| `/api/v1/internal/worker/*` | `--cluster-token-file` only | Internal worker bootstrap, registration, WebSocket `/channel`, heartbeat, and drain RPCs (client tokens and `Origin` headers rejected). |

Catalog discovery uses SQL over [`system.*` views](../sql/system-views.md) and [`iceberg_*` functions](../sql/functions.md#iceberg-integration-table-functions) submitted to `POST /api/v1/query` with `"ephemeral": true` (there are no separate `/api/v1/tables*` REST endpoints).

## Submission Contract (`POST /api/v1/query` & `POST /api/v1/jobs`)

Both endpoints validate against the same strict request schema (`deny_unknown_fields`):

| Field | Type | Description |
| --- | --- | --- |
| `sql` | `string` (required) | Single SQL statement or semicolon-separated script. Non-transactional scripts allow multiple read-only statements or **at most one** mutating DDL/DML statement (`400 invalid_sql` if `>= 2` writes). Stateless serve mode rejects `TEMP TABLE` DDL and imperative `ATTACH`/`DETACH`/`USE`/`SET`. |
| `params` | `object` | Named `$param` bindings: JSON scalars (`null`, `bool`, integer, finite float, string) or explicit typed objects `{"type":"DECIMAL(18,4)"\|"DATE"\|"TIMESTAMPTZ"\|"BINARY"\|"FLOAT"\|"DOUBLE"\|"INT64"\|"UINT64","value":...}`. |
| `inputs` | `Record<string, string>` | Maps SQL relation aliases to retained `<job_id>` results or staged `"upload:upl_..."` handles (requires matching `X-Goose-Coordinator-Id` or `X-Goose-State-Id`). |
| `dry_run` | `bool` (default `false`) | Validates permissions, binds types, and plans every statement without executing SQL or creating a job. Returns `{ dry_run: true, schema, read_only, estimated_scan_bytes, estimated_rows, plan_summary }`. |
| `ephemeral` | `bool` (default `false`) | Read-only helper flag (`400` on writes): omits the job from default `GET /api/v1/jobs` listings and isolates its output in an ephemeral cache partition. |
| `read_only` | `bool` (default `false`) | Rejects mutating statements for this request even if the caller holds `query:write`. |
| `write_origin` | `"adhoc" \| "override" \| {"managed": "<owner>"}` | Defaults to `"adhoc"` and echoes on `JobRecord.write_origin`. `{"managed":"<owner>"}` requires `query:write` (or `query:maintain` for statement-level `OPTIMIZE`) with role `managed-writer:<owner>` (or `cluster:admin`) to create, mutate, or compact `goose.managed_by`-fenced tables/views. `"override"` requires authenticated `cluster:admin`. |
| `limits` | `{ timeout_ms?, memory_limit?, max_scan_bytes?, max_inflight_reads? }` | Per-job resource caps clamped to `min(server_default, principal_quota, request_limit, X-Goose-Timeout-Ms)`. |
| `stage_execution_mode` | `"auto" \| "interactive" \| "batch"` | Per-job distributed execution mode override. |
| `result_mode` | `"auto" \| "stream" \| "spill_parquet"` | `/api/v1/jobs` result delivery (`"stream"` requires a single read-only statement; `"stream_arrow"` accepted as an alias). |
| `workspace` | `string \| object` | Per-request `RemoteUntrusted` workspace overlay (requires `workspace:override` scope and a writable server). |
| `wait_ms` | `0..=30000` | On `/api/v1/query`, omitting `wait_ms` waits synchronously up to the effective query timeout; passing `wait_ms` returns `202 Accepted` with a `next` descriptor if still running. On `/api/v1/jobs`, defaults to `1000`. |
| `max_rows` / `include` | `1..=65536` / `["plan","profile"]` | `/api/v1/query` only: first-page inline row cap (default `1,000`, `1 MiB` JSON page budget; follow `next` when `truncated: true`) and optional inline diagnostics. |

### Headers, Affinity & Idempotency

- **`Idempotency-Key`** (header, or `idempotency_key` JSON field): Scoped to `(tenant_id, owner_subject, key)` across the request's SQL, params, workspace digest, `write_origin`, `limits`, `inputs`, `read_only`, and execution/result modes. Replays in-flight or `SUCCEEDED` jobs, allows fresh execution after `FAILED` or `CANCELLED`, propagates `goose.idempotency_key` into Iceberg snapshot summaries for restart-safe deduplication, and returns `409 conflict` (`reason: "idempotency_mismatch"`) if reused with a different payload.
- **`X-Goose-Coordinator-Id` & `X-Goose-State-Id`**: Returned on every job and upload response. Replay `X-Goose-Coordinator-Id` on `inputs`, live stream attaches, and `DELETE /api/v1/uploads/{id}` (`409` on mismatch; completed jobs stored under `--job-store-tier object-store` remain readable across coordinator restarts).
- **`X-Goose-Tenant` & `X-Goose-Timeout-Ms`**: `X-Goose-Tenant` (`1..=128` ASCII `[A-Za-z0-9-_.:@/]`) overrides the caller's tenant when authenticated as `cluster:admin` (or on unauthenticated loopback). `X-Goose-Timeout-Ms` tightens the request deadline in milliseconds.

## Two-Phase Verified Uploads (`/api/v1/uploads`)

1. `POST /api/v1/uploads?format=parquet` (with `Content-Type: application/octet-stream` and optional `X-Content-SHA256: <64-hex>`). Malformed digests return `400`; byte mismatches discard staged data and return `422`. `201 Created` returns `{ upload_id: "upl_...", coordinator_id, format, bytes, sha256, expires_at_ms }`.
2. Submit SQL referencing `"inputs": {"raw": "upload:upl_..."}` with `X-Goose-Coordinator-Id` and a deterministic `idempotency_key` (`upl-<upload_id>`).
3. Call `DELETE /api/v1/uploads/{id}` only after confirming a terminal job state (`SUCCEEDED`, `FAILED`, `CANCELLED`) or a non-retryable `4xx` pre-creation rejection; preserve the upload handle across transient `5xx`, `408`/`429`, or network drops so retries succeed. Unused handles expire after 1 hour.

## Result Negotiation (`/api/v1/jobs/{id}/results`) & Error Envelope

| `Accept` Header | Response Encoding |
| --- | --- |
| `application/vnd.apache.arrow.stream` *(default / `*/*`)* | Lossless Arrow IPC Stream preserving `Decimal128`, `TimestampMicros`, `Date32`, `UInt64`, `Binary`, `Variant`, duplicate column names, and 0-row schemas. |
| `application/x-ndjson` | Streaming NDJSON (`X-Goose-Schema` header carries column types; `Int64`/`UInt64` outside `±(2^53 - 1)` and `Decimal` serialize as exact strings, non-finite floats as `"NaN"`/`"±Infinity"`, `Binary` as hex, duplicate column names suffixed `_2`, `_3`). |
| `application/json` | Paginated JSON page (`?offset=0&limit=100` returning `rows`, `has_more`, `next_offset`, `next`, or `?chunk=0`). |
| `text/csv` / `text/tab-separated-values` | RFC 4180 CSV or escaped TSV. |

All non-2xx `/api/v1/*` responses return a single nested JSON error envelope (`<= 64 KiB`) with redacted URIs and zero internal host paths:

```json
{
  "error": {
    "code": "cas_conflict",
    "category": "conflict",
    "message": "Expected version 42 does not match current version 43",
    "retryable": false,
    "hint": "Refresh target table metadata before retrying.",
    "suggestions": [],
    "next_action": "inspect_target_snapshot"
  }
}
```

## Prometheus `/metrics` & Embedded Web Console

- **`GET /metrics`**: Exposes `goose_build_info`, `goose_draining`, `goose_idle_seconds`, `goose_queries_total`, `goose_slow_queries_total`, `goose_active_queries`, `goose_queued_queries`, `goose_queued_jobs`, `goose_healthy_workers`, `goose_draining_workers`, `goose_spill_bytes_total`, `goose_tenant_*`, `goose_io_queue_*`, `goose_object_read_*`, `goose_object_cache_*`, and `goose_result_cache_*`.
- **Embedded Web Console (`GET /`)**: Zero-external-request browser application with four workspaces:
  - **`SQL (⌘1)`**: Searchable catalog tree (powered by `ephemeral: true` `system.*` and `iceberg_*` queries), `localStorage` multi-tab SQL editor, virtualized `/results` table with sparklines and exports, and inline plan/profile drawers.
  - **`Jobs (⌘2)`**: Cursor-paginated job list with state filters, `write_origin` attribution badges, live progress, cancellation, and result/profile inspection.
  - **`Cluster (⌘3)`**: Server posture bar, live `POST /api/v1/cluster/reload` trigger, worker drain controls and slot drawers, and L1/L2 cache hit ratios.
  - **`Profile (⌘4)`**: Interactive `goose-profile-v1` player for live jobs and dropped local `.gprof.jsonl` files (operator DAG, dataflow replay, thread CPU heatmap, swimlanes, plans, and side-by-side diff).
