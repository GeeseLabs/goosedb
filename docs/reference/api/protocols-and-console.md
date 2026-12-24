---
description: Discover tables and functions, preview SQL with dry_run, and follow HTTP query results through jobs and paginated JSON.
---

# Protocols, Metrics & Web Console

`goose serve` exposes an HTTP/1.1 query and jobs API, a Prometheus `/metrics` endpoint, and a self-contained single-file Web Console (`SQL ⌘1`, `Jobs ⌘2`, `Cluster ⌘3`, `Profile ⌘4`).

**Quick Jump:** [3-Request Quickstart](#_3-request-agent-quickstart) · [HTTP API (`/api/v1/jobs`)](#http-api-api-v1-jobs-control-data-planes) · [Job Control & Streaming](#job-control-guarantees) · [Prometheus `/metrics`](#prometheus-metrics) · [Embedded Web Console](#embedded-web-console)

## 3-request agent quickstart

Use a running coordinator. If it requires authentication, add `-H "Authorization: Bearer $GOOSE_TOKEN"` to each request.

```sh
base=${GOOSE_CONNECT:-http://127.0.0.1:8080}
curl -sS "$base/api/v1"
curl -sS "$base/api/v1/tables"
curl -sS "$base/api/v1/query" -H 'Content-Type: application/json' \
  -d '{"sql":"SELECT r_name FROM sample.tpch.region ORDER BY 1 LIMIT $n","params":{"n":3}}'
```

### Discover the coordinator and its data

`GET /api/v1` returns the same manifest as `GET /` with `Accept: application/json`. The root serves the console unless the client prefers JSON to HTML. The manifest identifies the `service` and `version`. It reports the SQL `dialect`, server `read_only` policy, `dry_run` support, and available `endpoints`. Check `limits` for the default timeout, scan budget and page size.

The following routes require `query:read`. Use names from the index and URL-encode the name as one path segment.

| GET route | Response |
| --- | --- |
| `/api/v1/tables` | `schemas` maps catalog → schema → qualified table names. The response also includes `tables` and `catalogs`. |
| `/api/v1/tables/{name}` | Use `sample.telemetry.events` or `telemetry.events` in the current or implicit catalog. Encode unit separators in nested namespaces as `%1F`. The response includes `table`, top-level maintenance fields, `columns`, `estimated_rows` and `estimated_bytes`. |
| `/api/v1/tables/{name}/sample` | Returns column names, types, row arrays and `sampled_rows`. The default `limit` is 5, clamped to 1–50. |
| `/api/v1/functions?search=count&offset=0&limit=20` | Case-insensitive name search returns `functions` with kinds and signatures. Advance `offset` by the number returned while `has_more` is true. The default limit is 100, capped at 500. |

A `VARIANT` column may include `observed_paths`, a path-to-type map inferred from at most 64 rows within a one-second sampling budget. Each column reports at most 64 paths up to six levels deep. Missing paths can still occur in other rows.

### Submit or preview SQL

Send JSON to `POST /api/v1/query`. Only `sql` is required. The coordinator checks the entire script for read and write permissions before execution.

| Input | Meaning |
| --- | --- |
| `sql`, `params` | One statement or a semicolon-separated script and an optional object of scalar values for named parameters such as `$n`. |
| `max_rows` | First-page row limit, default 1,000, clamped to 1–65,536. Use SQL `LIMIT` to bound the result itself. |
| `wait_ms` | Wait up to 5,000 ms by default, capped at 30,000 ms and the applicable timeout. Zero requests immediate handoff if still running. |
| `workspace` | Per-request workspace text or object. Non-empty overrides require `workspace:override` and a writable coordinator. |
| `limits` | Job limits for `timeout_ms`, `max_scan_bytes`, `memory_limit` and `max_inflight_reads`. The shortest timeout wins, including `X-Goose-Timeout-Ms`. |
| `include` | Optionally request `["plan","profile"]` on inline results. |
| `dry_run` | Defaults to false. Set true to plan every statement without executing SQL, publishing writes or creating a job. |

- **200 preview** returns `dry_run: true` and a `read_only` flag for the whole script. Each `schema` entry gives a column name and SQL type, for example `{"name":"n","type":"BIGINT"}`. The schema, `plan_summary` and `estimated_rows` describe the last statement. `estimated_scan_bytes` covers the script. Unknown estimates are null. Planning may read metadata. For `PIVOT`, list the output values explicitly if discovering them would require execution.
- **200 inline** returns `job_id`, `state`, parallel `columns` and `types` arrays, row arrays in `rows` and execution `stats`. `stats.result_cache_hit` is true when the rows came from the [coordinator result cache](../../guide/caching-and-spill.md#coordinator-result-cache); job records carry the same field. The first page has a 1 MiB JSON budget. An oversized first row or metadata can exceed it. If `truncated` is true, follow `next` for the first omitted row.
- **202 accepted** returns `job_id`, `state` and a `next` poll link. Wait for the indicated `wait_ms` before polling. On success the link points to results. On failure or cancellation inspect the job error. Keep authorization and replay the supplied method, relative URL, headers and any body on the same coordinator.
- **Errors** use one unified structured `error` envelope across `/api/v1/query`, `/api/v1/jobs`, and failed job records (`error_envelope`), containing `code`, `message`, `retryable`, `hint` (and `next_action`), with optional `span`, `suggestions`, and redacted `detail` (internal Rust source file locations are never returned to clients). Invalid SQL or request bodies return 400 and denied access returns 403. Wrong methods on `/`, `/api/v1` and `/api/v1/query` return 405 with an `Allow` header.

## HTTP API (`/api/v1/jobs` Control & Data Planes)

Separate client and worker connection limits protect worker registration and tunnel setup. Each defaults to one eighth of the open file limit, clamped to 8–512, or 256 when the limit is unknown. Each connection enforces a `15 s` I/O timeout, `64 KiB` header limit, and `16 MiB` request body limit. JSON `POST`/`PATCH`/`PUT` routes require `Content-Type: application/json` (`415`). Duplicate critical HTTP headers return `400`, and foreign `Origin` headers or DNS-rebinding loopback `Host` headers return `403`.

When client authentication is enabled, `/api/v1/*` and `/metrics` require `Authorization: Bearer <token>` (`401` with `WWW-Authenticate: Bearer`, or `403` on missing scope). Internal worker routes use separate cluster credentials. Overriding `X-Goose-Tenant` (`1..=128` ASCII `[A-Za-z0-9-_.:@/]`) requires `cluster:admin` (`403` otherwise); unauthenticated loopback or `--insecure-no-auth` coordinators honor `X-Goose-Tenant` directly.

For access to a specific job or a submission with `inputs`, send the original `X-Goose-Coordinator-Id` header. With an object-store job tier, the `X-Goose-State-Id` value from any earlier response is also accepted there and survives coordinator restarts. A mismatched scope returns HTTP 409, except for status and result reads of terminal jobs in the object store. A submission can bind previously materialized results with `"inputs":{"prior":"job_01ARZ3NDEKTSV4RRFFQ69G5FAV"}`. Job ownership, availability, row limits and byte limits apply.

A job's `progress.pool_wait_ms` includes time waiting for worker slots across attempts. The CLI and Python use these job endpoints without requiring access to cluster metrics.

After dispatch, `progress.routing_reason` describes the decision.

| Value | Meaning |
| --- | --- |
| `warm_lease`, `pool_lease` | The static pool granted healthy workers immediately or through the admission queue. |
| `below_threshold`, `local_cost` | A small scan or estimated execution cost favored the coordinator. |
| `local_only` | No healthy workers were registered or the plan could only run on the coordinator. |
| `automatic`, `direct`, `sample_load`, `explain` | Routing without a pool, a direct statement, sample loading or a plan preview. |

| Method & Route | Plane | Scope / Auth | Purpose |
| --- | --- | --- | --- |
| `GET /`, `GET /index.html` | Ops | Unauthenticated | Embedded Web Console single-file HTML bundle |
| `GET /api/v1`, `GET /` with JSON preferred | Introspection | `query:read` / `query:write` / `cluster:admin` | Discovery manifest |
| `POST /api/v1/query` | Control and data | `query:read` / `query:write` | Preview SQL (`dry_run`), return rows inline or hand off to a job; shares the submission schema with `/api/v1/jobs` (`read_only`, `inputs`, typed `params`, strict `limits`, `wait_ms` up to `30000`, `Idempotency-Key` header) |
| `GET /healthz` | Ops | Unauthenticated | Liveness probe (`{"status":"ok","draining":bool}`) |
| `GET /readyz` | Ops | Unauthenticated | Readiness probe (`200` ready, `503` draining) |
| `GET /metrics` | Ops | `cluster:admin` | Prometheus text exposition (`0.0.4`) |
| `POST /api/v1/jobs` | Control | `query:read` / `query:write` | Submit semicolon-separated pure SQL statements (or a single read-only statement when `result_mode` is `"stream"`, with `"stream_arrow"` accepted as a compatibility alias; also supports `dry_run: true`) with optional `workspace`, strict `limits`, `wait_ms` (`0..=30000`, default `1000`), and `Idempotency-Key` header (`idempotency_key` body field accepted as a compatibility alias); returns `200`/`202` job metadata JSON (never inline rows) |
| `GET /api/v1/jobs` | Control | `query:read` / `query:write` / `cluster:admin` | List caller's own job history and profiles (`?state=...&limit=50`). Administrators can list jobs across callers |
| `GET /api/v1/jobs/{id}` | Control | `query:read` / `query:write` / `cluster:admin` | Long-poll caller's own job state, progress, schema, and chunk manifest (`?wait_ms=0..5000`; `404` across callers) |
| `GET /api/v1/jobs/{id}/results` | Data | `query:read` / `query:write` / `cluster:admin` | Read a live cursor or page a completed result for caller's own job using zero-based `offset` or `chunk` and optional `limit`; select format via `Accept` |
| `GET /api/v1/jobs/{id}/profile` | Control | `query:read` / `query:write` / `cluster:admin` | Download a `goose-profile-v1` (`.gprof.jsonl`) execution profile (`?redacted=true` strips SQL/plans; `?max_bytes=` caps size up to 64 MiB) |
| `POST /api/v1/jobs/{id}/results` | Data | Same as GET | Filter, sort and page a materialized result |
| `POST /api/v1/jobs/{id}/column-stats` | Data | Same as results | Send `{}` for all rows or supply `filters`. An optional `sort` does not affect statistics |
| `DELETE /api/v1/jobs/{id}` | Control | `query:read` / `query:write` / `cluster:admin` | Idempotently cancel caller's own job |
| `GET /api/v1/workspace` | Admin | `cluster:admin` | Read the coordinator's server `Goosefile.toml` with inline secrets redacted, returning `editable`, `digest`, `has_auth_section`, and `read_only` |
| `PUT /api/v1/workspace` | Admin | `cluster:admin` | Validate (`?dry_run=true`) or atomically write-and-reload `Goosefile.toml` with optimistic `expected_digest` lock (`409` on drift, `403` when read-only) |
| `POST /api/v1/workspaces/validate` | Control | `workspace:override` for non-empty input | Check workspace text or an object without applying it. Text also returns a plan and formatted source |
| `GET /api/v1/tables` | Introspection | `query:read` | Baseline catalog and mount listing (`"default"` root schema, optional `?workspace=` query parameter; GET bodies are rejected) |
| `GET /api/v1/tables/{name}` | Introspection | `query:read` | Catalog details in `table` plus file counts, small files (`< 16 MiB`), deletes, snapshots, compaction check |
| `GET /api/v1/tables/{name}/sample`, `GET /api/v1/functions` | Introspection | `query:read` | Sample rows (`?limit=1..50`, optional `?workspace=` query parameter; GET bodies are rejected) or search function signatures |
| `GET /api/v1/notebooks`, `GET /api/v1/notebooks/{name}` | Console | `notebook:read` | List or read saved SQL Studio notebooks |
| `PUT /api/v1/notebooks/{name}`, `DELETE /api/v1/notebooks/{name}` | Console | `notebook:write` (or same-origin local browser) | Save or delete a SQL Studio notebook; see local `Origin` policy below |
| `POST /api/v1/notebooks/check-versions` | Console | `notebook:read` | Check notebook source versions against the current catalog |
| `POST /api/v1/cluster/reload` | Admin | `cluster:admin` | Reload server workspace and credentials. Send an empty body or JSON `{}` |
| `GET /api/v1/cluster` | Introspection | `cluster:admin` | Worker registrations, sandbox posture, object cache diagnostics (`cache`) and cluster metrics (`metrics`) |
| `GET /api/v1/workers/{id}?after={seq}` | Introspection | `cluster:admin` | Slot occupancy, WFQ drivers and events after an optional sequence number |
| `PATCH /api/v1/workers/{id}` | Admin | `cluster:admin` | Send `{"state":"draining"}` to stop new assignments. Include the observed `generation` to target a specific registration |
| `/api/v1/internal/worker/*` | Internal | Cluster token (`--cluster-token-file`) | Worker bootstrap, registration, WebSocket control channel (`/channel`), heartbeat, internal drain |

All non-2xx HTTP responses across `/api/v1/*` return the single nested JSON error envelope `{"error": {"code": "...", "message": "...", "retryable": bool, ...}}` (including `404` with `code: "not_found"`). Send JSON request bodies with `Content-Type: application/json`. Browser writes require a matching or explicitly allowed origin. Worker updates accept a generation as an unsigned integer or the decimal string from the cluster snapshot. A stale generation returns HTTP 404. Unsupported states return HTTP 400 with `invalid_request`.

The cluster response groups coordinator and worker cache statistics under `cache`. The `metrics` object reports healthy and draining workers, active and queued queries, idle time, and total cluster cores.

### Stage a client file for a query

Paths in remote SQL refer to the server. Use `--input` to join a client file or `copy` to create a table from it.

```sh
goose --connect "$URL" --input raw=events.parquet "SELECT count(*) FROM raw"
goose copy events.parquet lake.ns.events --connect "$URL"
goose copy - lake.ns.events --connect "$URL" --append --format csv < more.csv
```

Omit `--connect` and select a local workspace with `-w Goosefile.toml` for a local copy. Creation fails if the destination exists. Use `--overwrite` to replace it or `--append` to insert rows. Stdin defaults to CSV.

Send the raw body to `POST /api/v1/uploads?format=parquet` with a content length or chunked encoding. Formats include `parquet`, `csv`, `tsv`, `json`, `jsonl`, `ndjson`, `goose` and `arrow` (uncompressed IPC stream, up to 128 MiB per decoded batch). HTTP 201 returns `upload_id`, `coordinator_id`, `format`, `bytes` and `expires_at_ms`. Keep the returned `X-Goose-Coordinator-Id` for submissions with `"inputs":{"raw":"upload:upl_..."}` and for `DELETE /api/v1/uploads/{upload_id}`. Python sessions manage these handles with `register` and `unregister`. TypeScript and Go clients expose `upload` and `Upload` respectively.

Creating and deleting uploads require `query:write`. Both operations return HTTP 403 on read-only servers. Uploads belong to the submitting tenant and subject. The per-upload limit (`--max-upload-bytes`) defaults to 4 GiB with scratch or shared state storage and to the inline result limit in memory. Notebook result limits apply only to job references. Shared storage enables distributed Parquet scans.

Handles expire after one hour or on coordinator restart. Running jobs retain their inputs through completion. The CLI releases uploads after use and leaves detached submissions to expire. Configure object lifecycle cleanup under the state root's `uploads/` prefix for objects left by a crash, allowing enough time for the longest running job after handle expiry.

### Job Control Guarantees

Treat `job_id` as an opaque string. The coordinator generates a `job_` prefix followed by a 26-character ULID. Pass the complete ID back unchanged, including in the `inputs` map.

`GET /api/v1/jobs` lists records in descending ID order. For example, start with `?limit=20`. Pass the returned `next_cursor` as `cursor` on the next request to read strictly older IDs. Keep the same filters and stop at a null cursor. Job `total_count` includes all matching jobs before pagination. A zero job limit returns counts and a null cursor.

The response field `listing_scope` is `"memory"` for the in-memory store or `"hot_cache"` for the object store. In the latter case, both rows and counts cover only cached jobs. After a restart, use `GET /api/v1/jobs/{id}` to retrieve a retained job by ID.

Treat worker `instance_id`, job `progress.distributed_execution_id` and `progress.fragment_attempts[].attempt` as opaque decimal strings. Converting them to a JavaScript number can lose precision.

- **Multi-statement scripts vs. live streaming**: `POST /api/v1/jobs` executes semicolon-separated pure SQL scripts sequentially and returns the final statement's result. The coordinator verifies write scopes across the entire script before executing any statement. Setting `"result_mode": "stream"` (or compatibility alias `"stream_arrow"`) requires a single read-only SQL statement; wire format is negotiated via the `Accept` header on `/results`. Empty inputs, imperative session commands (`ATTACH`, `DETACH`, `USE`, `SET`), and `TEMP TABLE` DDL are rejected.
- **Request fields & quotas**:
  - Unknown submission fields and unknown `limits` fields are rejected with HTTP 400. `/api/v1/query` and `/api/v1/jobs` share the same submission schema (`sql`, `dry_run`, `params`, `write_origin`, `read_only`, `inputs`, `wait_ms`, `stage_execution_mode`, `result_mode`, `workspace`, `limits`), with optional `max_rows`/`include` on `/api/v1/query`. Omit `write_origin` for ad hoc writes; a managed origin such as `{"managed":"team"}` requires `query:write` and `managed-writer:team` (or `cluster:admin`), and `"override"` requires `cluster:admin`.
  - `params` accepts JSON scalar shorthands as well as explicit typed objects `{"type":"DATE"|"TIMESTAMP"|"TIMESTAMPTZ"|"DECIMAL"|"DECIMAL(p,s)"|"DOUBLE"|"FLOAT"|"INT64"|"UINT64"|"BINARY"|...,"value":"..."}` (invalid type or value returns 400).
  - With table policies enabled, direct remote URIs must lie under a configured mount.
  - `limits` accepts `timeout_ms`, `memory_limit`, `max_scan_bytes`, and `max_inflight_reads` (unknown keys return 400).
  - Supplying a non-empty `workspace` overlay requires `workspace:override`, applies ephemerally in memory for that single job, and never persists credentials. Oversized materialized results require scratch or object storage. Attach to live results within 30 seconds of submission to avoid cancellation.
  - Resource limits clamp to `min(server_default, principal_cap, request_limit)`; exceeding `max_concurrency` returns `429` (`quota_exceeded`, `Retry-After: 1`).
- **Idempotency & response envelope**:
  - Use the `Idempotency-Key` HTTP header (body `idempotency_key` is accepted as a compatibility alias; conflicting header and body values return 400). Within a tenant and subject, the key binds the SQL, parameters, workspace digest, write origin, limits, inputs, `read_only`, stage execution mode and normalized result mode. HTTP 409 with `error.code: "conflict"` distinguishes changed payloads (`error.reason: "idempotency_mismatch"`) from coordinator or state scope mismatches (`"state_id_mismatch"`). Conditional write conflicts use `"cas_conflict"` for both code and reason.
  - While the binding is retained, matching retries return the original job for in-flight work, successes and recovered interruptions. A failure or cancellation recorded by the live coordinator allows a new job ID on retry. Prior attempts remain available by ID subject to retention.
  - The object store records every job before execution, including jobs without a key. On first lookup after takeover, unfinished jobs and bindings with missing records return `FAILED` with `error_code: "transport"` and `recovered_interrupted: true`. Check target snapshots and other write destinations before using a fresh key to rerun the SQL. Reconcile uncertain commit outcomes before any retry.
  - Responses set `X-Goose-Coordinator-Id` and include `owner_subject`, `tenant_id`, output `schema`, live `progress` counters (`phase`, stages, splits, `rows_scanned`, `bytes_scanned`, `estimated_scan_bytes`, `spilled_bytes`, `active_workers`), and terminal `result` metadata (`total_rows`, `total_bytes`, `chunk_count`, `preferred_chunk_rows: 65536`, `expires_at_ms`).
- **Persisted views & catalog freshness**:
  - Persisted Iceberg views (`CREATE [OR REPLACE] VIEW`, `DROP VIEW`) execute as `SECURITY INVOKER` with live query type binding. Neither `SHOW VIEWS` (`catalog`, `namespace`, `view_name`) nor `GET /api/v1/tables` exposes raw view SQL definitions.
  - Every read and write statement validates mounted Iceberg catalog pointers once per statement per table (without listing `metadata/`), discovering externally created tables and views lazily and failing closed when both a table and a view share the same name.

### Deadlines and cancellation

The execution budget covers preflight, queuing, execution and publication. The shortest applicable timeout wins, including `X-Goose-Timeout-Ms`. A zero budget expires immediately. A long poll that reaches `wait_ms` returns the current job without stopping execution.

| Cause | Terminal state | `error_code` | Direct HTTP error |
| --- | --- | --- | --- |
| Execution deadline exhausted | `FAILED` | `timeout` | 504 |
| User cancellation or unattached live stream | `CANCELLED` | `cancelled` | 409 |

A terminal job record arrives with HTTP 200. Inspect its state and error code. Direct errors, including failures before a live result stream opens, use the status in the table. A timeout belongs to the resource category and is non-retryable.

### Data-Plane Negotiation (`/results`)

The default materialized result mode and `spill_parquet` allow repeated paged reads after `SUCCEEDED`. Pending jobs return `409`, expired results return `410`, unknown jobs or chunks return `404`, and unsupported `Accept` media types return `406` (`Vary: Accept`).

For single-statement read-only streaming, submit `"result_mode": "stream"` (or `"stream_arrow"` for compatibility) and immediately request `GET /api/v1/jobs/{id}/results?wait_ms=5000` on the same coordinator (`X-Goose-Coordinator-Id`) with the desired `Accept` media type (for example `application/vnd.apache.arrow.stream` or `application/x-ndjson`). Repeat while `202` JSON records indicate the first batch is pending; once `200` arrives, one reader streams the response body with backpressure. Closing the stream early cancels the job, and re-reading a consumed live cursor returns `410`. In `pygoose`, `RemoteSession.sql()` uses streaming automatically while `submit()` retains results for repeated reads.

| `Accept` Header | Format & Lossless Types |
| --- | --- |
| `application/vnd.apache.arrow.stream` (default / `*/*`) | Arrow IPC Stream preserving `Decimal`, `TimestampMicros`, `Date32`, `UInt64`, `Binary`, `goose.variant_json`, duplicate names, and 0-row schemas |
| `application/x-ndjson` | Streaming NDJSON; `Int64`/`UInt64` beyond `±(2^53 - 1)` and `Decimal` as decimal strings, `Binary` as hex (duplicate column names append `_2`, `_3`, ... skipping collisions) |
| `text/csv` / `text/tab-separated-values` | RFC 4180 CSV or escaped TSV |
| `application/json` | `{ chunk_index, chunk_count, row_count, rows: [[...], ...] }` using the same lossless decimal/hex encoding |

For JSON pages, send `Accept: application/json` on `GET /api/v1/jobs/{id}/results?offset=0&limit=100`. While `has_more` is true, `next_offset` identifies the first unread row and `next` gives the request. For filtered or sorted reads, POST to the same path with `filters` or `sort` in the JSON body. Replay the returned POST link including its body to preserve the view. The final page has `has_more: false`, a null `next_offset` and no link.

### Conditional notebook updates

Notebook `GET` and `PUT` responses include the same quoted content hash in the `ETag` header and the JSON `etag` field. Send that value unchanged in `If-Match` when saving or deleting the notebook. A stale tag or a missing file returns HTTP 412 and leaves the notebook unchanged. Omitting the header or sending `*` skips the version check.

### Authorization and reload

The seven scopes are independent. Writes that read tables require both query scopes. Read-only servers block SQL writes, upload creation and deletion, notebook mutations, workspace edits and non-empty workspace overlays. Job visibility and cancellation follow `owner_subject` unless the caller has administrator access. Tenant labels control fair scheduling and metrics. Data access depends on server `[access]` / `policies.d/*.toml` catalog policies (`allow_roles` and `write_roles`), the configured `TableAuthorizer` and downstream catalog delegation.

Table samples require `TableAccess::Select` in addition to metadata access. With only `TableAccess::Show`, table descriptions omit variant paths inferred from rows.

The reload endpoint applies the usual Origin and Host checks. Success returns HTTP 200 with counts such as `{"reloaded":true,"mounts":2,"static_tokens":3,"cluster_tokens":2}`. Invalid configuration returns 400 and retains the active generation. An embedded coordinator without a reload callback returns 409.

Unix `SIGHUP` invokes the same reload. For dual-key rotation, supply one key per line in `--cluster-token-file` or use the ordered TOML list `[auth].cluster_token_files`. The first key is primary. See [rotation steps](../../guide/cluster/security-and-deployment.md#rotate-cluster-keys-and-reload-configuration).

### Unauthenticated Local Notebook Writes (`Origin` Policy)

In unauthenticated loopback mode, `PUT /api/v1/notebooks/{name}` and `DELETE /api/v1/notebooks/{name}` require a browser same-origin `Origin` header matching `Host` (plus `Sec-Fetch-Site: same-origin` when present) and reject DNS-rebinding `Host` mismatches. This prevents external web pages from mutating local notebooks via cross-origin requests.

Automation scripts or `curl` callers without a browser `Origin` header should start `goose serve` with client authentication enabled (`--token`, `--token-file`, or OIDC granting `notebook:write`) and send `Authorization: Bearer <token>`.

## Prometheus `/metrics`

`GET /metrics` (`cluster:admin`) exposes Prometheus text format (`0.0.4`) across five metric families:

- **Build & lifecycle**: `goose_build_info`, `goose_draining`, and `goose_idle_seconds`.
- **Query & job throughput**: `goose_queries_total`, `goose_active_queries`, `goose_queued_queries`, and `goose_queued_jobs`.
- **Worker pool**: `goose_healthy_workers` and `goose_draining_workers`.
- **Memory, spill & WFQ**: `goose_spill_bytes_total` and `goose_tenant_*` fairness counters.
- **Storage & cache**: `goose_io_queue_*`, `goose_object_read_*`, `goose_object_cache_*` L1/L2 counters, `goose_result_cache_hits_total`, `goose_result_cache_misses_total`, and `goose_result_cache_bytes`.

## Embedded Web Console

`GET /` serves a self-contained air-gapped HTML bundle (`crates/goose-control/assets/console.html`) with zero external network requests, `Paper` / `Slate` / `Dark` themes, `Cmd/Ctrl+K` navigation, configurable auto-refresh (`Off` to `30s`), posture awareness (`sandbox.read_only`, `job_store_tier`, `notebooks_enabled`), actionable error guidance, and an in-memory/`sessionStorage` Bearer token unlock modal. Legacy `#overview`, `#sources`, and `#cache` hash routes redirect automatically.

| Workspace | Capabilities |
| --- | --- |
| **SQL** *(default)* |<ul><li>Collapsible left sidebar with the searchable Catalog/Mount tree (schema, samples, maintenance stats) and `.goose.sql` Notebooks (`notebooks_enabled=false` hides Notebooks automatically).</li><li>Multi-tab CodeMirror SQL editor with `Cmd/Ctrl+Enter` execution, live catalog autocomplete, Goosefile Workspace drawer (`Check`, `Plan`, `Format` via `POST /api/v1/workspaces/validate`), and read-only guardrails (`--read-only` hides write actions and workspace overrides).</li><li>Viewport-windowed `/results` grid with column distribution sparklines, CSV/JSONL/TSV/JSON exports, and on-demand execution profile / optimizer trace drawers (plus offline profile HTML export).</li></ul> |
| **Jobs** | State-filtered cursor-paginated job history (`QUEUED` through `CANCELLED`), live progress counters, cancellation, paged result viewer, and profile links (scoped to caller `owner_subject` unless `cluster:admin`). |
| **Cluster** | Unified coordinator posture bar (`Read-Only`, `Job Store`, limits, online redacted `Goosefile.toml` preview/edit, and live reload via `POST /api/v1/cluster/reload`), worker list with graceful drain and slot-arbitration drawer (`GET /api/v1/workers/{id}`), cluster metrics, and L1/L2 object cache hit ratios. |
| **Profile (`⌘4`)** | Unified `goose-profile-v1` playback workspace supporting live jobs (**Open in Profile Player** from Jobs), local `.gprof.jsonl` / `profile.json` drag-and-drop (`Local in browser`), Flow Replay, Thread CPU Heatmap, Operator DAG, Timeline swimlanes, Plans, and side-by-side Diff with explicit `Redacted` / `Compacted` badges. |
