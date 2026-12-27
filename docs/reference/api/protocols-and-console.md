---
description: Discover tables, preview SQL with dry_run, and follow HTTP query results through jobs and paginated JSON.
---

# Protocols, Metrics & Web Console

`goose serve` exposes an HTTP/1.1 query and jobs API, a Prometheus `/metrics` endpoint, and a self-contained single-file Web Console (`SQL ⌘1`, `Jobs ⌘2`, `Cluster ⌘3`, `Profile ⌘4`).

**Quick Jump:** [3-Request Quickstart](#_3-request-agent-quickstart) · [HTTP API (`/api/v1/jobs`)](#http-api-api-v1-jobs-control-data-planes) · [Job Control & Streaming](#job-control-guarantees) · [Prometheus `/metrics`](#prometheus-metrics) · [Embedded Web Console](#embedded-web-console)

## 3-request agent quickstart

Use a running coordinator. If it requires authentication, add `-H "Authorization: Bearer $GOOSE_TOKEN"` to each request.

```sh
base=${GOOSE_CONNECT:-http://127.0.0.1:8080}
curl -sS "$base/api/v1"
curl -sS "$base/api/v1/query" -H 'Content-Type: application/json' \
  -d '{"sql":"SELECT catalog_name, schema_name, table_name, format FROM system.tables ORDER BY 1, 2, 3","ephemeral":true}'
curl -sS "$base/api/v1/query" -H 'Content-Type: application/json' \
  -d '{"sql":"SELECT r_name FROM sample.tpch.region ORDER BY 1 LIMIT $n","params":{"n":3}}'
```

### Discover the coordinator and its data

`GET /api/v1` returns the same manifest as `GET /` with `Accept: application/json`. The root serves the console unless the client prefers JSON to HTML. The manifest identifies the `service` and `version`. It reports the SQL `dialect`, server `read_only` policy, `dry_run` support, and available `endpoints`. Check `limits` for the default timeout, scan budget and page size.

Catalog, schema, table, view, column, property, setting, and function introspection runs as read-only SQL over the built-in [`system.*` views](../sql/dml-and-ddl.md#catalog-introspection-system-views-session-settings) (and ANSI `information_schema.*`) via `POST /api/v1/query` with `"ephemeral": true` (`query:read` scope; hidden from default `GET /api/v1/jobs` listings and isolated from user result caches):

| Introspection need | SQL query over `POST /api/v1/query` (`"ephemeral": true`) |
| --- | --- |
| Catalogs & schemas | `SELECT catalog_name, catalog_type, read_only FROM system.catalogs` · `SELECT catalog_name, schema_name FROM system.schemas` |
| Tables, views & formats | `SELECT catalog_name, schema_name, table_name, table_type, format, read_only FROM system.tables` · `SELECT * FROM system.views` |
| Columns & table properties | `SELECT column_name, data_type, is_nullable FROM system.columns WHERE catalog_name = $cat AND schema_name = $ns AND table_name = $tbl ORDER BY ordinal_position` · `SHOW PROPERTIES FROM lake.sales.orders` |
| Functions & session settings | `SELECT function_name, function_kind, signatures FROM system.functions` · `SELECT * FROM system.settings` |
| Iceberg snapshots, files & compaction health | `SELECT snapshot_id, committed_at, operation, summary FROM iceberg_snapshots('lake.sales.orders')` · `SELECT * FROM iceberg_files('lake.sales.orders')` |

To preview sample rows or profile columns of a table, run SQL through `POST /api/v1/query` or `POST /api/v1/jobs` (for example `SELECT * FROM sample.telemetry.events LIMIT 5` or `SUMMARIZE sample.telemetry.events`).

### Submit or preview SQL

Send JSON to `POST /api/v1/query`. Only `sql` is required. The coordinator checks the entire script for read and write permissions before execution.

| Input | Meaning |
| --- | --- |
| `sql`, `params` | One statement or a semicolon-separated script and an optional object of scalar values for named parameters such as `$n`. |
| `max_rows` | First-page row limit, default 1,000, clamped to 1–65,536. Use SQL `LIMIT` to bound the result itself. |
| `wait_ms` | Omit to wait synchronously up to the effective execution timeout (`limits.timeout_ms` / server default). Pass an explicit `wait_ms` (`0..=30000`) to return `202 Accepted` early if still running; `0` requests immediate handoff. |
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
| `POST /api/v1/query` | Control and data | `query:read` / `query:maintain` / `query:write` | Preview SQL (`dry_run`), return rows inline or hand off to a job; shares the submission schema with `/api/v1/jobs` (`read_only`, `inputs`, typed `params`, strict `limits`, synchronous wait by default or explicit `wait_ms` up to `30000`, `Idempotency-Key` header) |
| `GET /healthz` | Ops | Unauthenticated | Liveness probe (`{"status":"ok","draining":bool}`) |
| `GET /readyz` | Ops | Unauthenticated | Readiness probe (`200` ready, `503` draining) |
| `GET /metrics` | Ops | `metrics:read` / `cluster:admin` | Prometheus text exposition (`0.0.4`) |
| `POST /api/v1/jobs` | Control | `query:read` / `query:maintain` / `query:write` | Submit pure SQL statements (multi-`SELECT` read-only scripts or at most one mutating DML/DDL statement per non-transactional job; single read-only statement when `result_mode` is `"stream"`, with `"stream_arrow"` accepted as a compatibility alias; also supports `dry_run: true` and read-only `ephemeral: true`) with optional `workspace`, strict `limits`, `wait_ms` (`0..=30000`, default `1000`), and `Idempotency-Key` header (`idempotency_key` body field accepted as a compatibility alias); returns `200`/`202` job metadata JSON (never inline rows) |
| `GET /api/v1/jobs` | Control | `query:read` / `query:write` / `cluster:admin` | List caller's own job history and profiles (`?state=...&limit=50`, hiding `ephemeral: true` UI helper jobs unless `?include_internal=true`). Administrators can list jobs across callers |
| `GET /api/v1/jobs/{id}` | Control | `query:read` / `query:write` / `cluster:admin` | Long-poll caller's own job state, progress, schema, `write_origin`, and chunk manifest (`?wait_ms=0..5000`; `404` across callers) |
| `GET /api/v1/jobs/{id}/results` | Data | `query:read` / `query:write` / `cluster:admin` | Read a live cursor or page a completed result for caller's own job using zero-based `offset` or `chunk` and optional `limit`; select format via `Accept` |
| `GET /api/v1/jobs/{id}/profile` | Control | `query:read` / `query:write` / `cluster:admin` | Download a `goose-profile-v1` (`.gprof.jsonl`) execution profile (`?redacted=true` strips SQL/plans; `?max_bytes=` caps size up to 64 MiB) |
| `DELETE /api/v1/jobs/{id}` | Control | `query:read` / `query:write` / `cluster:admin` | Idempotently cancel caller's own job |
| `POST /api/v1/uploads?format=...` | Data | `query:write` | Stage a client file upload with streaming SHA-256 verification (`X-Content-SHA256` optional, returns `201 Created` with `upload_id`, `coordinator_id`, `sha256`, `bytes`, `expires_at_ms`) |
| `DELETE /api/v1/uploads/{id}` | Data | `query:write` | Release a staged upload handle after the consuming job reaches a terminal state |
| `POST /api/v1/cluster/reload` | Admin | `cluster:admin` | Reload declarative server `Goosefile.toml` workspace and credentials from disk or remote object storage. Send an empty body or JSON `{}` |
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
goose copy - lake.ns.events --connect "$URL" --append --from-format csv < more.csv
```

Omit `--connect` and select a local workspace with `-w Goosefile.toml` for a local copy. Creation fails if the destination exists. Use `--overwrite` to replace it or `--append` to insert rows. Stdin defaults to CSV.

Send the raw body to `POST /api/v1/uploads?format=parquet` with a content length or chunked encoding. Formats include `parquet`, `csv`, `tsv`, `json`, `jsonl`, `ndjson`, `goose` and `arrow` (uncompressed IPC stream, up to 128 MiB per decoded batch). Optionally send `X-Content-SHA256: <64-hex>` to verify end-to-end integrity before publication (malformed headers return `400`, digest mismatches discard the staged data and return `422`). HTTP 201 returns `upload_id`, `coordinator_id`, `format`, `bytes`, `sha256` and `expires_at_ms`. Keep the returned `X-Goose-Coordinator-Id` for submissions with `"inputs":{"raw":"upload:upl_..."}` and for `DELETE /api/v1/uploads/{upload_id}`. Python sessions manage these handles with `register` and `unregister`. TypeScript and Go clients expose `upload` and `Upload` respectively.

Creating and deleting uploads require `query:write`. Both operations return HTTP 403 on read-only servers. Uploads belong to the submitting tenant and subject. The per-upload limit (`--max-upload-bytes`) defaults to 4 GiB with scratch or shared state storage and to the inline result limit in memory. Job input limits (`--max-input-rows`, `--max-input-bytes`) apply only to materialized job result references. Shared storage enables distributed Parquet scans.

Handles expire after one hour or on coordinator restart. Running jobs retain their inputs through completion. The CLI sends `X-Content-SHA256` for seekable local files, attaches a deterministic `idempotency_key` to the Phase 2 commit job, and releases staged uploads only after confirming the job reached a terminal state (`SUCCEEDED`, `FAILED`, or `CANCELLED`) — never on an unknown transport/timeout poll error. Detached submissions are left to expire. Configure object lifecycle cleanup under the state root's `uploads/` prefix for objects left by a crash, allowing enough time for the longest running job after handle expiry.

### Job Control Guarantees

Treat `job_id` as an opaque string. The coordinator generates a `job_` prefix followed by a 26-character ULID. Pass the complete ID back unchanged, including in the `inputs` map.

`GET /api/v1/jobs` lists records in descending ID order. For example, start with `?limit=20`. Pass the returned `next_cursor` as `cursor` on the next request to read strictly older IDs. Keep the same filters and stop at a null cursor. Job `total_count` includes all matching jobs before pagination. A zero job limit returns counts and a null cursor.

The response field `listing_scope` is `"memory"` for the in-memory store or `"hot_cache"` for the object store. In the latter case, both rows and counts cover only cached jobs. After a restart, use `GET /api/v1/jobs/{id}` to retrieve a retained job by ID.

Treat worker `instance_id`, job `progress.distributed_execution_id` and `progress.fragment_attempts[].attempt` as opaque decimal strings. Converting them to a JavaScript number can lose precision.

- **Single-DML script guard & live streaming**: `POST /api/v1/jobs` and `POST /api/v1/query` accept multi-`SELECT` read-only scripts as well as scripts combining read-only statements with at most **one** mutating DML/DDL statement per non-transactional job request. Scripts containing two or more mutating DML/DDL statements are rejected with `400` (`invalid_sql`) before execution; submit independent idempotent jobs or orchestrate multi-step DAGs with `GooseFlow`. Setting `"result_mode": "stream"` (or compatibility alias `"stream_arrow"`) requires a single read-only SQL statement; wire format is negotiated via the `Accept` header on `/results`. Empty inputs, imperative session commands (`ATTACH`, `DETACH`, `USE`, `SET`), and `TEMP TABLE` DDL are rejected in stateless serve mode.
- **Request fields & quotas**:
  - Unknown submission fields and unknown `limits` fields are rejected with HTTP 400. `/api/v1/query` and `/api/v1/jobs` share the same submission schema (`sql`, `dry_run`, `params`, `write_origin`, `read_only`, `ephemeral`, `inputs`, `wait_ms`, `stage_execution_mode`, `result_mode`, `workspace`, `limits`), with optional `max_rows`/`include` on `/api/v1/query`. Setting `ephemeral: true` requires read-only SQL (writes return 400), hides the job from default `GET /api/v1/jobs` listings (pass `?include_internal=true` to inspect), and stores its result in an isolated cache partition so UI drill-downs never evict parent user jobs or results. Omit `write_origin` for ad hoc writes; a managed origin such as `{"managed":"team"}` requires `query:write` (or `query:maintain` for statement-level `OPTIMIZE`) with role `managed-writer:team` (or `cluster:admin`), and `"override"` requires authenticated `cluster:admin`.
  - `params` accepts JSON scalar shorthands as well as explicit typed objects `{"type":"DATE"|"TIMESTAMP"|"TIMESTAMPTZ"|"DECIMAL"|"DECIMAL(p,s)"|"DOUBLE"|"FLOAT"|"INT64"|"UINT64"|"BINARY"|...,"value":"..."}` (invalid type or value returns 400).
  - With table policies enabled, direct remote URIs must lie under a configured mount.
  - `limits` accepts `timeout_ms`, `memory_limit`, `max_scan_bytes`, and `max_inflight_reads` (unknown keys return 400).
  - Supplying a non-empty `workspace` overlay requires `workspace:override`, applies ephemerally in memory for that single job, and never persists credentials. Oversized materialized results require scratch or object storage. Attach to live results within 30 seconds of submission to avoid cancellation.
  - Resource limits clamp to `min(server_default, principal_cap, request_limit)`; exceeding `max_concurrency` returns `429` (`quota_exceeded`, `Retry-After: 1`).
- **Idempotency & response envelope**:
  - Use the `Idempotency-Key` HTTP header (body `idempotency_key` is accepted as a compatibility alias; conflicting header and body values return 400). Within a tenant and subject, the key binds the SQL, parameters, workspace digest, write origin, limits, inputs, `read_only`, stage execution mode and normalized result mode. When executing Iceberg DML writes, the key is also propagated into the Iceberg snapshot summary (`goose.idempotency_key`) so retried idempotent jobs survive coordinator restarts without double-committing. HTTP 409 with `error.code: "conflict"` distinguishes changed payloads (`error.reason: "idempotency_mismatch"`) from coordinator or state scope mismatches (`"state_id_mismatch"`). Conditional write conflicts use `"cas_conflict"` for both code and reason.
  - While the binding is retained, matching retries return the original job for in-flight work, successes and recovered interruptions. A failure or cancellation recorded by the live coordinator allows a new job ID on retry. Prior attempts remain available by ID subject to retention.
  - The object store records every job before execution, including jobs without a key. On first lookup after takeover, unfinished jobs and bindings with missing records return `FAILED` with `error_code: "transport"` and `recovered_interrupted: true`. Check target snapshots and other write destinations before using a fresh key to rerun the SQL. Reconcile uncertain commit outcomes before any retry.
  - Responses set `X-Goose-Coordinator-Id` and include `owner_subject`, `tenant_id`, `write_origin` (`"adhoc"`, `{"managed":"<owner>"}`, or `"override"`), output `schema`, live `progress` counters (`phase`, stages, splits, `rows_scanned`, `bytes_scanned`, `estimated_scan_bytes`, `spilled_bytes`, `active_workers`), and terminal `result` metadata (`total_rows`, `total_bytes`, `chunk_count`, `preferred_chunk_rows: 65536`, `expires_at_ms`).
- **Persisted views & catalog freshness**:
  - Persisted Iceberg views (`CREATE [OR REPLACE] VIEW`, `DROP VIEW`) execute as `SECURITY INVOKER` with live query type binding. Neither `SHOW VIEWS` (`view_name`, `schema_name`), `system.views`, nor `information_schema.views` exposes raw view SQL definitions.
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

For single-statement read-only streaming, submit `"result_mode": "stream"` (or `"stream_arrow"` for compatibility) and immediately request `GET /api/v1/jobs/{id}/results?wait_ms=5000` on the same coordinator (`X-Goose-Coordinator-Id`) with the desired `Accept` media type (for example `application/vnd.apache.arrow.stream` or `application/x-ndjson`). Repeat while `202` JSON records indicate the first batch is pending; once `200` arrives, one reader streams the response body with backpressure. Closing the stream early cancels the job, and re-reading a consumed live cursor returns `410`. In `pygoose`, a remote `Session.sql()` uses streaming automatically while `submit()` retains results for repeated reads.

| `Accept` Header | Format & Lossless Types |
| --- | --- |
| `application/vnd.apache.arrow.stream` (default / `*/*`) | Arrow IPC Stream preserving `Decimal`, `TimestampMicros`, `Date32`, `UInt64`, `Binary`, `goose.variant_json`, duplicate names, and 0-row schemas |
| `application/x-ndjson` | Streaming NDJSON; `Int64`/`UInt64` beyond `±(2^53 - 1)` and `Decimal` as decimal strings, `Binary` as hex (duplicate column names append `_2`, `_3`, ... skipping collisions) |
| `text/csv` / `text/tab-separated-values` | RFC 4180 CSV or escaped TSV |
| `application/json` | `{ chunk_index, chunk_count, row_count, rows: [[...], ...] }` using the same lossless decimal/hex encoding |

For JSON pages, send `Accept: application/json` on `GET /api/v1/jobs/{id}/results?offset=0&limit=100`. While `has_more` is true, `next_offset` identifies the first unread row and `next` gives the request. The final page has `has_more: false`, a null `next_offset` and no link. To filter, sort, or compute column statistics over a retained materialized result, submit SQL to `POST /api/v1/jobs` (or `POST /api/v1/query`) binding the upstream job via `"inputs": {"_result": "<job_id>"}` (for example `SELECT * FROM _result WHERE ... ORDER BY ... NULLS LAST` or `SUMMARIZE _result`).

### Authorization and reload

Scopes are independent. Writes that read tables require both query scopes; `query:maintain` permits statement-level `OPTIMIZE` maintenance without granting arbitrary writes. Read-only servers block SQL writes, upload creation and deletion, and non-empty workspace overlays. Job visibility and cancellation follow `owner_subject` unless the caller has administrator access. Tenant labels control fair scheduling and metrics. Data access depends on server `[auth]` / `[auth.catalogs.<name>]` catalog policies (`default_deny`, `public`, `allow_roles`, `maintain_roles`, and `write_roles`), the configured `TableAuthorizer`, and downstream catalog delegation.

Reading table rows requires `TableAccess::Select` in addition to metadata access. With only `TableAccess::Show`, table descriptions omit variant paths inferred from rows.

The reload endpoint applies the usual Origin and Host checks. Success returns HTTP 200 with counts such as `{"reloaded":true,"mounts":2,"static_tokens":3,"cluster_tokens":2}`. Invalid configuration returns 400 and retains the active generation. An embedded coordinator without a reload callback returns 409.

Unix `SIGHUP` invokes the same reload. For dual-key rotation, supply one key per line in `--cluster-token-file` or use the ordered TOML list `[auth].cluster_token_files`. The first key is primary. See [rotation steps](../../guide/cluster/security-and-deployment.md#rotate-cluster-keys-and-reload-configuration).

## Prometheus `/metrics`

`GET /metrics` (`metrics:read` or `cluster:admin`) exposes Prometheus text format (`0.0.4`) across five metric families:

- **Build & lifecycle**: `goose_build_info`, `goose_draining`, and `goose_idle_seconds`.
- **Query & job throughput**: `goose_queries_total`, `goose_active_queries`, `goose_queued_queries`, and `goose_queued_jobs`.
- **Worker pool**: `goose_healthy_workers` and `goose_draining_workers`.
- **Memory, spill & WFQ**: `goose_spill_bytes_total` and `goose_tenant_*` fairness counters.
- **Storage & cache**: `goose_io_queue_*`, `goose_object_read_*`, `goose_object_cache_*` L1/L2 counters, `goose_result_cache_hits_total`, `goose_result_cache_misses_total`, and `goose_result_cache_bytes`.

## Embedded Web Console

`GET /` serves a self-contained air-gapped HTML bundle (`crates/goose-control/assets/console.html`) with zero external network requests, `Paper` / `Slate` / `Dark` themes, `Cmd/Ctrl+K` navigation, configurable auto-refresh (`Off` to `30s`), posture awareness (`sandbox.read_only`, `job_store_tier`, `max_input_rows`, `max_input_bytes`), actionable error guidance, and an in-memory/`sessionStorage` Bearer token unlock modal. Legacy `#overview`, `#sources`, and `#cache` hash routes redirect automatically.

| Workspace | Capabilities |
| --- | --- |
| **SQL (`⌘1`)** *(default)* |<ul><li>Collapsible left sidebar with the read-only searchable Catalog/Mount schema tree (backed by `system.*` and `iceberg_*` queries with `ephemeral: true`), browser `localStorage` Saved snippets, and recent run History.</li><li>Stateless multi-tab CodeMirror SQL scratchpad persisted in browser `localStorage` with `Cmd/Ctrl+Enter` execution, live catalog autocomplete, browser-side `.sql` file import/export, and read-only guardrails.</li><li>Viewport-windowed `/results` grid with column distribution sparklines, CSV/JSONL/TSV/JSON exports, and on-demand execution profile / optimizer trace drawers (plus offline profile HTML export).</li></ul> |
| **Jobs (`⌘2`)** | State-filtered cursor-paginated job history (`QUEUED` through `CANCELLED`), `write_origin` attribution badges (`adhoc`, `gooseflow` + parsed `gf:<table>:...` model hint, `override`), live progress counters, cancellation, paged result viewer, and profile links (scoped to caller `owner_subject` unless `cluster:admin`). |
| **Cluster (`⌘3`)** | Unified coordinator posture bar (`Read-Only`, `Job Store`, limits, and live declarative reload via `POST /api/v1/cluster/reload`), worker list with graceful drain and slot-arbitration drawer (`GET /api/v1/workers/{id}`), cluster metrics, and L1/L2 object cache hit ratios. |
| **Profile (`⌘4`)** | Unified `goose-profile-v1` playback workspace supporting live jobs (**Open in Profile Player** from Jobs), local `.gprof.jsonl` / `profile.json` drag-and-drop (`Local in browser`), Flow Replay, Thread CPU Heatmap, Operator DAG, Timeline swimlanes, Plans, and side-by-side Diff with explicit `Redacted` / `Compacted` badges. |
