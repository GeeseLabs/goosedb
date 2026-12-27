---
title: v1.0 Stability & Interface Contracts
description: Authoritative stability tiers, SemVer guarantees, product invariants, byte-size unit rules, and public environment variable allowlist for GooseDB v1.0.
---

# v1.0 Stability & Interface Contracts

This page defines the public contract for GooseDB's first stable release (`v1.0`), separating long-term SemVer commitments from provisional and internal surfaces.

## Core Product Invariants

Every `1.x` release preserves five architectural invariants:

1. **One engine, zero client sizing**: Clients connect to a logical endpoint or Flock (`--connect`, or `pygoose.connect(...)`) and never pass t-shirt sizes (`XS`/`S`/`M`/`L`) or node counts.
2. **Physical node operations**: Operators configure compute directly at startup or orchestration time — per-node physical limits (`--threads`, `--memory-limit`, or a recommended `--node-size`) and static worker pool size (`--workers` for local Flocks, or static worker replicas in Kubernetes/Compose).
3. **Lightweight single-Flock control plane**: GooseDB core stays strictly at one zero-external-database Coordinator plus a static Worker pool. Multi-Flock fleet orchestration, autoscaling, billing, and control planes live in external platform layers.
4. **Strict local scratch vs. remote storage separation**: `--scratch-dir` is strictly for disposable local node state (object cache, operator spill, local-tier results). Remote shuffle uses `--shuffle-uri`, and durable cross-restart job history/results use `--state-uri` (`--job-store-tier object-store`).
5. **Layered credential and path isolation**: Read-only or untrusted remote clients cannot access host paths or `internal = true` operator secrets declared in server `Goosefile`s. Workers join Coordinators through a narrow transport waist (`--transport direct|tunnel`).

## Stability Tiers

| Tier | Surfaces Covered | Compatibility Guarantee (`1.x`) |
| --- | --- | --- |
| **Tier 1 · Stable** | `goose` CLI public subcommands and flags (excluding `goose flock`); core HTTP `/api/v1/*` public routes, headers, status codes, and 20 `ErrorCode` names (including `invalid_request`, `conflict`, and non-retryable `commit_unknown`); `Goosefile.toml` workspace DSL (and extensionless TOML `Goosefile`); 5-section `goose.toml` schema and public `GOOSE_*` allowlist; minimal Rust embedding facade (`goosedb`: `Database`, `DatabaseOptions`, `Session`, `SessionOptions`, `QueryStream`, `ExecutionProgressSnapshot`, `Error`, `Result`) and C11 ABI (`goose-dataframe::ffi` / `include/goose.h`); `pygoose` core API (`connect`, `sql`, `table`, `read`, `Relation`, `Session`, `Job`, `QueryResult`, `GooseError`, `pygoose.dbapi` PEP 249 constants & exceptions, `version`); core Prometheus `/metrics` names. | **Strict backward compatibility.** Minor versions only add optional fields, routes, encodings, or error codes. Breaking removals require a deprecation notice of at least one minor release and wait for `2.0`. |
| **Tier 2 · Provisional** | Worker management HTTP route (`/api/v1/workers/{id}`), Rust internal exported modules (all `goose-dataframe` exports outside top-level `Database`/`Session` and the C11 ABI), Go SDK (`github.com/GeeseLabs/GooseDB/sdks/go`), TypeScript SDK (`sdks/typescript`), `goose flock` CLI subcommand, `pygoose.Flock` orchestration helpers, embedded Web Console UI layout/DOM, and offline HTML profile structure. | Smooth evolution preferred; signatures or UX details may be refined in minor releases with release notes before promotion to Tier 1. |
| **Tier 3 · Internal & Unstable** | Native `.goose` file format (unstable / experimental — excluded from `v1.0` stability guarantees; use Parquet or Apache Iceberg for stable storage in `1.x`), `/api/v1/internal/*` routes (including `/api/v1/internal/worker/*`), Coordinator-Worker TCP/WebSocket wire protocol, remote shuffle object layout, non-facade Rust workspace crates (`publish = false`), and internal debug/test `GOOSE_*` variables. | No cross-version compatibility commitment. Coordinator and Workers in a Flock must run matching release versions. |

## Evolution & Wire Rules

- **JSON responses**: Clients must ignore unknown fields. Existing fields keep their names and types across `1.x` (64-bit identifiers such as worker `generation` serialize as decimal strings for browser precision safety).
- **JSON & TOML requests**: Configuration structs (`goose.toml`, `Goosefile.toml`, `[auth]`) and both `POST /api/v1/query` and `POST /api/v1/jobs` reject unknown fields (`deny_unknown_fields`). Multi-statement scripts may contain at most one mutating DDL/DML statement per non-transactional job (`400 invalid_sql`). Both `POST /api/v1/query` and `POST /api/v1/jobs` accept per-job resource limits exclusively under `limits: { memory_limit, timeout_ms, max_scan_bytes, max_inflight_reads }` (plus `X-Goose-Timeout-Ms`), honor `write_origin` (defaulting to `adhoc`, echoed on `JobRecord.write_origin`; `{"managed":"<owner>"}` gated by `authorize_write_origin` RBAC requiring `query:write` or statement-level `OPTIMIZE`-only `query:maintain` with role `managed-writer:<owner>`, `cluster:admin`, or an unauthenticated local server; `"override"` requiring authenticated `cluster:admin`), accept `ephemeral: true` for read-only helper queries hidden from default `GET /api/v1/jobs`, and replay in-flight or `SUCCEEDED` `idempotency_key` submissions while allowing retries after `FAILED` or `CANCELLED`. `POST /api/v1/uploads` verifies optional `X-Content-SHA256` (64-hex) and returns the verified `sha256` digest in its `201` receipt.
- **Iceberg commit & health contracts**: Iceberg commits honor `goose.idempotency_key` in snapshot summaries for duplicate-free retries across restarts, allow pure physical `replace` `OPTIMIZE` commits to fast-forward across `expected_snapshot_id` when schema and partition layout are unchanged, block `adhoc` `goose.managed_by` squatting on table or view create/replace, and publish four canonical compaction health watermarks in snapshot summaries (`goose.small_data_files`, `goose.puffin_dv_files`, `goose.delete_row_ratio`, `goose.unclustered_bytes`).
- **Byte-size units (`bsize`)**: All CLI flags, `GOOSE_*` env vars, TOML configs, and `Goosefile` settings share a single `bsize`-backed parser distinguishing decimal SI units (`K`/`KB` = `10^3`, `M`/`MB` = `10^6`, `G`/`GB` = `10^9`, `T`/`TB` = `10^12`) from binary IEC units (`Ki`/`KiB` = `2^10`, `Mi`/`MiB` = `2^20`, `Gi`/`GiB` = `2^30`, `Ti`/`TiB` = `2^40`). Fractional sizes (such as `"1.5GiB"`) are accepted.
- **C11 ABI (`struct_size`)**: `GooseDbOptions`, `GooseSessionOptions`, and `GooseProgress` use prefix-compatible `struct_size` negotiation. Older `1.0` prefixes are zero-extended by newer libraries; newer non-zero trailing options fail explicitly on older libraries; `goose_session_progress` writes the supported prefix, updates `struct_size` to the populated byte length, and zeroes any extra caller tail bytes.
- **Tenant label boundary**: Public HTTP (`X-Goose-Tenant`), C11 (`GooseSessionOptions.tenant_id`), and `pygoose` (`tenant_id`) expose only the immutable tenant label (`1..=128` ASCII `[A-Za-z0-9-_.:@/]`, default `"default"`) for fair scheduling and metrics attribution.
- **`.goose` format (unstable in `v1.0`)**: Excluded from `v1.0` stability guarantees and reserved for stabilization in a later release. Use Parquet or Apache Iceberg for durable cross-version storage in `1.x`.

## Public `GOOSE_*` Environment Variable Allowlist (Tier 1)

Only the environment variables listed below belong to the `1.x` stable contract. All other `GOOSE_*` variables (such as `GOOSE_SHUFFLE_FORCE_SPILL`, `GOOSE_SHUFFLE_INBOX_LIMIT`, `GOOSE_PROFILE_*`, and `GOOSE_TEST_*`) are Tier 3 internal switches.

| Group | Stable Environment Variables |
| --- | --- |
| **Config & Connection** | `GOOSE_CONFIG` (client TOML), `GOOSE_NO_CONFIG`, `GOOSE_SERVER_CONFIG` (server/worker TOML; isolated from client config), `GOOSE_CONNECT`, `GOOSE_TOKEN`, `GOOSE_TOKEN_FILE`, `GOOSE_CATALOG`, `GOOSE_WORKSPACE`, `GOOSE_WORKSPACE_AUTH_FILE`, `GOOSE_PROFILE`, `GOOSE_FLOCK_DIR` |
| **Output & Diagnostics** | `GOOSE_FORMAT`, `GOOSE_TIMING`, `GOOSE_HISTORY`, `GOOSE_AI_CMD`, `GOOSE_ERROR_TRACE`, `GOOSE_AGENT_MODE`, `GOOSE_LOG_LEVEL`, `GOOSE_LOG_FORMAT` |
| **Execution & Storage** | `GOOSE_THREADS`, `GOOSE_MEMORY_LIMIT`, `GOOSE_SCRATCH_DIR`, `GOOSE_REMOTE_SPILL_URI`, `GOOSE_CACHE_DIR`, `GOOSE_CACHE_DISK`, `GOOSE_CACHE_MEMORY`, `GOOSE_STATE_URI`, `GOOSE_JOB_STORE_TIER` |
| **Server & Security** | `GOOSE_HTTP_ADDR`, `GOOSE_PG_PORT`, `GOOSE_READ_ONLY`, `GOOSE_ALLOW_LOCAL_PATHS`, `GOOSE_GRANTS`, `GOOSE_INSECURE_NO_AUTH`, `GOOSE_CORS_ALLOW_ORIGIN`, `GOOSE_CLUSTER_TOKEN_FILE`, `GOOSE_HMAC_SECRET`, `GOOSE_HMAC_SECRET_FILE`, `GOOSE_HMAC_ISSUER`, `GOOSE_HMAC_AUDIENCE`, `GOOSE_OIDC_ISSUER`, `GOOSE_OIDC_AUDIENCE`, `GOOSE_OIDC_JWKS_URI`, `GOOSE_TENANT_CLAIM`, `GOOSE_DEFAULT_TIMEOUT` (`GOOSE_DEFAULT_TIMEOUT_SECS` alias), `GOOSE_DEFAULT_MAX_SCAN`, `GOOSE_MAX_CONCURRENT_JOBS`, `GOOSE_MAX_QUEUED_JOBS`, `GOOSE_SLOW_QUERY_MS`, `GOOSE_MAX_INPUT_ROWS`, `GOOSE_MAX_INPUT_BYTES`, `GOOSE_RESULT_CACHE_BYTES`, `GOOSE_DRAIN_TIMEOUT` (`GOOSE_DRAIN_TIMEOUT_SECS` alias), `GOOSE_IDLE_EXIT` (`GOOSE_IDLE_EXIT_SECS` alias) |
| **Cluster & Routing** | `GOOSE_COORDINATOR_URL`, `GOOSE_WORKER_TRANSPORT`, `GOOSE_ADVERTISE_HOST` (plus Kubernetes `POD_IP`), `GOOSE_SCALE_OUT_THRESHOLD`, `GOOSE_MAX_LOCAL_SCAN`, `GOOSE_SHUFFLE_MODE`, `GOOSE_SHUFFLE_COMPRESSION`, `GOOSE_SHUFFLE_URI` |
