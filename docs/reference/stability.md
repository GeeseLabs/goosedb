---
title: v1.0 Stability Policy
description: Authoritative SemVer stability tiers, architectural invariants, wire evolution contracts, and public GOOSE_* environment variable allowlist for GooseDB v1.0.
---

# v1.0 Stability Policy

This policy defines the public SemVer contract for GooseDB `v1.0` and `1.x` minor releases across SQL, CLI, configuration files, HTTP APIs, SDKs, C11 ABI, and storage formats.

## Five Product Invariants

Every `1.x` release preserves five architectural boundaries:

1. **One engine, zero client sizing**: Clients connect to an embedded session, coordinator URL, or named Flock (`--connect`, `pygoose.connect(...)`) without passing cluster node counts or t-shirt sizes.
2. **Physical node sizing**: Operators size compute solely at process startup or orchestration time (`--threads`, `--memory-limit`, `--node-size`, and static worker replica counts).
3. **Zero-external-database single-Flock control plane**: GooseDB core consists of one stateless coordinator plus a static worker pool; multi-Flock fleet routing, autoscaling, and billing stay in external platform layers.
4. **Strict local scratch vs. remote object-store separation**: `--scratch-dir` holds only node-local disposable state (object cache, operator spill, local-tier results). Remote shuffle requires an explicit `--shuffle-uri` (never implicitly derived from warehouse paths), and cross-restart durable job state uses `--state-uri` (`--job-store-tier object-store`).
5. **Layered credential & path confinement**: Untrusted or read-only remote callers cannot access host paths, host env/files, or `internal = true` server `Goosefile.toml` secrets; workers authenticate exclusively through `--cluster-token-file` over `--transport direct|tunnel`.

## SemVer Stability Tiers

| Tier | Covered Surfaces | `1.x` Compatibility Commitment |
| --- | --- | --- |
| **Tier 1 · Stable** | Analytical SQL (`SELECT`, DML, format-neutral DDL with `USING <format>` and `WITH (...)`, `AT (...)` time travel, `system.*` and `information_schema.*` views, `SHOW`, `DESCRIBE`, `SET`/`RESET`, `read_<format>`, and `iceberg_*` functions); `goose` CLI public subcommands and flags (excluding `goose flock`); HTTP `/api/v1/*` core routes (`/api/v1`, `/api/v1/query`, `/api/v1/jobs*`, `/api/v1/uploads*`, `/api/v1/cluster*`), headers, status codes, and 21 `ErrorCode` names (including `not_supported`, `invalid_request`, `conflict`, `cas_conflict`, and non-retryable `commit_unknown`); [`Goosefile.toml`](./workspace-dsl.md) (including `type = "cas"` and `"iceberg"` alias); 5-section [`goose.toml` and public `GOOSE_*` allowlist](./configuration.md); `goosedb` Rust embedding facade (`Database`, `DatabaseOptions`, `Session`, `SessionOptions`, `QueryStream`, `ExecutionProgressSnapshot`, `Error`, `Result`); 16-symbol [C11 ABI (`goose.h`)](./clients/c-abi.md); [`pygoose`](./clients/python.md) 12 module exports and `pygoose.dbapi` PEP 249 surface; [`goose-profile-v1` (`.gprof.jsonl`)](./profile-format.md); core Prometheus `/metrics` names. | **Strict backward compatibility.** Minor `1.x` releases only add optional fields, flags, routes, functions, or error codes. Breaking removals require at least one minor release deprecation notice and wait for `2.0`. |
| **Tier 2 · Provisional** | Worker admin HTTP route (`/api/v1/workers/{id}`), [Go SDK (`sdks/go`) and TypeScript SDK (`sdks/typescript`)](./clients/sdks.md), `goose flock` CLI subcommand, `pygoose.Flock` local orchestration helpers, non-facade `goose-dataframe` Rust modules, embedded Web Console DOM/layout, and standalone HTML/SVG profile layout. | Smooth evolution preferred; minor releases may refine signatures or UI details with explicit changelog notes before promotion to Tier 1. |
| **Tier 3 · Internal & Experimental** | Native [`.goose` file format](./formats/goose-format.md) (experimental in `v1.0` — use Apache Parquet or Apache Iceberg for durable `1.x` storage), `/api/v1/internal/*` worker RPCs, Coordinator-Worker TCP/WebSocket wire frames, remote shuffle object layout, internal workspace crates (`publish = false`), and unlisted debug/test `GOOSE_*` variables. | No cross-version compatibility guarantee. Coordinator and Workers inside a Flock must run matching release versions. |

## Wire, Configuration & Storage Evolution Rules

- **JSON responses**: Clients must ignore unknown JSON fields. Existing fields preserve names and types across `1.x` (64-bit counters/IDs unsafe for IEEE 754 `Number`, such as worker `generation` and `local_operator_ids`, serialize as decimal strings).
- **Strict request & config schemas**: `goose.toml`, `Goosefile.toml`, `POST /api/v1/query`, and `POST /api/v1/jobs` enforce `deny_unknown_fields`, the Single-DML non-transactional script guard (`400 invalid_sql` on `>= 2` writes), `limits: { timeout_ms, memory_limit, max_scan_bytes, max_inflight_reads }`, RBAC-checked `write_origin` (`"adhoc"`, `{"managed":"<owner>"}`, `"override"`), `ephemeral: true` read-only helper isolation, `Idempotency-Key` replay, and optional `X-Content-SHA256` upload verification.
- **CAS & Iceberg commit governance**: Commits honor format-neutral `expected_version` and `commit.<key>` (alongside Iceberg `expected_snapshot_id` and `summary.<key>` aliases), replay `goose.idempotency_key` across coordinator restarts, fast-forward `expected_version` / `expected_snapshot_id` across pure physical `OPTIMIZE` `replace` commits when schema and partition layout are unchanged, block `adhoc` `goose.managed_by` squatting, and publish four canonical Iceberg compaction watermarks (`goose.small_data_files`, `goose.puffin_dv_files`, `goose.delete_row_ratio`, `goose.unclustered_bytes`).
- **Unified `bsize` byte units**: CLI flags, `GOOSE_*` variables, `goose.toml`, `Goosefile.toml`, and SQL `SET sandbox_*` share one byte-size parser distinguishing decimal SI (`KB` = `10^3` .. `TB` = `10^12`) from binary IEC (`KiB` = `2^10` .. `TiB` = `2^40`).
- **C11 ABI `struct_size` negotiation**: `GooseDbOptions`, `GooseSessionOptions`, `GooseQueryOptions`, `GooseProgress`, and `GooseJobProgress` negotiate prefix length via `struct_size`, zero-extending older prefixes on newer libraries and rejecting non-zero unknown trailing bytes on older libraries.
- **Tenant label boundary**: Public HTTP (`X-Goose-Tenant`), C11 (`GooseSessionOptions.tenant_id`), and `pygoose` (`tenant_id`) accept immutable ASCII tenant labels (`1..=128` chars in `[A-Za-z0-9-_.:@/]`, default `"default"`).

## Public Tier-1 `GOOSE_*` Environment Variable Summary

See [`goose.toml` & Env Vars](./configuration.md#public-goose-environment-variables-tier-1) for per-variable flag mappings and defaults:

| Category | Tier-1 Variables |
| --- | --- |
| **Config & Connection** | `GOOSE_CONFIG`, `GOOSE_SERVER_CONFIG`, `GOOSE_NO_CONFIG`, `GOOSE_CONNECT`, `GOOSE_TOKEN`, `GOOSE_TOKEN_FILE`, `GOOSE_CATALOG`, `GOOSE_WORKSPACE`, `GOOSE_WORKSPACE_AUTH_FILE`, `GOOSE_PROFILE`, `GOOSE_FLOCK_DIR` |
| **Output & Diagnostics** | `GOOSE_FORMAT`, `GOOSE_TIMING`, `GOOSE_HISTORY`, `GOOSE_AI_CMD`, `GOOSE_ERROR_TRACE`, `GOOSE_AGENT_MODE`, `GOOSE_LOG_LEVEL`, `GOOSE_LOG_FORMAT` |
| **Execution & Cache** | `GOOSE_THREADS`, `GOOSE_MEMORY_LIMIT`, `GOOSE_SCRATCH_DIR`, `GOOSE_REMOTE_SPILL_URI`, `GOOSE_CACHE_DIR`, `GOOSE_CACHE_DISK`, `GOOSE_CACHE_MEMORY`, `GOOSE_STATE_URI`, `GOOSE_JOB_STORE_TIER` |
| **Server & Security** | `GOOSE_HTTP_ADDR`, `GOOSE_PG_PORT`, `GOOSE_READ_ONLY`, `GOOSE_ALLOW_LOCAL_PATHS`, `GOOSE_GRANTS`, `GOOSE_INSECURE_NO_AUTH`, `GOOSE_CORS_ALLOW_ORIGIN`, `GOOSE_CLUSTER_TOKEN_FILE`, `GOOSE_HMAC_SECRET`, `GOOSE_HMAC_SECRET_FILE`, `GOOSE_HMAC_ISSUER`, `GOOSE_HMAC_AUDIENCE`, `GOOSE_OIDC_ISSUER`, `GOOSE_OIDC_AUDIENCE`, `GOOSE_OIDC_JWKS_URI`, `GOOSE_TENANT_CLAIM`, `GOOSE_DEFAULT_TIMEOUT` (`GOOSE_DEFAULT_TIMEOUT_SECS`), `GOOSE_DEFAULT_MAX_SCAN`, `GOOSE_MAX_CONCURRENT_JOBS`, `GOOSE_MAX_QUEUED_JOBS`, `GOOSE_SLOW_QUERY_MS`, `GOOSE_MAX_INPUT_ROWS`, `GOOSE_MAX_INPUT_BYTES`, `GOOSE_RESULT_CACHE_BYTES`, `GOOSE_DRAIN_TIMEOUT` (`GOOSE_DRAIN_TIMEOUT_SECS`), `GOOSE_IDLE_EXIT` (`GOOSE_IDLE_EXIT_SECS`) |
| **Cluster & Shuffle** | `GOOSE_COORDINATOR_URL`, `GOOSE_WORKER_TRANSPORT`, `GOOSE_ADVERTISE_HOST` (plus `POD_IP`), `GOOSE_SCALE_OUT_THRESHOLD`, `GOOSE_MAX_LOCAL_SCAN`, `GOOSE_SHUFFLE_MODE`, `GOOSE_SHUFFLE_COMPRESSION`, `GOOSE_SHUFFLE_URI` |
