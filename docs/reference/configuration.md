---
title: goose.toml & Env Vars
description: Complete configuration reference for GooseDB's 5-section goose.toml file, 4-layer precedence rules, automatic cgroup memory scaling, and public Tier-1 GOOSE_* environment variables.
---

# `goose.toml` & Env Vars

GooseDB separates runtime node, client, server, and RBAC settings (`goose.toml` and `GOOSE_*` environment variables) from dataset and storage-credential declarations ([`Goosefile.toml`](./workspace-dsl.md)). Every TOML section uses strict schema validation (`deny_unknown_fields`) so typos fail immediately at startup.

## Configuration Precedence

Settings resolve across four layers from lowest to highest priority:

1. **Built-in defaults** (auto-scaled from Linux cgroup limits or host CPU and RAM capacity `M`).
2. **Implicit user config**: `$XDG_CONFIG_HOME/goose/goose.toml` (default `~/.config/goose/goose.toml`; relative `XDG_CONFIG_HOME` paths are ignored). Skipped on `goose serve` and `goose worker` (which stay isolated from interactive client preferences) and whenever `--no-config` or `GOOSE_NO_CONFIG=1` is set.
3. **Explicit config file**: `--config <FILE>`, `GOOSE_SERVER_CONFIG` (on `goose serve` and `goose worker`), or `GOOSE_CONFIG` (on client commands).
4. **Environment variables & CLI flags**: Public `GOOSE_*` variables, overridden by explicit command-line flags.

Relative paths inside `goose.toml` (such as `token_file`, `hmac_secret_file`, `cluster_token_file`, `history_file`, `scratch_dir`, `cache_dir`) resolve relative to the directory containing that `goose.toml` file (`~` expands to the user's home directory).

### Byte-Size, Duration & Memory-Scaling Rules

- **Byte sizes (`ByteSize` / `bsize`)**: Accept non-negative integer bytes or strings with decimal SI suffixes (`K`/`KB` = `10^3`, `M`/`MB` = `10^6`, `G`/`GB` = `10^9`, `T`/`TB` = `10^12`) or binary IEC suffixes (`Ki`/`KiB` = `2^10`, `Mi`/`MiB` = `2^20`, `Gi`/`GiB` = `2^30`, `Ti`/`TiB` = `2^40`), including fractional values such as `"1.5GiB"`.
- **Whole-second durations (`DurationSecs`)**: Accept positive integer seconds or duration strings with whole-second units (`"30s"`, `"5m"`, `"24h"`, `"1000ms"`). Sub-second remainders are rejected so `*_secs` / timeout values never silently truncate to `0`.
- **Automatic cgroup/host memory scaling (`M`)**: When `M` is detected from Linux cgroup v1/v2 limits or host RAM:
  - `memory_limit` defaults to **`80%` of `M`** (shared across concurrent query slots on `serve` and `worker` — `20%` per slot at 4 slots).
  - Worker shuffle inbox defaults to **`15%` of `M`** (capped at `2GiB`).
  - `cache_memory` (L1 RAM cache) defaults to **`M / 16`** clamped to `256MiB..=2GiB` (`M / 4` when `M <= 1GiB`, `256MiB` fallback).
  - `cache_disk` (L2 NVMe/disk cache) defaults to **`min(M / 8, 8GiB)`** (`1GiB` fallback when `M` is unknown; `0` disables disk caching).

## `goose.toml` Schema (5 Sections)

```toml
[client]
format = "table"
timing = true
edit_mode = "emacs"

[connection.prod]
endpoint = "https://goose.example.com"
token_file = "./tokens/prod.token"

[execution]
threads = 8
memory_limit = "8GiB"
scratch_dir = "/var/tmp/goose-scratch"
timeout = "60s"
stage_execution_mode = "auto"

[server]
http = "0.0.0.0:8080"
workspace = "/etc/goose/Goosefile.toml"
shuffle_mode = "auto"
shuffle_uri = "s3://company-lake/goose-shuffle"
state_uri = "s3://company-lake/goose-state"
job_store_tier = "object-store"
drain_timeout = "30s"

[auth]
cluster_token_file = "/etc/goose-auth/cluster-token"
default_deny = true

[[auth.tokens]]
sha256 = "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08"
subject = "analyst-ci"
tenant = "analytics"
roles = ["analyst"]
scopes = ["query:read"]
quota = { max_memory = "4GiB", max_timeout = "2m", max_scan = "50GiB", max_concurrency = 4 }

[auth.catalogs.lake]
allow_roles = ["analyst", "gooseflow"]
maintain_roles = ["gooseflow"]
write_roles = ["gooseflow"]
```

### 1. `[client]`

Controls CLI and interactive TUI/REPL defaults:

| Key | Type / Values | Default | Description |
| --- | --- | --- | --- |
| `catalog` | `string` | `":memory:"` | Default local catalog path or URI when `--connect` is unset. |
| `workspace` | `string` | auto-discovered | Default local `Goosefile.toml` path. |
| `connect` | `string` | none | Default remote target (`http(s)://...`, `flock://<name>`, or `<connection_name>`). |
| `format` | `"table" \| "markdown" \| "csv" \| "tsv" \| "json" \| "jsonl"` | `"table"` | Default query output format (`"md"` and `"ndjson"` aliases accepted). |
| `ascii` | `bool` | `false` | Render ASCII table borders even on a UTF-8 TTY. |
| `expanded` | `"off" \| "on" \| "auto"` | `"off"` | Vertical key-value card display mode. |
| `timing` | `bool` | `false` | Print elapsed `Time: <ms> ms` to `stderr`. |
| `ai_cmd` | `string` | none | External command invoked by REPL `? <question>` schema-only SQL helper. |
| `max_rows` | `usize` | `40` (TTY) | Maximum rows rendered in human-formatted table previews (`0` = unlimited). |
| `null_value` | `string` | `"NULL"` / `""` | Custom display string for SQL `NULL` values. |
| `show_types` | `bool` | `true` | Show SQL data type subheaders in TTY `table` output. |
| `max_col_width` | `usize` | auto | Maximum character width per column in TTY tables. |
| `float_digits` | `usize` | shortest round-trip | Fixed significant/fractional display precision for floating-point columns. |
| `color` | `bool` | auto (`NO_COLOR`) | Enable ANSI syntax and table coloring. |
| `history_hints` | `bool` | `true` | Show inline ghost-text history completions in the REPL. |
| `edit_mode` | `"emacs" \| "vi"` | `"emacs"` | REPL keybinding mode. |
| `completion` | `"list" \| "circular"` | `"list"` | REPL `Tab` completion interaction style. |
| `history_file` | `path` | `~/.goose_history` | Persistent REPL history path (created with mode `0600`). |
| `history_size` | `usize` | `2000` | Maximum entries retained in `history_file`. |

### 2. `[connection.<name>]`

Defines named remote coordinator targets selectable via `goose -C <name>` or `GOOSE_CONNECT=<name>`. Each named connection replaces `endpoint` and `token_file` atomically across config layers:

| Key | Type | Description |
| --- | --- | --- |
| `endpoint` | `string` (required) | Coordinator `http://` or `https://` base URL. |
| `token_file` | `path` (optional) | File containing the Bearer token for this endpoint. |

### 3. `[execution]`

Shared engine resource settings for `goose sql`, `goose serve`, and `goose worker`:

| Key | Type / Values | Default | Description |
| --- | --- | --- | --- |
| `threads` | `usize` | Host/cgroup CPUs | Number of morsel execution driver threads. |
| `memory_limit` | `ByteSize` | `80%` of `M` | Execution `MemoryPool` byte limit. |
| `scratch_dir` | `path` | none | Local ephemeral directory for `<dir>/spill`, `<dir>/cache`, and local-tier job results. |
| `cache_dir` | `path` or `"auto"` | `<scratch_dir>/cache` | L2 disk object cache directory (`"auto"` on `serve`/`worker` uses mounted cloud NVMe). |
| `cache_disk` | `ByteSize` | `min(M / 8, 8GiB)` | L2 disk object cache capacity (`0` disables disk caching). |
| `cache_memory` | `ByteSize` | `clamp(M / 16, 256MiB, 2GiB)` | L1 in-memory object cache capacity. |
| `timeout` | `DurationSecs` | none | Default per-query execution deadline. |
| `max_scan` | `ByteSize` | none | Default per-query scan byte budget. |
| `stage_execution_mode` | `"auto" \| "interactive" \| "batch"` | `"auto"` | Distributed stage pipelining vs. materialized checkpoint/AQE execution mode. |

### 4. `[server]`

Coordinator and cluster storage settings for `goose serve` (and `goose ui`):

| Key | Type / Values | Default | Description |
| --- | --- | --- | --- |
| `http` | `string` | `"127.0.0.1:8080"` | HTTP listener `HOST:PORT`. |
| `pg_port` | `u16` | none | Optional PostgreSQL v3 wire listener port on the HTTP bind IP. |
| `workspace` | `string` | none | Baseline server `Goosefile.toml` path or remote URI. |
| `catalog` | `string` | none | Single baseline catalog path or URI. |
| `read_only` | `bool` | `false` | Enforce global read-only mode across SQL, uploads, and workspace overrides. |
| `allow_local_paths` | `bool` | `false` | Permit ad-hoc local filesystem access outside declared server catalogs. |
| `grants` | `string[]` | `[]` | Storage prefix confinement rules (`"<r\|m\|rw>:<path-or-uri>"`). |
| `cors_allow_origins` | `string[]` | `[]` | Explicit browser `Origin` allowlist for cross-origin HTTP requests. |
| `worker_transport` | `"direct" \| "tunnel"` | `"direct"` | Worker transport posture expected by the deployment. |
| `shuffle_mode` | `"auto" \| "direct-tcp" \| "object-store"` | `"auto"` | Distributed shuffle transport (`direct_tcp` / `object_store` aliases accepted). |
| `shuffle_compression` | `"auto" \| "always" \| "never"` | `"auto"` | Wire compression on shuffle frames (`"on"` / `"off"` aliases accepted). |
| `shuffle_uri` | `string` | none | Explicit remote object-store URI for `object-store` shuffle (no implicit `<warehouse>/_goose_shuffle` fallback; local paths rejected). |
| `remote_spill_uri` | `string` | none | Remote object-store URI for operator spill overflow. |
| `state_uri` | `string` | none | Remote object-store URI for coordinator state leases and durable job metadata. |
| `job_store_tier` | `"auto" \| "memory" \| "scratch" \| "object-store"` | `"auto"` | Storage tier for job records and materialized results. |
| `auto_compact` | `bool` | `false` | Background maintenance checks on writable catalogs. |
| `max_concurrent_jobs` | `usize` | Auto-scaled | Maximum simultaneously executing jobs on the coordinator. |
| `max_queued_jobs` | `usize` | `max(4, concurrent * 4)` | Maximum queued jobs before returning HTTP `429`. |
| `slow_query_ms` | `u64` | none | Threshold in milliseconds for slow-query warnings and `goose_slow_queries_total`. |
| `max_input_rows` | `usize` | `1,000,000` | Maximum rows permitted when binding a retained job result via `inputs`. |
| `max_input` *(alias `max_input_bytes`)* | `ByteSize` | `256MiB` | Maximum bytes permitted when binding a retained job result via `inputs`. |
| `result_cache_bytes` | `ByteSize` | `min(64MiB, mem / 16)` | Coordinator query result cache capacity (`0` disables). |
| `scale_out_threshold` | `ByteSize` | `64MiB` | Estimated scan bytes above which plans distribute across workers. |
| `max_local_scan` | `ByteSize` | none | Maximum estimated scan bytes allowed to execute locally on the coordinator. |
| `drain_timeout` | `DurationSecs` | `"25s"` | Graceful drain timeout on `SIGTERM`. |
| `idle_exit` | `DurationSecs` | none | Automatic clean shutdown after being idle with zero active jobs. |

### 5. `[auth]`

Client authentication, worker cluster credentials, JWT/OIDC verification, and per-catalog RBAC:

| Key | Type | Description |
| --- | --- | --- |
| `token_file` / `token` | `path` / `string` | Single static client Bearer credential (prefer `token_file` with mode `0600`). |
| `cluster_token_file` / `cluster_token_files` | `path` / `path[]` | Shared secret file(s) authenticating `/api/v1/internal/worker/*` and direct worker TCP RPCs (supports multi-line / multi-file dual-key rotation; first key is primary). |
| `[[auth.tokens]]` | array of tables | Scoped static principals: `sha256` (64-hex digest) or `token`, `subject`, `tenant` (default `"default"`), `roles` (`string[]`, including `"managed-writer:<owner>"`), `scopes` (`query:read`, `query:maintain`, `query:write`, `workspace:override`, `notebook:read`, `notebook:write`, `metrics:read`, `cluster:admin`), and optional `quota = { max_memory, max_timeout, max_scan, max_concurrency }`. |
| `hmac_secret_file` / `hmac_secret` | `path` / `string` | Shared secret verifying `HS256` client JWTs, paired with optional `hmac_issuer` and `hmac_audience`. |
| `oidc_issuer`, `oidc_audience`, `oidc_jwks_uri` | `string` | OIDC / JWKS settings verifying `RS256` / `ES256` client JWTs. |
| `tenant_claim` | `string` | JWT claim mapped to the request's `Principal.tenant` label. |
| `default_deny` | `bool` | When `true`, catalogs omitted from `[auth.catalogs.*]` deny non-admin callers by default. |
| `[auth.catalogs.<name>]` | table | Per-catalog role policy: `public` (`bool`), `allow_roles` (`string[]` for read), `maintain_roles` (`string[]` for `OPTIMIZE`), and `write_roles` (`string[]` for DDL/DML). |

## Public `GOOSE_*` Environment Variables (Tier 1)

Only the environment variables below belong to the Tier-1 `1.x` SemVer contract. Unlisted `GOOSE_*` variables are internal debug/test hooks.

| Variable | Maps To | Description |
| --- | --- | --- |
| `GOOSE_CONFIG` | `--config` (client) | Client `goose.toml` path (`sql`, `copy`, `inspect`, `diff`, `job`, `mcp`, `workspace`). |
| `GOOSE_SERVER_CONFIG` | `--config` (`serve`/`worker`) | Server/worker `goose.toml` path (isolated from client `GOOSE_CONFIG`). |
| `GOOSE_NO_CONFIG` | `--no-config` | Set `1` or `true` to skip implicit `~/.config/goose/goose.toml`. |
| `GOOSE_CONNECT` | `-C`, `--connect` | Remote coordinator URL, `flock://<name>`, or `[connection.<name>]`. |
| `GOOSE_TOKEN` / `GOOSE_TOKEN_FILE` | `--token` / `--token-file` | Bearer token literal or file path (`--token` and `--token-file` are mutually exclusive). |
| `GOOSE_CATALOG` | `--catalog` | Default catalog path or URI. |
| `GOOSE_WORKSPACE` | `-w`, `--workspace` | `Goosefile.toml` path or remote URI. |
| `GOOSE_WORKSPACE_AUTH_FILE` | — | Local `Goosefile.toml` supplying scoped credentials to fetch a private remote `GOOSE_WORKSPACE` URI. |
| `GOOSE_PROFILE` | `--profile` | Active `[profiles.<name>]` overlay in `Goosefile.toml`. |
| `GOOSE_FLOCK_DIR` | — | State directory for local `goose flock` processes and `recent_jobs.jsonl`. |
| `GOOSE_FORMAT` | `--format` | Default output format (`table`, `markdown`, `csv`, `tsv`, `json`, `jsonl`). |
| `GOOSE_TIMING` | `--timing` | Print query wall time on `stderr` (`1` / `true`). |
| `GOOSE_AGENT_MODE` | `--agent` / `--no-agent` | Force-enable (`1`/`true`) or suppress (`0`/`false`) CLI agent mode. |
| `GOOSE_HISTORY` | `[client].history_file` | Override REPL history file path. |
| `GOOSE_AI_CMD` | `[client].ai_cmd` | External command for REPL `? <question>` SQL drafting. |
| `GOOSE_LOG_LEVEL` / `GOOSE_LOG_FORMAT` | `--log-level` / `--log-format` | Stderr diagnostic verbosity (`error`..`trace`) and format (`text` \| `json`). |
| `GOOSE_ERROR_TRACE` | — | Include extended cause chains in CLI diagnostics (`1` / `true`). |
| `GOOSE_THREADS` | `--threads` | Morsel execution thread count. |
| `GOOSE_MEMORY_LIMIT` | `--memory-limit` | Execution `MemoryPool` capacity (`ByteSize`). |
| `GOOSE_SCRATCH_DIR` | `--scratch-dir` | Local disposable spill, cache, and scratch result directory. |
| `GOOSE_REMOTE_SPILL_URI` | `--remote-spill-uri` | Remote object-store URI for spill overflow. |
| `GOOSE_CACHE_DIR` / `GOOSE_CACHE_DISK` / `GOOSE_CACHE_MEMORY` | `--cache-dir` / `--cache-disk` / `--cache-memory` | Object cache directory, L2 disk capacity, and L1 RAM capacity. |
| `GOOSE_STATE_URI` / `GOOSE_JOB_STORE_TIER` | `--state-uri` / `--job-store-tier` | Coordinator state lease URI and job retention tier (`auto`, `memory`, `scratch`, `object-store`). |
| `GOOSE_HTTP_ADDR` / `GOOSE_PG_PORT` | `--http` / `--pg-port` | Coordinator HTTP bind address and optional PostgreSQL wire port. |
| `GOOSE_READ_ONLY` / `GOOSE_ALLOW_LOCAL_PATHS` | `--read-only` / `--allow-local-paths` | Server read-only lock and local-path policy (`true` / `false`). |
| `GOOSE_GRANTS` | `--grant` | Comma- or newline-separated `<r\|m\|rw>:<uri>` storage confinement grants. |
| `GOOSE_INSECURE_NO_AUTH` | `--insecure-no-auth` | Allow unauthenticated non-loopback `goose serve` binds (`true` / `false`). |
| `GOOSE_CORS_ALLOW_ORIGIN` | `--cors-allow-origin` | Allowed cross-origin browser `Origin` values. |
| `GOOSE_CLUSTER_TOKEN_FILE` | `--cluster-token-file` | Shared cluster credential file for worker registration, heartbeats, and TCP shuffle. |
| `GOOSE_HMAC_SECRET` / `GOOSE_HMAC_SECRET_FILE` / `GOOSE_HMAC_ISSUER` / `GOOSE_HMAC_AUDIENCE` | `[auth].hmac_*` | `HS256` JWT verification secret and issuer/audience constraints. |
| `GOOSE_OIDC_ISSUER` / `GOOSE_OIDC_AUDIENCE` / `GOOSE_OIDC_JWKS_URI` / `GOOSE_TENANT_CLAIM` | `[auth].oidc_*` | OIDC / JWKS JWT verification settings and tenant claim name. |
| `GOOSE_DEFAULT_TIMEOUT` *(alias `GOOSE_DEFAULT_TIMEOUT_SECS`)* | `--default-timeout` | Default per-job execution deadline. |
| `GOOSE_DEFAULT_MAX_SCAN` | `--default-max-scan` | Default per-job scan byte ceiling. |
| `GOOSE_MAX_CONCURRENT_JOBS` / `GOOSE_MAX_QUEUED_JOBS` | `--max-concurrent-jobs` / `--max-queued-jobs` | Coordinator active and queued job admission limits. |
| `GOOSE_SLOW_QUERY_MS` | `--slow-query-ms` | Slow-query logging and counter threshold in milliseconds. |
| `GOOSE_MAX_INPUT_ROWS` / `GOOSE_MAX_INPUT_BYTES` | `[server].max_input_rows` / `max_input` | Caps on retained job results bound via `inputs`. |
| `GOOSE_RESULT_CACHE_BYTES` | `--result-cache-bytes` | Coordinator query result cache budget. |
| `GOOSE_DRAIN_TIMEOUT` *(alias `GOOSE_DRAIN_TIMEOUT_SECS`)* | `--drain-timeout` | `SIGTERM` drain grace period on `serve` and `worker`. |
| `GOOSE_IDLE_EXIT` *(alias `GOOSE_IDLE_EXIT_SECS`)* | `--idle-exit` | Automatic idle exit duration on `serve`, `worker`, and `flock`. |
| `GOOSE_COORDINATOR_URL` | `worker --join` | Coordinator URL joined by `goose worker`. |
| `GOOSE_WORKER_TRANSPORT` | `worker --transport` | Worker control channel mode (`direct` \| `tunnel`). |
| `GOOSE_ADVERTISE_HOST` *(plus `POD_IP`)* | `worker --advertise` | Externally routable worker IP/hostname advertised for direct TCP shuffle. |
| `GOOSE_SCALE_OUT_THRESHOLD` / `GOOSE_MAX_LOCAL_SCAN` | `--scale-out-threshold` / `--max-local-scan` | Coordinator distributed fan-out threshold and local-execution scan cap. |
| `GOOSE_SHUFFLE_MODE` / `GOOSE_SHUFFLE_COMPRESSION` / `GOOSE_SHUFFLE_URI` | `--shuffle-mode` / `--shuffle-compression` / `--shuffle-uri` | Distributed shuffle transport, wire compression, and explicit remote object-store URI. |
