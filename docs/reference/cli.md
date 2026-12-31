---
title: CLI (goose)
description: Complete command-line reference for the goose binary — 12 subcommands, flags, bare-file and stdin shorthands, output modes, exit codes, and REPL / TUI Data Explorer commands.
---

# CLI (`goose`)

The single `goose` executable runs embedded analytical SQL, inspects/copies/diffs data files without SQL boilerplate, serves Model Context Protocol (MCP) tools, hosts stateless HTTP coordinators and workers, manages local Flocks and remote jobs, and validates `Goosefile.toml` workspaces. Passing a file path or SQL query directly to `goose` invokes `goose sql` automatically.

For `goose.toml` sections and `GOOSE_*` environment variables, see [`goose.toml` & Env Vars](./configuration.md).

## Quick Examples

```sh
# Preview a local file or directory (TTY opens Data Explorer; pipe prints tabular preview)
goose ./exports/orders.parquet | head

# Query a positional file directly as `_` (or by its file stem)
goose ./exports/orders.parquet "SELECT * FROM _ WHERE o_totalprice > 250000 LIMIT 5"

# Auto-sniff piped JSONL, CSV, TSV, Parquet, or .goose on stdin as `_` (or `stdin`)
cat events.jsonl | goose "SELECT * FROM _ WHERE latency_ms > 20 LIMIT 10"

# Zero-SQL verbs: inspect statistics, convert/copy datasets, and diff schemas/rows
goose inspect ./exports/orders.parquet --format json --sample 3
goose copy ./raw.csv ./clean.parquet --where "amount > 0" --compression zstd --overwrite
goose diff ./before.parquet ./after.parquet --key id

# Generate shell completions and validate a workspace
goose completions zsh > ~/.zfunc/_goose
goose workspace check ./Goosefile.toml --show --format json

# Print terminal operator profile or export .gprof.jsonl / .html / .svg / .json
goose --perf "CALL sample_query('tpch', 9)"
goose --perf-out report.html "CALL sample_query('tpch', 9)"
```

## Subcommands

| Subcommand | Purpose |
| --- | --- |
| `goose sql` *(default)* | Execute SQL, preview files/directories, auto-sniff piped `stdin`, profile queries (`--perf` / `--perf-out`), or open the inline TUI REPL. |
| `goose inspect` | Report schema, row count, null rates, cardinality, top values, numeric percentiles, and data quality flags for files, URIs, `stdin` (`-`), or catalog relations. |
| `goose copy` | Copy or convert between CSV, TSV, JSON/JSONL, Parquet, `.goose`, `stdin`/`stdout` (`-`), and local or remote catalog tables. |
| `goose diff` | Compare schemas, summaries, and keyed or multiset rows across two files, URIs, or catalog relations (`0` identical, `1` diff, `2` error). |
| `goose completions` | Emit static completion scripts for `bash`, `zsh`, `fish`, or `powershell`. |
| `goose mcp` | Run the stdio MCP (`2025-03-26` / `2024-11-05`) server exposing 8 bounded catalog, plan, and SQL tools. |
| `goose ui` | Start a loopback-only local Web Console on `127.0.0.1` (`-w ./Goosefile.toml --watch` hot-reloads an explicit `Goosefile.toml`). |
| `goose serve` | Start the stateless HTTP/1.1 coordinator (`/api/v1/*`, `/metrics`, optional `--pg-port`, and embedded Web Console). |
| `goose worker` | Join a coordinator as a stateless execution worker (`--join`) or manage registered workers (`list`, `drain`, `undrain`). |
| `goose job` | List (`ls`), inspect (`show`), wait on (`wait`), read/export (`result`), or cancel (`cancel`) remote coordinator jobs. |
| `goose flock` | Manage shared local Flocks (`profiles`, `up`, `ls`, `status`, `down`) joined via `-C flock://<name>` (ordinary attachment uses read-only reader credentials). |
| `goose workspace` | Initialize (`init`), validate/inspect (`check`), compare (`diff`), or reload (`reload`) a [`Goosefile.toml`](./workspace-dsl.md). |

## Global Flags

| Flag | Env Var | Default | Description |
| --- | --- | --- | --- |
| `--config <FILE>` | `GOOSE_CONFIG` (`GOOSE_SERVER_CONFIG` on `serve`/`worker`) | `~/.config/goose/goose.toml` | Explicit TOML configuration file applied after user `goose.toml`. |
| `--no-config` | `GOOSE_NO_CONFIG=1` | `false` | Skip implicit user `goose.toml` (explicit `--config`, `GOOSE_*`, and CLI flags still apply). |
| `-C`, `--connect <TARGET>` | `GOOSE_CONNECT` | `[client].connect` | Coordinator target: `http(s)://URL`, `flock://<name>`, or named `[connection.<name>]` (conflicts with `--catalog`; `goose mcp` requires explicit `-C`/`--connect` rather than `GOOSE_CONNECT` or `[client].connect`). |
| `--token <TOKEN>` | `GOOSE_TOKEN` | none | Bearer credential for remote coordinator calls (conflicts with `--token-file`). |
| `--token-file <PATH>` | `GOOSE_TOKEN_FILE` | none | Path to Bearer credential file (conflicts with `--token`; keep mode `0600` on Unix). |
| `--log-level <LEVEL>` | `GOOSE_LOG_LEVEL` | Silent (`warn` + execution info on `serve`/`worker`) | Minimum stderr diagnostic level: `error`, `warn`, `info`, `debug`, or `trace`. |
| `--log-format <FMT>` | `GOOSE_LOG_FORMAT` | `text` | Stderr log encoding: `text` or `json`. |
| `-V`, `--version` | — | — | Print build version and short Git SHA. |

## `goose sql`

```sh
goose [CATALOG_OR_FILE] [SQL] [OPTIONS]
goose sql [CATALOG_OR_FILE] [SQL] [OPTIONS]
```

| Flag | Short / Alias | Env Var | Default | Description |
| --- | --- | --- | --- | --- |
| `--catalog <PATH_OR_URI>` | `<CATALOG>` | `GOOSE_CATALOG` | `:memory:` | Local directory, object-store URI, Iceberg REST URL, or `sample://...` URI. |
| `-w`, `--workspace <FILE>` | — | `GOOSE_WORKSPACE` | Auto-discovered locally | `Goosefile.toml` or `Goosefile` path/URI (never auto-discovered when `--connect` is active). |
| `--profile <NAME>` | — | `GOOSE_PROFILE` | none | Activate `[profiles.<name>]` overlay in the loaded `Goosefile.toml`. |
| `--no-workspace` | — | — | `false` | Disable automatic local `Goosefile` discovery. |
| `-c`, `--command <SQL>` | `<SQL>` | — | Interactive REPL | Execute SQL string and exit. |
| `-f`, `--file <FILE>` | — | — | none | Execute SQL script from `FILE` (`-f -` reads SQL from `stdin`). |
| `--input-format <FMT>` | — | — | `auto` | Override piped `stdin` sniffing: `auto`, `sql`, `csv`, `tsv`, `json`, `jsonl` (`ndjson`), `parquet`, or `goose`. |
| `--input <ALIAS=SRC>` | — | — | none | Bind a local file, local scratch draft ID, or remote job ID/reference as a table alias (repeatable; stages local files automatically via `/api/v1/uploads` when `--connect` is set). |
| `--param <NAME=VALUE>` | — | — | none | Bind a named `$NAME` scalar parameter (JSON scalar syntax; unquoted text binds as string; repeatable). |
| `--detach` | — | — | `false` | Submit a remote job asynchronously and print its reference (`--format json` prints `{job_id, coordinator_id, ref}`). |
| `--tag <NAME>` | — | — | none | With `--detach`, record the job in local history as `@<NAME>`. |
| `--coordinator-id <ID>` | — | — | none | Pin remote submission and `--input` lookups to a specific coordinator ID (`409` on mismatch). |
| `--write-origin <ORIGIN>` | — | — | `adhoc` | Writer authority for local or remote statements: `adhoc`, `override`, or `managed:<owner>`. |
| `--idempotency-key <KEY>` | — | — | none | Idempotency key for a single remote SQL statement (requires `--connect`). |
| `--format <FMT>` | — | `GOOSE_FORMAT` | `table` | `table`, `markdown` (`md`), `csv`, `tsv`, `json`, or `jsonl` (`ndjson`). |
| `-x`, `--expanded` | — | — | `false` | Render vertical key-value record cards. |
| `--ascii` | — | — | `false` | Force plain ASCII borders in `table` output. |
| `--agent` / `--no-agent` | — | `GOOSE_AGENT_MODE` | Auto-detected | Compact typed Markdown (`| col:TYPE |`, 50-row cap) when `--format` is omitted, `[goose] elapsed=... placement=...` stderr cost summary, and JSON errors on `stderr`; composes with `--format jsonl`. |
| `--no-header` | `--no-headers` | — | `false` | Omit column headers in tabular formats. |
| `--timing` / `--no-timing` | — | `GOOSE_TIMING` | `false` | Print or suppress `Time: <ms> ms` on `stderr`. |
| `--explain` | — | — | `false` | Print logical and physical query plans to `stderr`. |
| `--perf` | — | — | `false` | Print operator execution profile summary to `stderr` (included under `profile` in `--format json`). |
| `--perf-out <PATH>` | — | — | none | Export execution profile to `.gprof.jsonl`, `.html`, `.svg`, or `.json`. |
| `--threads <N>` | — | `GOOSE_THREADS` | Host/cgroup CPUs | Morsel driver thread count (`>= 1`). |
| `--memory-limit <SIZE>` | — | `GOOSE_MEMORY_LIMIT` | `80%` of host/cgroup RAM `M` | Per-query execution `MemoryPool` cap. |
| `--scratch-dir <DIR>` | — | `GOOSE_SCRATCH_DIR` | none (zero disk writes) | Enables `<DIR>/spill` and `<DIR>/cache`; passing `--scratch-dir` explicitly on `goose sql` also retains foreground results as `<query_id>.goose`. |
| `--cache-dir <DIR>` | — | `GOOSE_CACHE_DIR` | `<scratch-dir>/cache` | L2 disk object cache root (`auto` selects mounted cloud NVMe on `serve`/`worker`). |
| `--cache-disk <SIZE>` | — | `GOOSE_CACHE_DISK` | `min(M / 8, 8GiB)` | L2 disk object cache capacity (`0` disables disk caching). |
| `--cache-memory <SIZE>` | — | `GOOSE_CACHE_MEMORY` | `clamp(M / 16, 256MiB, 2GiB)` | L1 in-memory object cache capacity. |

## Zero-SQL Verbs & `goose mcp`

### `goose inspect`, `goose copy` & `goose diff`

- **`goose inspect <TARGET> [--sample N] [--max-scan-rows N] [--format FMT] [--agent] [--show-sql]`**: Profiles a file (`.parquet`, `.pq`, `.csv`, `.tsv`, `.json`, `.jsonl`/`.ndjson`, `.goose`, plus `.gz`/`.zst` text), directory, `stdin` (`-`), URI, or local/remote catalog relation (accepts `-w`/`--profile` and `-C`/`--connect` with `--token*`, running `ephemeral: true` `/api/v1/query` calls and staging local files or `stdin` automatically when `-C` is set). Scans up to `--max-scan-rows` rows per relation (`100,000` by default; `0` for complete statistics) and reports column SQL types, null counts/fractions, min/max, `distinct_count`, `top_values` (when cardinality `<= 100`), numeric `percentiles` (`avg`, `std`, `q25`, `q50`, `q75`), and quality `diagnostics` (`all_null`, `high_null_rate`, `constant`, `whitespace_padded`).
- **`goose copy <SRC> <DST>`**: Copies or converts across files (`.parquet`/`.pq`, `.csv`, `.tsv`, `.json` local/stdout array, `.jsonl`/`.ndjson`, `.goose`), URIs, `stdin`/`stdout` (`-`), and local/remote catalog tables. Accepts `--from-format`, `--to-format`, `--overwrite`, `--append`, `--compression`, `--delimiter`, `--no-header`, `--where <EXPR>`, `--limit <N>`, `--force`, `--show-sql`, `-w`/`--profile`/`--catalog`, and `-C`/`--token*`. File destinations emit `OVERWRITE false` unless `--overwrite` is passed; remote JSON array output is unsupported (use `.jsonl` / `--to-format jsonl`).
- **`goose diff <LEFT> <RIGHT>`**: Compares schema (`DESCRIBE`), summary deltas, and keyed (`--key col1,col2`, verifying uniqueness on both sides) or multiset (`EXCEPT ALL`) row differences across files (including `.pq`), URIs, or catalog relations (`--limit N`, `--format table|json`, `--agent`, `--show-sql`, `-w`/`--profile`, and `-C`/`--connect` with `--token*`, staging any local file side via `/api/v1/uploads` when comparing against a remote relation). Exits `0` when identical, `1` when differences exist, and `2` on error.

### `goose mcp`

Serves Model Context Protocol `2025-03-26` (and `2024-11-05`) over `stdin`/`stdout` (read-only by default; pass `--allow-writes` to permit DDL/DML in `query`). Remote mode requires an explicit `-C`/`--connect` flag (`goose mcp` does not inherit `GOOSE_CONNECT` or `[client].connect` and exposes no `--no-workspace` flag). Bounds output with `--max-rows` (default `100`, `1..=1,000`), `--max-output-bytes` (default `32,768`), and `--max-scan-bytes`:

| MCP Tool | Arguments | Behavior |
| --- | --- | --- |
| `workspace_status` | `{}` | Reports `source` (`"Goosefile"`, `"memory"`, or `"remote"`), `profile`, `read_only`, `catalogs` (each with `name`, `kind`, `read_only`, `is_default`), `truncated`, and active `max_scan_bytes`, `max_rows`, and `max_output_bytes` limits. |
| `list_catalogs` | `{}` | Lists visible `catalogs` (`name`, `kind`, `read_only`, `is_default`) and `schemas` (`SHOW SCHEMAS`). |
| `list_tables` | `{catalog?, schema?, pattern?}` | Lists visible tables and views filtered by catalog, schema, or `LIKE` pattern. |
| `describe_table` | `{table, sample_rows?}` | Returns column names, SQL types, nullability, and `0..=5` preview rows. |
| `summarize_table` | `{table, max_scan_rows?}` | Computes 12-column `SUMMARIZE` statistics over `table` (optional sample cap `1..=10,000,000`). |
| `sample_table` | `{table, rows?, seed?}` | Samples `1..=50` rows (default `10`) with optional deterministic `seed`. |
| `explain_query` | `{sql}` | Returns the logical and physical `EXPLAIN` plan for a single read-only query. |
| `query` | `{sql}` | Executes one SQL statement (read-only unless `--allow-writes`) and returns bounded rows and types. |

## `goose serve`

`goose serve` never auto-discovers `./Goosefile.toml`; pass `-w FILE` (`s3://...` remote `Goosefile.toml` supported with `--watch` and optional `GOOSE_WORKSPACE_AUTH_FILE`) or set `[server].workspace`. Non-loopback `--http` addresses require client authentication, `--dev-token`, or `--insecure-no-auth`.

| Flag | Env Var | `goose.toml` Key | Default | Description |
| --- | --- | --- | --- | --- |
| `--http <HOST:PORT>` | `GOOSE_HTTP_ADDR` | `[server].http` | `127.0.0.1:8080` | HTTP listener for `/api/v1/*`, `/metrics`, and Web Console (aliases `--listen`, `--bind`). |
| `--pg-port <PORT>` | `GOOSE_PG_PORT` | `[server].pg_port` | off | Optional PostgreSQL v3 wire listener on the HTTP bind IP (`0` picks an ephemeral port). |
| `-w`, `--workspace <FILE>` | `GOOSE_WORKSPACE` | `[server].workspace` | none | Server `Goosefile.toml` (`--watch` polls local files every `500 ms` and remote ETags every `5 s`; `SIGHUP` reloads on Unix). |
| `--catalog <URI>` | `GOOSE_CATALOG` | `[server].catalog` | none | Single baseline catalog directory, object-store URI, Iceberg REST URL, or `sample://...` URI. |
| `--token` / `--token-file` | `GOOSE_TOKEN` / `GOOSE_TOKEN_FILE` | `[auth].token_file` | none | Static client Bearer credential. |
| `--cluster-token-file <PATH>` | `GOOSE_CLUSTER_TOKEN_FILE` | `[auth].cluster_token_file` | Single static `--token*` | Shared secret authenticating `/api/v1/internal/worker/*` and direct worker TCP RPCs. |
| `--dev-token` | — | — | `false` | Generate a random 256-bit Bearer token at startup and print it once to `stderr`. |
| `--insecure-no-auth` | `GOOSE_INSECURE_NO_AUTH` | — | `false` | Permit unauthenticated non-loopback binds (logs a startup warning). |
| `--read-only` | `GOOSE_READ_ONLY` | `[server].read_only` | `false` | Reject all SQL writes, uploads, and per-request workspace overrides. |
| `--allow-local-paths` | `GOOSE_ALLOW_LOCAL_PATHS` | `[server].allow_local_paths` | `false` | Allow local filesystem paths outside declared server catalogs. |
| `--grant <MODE:URI>` | `GOOSE_GRANTS` | `[server].grants` | `[]` | Repeatable storage prefix confinement (`<r\|m\|rw>:<path-or-uri>`). |
| `--cors-allow-origin <ORIGIN>` | `GOOSE_CORS_ALLOW_ORIGIN` | `[server].cors_allow_origins` | `[]` | Repeatable allowed browser `Origin` (never `*` or `null`). |
| `--shuffle-mode <MODE>` | `GOOSE_SHUFFLE_MODE` | `[server].shuffle_mode` | `auto` | `auto`, `direct-tcp` (`direct_tcp`), or `object-store` (`object_store`). |
| `--shuffle-uri <URI>` | `GOOSE_SHUFFLE_URI` | `[server].shuffle_uri` | none | Explicit remote object-store URI required for `object-store` shuffle (no implicit warehouse fallback; local paths rejected). |
| `--remote-spill-uri <URI>` | `GOOSE_REMOTE_SPILL_URI` | `[server].remote_spill_uri` | none | Remote object-store URI for spill overflow when local scratch is full or absent. |
| `--state-uri <URI>` | `GOOSE_STATE_URI` | `[server].state_uri` | none | Remote object-store URI for coordinator state leases and durable job records. |
| `--job-store-tier <TIER>` | `GOOSE_JOB_STORE_TIER` | `[server].job_store_tier` | `auto` | `auto`, `memory`, `scratch`, or `object-store`. |
| `--default-timeout <DUR>` | `GOOSE_DEFAULT_TIMEOUT` | `[execution].timeout` | none | Default per-job execution deadline (`30s`, `5m`, or integer seconds). |
| `--default-max-scan <SIZE>` | `GOOSE_DEFAULT_MAX_SCAN` | `[execution].max_scan` | none | Default per-job scan byte ceiling. |
| `--max-concurrent-jobs <N>` | `GOOSE_MAX_CONCURRENT_JOBS` | `[server].max_concurrent_jobs` | Auto-scaled | Concurrent active job slots before queuing. |
| `--max-queued-jobs <N>` | `GOOSE_MAX_QUEUED_JOBS` | `[server].max_queued_jobs` | `max(4, concurrent * 4)` | Admission queue ceiling before HTTP `429` (`quota_exceeded`). |
| `--result-cache-bytes <SIZE>` | `GOOSE_RESULT_CACHE_BYTES` | `[server].result_cache_bytes` | `min(64MiB, mem / 16)` | Coordinator result cache budget (`0` disables). |
| `--scale-out-threshold <SIZE>` | `GOOSE_SCALE_OUT_THRESHOLD` | `[server].scale_out_threshold` | `64MiB` | Estimated scan bytes above which queries fan out across healthy workers. |
| `--max-local-scan <SIZE>` | `GOOSE_MAX_LOCAL_SCAN` | `[server].max_local_scan` | none | Require a remote worker lease when estimated scan bytes exceed this threshold. |
| `--slow-query-ms <MS>` | `GOOSE_SLOW_QUERY_MS` | `[server].slow_query_ms` | off | Slow-query warning log and metric threshold in milliseconds. |
| `--auto-compact` | — | `[server].auto_compact` | `false` | Background compaction checks on writable catalogs. |
| `--drain-timeout <DUR>` | `GOOSE_DRAIN_TIMEOUT` | `[server].drain_timeout` | `25s` | In-flight job drain window on `SIGTERM`. |
| `--idle-exit <DUR>` | `GOOSE_IDLE_EXIT` | `[server].idle_exit` | none | Cleanly exit after being idle with zero active jobs for `<DUR>`. |
| `--open` | — | — | `false` | Open the Web Console in the default browser after binding. |

## `goose ui`

`goose ui [PATH]` launches a loopback-only (`127.0.0.1`) local Web Console and opens the browser automatically when a desktop session is detected. Like `goose serve`, `goose ui` does not auto-discover `./Goosefile.toml`; pass `-w ./Goosefile.toml` (or set `GOOSE_WORKSPACE` / `[server].workspace`) when using `--watch`.

| Flag | Env Var | `goose.toml` Key | Default | Description |
| --- | --- | --- | --- | --- |
| `[PATH]` | — | — | Current directory | Positional local directory or data file mounted in the workbench (conflicts with `--catalog`). |
| `--catalog <URI>` | — | — | none | Local warehouse directory, `:memory:`, or remote catalog URI (conflicts with `[PATH]`). |
| `-w`, `--workspace <FILE>` | `GOOSE_WORKSPACE` | `[server].workspace` | none | Explicit `Goosefile.toml` path or URI (required for `--watch` hot reload). |
| `--profile <NAME>` | `GOOSE_PROFILE` | — | none | Activate `[profiles.<name>]` overlay in the loaded `Goosefile.toml`. |
| `--port <PORT>` | — | — | `8080` (or free port) | Loopback TCP port on `127.0.0.1`; omitting `--port` tries `8080` and falls back to an ephemeral port. |
| `--no-open` | — | — | `false` | Suppress automatic browser launch after startup. |
| `--read-only` | `GOOSE_READ_ONLY` | `[server].read_only` | `false` | Start the local workbench in read-only mode. |
| `--watch` | — | — | `false` | Poll the explicitly configured workspace file and hot-reload on change (`SIGHUP` also reloads on Unix). |
| `--threads <N>` | `GOOSE_THREADS` | `[execution].threads` | Host/cgroup CPUs | Morsel execution driver thread count. |
| `--memory-limit <SIZE>` | `GOOSE_MEMORY_LIMIT` | `[execution].memory_limit` | `80%` of RAM `M` | Per-query execution `MemoryPool` cap. |
| `--scratch-dir <DIR>` | `GOOSE_SCRATCH_DIR` | `[execution].scratch_dir` | none | Optional local scratch directory for disk spill (`goose ui` does not accept `--cache-dir`). |

## `goose worker`, `goose job`, `goose flock` & `goose workspace`

### `goose worker`

- **Start worker**: `goose worker --join <URL>` (`GOOSE_COORDINATOR_URL`) with `--cluster-token-file`, `--config` (`GOOSE_SERVER_CONFIG`), `--transport <direct|tunnel>` (`GOOSE_WORKER_TRANSPORT`, default `direct`), `--direct-bind <HOST:PORT>`, `--advertise <HOST:PORT>` (`GOOSE_ADVERTISE_HOST` / `POD_IP`), `--id <ID>`, `--threads`, `--memory-limit`, `--scratch-dir`, `--cache-*`, `--remote-spill-uri`, `--drain-timeout`, and `--idle-exit`.
- **Manage workers**: `goose worker list` (`ls`), `goose worker drain <ID> [--wait --timeout 60s]`, and `goose worker undrain <ID>` (all supporting `-C`/`--connect`, `--token*`, and `--format table|json`).

<a id="goose-flock-profiles"></a>

### `goose flock`, `goose job` & `goose workspace`

| Command | Options & Behavior |
| --- | --- |
| `goose flock profiles` | Lists recommended physical per-node presets (`dev`, `small`, `medium`, `large`) and validates `--node-size`, `--threads`, `--memory-limit`, `--workers` against host capacity (`--format table\|json`). |
| `goose flock up <NAME>` | Starts a background local Flock with state resolved in order: `$GOOSE_FLOCK_DIR`, `$XDG_STATE_HOME/goose/flocks`, `$HOME/.local/state/goose/flocks`, then the system temporary directory (`--node-size`, `--threads`, `--memory-limit`, `--workers`, `--idle-exit`, `-w`, `--scale-out-threshold <SIZE>`, `--max-local-scan <SIZE>`, `--pg-port`). Warm workers handle scans above `--scale-out-threshold` (default `64MiB`); scans above `--max-local-scan` require workers. |
| `goose flock ls \| status <NAME> \| down <NAME>` | Lists running local Flocks, inspects coordinator/worker health, or drains and stops `<NAME>`. |
| `goose job ls \| show <REF> \| wait <REF> \| cancel <REF>` | Lists or manages remote jobs (`<REF>` accepts `job_...`, `<connection>:<job_id>`, `@last`, or `@<tag>`; `ls` and `show` accept `--format table\|json` honoring `GOOSE_FORMAT`, `goose.toml` `[client].format`, TTY, and `--agent`; `-v`/`--verbose` includes plans and profiles). Local SQL can also query cached results via `job('<REF>')`. |
| `goose job result <REF>` | Streams, paginates (`--limit`, `--offset`), or exports (`-o <PATH>`) results for a `SUCCEEDED` job. |
| `goose workspace init [FILE]` | Writes a starter `Goosefile.toml` without overwriting existing files. |
| `goose workspace check [FILE]` | Validates offline by default (`--online` probes credentials and catalogs; `--show` prints resolved redacted config in `text`, `json`, or `toml`; `--schema` prints JSON Schema; `--posture trusted\|remote`; `--profile <NAME>`). |
| `goose workspace diff <OLD> <NEW>` | Diffs two `Goosefile.toml` definitions (`--profile <NAME>`). |
| `goose workspace reload` | Calls `POST /api/v1/cluster/reload` on `--connect`. |

## Output Formats & Exit Codes

| `--format` | Output Encoding |
| --- | --- |
| `table` | Unicode box grid with type subheaders and execution placement (`· local`, `· flock <name> (coordinator)`, `· flock <name> (N workers)`) on a TTY (`--ascii` or piped `stdout` emits ASCII `+---+`; `-x` emits vertical cards with placement). |
| `markdown` (`md`) | GitHub-flavored Markdown table with right-aligned numeric columns. |
| `csv` / `tsv` | RFC 4180 CSV or escaped TSV (`NULL` renders as `""` unless overridden via `[client].null_value` or `.nullvalue`). |
| `json` | JSON envelope `{ query_id, routing_mode, wall_ms, total_rows, columns, rows, sink_summary, encode_report, scratch_id?, profile? }` per statement. |
| `jsonl` (`ndjson`) | One JSON object per row (`Variant` inlined as JSON, SQL `NULL` as `null`). |

| Exit Code | Condition |
| --- | --- |
| `0` | Success, `--help` / `--version`, or downstream broken pipe (such as `\| head`). |
| `1` | SQL, authentication, configuration, transport, or `workspace check` error (including unreadable workspace files), or differences found by `goose diff`. |
| `2` | CLI flag parse error or `goose diff` usage/runtime failure. |
| `130` | Interrupted by `SIGINT` (`Ctrl-C`) during non-interactive execution. |

## Interactive REPL & TUI Data Explorer

Running `goose` or `goose sql` on a TTY opens the inline TUI REPL (preserving native terminal scrollback):

- **Dot-commands**: `.help` (`?`, `\?`), `.catalogs` (`\l`), `.use <cat[.ns]>`, `.tables [pat]` (`\dt`), `.schema [tbl]` (`\d`), `.describe <tbl>`, `.summarize <tbl>`, `.settings [key]`, `.workspace [show|init|load|save|reset]`, `.format [fmt]` (`.mode`), `.expanded [off|on|auto]` (`\x`), `.maxrows [N|off]`, `.nullvalue [str]`, `.headers [on|off]`, `.timing [on|off]` (`.timer`, `\timing`), `.echo [on|off]`, `.explain [on|off]`, `.perf [on|off|export [--no-sql] <file>]`, `.set [key [val]]`, `.connect [target|local]`, `.output [path|stdout]`, `.once <path>`, `.read <path>` (`\i`), `.history [N|clear]`, `.cd [path]`, `.clear`, and `.quit` (`.exit`, `\q`).
- **Inline TUI Data Explorer (`Ctrl+O` / `F2`, or `goose <file>`)**: Compiles interactive grid actions into undoable SQL queries — `f` column filter, `=` match highlighted cell, `s` cycle sort (column-header click is available in the mouse-enabled alternate-screen fallback), `g` group-by top-50 count (`SELECT col, COUNT(*) AS count FROM ... GROUP BY col ORDER BY count DESC LIMIT 50`), `n` cycle `IS NOT NULL` / `IS NULL`, `S` toggle `SUMMARIZE`, `u` / `Backspace` undo, `e` load compiled SQL into prompt editor, `x` / `Ctrl+S` export, and `Ctrl+B` Catalog & Schema Explorer.
- **Optional `? <question>` AI hook**: Pipes a `<= 16 KiB` schema-only JSON prompt (zero row data or credentials) to `$GOOSE_AI_CMD` and places the returned SQL into the prompt editor for review without auto-executing.
