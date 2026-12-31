---
title: CLI (goose)
description: Complete command-line reference for the goose binary — root Unix SQL filter and inline REPL, 8 subcommands, pure piped TSV, -o exports, exit codes, and REPL client commands.
---

# CLI (`goose`)

The single `goose` executable is a Unix SQL filter and inline interactive REPL (`goose [OPTIONS] [-c <SQL> | -f <FILE.sql>]`), and also hosts the local Web Console (`ui`), stateless HTTP coordinators (`serve`), elastic workers (`worker`), remote Flock operations (`flock`), remote job management (`job`), Model Context Protocol stdio tools (`mcp`), local `Goosefile.toml` scaffolding/validation (`workspace`), and shell completions (`completions`).

For `goose.toml` sections and `GOOSE_*` environment variables, see [`goose.toml` & Env Vars](./configuration.md).

## Quick Examples

```sh
# Query a local file directly and emit pure headerless TSV when piped
goose -c "SELECT o_orderkey, o_totalprice FROM './exports/orders.parquet' ORDER BY 2 DESC LIMIT 5" | head

# Auto-sniff piped JSONL, CSV, TSV, Parquet, or .goose on stdin as `_` (or `stdin`)
cat events.jsonl | goose -c "SELECT * FROM _ WHERE latency_ms > 20 LIMIT 10"

# Export results directly by file extension (`.parquet`, `.goose`, `.csv`, `.tsv`, `.jsonl`, `.json`, `.md`)
goose -c "SELECT * FROM './raw.csv' WHERE amount > 0" -o ./clean.parquet

# Profile schemas and column distributions with SQL
goose -c "SUMMARIZE './exports/orders.parquet'"

# Launch the loopback Web Console focused on a file or directory
goose ui ./exports/orders.parquet

# Generate shell completions and validate a local workspace
goose completions zsh > ~/.zfunc/_goose
goose workspace check ./Goosefile.toml --show --format json

# Print terminal operator profile or export .gprof.jsonl / .html / .svg / .json
goose --perf -c "CALL sample_query('tpch', 9)"
goose --perf-out report.html -c "CALL sample_query('tpch', 9)"
```

## Root Command & Subcommands

| Command | Purpose |
| --- | --- |
| `goose [OPTIONS] [-c <SQL> \| -f <FILE>]` | Root SQL filter & inline TUI REPL: runs `-c`/`-f`/piped SQL, auto-sniffs piped data as `_`, writes `-o <PATH>`, profiles (`--perf` / `--perf-out`), or opens the inline REPL on a TTY. |
| `goose completions` | Emit static completion scripts for `bash`, `zsh`, `fish`, or `powershell`. |
| `goose mcp` | Run the stdio MCP (`2025-03-26` / `2024-11-05`) server exposing 8 bounded catalog, plan, and SQL tools. |
| `goose ui [PATH]` | Start a loopback-only local Web Console on `127.0.0.1` with automatic temporary spill directory and focused `[PATH]` SQL prefill. |
| `goose serve` | Start the stateless HTTP/1.1 coordinator (`/api/v1/*`, `/metrics`, optional `--pg-port`, and embedded Web Console). |
| `goose worker` | Join a coordinator as a stateless execution worker daemon (`--join <URL>`). |
| `goose flock` | Operate a remote distributed Flock (`status`, `workers`, `drain <ID>`, `undrain <ID>`, `reload`). |
| `goose job` | List (`ls`), inspect (`show`), wait on (`wait`), read/export (`result`), or cancel (`cancel`) remote coordinator jobs. |
| `goose workspace` | Initialize (`init`) or validate/inspect (`check`) a local [`Goosefile.toml`](./workspace-dsl.md). |

Passing a bare positional SQL string or file path (such as `goose "SELECT 1"` or `goose ./orders.parquet`) or the removed `goose sql` subcommand exits with code `2` and a one-line `goose -c "..."` hint. Mistyped subcommands (such as `goose serv`) print spelling suggestions.

## Global Flags

| Flag | Env Var | Default | Description |
| --- | --- | --- | --- |
| `--config <FILE>` | `GOOSE_CONFIG` (`GOOSE_SERVER_CONFIG` on `serve`/`worker`) | `~/.config/goose/goose.toml` | Explicit TOML configuration file applied after user `goose.toml`. |
| `--no-config` | `GOOSE_NO_CONFIG=1` | `false` | Skip implicit user `goose.toml` (explicit `--config`, `GOOSE_*`, and CLI flags still apply). |
| `-C`, `--connect <TARGET>` | `GOOSE_CONNECT` | `[client].connect` | Coordinator target: `http(s)://URL` or named `[connection.<name>]` in `goose.toml` (conflicts with `-d`/`--catalog`; `goose mcp` requires explicit `-C`/`--connect` rather than `GOOSE_CONNECT` or `[client].connect`). |
| `--token <TOKEN>` | `GOOSE_TOKEN` | none | Bearer credential for remote coordinator calls (conflicts with `--token-file`). |
| `--token-file <PATH>` | `GOOSE_TOKEN_FILE` | none | Path to Bearer credential file (conflicts with `--token`; keep mode `0600` on Unix). |
| `--log-level <LEVEL>` | `GOOSE_LOG_LEVEL` | Silent (`warn` + execution info on `serve`/`worker`) | Minimum stderr diagnostic level: `error`, `warn`, `info`, `debug`, or `trace`. |
| `--log-format <FMT>` | `GOOSE_LOG_FORMAT` | `text` | Stderr log encoding: `text` or `json`. |
| `-V`, `--version` | — | — | Print build version and short Git SHA. |

## Root SQL Execution (`goose`)

```sh
goose [OPTIONS] [-c <SQL> | -f <FILE.sql>]
```

| Flag | Short / Alias | Env Var | Default | Description |
| --- | --- | --- | --- | --- |
| `--catalog <PATH_OR_URI>` | `-d` | `GOOSE_CATALOG` | `:memory:` | Local directory warehouse (created on first run if absent), object-store URI, Iceberg REST URL, or `sample://...` URI. |
| `-w`, `--workspace <FILE>` | — | `GOOSE_WORKSPACE` | Auto-discovered locally | `Goosefile.toml` or `Goosefile` path/URI (never auto-discovered when `--connect` is active). |
| `--profile <NAME>` | — | `GOOSE_PROFILE` | none | Activate `[profiles.<name>]` overlay in the loaded `Goosefile.toml`. |
| `--no-workspace` | — | — | `false` | Disable automatic local `Goosefile` discovery. |
| `-c`, `--command <SQL>` | — | — | Interactive REPL / piped SQL | Execute SQL string and exit (auto-sniffs non-TTY `stdin` as `_` / `stdin`). |
| `-f`, `--file <FILE>` | — | — | none | Execute SQL script from `FILE` (`-f -` reads SQL from `stdin`). |
| `-o`, `--output <PATH>` | — | — | `stdout` | Write results to `PATH` inferred by extension (`.parquet`, `.goose`, `.csv`, `.tsv`, `.json`, `.jsonl`/`.ndjson`, `.md`) with silent `stdout` and atomic staging. |
| `--input-format <FMT>` | — | — | `auto` | Override piped `stdin` sniffing: `auto`, `sql`, `csv`, `tsv`, `json`, `jsonl` (`ndjson`), `parquet`, or `goose`. |
| `--input <ALIAS=SRC>` | — | — | none | Bind a local file, local scratch draft ID, or remote job ID/reference as a table alias (repeatable; stages local files automatically via `/api/v1/uploads` when `--connect` is set). |
| `--param <NAME=VALUE>` | — | — | none | Bind a named `$NAME` scalar parameter (JSON scalar syntax; unquoted text binds as string; repeatable). |
| `--detach` | — | — | `false` | Submit a remote job asynchronously and print its reference (`--format json` prints `{job_id, coordinator_id, ref}`). |
| `--tag <NAME>` | — | — | none | With `--detach`, record the job in local history as `@<NAME>`. |
| `--coordinator-id <ID>` | — | — | none | Pin remote submission and `--input` lookups to a specific coordinator ID (`409` on mismatch). |
| `--write-origin <ORIGIN>` | — | — | `adhoc` | Writer authority for local or remote statements: `adhoc`, `override`, or `managed:<owner>`. |
| `--idempotency-key <KEY>` | — | — | none | Idempotency key for a single remote SQL statement (requires `--connect`). |
| `--format <FMT>` | — | `GOOSE_FORMAT` | `table` (TTY) / pure `tsv` (piped) | Explicit format: `table`, `markdown` (`md`), `csv`, `tsv`, `json`, or `jsonl` (`ndjson`). |
| `-x`, `--expanded` | — | — | `false` | Render vertical key-value record cards. |
| `--ascii` | — | — | `false` | Force plain ASCII borders in `table` output. |
| `--header` | — | — | `false` (`true` for explicit `csv`/`tsv`) | Include column headers on piped TSV output (conflicts with `--no-header`). |
| `--no-header` | `--no-headers` | — | `false` | Omit column headers in tabular formats (conflicts with `--header`). |
| `--timing` / `--no-timing` | — | `GOOSE_TIMING` | `false` | Print or suppress `Time: <ms> ms` on `stderr`. |
| `--explain` | — | — | `false` | Print logical and physical query plans to `stderr`. |
| `--perf` | — | — | `false` | Print operator execution profile summary to `stderr` (included under `profile` in `--format json`). |
| `--perf-out <PATH>` | — | — | none | Export execution profile to `.gprof.jsonl`, `.html`, `.svg`, or `.json`. |
| `--threads <N>` | — | `GOOSE_THREADS` | Host/cgroup CPUs | Morsel driver thread count (`>= 1`). |
| `--memory-limit <SIZE>` | — | `GOOSE_MEMORY_LIMIT` | `80%` of host/cgroup RAM `M` | Per-query execution `MemoryPool` cap. |
| `--scratch-dir <DIR>` | — | `GOOSE_SCRATCH_DIR` | none (zero disk writes) | Enables `<DIR>/spill` and `<DIR>/cache`; passing `--scratch-dir` explicitly on root `goose` also retains foreground results as `<query_id>.goose`. |
| `--cache-dir <DIR>` | — | `GOOSE_CACHE_DIR` | `<scratch-dir>/cache` | L2 disk object cache root (`auto` selects mounted cloud NVMe on `serve`/`worker`). |
| `--cache-disk <SIZE>` | — | `GOOSE_CACHE_DISK` | `min(M / 8, 8GiB)` | L2 disk object cache capacity (`0` disables disk caching). |
| `--cache-memory <SIZE>` | — | `GOOSE_CACHE_MEMORY` | `clamp(M / 16, 256MiB, 2GiB)` | L1 in-memory object cache capacity. |

## `goose mcp`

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

`goose serve` never auto-discovers `./Goosefile.toml`; pass `-d`/`--catalog` or `-w FILE` (`s3://...` remote `Goosefile.toml` supported with `--watch` and optional `GOOSE_WORKSPACE_AUTH_FILE`) or set `[server].workspace`. Non-loopback `--http` addresses require client authentication, `--dev-token`, or `--insecure-no-auth`.

| Flag | Env Var | `goose.toml` Key | Default | Description |
| --- | --- | --- | --- | --- |
| `--http <HOST:PORT>` | `GOOSE_HTTP_ADDR` | `[server].http` | `127.0.0.1:8080` | HTTP listener for `/api/v1/*`, `/metrics`, and Web Console (aliases `--listen`, `--bind`). |
| `--pg-port <PORT>` | `GOOSE_PG_PORT` | `[server].pg_port` | off | Optional PostgreSQL v3 wire listener on the HTTP bind IP (`0` picks an ephemeral port). |
| `-w`, `--workspace <FILE>` | `GOOSE_WORKSPACE` | `[server].workspace` | none | Server `Goosefile.toml` (`--watch` polls local files every `500 ms` and remote ETags every `5 s`; `SIGHUP` reloads on Unix). |
| `-d`, `--catalog <URI>` | `GOOSE_CATALOG` | `[server].catalog` | none | Single baseline catalog directory, object-store URI, Iceberg REST URL, or `sample://...` URI. |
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

`goose ui [PATH]` launches a loopback-only (`127.0.0.1`) local Web Console and opens the browser automatically when a desktop session is detected. When `[PATH]` is given, Web Console automatically focuses the target table/file in the catalog sidebar and prefills `SELECT * FROM ... LIMIT 100;` in SQL Studio. When `--scratch-dir` is omitted, `goose ui` allocates a temporary spill directory that is automatically deleted on exit. Like `goose serve`, `goose ui` does not auto-discover `./Goosefile.toml`; pass `-w ./Goosefile.toml` (or set `GOOSE_WORKSPACE` / `[server].workspace`) when using `--watch`.

| Flag | Env Var | `goose.toml` Key | Default | Description |
| --- | --- | --- | --- | --- |
| `[PATH]` | — | — | Current directory | Positional local directory or data file mounted in the workbench and auto-focused in Web Console (conflicts with `-d`/`--catalog`). |
| `-d`, `--catalog <URI>` | — | — | none | Local warehouse directory, `:memory:`, or remote catalog URI (conflicts with `[PATH]`). |
| `-w`, `--workspace <FILE>` | `GOOSE_WORKSPACE` | `[server].workspace` | none | Explicit `Goosefile.toml` path or URI (required for `--watch` hot reload). |
| `--profile <NAME>` | `GOOSE_PROFILE` | — | none | Activate `[profiles.<name>]` overlay in the loaded `Goosefile.toml`. |
| `--port <PORT>` | — | — | `8080` (or free port) | Loopback TCP port on `127.0.0.1`; omitting `--port` tries `8080` and falls back to an ephemeral port. |
| `--no-open` | — | — | `false` | Suppress automatic browser launch after startup. |
| `--read-only` | `GOOSE_READ_ONLY` | `[server].read_only` | `false` | Start the local workbench in read-only mode. |
| `--watch` | — | — | `false` | Poll the explicitly configured workspace file and hot-reload on change (`SIGHUP` also reloads on Unix). |
| `--threads <N>` | `GOOSE_THREADS` | `[execution].threads` | Host/cgroup CPUs | Morsel execution driver thread count. |
| `--memory-limit <SIZE>` | `GOOSE_MEMORY_LIMIT` | `[execution].memory_limit` | `80%` of RAM `M` | Per-query execution `MemoryPool` cap. |
| `--scratch-dir <DIR>` | `GOOSE_SCRATCH_DIR` | `[execution].scratch_dir` | Auto temporary directory (deleted on exit) | Local scratch directory for disk spill (`goose ui` does not accept `--cache-dir`). |

## `goose worker`, `goose flock`, `goose job` & `goose workspace`

### `goose worker`

`goose worker` is a pure worker daemon: `goose worker --join <URL>` (`GOOSE_COORDINATOR_URL`) with `--cluster-token-file`, `--config` (`GOOSE_SERVER_CONFIG`), `--transport <direct|tunnel>` (`GOOSE_WORKER_TRANSPORT`, default `direct`), `--direct-bind <HOST:PORT>`, `--advertise <HOST:PORT>` (`GOOSE_ADVERTISE_HOST` / `POD_IP`), `--id <ID>`, `--threads`, `--memory-limit`, `--scratch-dir`, `--cache-*`, `--remote-spill-uri`, `--drain-timeout`, and `--idle-exit`.

### `goose flock`, `goose job` & `goose workspace`

| Command | Options & Behavior |
| --- | --- |
| `goose flock status` | Queries coordinator health, active/queued job metrics, and worker summary (`-C`/`--connect`, `--token*`, `--format table\|json`). |
| `goose flock workers` | Lists registered remote workers, capacity, and lifecycle state (`--format table\|json`). |
| `goose flock drain <ID> [--wait --timeout 60s]` | Marks a remote worker draining and optionally waits until active tasks finish. |
| `goose flock undrain <ID>` | Restores a draining remote worker back to active scheduling. |
| `goose flock reload` | Calls `POST /api/v1/cluster/reload` on the remote coordinator. |
| `goose job ls \| show <REF> \| wait <REF> \| cancel <REF>` | Lists or manages remote jobs (`<REF>` accepts `job_...`, `<connection>:<job_id>`, `@last`, or `@<tag>`; `ls` and `show` accept `--format table\|json`; `-v`/`--verbose` includes plans and profiles). Local SQL can also query cached results via `job('<REF>')`. |
| `goose job result <REF>` | Streams, paginates (`--limit`, `--offset`), or exports (`-o <PATH>`) results for a `SUCCEEDED` job. |
| `goose workspace init [FILE]` | Writes a starter `Goosefile.toml` mounting `"."` by default without overwriting existing files. |
| `goose workspace check [FILE]` | Validates a local `Goosefile.toml` offline by default (including checking local mount paths exist; `--online` probes credentials and catalogs; `--show` prints resolved redacted config in `text`, `json`, or `toml`; `--schema` prints JSON Schema; `--posture trusted\|remote`; `--profile <NAME>`). |

## Output Formats & Exit Codes

| `--format` | Output Encoding |
| --- | --- |
| *(omitted on non-TTY)* | Pure headerless, borderless, footerless TSV (`--header` opts in to column headers). |
| `table` *(default on TTY)* | Unicode box grid with type subheaders and execution placement (`· local`, `· flock <name> (coordinator)`, `· flock <name> (N workers)`) on a TTY (`--ascii` or piped `stdout` with explicit `--format table` emits ASCII `+---+`; `-x` emits vertical cards). |
| `markdown` (`md`) | GitHub-flavored Markdown table with right-aligned numeric columns. |
| `csv` / `tsv` | RFC 4180 CSV or escaped TSV with headers by default (`--no-header` omits headers; `NULL` renders as `""` unless overridden via `[client].null_value`). |
| `json` | JSON envelope `{ query_id, routing_mode, wall_ms, total_rows, columns, rows, sink_summary, encode_report, scratch_id?, profile? }` per statement. |
| `jsonl` (`ndjson`) | One JSON object per row (`Variant` inlined as JSON, SQL `NULL` as `null`). |

| Exit Code | Condition |
| --- | --- |
| `0` | Success, `--help` / `--version`, or downstream broken pipe (such as `\| head`). |
| `1` | SQL, authentication, configuration, transport, or `workspace check` error (including unreadable workspace files or missing local mount paths). |
| `2` | CLI flag parse error or unexpected positional argument. |
| `130` | Interrupted by `SIGINT` (`Ctrl-C`) during non-interactive execution. |

## Interactive Inline TUI REPL

Running `goose` on a TTY opens the inline TUI REPL (`Viewport::Inline`, zero mouse capture, native terminal scrollback preserved):

- **Prompt & Editing**: Borderless `local ❯ ` / `flock:<name> ❯ ` prompt with single-line status bar and self-erasing inline progress telemetry; single-line `SHOW`, `DESCRIBE`/`DESC`, `SUMMARIZE`, `USE`, `SET`, and `RESET` submit on `Enter` without a semicolon; `Shift+Enter` / `Alt+Enter` inserts a newline; `Ctrl+X Ctrl+E` opens `$VISUAL`/`$EDITOR`; `Tab` completes catalog objects, local file paths, and local file columns (`.parquet`, `.goose`, `.csv`, `.tsv`, `.jsonl`/`.ndjson`, `.json`); `Right` / `End` accepts dimmed history ghost hints; `Ctrl+R` fuzzy-searches `~/.goose_history`.
- **Read-Only Inspector (`Ctrl+O` / `F2`)**: Opens the 2D Result, Plan, and Profile viewer (`1`–`3` tabs, arrow keys pan, `Enter` inspects a cell, `q` / `Esc` closes immediately).
- **Client Dot-Commands**: `.help` (`\h`, `\?`), `.mode` (`.format`), `.expanded` (`\x`), `.output`, `.once`, `.read` (`\i`), `.connect` (`\c`), `.cd`, `.clear`, and `.quit` (`.exit`, `.q`, `\q`). Removed SQL-duplicate commands (such as `.tables`, `.describe`, `.summarize`, `.settings`, `.perf`, `.workspace`) emit a one-line SQL or CLI hint.
