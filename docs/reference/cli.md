# CLI Reference (`goose`)

The single `goose` binary runs interactive and batch SQL, coordinates distributed HTTP clusters, executes worker stages, captures operator profiles, manages remote jobs, serves MCP tools, and validates/reloads `Goosefile` workspaces. Passing a warehouse path or SQL string directly to `goose` invokes `goose sql` automatically.

**Quick Jump:** [Subcommands](#subcommands-overview) · [Global Flags](#global-flags) · [Subcommand Flags](#subcommand-flags) · [`goose.toml` Config](#goose-toml-configuration-precedence) · [Output & Exit Codes](#output-formats-exit-codes) · [REPL Dot-Commands](#interactive-repl-dot-commands)

## Everyday CLI Examples

```sh
# Preview a local file or directory directly (non-TTY streams preview; TTY opens explorer)
goose ./exports/orders.parquet | head
goose ./exports | head

# Query a positional file directly as `_` (and its file-stem alias)
goose ./exports/orders.parquet "FROM _ WHERE o_totalprice > 250000 LIMIT 5"

# Pipe JSONL/CSV/TSV/Parquet/.goose directly into goose without quoting '-'
cat events.jsonl | goose
cat events.jsonl | goose "FROM _ WHERE latency_ms > 20 LIMIT 10"

# Query local Parquet/Iceberg or built-in sample data
goose "FROM sample.tpch.orders SELECT o_orderstatus, COUNT(*) GROUP BY 1" --format markdown

# Inspect schema, distinct counts, top values, percentiles & diagnostics (including stdin `-`)
goose inspect ./exports/orders.parquet --format json --sample 3
cat events.jsonl | goose inspect - --format json

# Convert between CSV, TSV, JSON/JSONL, Parquet, and `.goose` (with --show-sql dry-run)
goose convert ./raw.csv ./clean.parquet --where "amount > 0" --compression zstd
goose convert ./clean.parquet - --to-format jsonl --limit 100

# Compare two files, URIs, or workspace relations (exit 0 identical, 1 diff, 2 error)
goose diff ./before.parquet ./after.parquet --key id

# Generate shell completions (bash, zsh, fish, powershell)
goose completions zsh > ~/.zfunc/_goose

# Launch local Web Console with live Goosefile watch-reload
goose ui -w ./Goosefile.toml --watch

# Trigger atomic config reload on a running coordinator
goose workspace reload --url http://127.0.0.1:8080 --token "$GOOSE_ADMIN_TOKEN"

# Capture a query profile and export a redacted, size-bounded .gprof.jsonl
goose perf --out ./capture "CALL sample_query('tpch', 9)"
goose perf export ./capture --no-sql --max-bytes 4MiB --out share.gprof.jsonl
```

## Subcommands Overview

| Subcommand | Purpose |
| --- | --- |
| `goose inspect` | Inspect a local path, remote URI, stdin (`-`), or workspace table/view/catalog relation (supports `--show-sql`). |
| `goose convert` | Convert between CSV, TSV, JSON/JSONL, Parquet, and `.goose` files, remote URIs, or stdio (supports `--show-sql`). |
| `goose diff` | Compare schemas, row counts, column summaries, and keyed or multiset rows across two datasets (supports `--show-sql`). |
| `goose completions` | Generate static shell completion scripts for `bash`, `zsh`, `fish`, or `powershell`. |
| `goose mcp` | Serve bounded SQL and catalog tools over standard input and output. |
| `goose copy` | Copy a local file or `stdin` (`-`) into a local or remote table. |
| `goose sql` (default) | Interactive SQL REPL (invoked directly by bare `goose`), bare-file/dir preview, stdin auto-sniffing, and non-interactive query runner. |
| `goose ui` | Opens the local Web Console on `127.0.0.1` (supports `--watch` hot reload). |
| `goose serve` | Starts the HTTP/1.1 Jobs API coordinator, Prometheus `/metrics`, and embedded Web Console (supports `--watch`). |
| `goose worker` | Starts a stateless distributed execution worker (`--join`) or manages registered workers (`list`, `drain`, `undrain`). |
| `goose perf` | Captures `goose-profile-v1` (`.gprof.jsonl`), offline HTML/SVG execution, CPU, and memory timelines, or re-exports/compacts saved captures via `goose perf export`. |
| `goose config` | Displays effective client settings (`goose config show`) or exports redacted TOML/JSON configuration (`goose config export`). |
| `goose job` | Lists, inspects, waits on, previews, cancels, or downloads results for remote coordinator jobs. |
| `goose flock` | Manages shared local Flocks (`up`, `ls`, `status`, `down`) that clients join via `--connect flock://<NAME>`. |
| `goose workspace` | Manages a declarative `Goosefile` (`init`, `check`, `plan`, `diff`, `schema`, `save`, `reload`). |

## Global Flags

Configuration and authentication flags apply across `goose sql`, `goose config show`, and `goose job`:

| Flag | Env Var | Default | Description |
| --- | --- | --- | --- |
| `--config <FILE>` | `GOOSE_CONFIG` (`GOOSE_SERVER_CONFIG` on `serve`/`worker`) | Implicit layers | Explicit TOML configuration file path. |
| `--no-config` | `GOOSE_NO_CONFIG=1` | `false` | Skip implicit `/etc/goose/config.toml`, XDG user config, and `./goose.toml` files. |
| `--connect <TARGET>` | `GOOSE_CONNECT` | `[client].connect` | Remote coordinator target: `http(s)://URL`, `flock://<NAME>`, or a named `[connection.<NAME>]` (conflicts with `--catalog`). |
| `--token <TOKEN>` | `GOOSE_TOKEN` | none | Bearer token for coordinator authentication (conflicts with `--token-file`). |
| `--token-file <PATH>` | `GOOSE_TOKEN_FILE` | none | File containing the Bearer token (conflicts with `--token`; keep mode `0600` on Unix). |
| `--log-level <LEVEL>` | `GOOSE_LOG_LEVEL` | Silent by default (`warn,goose_execution=info` on `serve`/`worker`) | Minimum stderr diagnostic log level when set: `error`, `warn`, `info`, `debug`, or `trace` (overrides `RUST_LOG`). |
| `--log-format <FMT>` | `GOOSE_LOG_FORMAT` | `text` | Stderr diagnostic log format: `text` (human-readable lines + structured execution events) or `json` (single-line JSON objects). |
| `--version` (`-V`) | — | — | Prints the build version and short Git commit SHA (`0.1.0 (<git_sha>)`). |

## Subcommand Flags

### `goose mcp`

Configure a Model Context Protocol (MCP) client to launch `goose mcp` over standard input and output. `goose mcp` negotiates protocol versions `2025-03-26` (default) and `2024-11-05`, advertises tool `annotations` (`readOnlyHint`, `destructiveHint`, `idempotentHint`, `openWorldHint`), writes newline-delimited JSON-RPC responses to standard output, and routes diagnostics to standard error.

```sh
goose mcp --workspace Goosefile.toml --profile dev --max-scan-bytes 64MiB
goose mcp --url http://127.0.0.1:8080 --token-file ./client.token
```

Example `mcpServers` entry for Claude Desktop (`claude_desktop_config.json`), Cursor (`.cursor/mcp.json`), or other MCP hosts:

```json
{
  "mcpServers": {
    "goosedb": {
      "command": "goose",
      "args": ["mcp", "--workspace", "Goosefile.toml", "--max-scan-bytes", "64MiB"]
    }
  }
}
```

Without an endpoint, GooseDB discovers the local workspace and keeps one embedded session open. Remote connections accept `--url` / `--connect` and `--token` / `--token-file`. Read-only mode is the default; pass `--allow-writes` only for trusted clients that need DDL or DML in `query`.

| MCP Tool | Arguments | Purpose |
| --- | --- | --- |
| `workspace_status` | `{}` | Report engine mode (`local` or `remote`), active catalog/schema, read-only state, and response/scan limits. |
| `list_catalogs` | `{}` | List mounted catalogs visible to the active session. |
| `list_tables` | `{catalog?, schema?, pattern?}` | List tables and views, optionally filtered by catalog, schema, or SQL `LIKE` pattern. |
| `describe_table` | `{table, sample_rows?}` | Return column names, SQL types, nullability, and up to `5` preview rows (`sample_rows` `0..=5`). |
| `summarize_table` | `{table, max_scan_rows?}` | Compute 12-column summary statistics (`min`, `max`, `approx_unique`, `avg`, `std`, quartiles, `null_percentage`) over `table` or an optional bounded `max_scan_rows` sample (`1..=10,000,000`). |
| `sample_table` | `{table, rows?, seed?}` | Sample `1..=100` rows (default `10`) using `TABLESAMPLE`, optionally repeatable via integer `seed`. |
| `explain_query` | `{sql}` | Return the logical and physical `EXPLAIN` plan for a single read-only query (`SELECT`, `WITH`, `FROM`, `VALUES`, `SUMMARIZE`, `PIVOT`, `UNPIVOT`, `TABLE`) without executing writes. |
| `query` | `{sql}` | Execute a single SQL statement (read-only unless `--allow-writes` is set) and return bounded rows, column types, and truncation flags. |

Explicit `null` values on optional tool properties are ignored automatically so structured-output LLM tool calls succeed without special client filtering. Tool replies contain JSON in a text block: `row_count` counts returned rows and `truncated` flags clipped cells, rows, or plans. Output rows default to `100` (`1..=1,000` via `--max-rows`) and encoded tool payloads default to `32,768` bytes (minimum `256` via `--max-output-bytes`). Bound scan work separately with `--max-scan-bytes` or `GOOSE_DEFAULT_MAX_SCAN`.

### `goose inspect`

```sh
goose inspect sales.parquet --sample 3
goose inspect ./exports --format json --sample 0
cat events.jsonl | goose inspect - --format json
goose inspect sales.tsv --show-sql
goose inspect lake.orders -w Goosefile.toml --format agent
goose inspect s3://bucket/events.parquet -w Goosefile.toml --format json
```

Inspect a local Parquet, CSV, TSV, JSON, JSONL, NDJSON or `.goose` file (including `.gz`/`.zst` compressed text), a directory, `stdin` (`-`, optionally with `--input-format`), a remote URI, or a workspace table/view/catalog relation. Pass `--show-sql` to print the equivalent `SUMMARIZE` and `FROM ... LIMIT` SQL statements and exit without running them. A local path takes precedence over a relation name. Directories collect supported files recursively in path order, skipping hidden entries and symlinks. Each `.goose` file contains one table. Inspection scans rows in batches up to `--max-scan-rows` to measure counts, null fractions, cardinality, top values, percentiles, and diagnostics. Sampling limits preview data only. The default is five rows across the target, with a maximum of 1,000. Use zero to omit samples.

`--format` reuses the standard SQL output formats: `json`, `jsonl`, and `agent` emit structured JSON containing `version`, `target`, `row_count`, and `relations` (with agent payload bounds for `agent`), while tabular formats (default `table`) print a concise text summary. Each relation contains `name`, `schema`, `row_count`, `stats_truncated`, `rows`, and `truncated`. Column descriptors include standard SQL type names (`BIGINT`, `INTEGER`, `VARCHAR`, `DOUBLE`, etc.), nullability, `null_count`, `null_fraction`, observed `min`/`max`, `distinct_count`, `top_values` (top 5 when cardinality `<= 100`), numeric `percentiles` (`avg`, `std`, `q25`, `q50`, `q75`), and quality `diagnostics` flags (`all_null`, `high_null_rate`, `constant`, `whitespace_padded`).

### `goose convert`

```sh
goose convert sales.csv sales.parquet --compression zstd --overwrite
goose convert events.jsonl report.tsv --where "status = 'ok'" --limit 500
cat raw.csv | goose convert - - --to-format jsonl
goose convert sales.csv sales.parquet --show-sql
```

Converts between `csv`, `tsv`, `json`, `jsonl`/`ndjson`, `parquet`, and `goose` across local files, remote URIs (with `-w Goosefile.toml`), workspace relations, and stdio (`-`). File destinations compile to `COPY (...) TO ...` (mapping `.tsv` to `FORMAT CSV, DELIMITER '\t'`). Stdout (`-`) requires `--to-format` and refuses to emit raw binary Parquet/Goose bytes directly to a terminal unless `--force` is set.

| Flag | Default | Description |
| --- | --- | --- |
| `<SOURCE>` | Required | Local file, remote URI, workspace relation, or `-` for stdin. |
| `<DESTINATION>` | Required | Local file, remote URI, or `-` for stdout. |
| `--from-format <FMT>` | Extension / stdin auto-detect | Explicit source format: `csv`, `tsv`, `json`, `jsonl` (`ndjson`), `parquet`, or `goose`. |
| `--to-format <FMT>` | Destination extension | Explicit destination format (required when `<DESTINATION>` is `-`). |
| `--overwrite` | `false` | Overwrite an existing local destination file. |
| `--compression <CODEC>` | Format default | Compression codec for `parquet` or `goose` output (for example `zstd`, `snappy`, `lz4`, `uncompressed`). |
| `--delimiter <CHAR>` | `,` (or `\t` for TSV) | Single ASCII character delimiter for CSV input/output. |
| `--no-header` | `false` | Treat delimited input as headerless and omit headers on CSV/TSV output. |
| `--where <EXPR>` | none | Optional SQL `WHERE` predicate applied before writing. |
| `--limit <N>` | unlimited | Maximum number of rows to convert. |
| `--show-sql` | `false` | Print runnable GooseDB SQL and exit 0 without executing. |
| `--force` | `false` | Allow writing raw binary (`parquet`/`goose`) output directly to a terminal. |
| `-w, --workspace <FILE>`, `--profile <NAME>` | Auto-discovered | `Goosefile` and optional profile overlay for workspace relations or remote credentials. |

### `goose diff`

```sh
goose diff v1.parquet v2.parquet
goose diff before.csv after.csv --key id --limit 50
goose diff prod.orders staging.orders -w Goosefile.toml --key order_id --format json
goose diff before.csv after.csv --key id --show-sql
```

Compares two local files, remote URIs, or workspace relations by compiling to pure GooseDB SQL: schema diff (`DESCRIBE`), row-count and shared-column summary deltas, and row diff (keyed `FULL OUTER JOIN` with `IS DISTINCT FROM` when `--key` is given, or bounded multiset `EXCEPT ALL` otherwise). Exits `0` when identical, `1` when differences are found, and `2` on usage or runtime error.

| Flag | Default | Description |
| --- | --- | --- |
| `<LEFT>` `<RIGHT>` | Required | Two files, remote URIs, or workspace relations to compare. |
| `--key <COL,...>` | none (multiset `EXCEPT ALL`) | Comma-separated key column(s) for keyed `ADDED`/`REMOVED`/`MODIFIED` diff. |
| `--limit <N>` | `20` | Maximum differing rows displayed per section. |
| `--format <FMT>` | `table` | Output format: `table`, `json`, or `agent`. |
| `--show-sql` | `false` | Print runnable GooseDB SQL queries and exit 0 without executing. |
| `-w, --workspace <FILE>`, `--profile <NAME>` | Auto-discovered | `Goosefile` and optional profile overlay. |

### `goose completions`

```sh
goose completions bash > /usr/local/etc/bash_completion.d/goose
goose completions zsh > ~/.zfunc/_goose
goose completions fish > ~/.config/fish/completions/goose.fish
goose completions powershell | Out-String | Invoke-Expression
```

Generates static shell completion scripts for `bash`, `zsh`, `fish`, and `powershell` covering all subcommands, flags, enum values, and analytical data file paths (`.parquet`, `.csv`, `.tsv`, `.json`, `.jsonl`, `.ndjson`, `.goose`).

### `goose copy`

```sh
goose copy ./sales.csv sales
goose copy ./events.parquet lake.analytics.events -w Goosefile.toml --overwrite
cat ./batch.csv | goose copy - lake.analytics.events --format csv --append --connect http://127.0.0.1:8080
```

Imports a local file (`parquet`, `csv`, `tsv`, `json`, `jsonl`, `ndjson`, or `goose`) or `stdin` (`-`, defaulting to `csv`) into a local or remote table (`<TARGET>`, up to three dot-separated identifier parts such as `catalog.schema.table`). Internally creates the table (`CREATE [OR REPLACE] TABLE ... AS`) or appends rows (`INSERT INTO ...`).

| Flag | Short / Env Var | Default | Description |
| --- | --- | --- | --- |
| `<SOURCE>` | — | Required | Local input file path or `-` for `stdin`. |
| `<TARGET>` | — | Required | Target table name (1–3 identifier parts). |
| `--workspace <FILE>` | `-w` / `GOOSE_WORKSPACE` | Auto-discovered locally | `Goosefile` path or URI. |
| `--format <FMT>` | — | Extension (`csv` for `-`) | Explicit input format: `parquet`, `csv`, `tsv`, `json`, `jsonl`, `ndjson`, or `goose`. |
| `--overwrite` | — | `false` | Replace the target table (`CREATE OR REPLACE TABLE`; conflicts with `--append`). |
| `--append` | — | `false` | Append rows into an existing target table (`INSERT INTO`). |
| `--connect`, `--token`, `--token-file`, `--config`, `--no-config` | Global connection flags | — | Connect to a remote coordinator or Flock to load into a remote table. |

### Query previews

```sh
goose sql --format agent -c "SELECT id FROM orders ORDER BY id"
```

The agent format emits one compact JSON object per query. Version 1 uses positional row arrays in schema order, preserving duplicate column names. `row_count` counts the full result, `returned_rows` counts the preview and `truncated` indicates omitted rows. Batch previews contain at most 100 rows. Interactive previews use the REPL row limit when set. `summary` includes query ID, elapsed milliseconds, routing mode, scan bytes and pruning counters. Use `--format jsonl` or `--scratch-dir` when you need untruncated full results.

### Reuse results and bind script parameters

```sh
goose sql --scratch-dir ./drafts --format agent --input sales=sales.csv \
  --param floor=10 -c 'SELECT id, amount FROM sales WHERE amount >= $floor'
# Copy summary.scratch_id from the first response into RESULT_ID.
goose sql --scratch-dir ./drafts --input prior="$RESULT_ID" \
  -c 'SELECT sum(amount) AS total FROM prior'
goose sql --param low=10 --param high=50 --format agent \
  -c 'SELECT $low AS lower_bound; SELECT $high AS upper_bound'
```

An explicit SQL `--scratch-dir` retains each foreground tabular result in a new `<query_id>.goose` file with one table named `result`. The client saves the full result before printing the preview. Agent output includes `summary.scratch_id`. Other formats print the filename on stderr. Environment and configuration defaults alone never enable retention. Use a private directory under an existing parent and remove drafts when finished. The exporter rejects recognized credential markers. Keep secrets out of parameters and result data.

Locally, repeat `--input` to bind regular CSV, JSON, JSONL, NDJSON, Parquet or single-table Goose files as session views. A bare ID selects a draft in the explicit scratch directory. Paths cannot traverse parents or symlinks. With a coordinator, inputs refer to retained remote jobs and local files are never uploaded.

Bind `$name` in SQL supplied by `-c`, `-f` or stdin. Values use JSON scalar syntax, with unquoted text treated as a string. Use `--param 'code="001"'` to force a string. Parameters supply values only. Quoted text and comments remain unchanged. Binding covers the entire script before execution. Statements run in order and stop on error. Earlier completed statements and drafts are retained. Use `--format agent` for one JSON object per result, each with its own execution summary.

### `goose sql`

```sh
goose [CATALOG] [SQL] [OPTIONS]
goose sql [CATALOG] [SQL] [OPTIONS]
```

| Flag | Short / Alias | Env Var | Default | Description |
| --- | --- | --- | --- | --- |
| `--catalog <NAME_OR_PATH>` | `<CATALOG>` | `GOOSE_CATALOG` | `:memory:` | `.goose` file, local directory, object-store URI, or `sample://...` URI. |
| `--workspace <FILE>` | `-w` | `GOOSE_WORKSPACE` | Auto-discovered locally | `Goosefile` path or URI (`./Goosefile` or a single TOML, YAML or JSON variant locally; never auto-discovered with `--connect`). |
| `--profile <NAME>` | — | `GOOSE_PROFILE` | none | Select a named workspace profile overlay from the active `Goosefile`. |
| `--no-workspace` | — | — | `false` | Disable automatic local `Goosefile` discovery. |
| `--command <SQL>` | `-c`, `<SQL>` | — | Interactive REPL | Execute SQL string and exit. |
| `--file <FILE>` | `-f` | — | none | Execute SQL statements from `FILE` (`-f -` always reads SQL from `stdin`). |
| `--input-format <FMT>` | — | — | `auto` | Override piped `stdin` classification: `auto`, `sql`, `csv`, `tsv`, `json`, `jsonl` (`ndjson`), `parquet`, or `goose`. |
| `--detach` | — | — | `false` | Submit a remote job and print its reference without waiting: `<connection>:<job_id>` through a named connection or Flock, otherwise the job ID. `--format json` prints `{job_id, coordinator_id, ref}`. |
| `--tag <NAME>` | — | — | none | With `--detach`, remember the job as `@<NAME>`. |
| `--input <ALIAS=FILE_OR_ID>` | — | — | none | Bind a file, local draft ID, remote job ID or job reference as a relation (repeatable). |
| `--param <NAME=VALUE>` | — | — | none | Bind a named scalar across SQL statements (repeatable). |
| `--coordinator-id <ID>` | — | — | none | Pin remote SQL submission and `--input` references to a specific coordinator instance (HTTP 409 on mismatch). |
| `--format <FMT>` | — | — | `box` (TTY) / `table` | `box`, `table`, `markdown`, `agent`, `json`, `jsonl` (`ndjson`), `csv`, `tsv`, `line`, or `expanded` (`vertical`). |
| `--no-header` | `--no-headers` | — | `false` | Omit column headers in tabular output (`table`, `box`, `markdown`, `csv`, `tsv`, `line`). |
| `--timing` / `--no-timing` | — | `GOOSE_TIMING=1` | `false` | Enable or suppress elapsed `Time: <ms> ms` output on `stderr`. |
| `--explain` | — | — | `false` | Print logical and physical plans to `stderr`. |
| `--perf` | — | — | `false` | Print operator execution performance profile to `stderr` (embedded under `profile` in `--format json`). Use `goose perf` for offline HTML/SVG captures. |
| `--threads <N>` | — | `GOOSE_THREADS` | Host CPUs | Morsel execution thread count (`>= 1`). |
| `--memory-limit <SIZE>` | — | `GOOSE_MEMORY_LIMIT` | `80%` of host/cgroup RAM `M` | Per-query execution memory pool cap. |
| `--scratch-dir <DIR>` | — | `GOOSE_SCRATCH_DIR` | none (zero disk writes) | The explicit SQL flag also retains result files. Enables `<DIR>/spill` and defaults `<DIR>/cache` (except on Linux `tmpfs`/`ramfs`). |
| `--cache-dir <DIR>` | — | `GOOSE_CACHE_DIR` | `<scratch-dir>/cache`, else `auto` for `serve` and `worker` | L2 disk object cache directory. `auto` uses [mounted cloud instance storage](../guide/caching-and-spill.md#cache-directory-selection). |
| `--cache-disk <SIZE>` | — | `GOOSE_CACHE_DISK` | `M / 8`, at most `8GiB` (`1GiB` if `M` is unknown) | L2 disk object cache capacity (`256 KiB` blocks). `0` disables the object cache even with a cache or scratch directory. `M` is the cgroup limit, otherwise host memory. |
| `--cache-memory <SIZE>` | — | `GOOSE_CACHE_MEMORY` | `M / 16` clamped to `256MiB`–`2GiB`; `M / 4` if `M` ≤ `1GiB` (`256MiB` if `M` is unknown) | In-RAM object cache capacity. |

#### Elapsed time in scripts

Unless you override agent mode, non-interactive SQL detects environment
variables including `CODEX_CI`. A nonempty value other than `0`, `false`, `off`
or `no` (case insensitive) enables agent mode, which can emit a
`[goose] elapsed=…` summary on stderr. `--no-timing` controls regular timing
only. Use `goose sql --no-agent --format jsonl -c 'SELECT 1 AS n' > rows.jsonl`
to disable agent mode and save only stdout while keeping errors visible.

### `goose flock profiles`

List recommended physical Flock node sizes (`dev`, `small`, `medium`, `large`) along with local host capacity and optional request validation. Clients (`goose`, `goose sql`, `goose job`) never specify sizing; physical limits belong exclusively to Flock management.

```sh
goose flock profiles
goose flock profiles --node-size dev --workers 1 --format json
goose flock up analytics --node-size dev --idle-exit 5m --format json
goose --connect flock://analytics "SELECT 42"
```

### `goose serve`

An offline `goose workspace check` validates a trusted file by default. Local SQL auto-discovery applies untrusted project restrictions. After reviewing writable mounts or authentication settings, run `goose sql -w Goosefile.toml`.

`goose serve` never auto-loads `./Goosefile`; pass `-w Goosefile` or configure `[server].workspace`. Non-loopback bind addresses require client authentication unless `--insecure-no-auth` is set explicitly.

Use `goose serve --workspace s3://bucket/config/Goosefile.toml --watch` to load a shared workspace. The same options work with `goose ui` and `goose flock up`. For private objects, set `GOOSE_WORKSPACE_AUTH_FILE` to a local Goosefile with a scoped credential for the object.

GooseDB polls remote objects every five seconds and local files every 500 ms. A matching ETag skips parsing and reload. Remote documents require a strong ETag and cannot include files, read host credentials or register local paths.

Administrators can edit a writable workspace through `/api/v1/workspace`. Send the ETag returned by GET as `expected_etag`. If another writer wins, PUT returns HTTP 409. Fetch the latest version and reapply your edits. Backends without conditional writes are read-only.

| Flag | Alias / Env Var | TOML Key | Default | Description |
| --- | --- | --- | --- | --- |
| `--http <HOST:PORT>` | `--listen`, `--bind` / `GOOSE_HTTP_ADDR` | `[server].http` | `127.0.0.1:8080` | HTTP listener address for `/api/v1/*`, `/metrics`, and the Web Console. |
| `--pg-port <PORT>` | `GOOSE_PG_PORT` | `[server].pg_port` | off | Accept [PostgreSQL clients](../guide/cluster/coordinator-and-workers.md#connect-postgresql-clients) on this port of the HTTP bind address. `0` picks a free port and prints it. |
| `--workspace <FILE>` | `-w` / `GOOSE_WORKSPACE` | `[server].workspace` | none | Baseline `Goosefile` (`SIGHUP` reloads atomically on Unix). |
| `--catalog <CATALOG>` / `[CATALOG]` | `GOOSE_CATALOG` | `[server].catalog` | none | Baseline catalog path or URI. |
| `--token <TOKEN>` / `--token-file <PATH>` | `GOOSE_TOKEN` / `GOOSE_TOKEN_FILE` | `[auth].token_file` | none | Static client Bearer credential. |
| `--cluster-token-file <PATH>` | `GOOSE_CLUSTER_TOKEN_FILE` | `[auth].cluster_token_file` | Falls back to single static `--token*` | Shared secret authenticating `/api/v1/internal/worker/*` and direct TCP shuffle. |
| `--dev-token` | — | — | `false` | Generate a one-time 256-bit Bearer token and print it to `stderr`. |
| `--insecure-no-auth` | `GOOSE_INSECURE_NO_AUTH` | — | `false` | Allow unauthenticated non-loopback listening (logs a startup warning). |
| `--allow-local-paths` | `GOOSE_ALLOW_LOCAL_PATHS` | `[server].allow_local_paths` | `false` | Permit local filesystem reads outside declared mounts. |
| `--grant <MODE:URI>` | `GOOSE_GRANTS` | `[server].grants` | `[]` | Repeatable storage prefix confinement grant (`<r\|m\|rw>:<path-or-uri>`, e.g. `rw:s3://bucket/prefix/*`). |
| `--read-only` | `GOOSE_READ_ONLY` | `[server].read_only` | `false` | Restrict SQL and API access to read-only queries and disable client workspace/notebook writes. |
| `--cors-allow-origin <ORIGIN>` | `GOOSE_CORS_ALLOW_ORIGIN` | `[server].cors_allow_origins` | `[]` | Allowed cross-origin browser origins (repeatable). |
| `--shuffle-mode <MODE>` | `GOOSE_SHUFFLE_MODE` | `[server].shuffle_mode` | `auto` | Distributed shuffle transport: `auto` (`direct-tcp` when all workers expose direct TCP, `object-store` automatically for multi-worker tunnel pools), `direct-tcp`/`direct_tcp`, or `object-store`/`object_store`. |
| `--shuffle-uri <URI>` | `GOOSE_SHUFFLE_URI` | `[server].shuffle_uri` | `<warehouse>/_goose_shuffle` (remote warehouse) | Remote object-store URI for `object-store` shuffle mode (local paths are rejected; use `--scratch-dir` for local spill and cache). |
| `--remote-spill-uri <REMOTE_URI>` | `GOOSE_REMOTE_SPILL_URI` | `[server].remote_spill_uri` | none | Remote object-store URI for operator spill overflow when local scratch is full or unavailable (local paths are rejected). |
| `--state-uri <REMOTE_URI>` | `GOOSE_STATE_URI` | `[server].state_uri` | none | Remote object-store URI for coordinator state leases and durable job metadata (`strategy: type: Recreate` required in Kubernetes). |
| `--job-store-tier <TIER>` | `GOOSE_JOB_STORE_TIER` | `[server].job_store_tier` | `auto` | Job history and retained result storage tier: `auto`, `memory`, `scratch`, or `object-store`. |
| `--default-timeout <DURATION>` | `--default-timeout-secs` / `GOOSE_DEFAULT_TIMEOUT` | `[server].default_timeout` | none | Default per-job execution deadline (e.g. `30s`, `5m`, or integer seconds). |
| `--default-max-scan <SIZE>` | `GOOSE_DEFAULT_MAX_SCAN` | `[server].default_max_scan` | none | Default per-job scan byte budget. |
| `--max-concurrent-jobs <N>` | `GOOSE_MAX_CONCURRENT_JOBS` | `[server].max_concurrent_jobs` | Auto-scaled from CPUs & cgroup/host RAM | Maximum concurrently executing jobs on the coordinator before additional submissions queue. |
| `--max-queued-jobs <N>` | `GOOSE_MAX_QUEUED_JOBS` | `[server].max_queued_jobs` | `max(4, max_concurrent_jobs * 4)` | Maximum queued jobs waiting for an execution slot before returning HTTP `429` (`QuotaExceeded`). |
| `--slow-query-ms <MS>` | `GOOSE_SLOW_QUERY_MS` | `[server].slow_query_ms` | off | Slow query warning log and `goose_slow_queries_total` metric threshold in milliseconds. |
| `--result-cache-bytes <SIZE>` | `GOOSE_RESULT_CACHE_BYTES` | `[server].result_cache_bytes` | `64MiB`, at most `1/16` of the memory limit | Coordinator memory for repeated query results. `0` disables the cache. |
| `--auto-compact` | — | `[server].auto_compact` | `false` | Enable background maintenance checks on writable mounts. |
| `--drain-timeout <DURATION>` | `--drain-timeout-secs` / `GOOSE_DRAIN_TIMEOUT` | `[server].drain_timeout` | `25s` | Grace window for in-flight jobs on `SIGTERM`. |
| `--idle-exit <DURATION>` | `GOOSE_IDLE_EXIT` (`GOOSE_IDLE_EXIT_SECS` alias) | `[server].idle_exit` | none | Exit cleanly after being idle with zero active jobs for this duration. |
| `--max-local-scan <SIZE>` | `GOOSE_MAX_LOCAL_SCAN` | `[pool].max_local_scan` | Unset | Require a remote worker lease when the estimated scan exceeds this size. |
| `--scale-out-threshold <SIZE>` | `GOOSE_SCALE_OUT_THRESHOLD` | `[pool].scale_out_threshold` | `64MiB` | Estimated scan bytes above which queries fan out across healthy workers. The estimate discounts row groups that joins with small build sides prune, and semi joins that stop early. |

`goose serve` also accepts `--config` (`GOOSE_SERVER_CONFIG`), `--threads`, `--memory-limit`, `--scratch-dir`, and `--cache-*`.

### `goose worker`

Run `goose worker --join <URL>` to start a worker process, or use the operational subcommands (`list`, `drain`, `undrain`) to inspect and manage workers on a running coordinator.

#### Starting a worker

| Flag | Env Var | Default | Description |
| --- | --- | --- | --- |
| `--join <URL>` | `GOOSE_COORDINATOR_URL` | Required | Coordinator HTTP(S) URL for worker registration and heartbeats. |
| `--cluster-token-file <PATH>` | `GOOSE_CLUSTER_TOKEN_FILE` | none (loopback only) | Shared cluster secret file matching the coordinator. |
| `--config <FILE>` | `GOOSE_SERVER_CONFIG` | none | Explicit deployment TOML configuration file. |
| `--transport <MODE>` | `GOOSE_WORKER_TRANSPORT` | `direct` | Control-plane transport: `direct` (inbound TCP) or `tunnel` (outbound WebSocket to `/api/v1/internal/worker/channel`, no inbound TCP port required). |
| `--direct-bind <HOST:PORT>` | — | `0.0.0.0:0` (auth) / loopback | Worker TCP listener for stage dispatch and direct shuffle (`direct` transport only). |
| `--advertise <HOST:PORT>` | — | Coordinator-facing address | Externally reachable `HOST:PORT` advertised to peers. |
| `--id <WORKER_ID>` | — | Auto-generated | Unique worker identifier. |
| `--threads <N>` | `GOOSE_THREADS` | Host CPUs | Morsel driver threads per worker. |
| `--memory-limit <SIZE>` | `GOOSE_MEMORY_LIMIT` | `80%` of host/cgroup RAM `M` shared (`20%` per slot at 4 slots) | Execution memory pool cap. |
| `--scratch-dir <DIR>` / `--cache-*` | `GOOSE_SCRATCH_DIR` / `GOOSE_CACHE_*` | none | Local spill directory and two-tier object cache limits. |
| `--remote-spill-uri <REMOTE_URI>` | `GOOSE_REMOTE_SPILL_URI` | none | Remote object-store URI for operator spill overflow (local paths are rejected). |
| `--drain-timeout <DURATION>` | `GOOSE_DRAIN_TIMEOUT` (`--drain-timeout-secs` alias) | `25s` | Maximum grace period to drain active stages on `SIGTERM`. |
| `--idle-exit <DURATION>` | `GOOSE_IDLE_EXIT` (`GOOSE_IDLE_EXIT_SECS` alias) | none | Self-exit after being idle with zero active stages for this duration. |

#### Managing workers (`list`, `drain`, `undrain`)

```sh
goose worker list --connect http://127.0.0.1:8080
goose worker list --connect http://127.0.0.1:8080 --format json
goose worker drain worker-1 --connect http://127.0.0.1:8080 --wait --timeout 60s
goose worker undrain worker-1 --connect http://127.0.0.1:8080
```

| Subcommand | Flags | Behavior |
| --- | --- | --- |
| `goose worker list` (`ls`) | `--connect`, `--token*`, `--config`, `--no-config`, `--format <table\|json>` | Lists registered workers with ID, lifecycle state, active task count, memory budget, version/`git_sha`, and heartbeat age. |
| `goose worker drain <ID>` | `--connect`, `--token*`, `--wait`, `--timeout <DURATION>` (default `60s`), `--format <table\|json>` | Marks `<ID>` as `Draining` so no new fragments are scheduled on it. With `--wait`, polls until active stages drain to zero or `--timeout` expires. |
| `goose worker undrain <ID>` | `--connect`, `--token*`, `--format <table\|json>` | Idempotently restores a draining worker back to `Healthy` schedulable state. |

### `goose perf`

```sh
goose perf "<SQL>" --out ./capture-dir [--svg] [--memory] [--no-sql]
goose perf -f query.sql --out ./capture-dir --connect https://goose.example.com
goose perf export ./capture-dir --out report.html [--no-sql]
```

| Flag / Subcommand | Description |
| --- | --- |
| `<SQL>` / `-f, --file <FILE>` | Single SQL statement or query file to execute and profile. |
| `--out <PATH>` | Output capture directory (or `.html` / `.svg` file for `goose perf export`). |
| `--svg` | Write a static vector timeline and sampled CPU flamegraph alongside the capture (local only). |
| `--memory` / `--memory-interval-ms <MS>` | Sample process RSS and allocator statistics every `MS` ms (default `15`, clamped `5..=1000`; local only). |
| `--no-sql` | Redact SQL query text and operator expression labels from the exported report. |
| `--connect <TARGET>` | Collect operator metrics and per-worker shuffle stats from a remote coordinator (`http(s)://URL`, `flock://<name>`, or `[connection.<name>]`). |
| `-w, --workspace <PATH_OR_URI>`, `--threads`, `--memory-limit <SIZE>`, `--scratch-dir` | Local workspace and execution resource overrides for the profiled run. |
| `export <CAPTURE> --out <FILE>` | Render a previously saved capture directory to an offline `.html` or `.svg` file. |

### `goose config`, `goose job` & `goose workspace`

| Command | Flags & Arguments | Behavior |
| --- | --- | --- |
| `goose config show` | Global config/connection flags + `goose sql` option overrides | Prints effective client settings and their resolved sources without reading token contents. |
| `goose config export` | `--format <toml\|json>`, `-o/--output <FILE>`, `--server`, `--grant <GRANT>`, `--config`, `--no-config` | Exports effective client (or `--server`) configuration as redacted TOML or JSON without inline secrets. |
| `goose job ls` | `--connect`, `--token*`, `--verbose` | Prints compact caller job records from `/api/v1/jobs` as JSON (pass `-v`/`--verbose` for full query plans and profiles). |
| `goose job show <REF>` | `<REF>`, `--coordinator-id`, `--verbose`, auth flags | Prints the compact JSON job record and progress counters (pass `-v`/`--verbose` for full plans and profiles). |
| `goose job wait <REF>` | `<REF>`, `--coordinator-id`, `--verbose`, auth flags | Long-polls until the job finishes and prints the compact job summary; exits non-zero if `FAILED` or `CANCELLED`. |
| `goose job cancel <REF>` | `<REF>`, `--coordinator-id`, `--verbose`, auth flags | Sends `DELETE /api/v1/jobs/<ID>` and prints the updated JSON record. |
| `goose job result <REF>` | `<REF>`, `--format <FMT>`, `--coordinator-id`, auth flags | Streams and formats results for a `SUCCEEDED` job (`box`, `csv`, `jsonl`, etc.). |
| `goose job preview <REF>` | `--limit <N>`, `--offset <N>`, `--format <FMT>`, `--coordinator-id` | Fetches a bounded page of a retained job result without downloading the full table (`--format json` includes `offset`, `limit`, `returned_rows`, `total_job_rows`, and `has_more`). |
| `goose job sql <REF> <SQL>` | `--alias <NAME>` (default `prior`), `--format <FMT>`, `--coordinator-id` | Runs a read query on the job's coordinator with the retained result bound as `prior`. |
| `goose job fetch <REF>` | `--cache-dir`, `--cache-disk`, `--coordinator-id` | Downloads the retained result into `<cache_dir>/jobs/<state_id>/<job_id>.goose` and prints `{job_id, ref, path, cached}`. Results larger than `--cache-disk` are refused. |
| `goose flock profiles` | `--node-size`, `--threads`, `--memory-limit`, `--workers`, `--format <table\|json>` | Lists recommended physical Flock node sizes and checks local host capacity without starting compute. |
| `goose flock up <NAME>` | `--node-size`, `--threads`, `--memory-limit`, `--workers`, `--idle-exit <DURATION>`, `-w <FILE>`, `--pg-port <PORT>`, `--format <table\|json>` | Starts a detached shared local Flock in the background (state under `$GOOSE_FLOCK_DIR` or `$XDG_STATE_HOME/goose/flocks`, fallback `~/.local/state/goose/flocks`; auto-exits on idle unless `--idle-exit 0`) that any CLI, Goosefile, or `pygoose.connect(flock=...)` session can join. |
| `goose flock ls` | `--format <table\|json>` | Lists running shared local Flocks. |
| `goose flock status <NAME>` | `--format <table\|json>` | Queries live coordinator and healthy worker counts for a local Flock. |
| `goose flock down <NAME>` | `--format <table\|json>` | Drains and stops a running local Flock and cleans up its state directory. |
| `goose workspace check [FILE]` | `-w/--workspace FILE`, `--online`, `--profile NAME`, `--posture trusted\|remote`, `--format text\|json` | Validates offline by default. Use `--online` to check read access and resolve `job:` tables through the SQL result cache. Use `--config FILE` or `--no-config` to match the client settings used for fetching. |
| `goose workspace plan [FILE]` | `-w/--workspace FILE`, `--profile NAME`, `--posture trusted\|remote`, `--format text\|json` | Prints the resolved workspace and field origins with literal credentials masked. |
| `goose workspace init [FILE]` | Default `Goosefile.toml` | Creates a starter without overwriting existing files. |
| `goose workspace save [FILE]` | `-w SOURCE`, `--profile NAME`, `-c DECLARATIONS` | Export to a new file (default `Goosefile.toml`). |
| `goose workspace diff OLD NEW` | `--profile NAME` | Lists changed resources. |
| `goose workspace schema` | — | Prints JSON Schema. |

### Job references and the local result cache

Every `goose job` command that targets one job accepts a reference instead of a job ID:

| Reference | Meaning |
| --- | --- |
| `job_…` | A job ID on the selected connection. |
| `<connection>:<job_id>` | A job submitted through a named connection or Flock. The command connects there without `--connect`. |
| `@last` | The most recent `goose sql --detach` submission on this machine. |
| `@<tag>` | The most recent submission recorded with `--tag <tag>`. |

`goose sql --detach` appends `{job_id, compute, tag, coordinator_id, state_id}` to `recent_jobs.jsonl` next to the Flock registry (`$GOOSE_FLOCK_DIR/../recent_jobs.jsonl`, default `~/.cache/goose/recent_jobs.jsonl`). The history keeps the latest 1,000 submissions and never stores SQL or credentials.

Non-interactive local SQL (`-c`, `-f` or positional SQL) reads a retained result through the `job('<ref>')` table function, a `--input ALIAS=<ref>` binding or a Goosefile table with `uri = "job:<ref>"`. The client stores each result once as a read-only `.goose` file under `<cache_dir>/jobs/<state_id>/<job_id>.goose` (falling back to the coordinator ID on servers that do not report a state ID) and evicts least recently used files beyond `--cache-disk`. A cached result stays readable after the coordinator stops or its results expire.

```sh
goose sql --connect flock://analytics --detach --tag daily "SELECT region, sum(amount) AS total FROM sales GROUP BY 1"
goose job wait @daily
goose job sql @daily "SELECT count(*) FROM prior"
goose sql -c "SELECT * FROM job('@daily') JOIN targets USING (region)"
```

## `goose.toml` Configuration & Precedence

Settings resolve from lowest to highest precedence:

1. `/etc/goose/config.toml` (`sql` and `serve`)
2. `$XDG_CONFIG_HOME/goose/config.toml` (default `~/.config/goose/config.toml`; relative `XDG_CONFIG_HOME` values are ignored)
3. `./goose.toml` (`goose sql` only; implicit project files cannot redefine or auto-select authenticated connections)
4. Explicit `--config <FILE>`, `GOOSE_SERVER_CONFIG` (`serve`/`worker`), or `GOOSE_CONFIG`
5. `GOOSE_*` environment variables
6. Explicit CLI flags

Unknown TOML keys fail validation immediately. Byte-size strings accept integer values with `B`, `K`/`KB`, `M`/`MB`, `G`/`GB`, `T`/`TB` or `Ki`/`KiB`, `Mi`/`MiB`, `Gi`/`GiB`, `Ti`/`TiB`. Defaults scale automatically from detected memory capacity `M` (Linux cgroup memory limit when running in a container, otherwise host RAM): the operator memory pool defaults to **`80%` of `M`** (`80%` for `goose sql`, and `80%` shared across concurrent slots — `20%` per slot at the default 4 slots — for `goose serve` and `goose worker`), the shuffle inbox cap defaults to `15%` of `M` (up to `2GiB`), `--cache-memory` defaults to `M / 16` clamped to `256MiB`–`2GiB` (`M / 4` when `M` ≤ `1GiB`), and `--cache-disk` defaults to `M / 8` (at most `8GiB`), falling back to `256MiB` and `1GiB` only when memory cannot be detected.

| TOML Section | Supported Keys |
| --- | --- |
| `[client]` | `catalog`, `workspace`, `scratch_dir`, `connect`, `format` |
| `[connection.<name>]` | `endpoint`, `token_file` (resolved relative to the declaring TOML file) |
| `[execution]` | `threads`, `memory_limit` |
| `[cache]` | `cache_dir`, `cache_disk`, `cache_memory` |
| `[output]` | `timing` |
| `[repl]` | `format`, `history_hints`, `edit_mode` (`"emacs"` \| `"vi"`), `completion` (`"list"` \| `"circular"`), `history_file`, `history_size`, `color`, `expanded` (`"off"` \| `"on"` \| `"auto"`), `show_types`, `max_col_width`, `float_digits` |
| `[server]` | `http`, `pg_port`, `workspace`, `catalog`, `allow_local_paths`, `read_only`, `cors_allow_origins`, `shuffle_mode`, `shuffle_uri`, `remote_spill_uri`, `state_uri`, `job_store_tier`, `worker_transport`, `auto_compact`, `default_timeout`, `default_max_scan`, `max_concurrent_jobs`, `max_queued_jobs`, `slow_query_ms`, `max_cell_input_rows`, `max_cell_input`, `result_cache_bytes`, `notebooks_dir`, `drain_timeout`, `idle_exit` |
| `[auth]` | `token_file`, `cluster_token_file`, `tokens` (`scopes` incl. `query:maintain` and `metrics:read`, `quota = { max_memory, max_timeout, max_scan, max_concurrency }`), `hmac_secret_file`, `hmac_issuer`, `hmac_audience`, `oidc_issuer`, `oidc_audience`, `oidc_jwks_uri`, `tenant_claim` |
| `[access]` | Catalog-level role access rules: `default_deny`, `policies_dir`, and `[access.catalogs.<name>]` (`allow_roles`, `maintain_roles`, `write_roles`) |
| `[pool]` | `scale_out_threshold`, `max_local_scan` |

## Output Formats & Exit Codes

| Output Mode | Behavior |
| --- | --- |
| `box` | Default TTY mode: Unicode grid with column type subheaders, right-aligned numbers, and terminal-width clipping. |
| `table` | Default non-TTY mode: unclipped ASCII `+---+` grid. |
| `markdown` | GitHub-flavored Markdown pipe table with right-aligned numeric columns. |
| `line` | Vertical `column = value` record blocks. |
| `expanded` (`vertical`) | Expanded single-record vertical card layout (equivalent to REPL `.expanded on` / `\G`). |
| `csv` / `tsv` | RFC 4180 CSV or escaped TSV (`NULL` renders as `""` unless overridden in the REPL). |
| `json` | Envelope object containing `query_id`, `routing_mode`, `wall_ms`, `total_rows`, `columns`, `rows`, `sink_summary`, `encode_report`, and `profile`. |
| `jsonl` (`ndjson`) | One JSON object per row (`Variant` inlined as JSON, `NULL` as `null`). |

| Exit Code | Meaning |
| --- | --- |
| `0` | Command succeeded, `--help`/`--version` printed, or downstream pipe closed cleanly (for example `head`). |
| `1` | SQL execution, authentication, configuration, transport, `goose workspace check` validation failure, or differences detected by `goose diff`. |
| `2` | CLI argument parse error, unreadable workspace input file, or `goose diff` runtime/usage error. |
| `130` | Interrupted by `SIGINT` (`Ctrl-C`) during non-interactive execution. |

## Interactive REPL Dot-Commands

Start the REPL by running `goose` or `goose sql` without `-c`, `-f`, or positional SQL. The local prompt accepts `ATTACH`, `DETACH`, `CREATE VIEW`, `DROP VIEW`, `USE`, `SET` and `UNSET`. Load catalogs and credentials from a [Goosefile](./workspace-dsl.md) with `.workspace load FILE`.

| Group | Command | Aliases | Behavior |
| --- | --- | --- | --- |
| **General** | `.help [command]` | `help`, `?`, `\?` | Show grouped command reference and sample SQL recipes. |
| **Catalog** | `.tables [pattern]` | `\dt` | List tables matching `*`, `%`, `?` wildcards or a substring. |
| **Catalog** | `.catalogs` | `\l` | Execute `SHOW CATALOGS`. |
| **Catalog** | `.use <catalog[.ns]>` | — | Switch active catalog or namespace (`USE`). |
| **Catalog** | `.schema [table]` | `\d` | List all tables or run `DESCRIBE <table>`. |
| **Catalog** | `.describe <table>` | — | Run `DESCRIBE <table>`. |
| **Catalog** | `.summarize <table>` | — | Run `SUMMARIZE <table>`. |
| **Settings** | `.settings [key]` | — | Inspect effective SQL session settings (`stage_execution_mode`) and REPL settings. |
| **Workspace** | `.workspace [show\|init [path]\|load <file>\|save [path]\|reset]` | — | Show redacted workspace state, scaffold a `Goosefile`, load a file, save the current session, or reset interactive edits. |
| **Display** | `.format [format]` | `.mode` | Show or change the active output format. |
| **Display** | `.expanded [off\|on\|auto]` | `\x` | Toggle expanded single-row card display (`\G` for one-shot). |
| **Display** | `.maxrows [N\|off]` | — | Cap displayed rows in human-formatted modes (default `40` on a TTY; `0`/`off` disables truncation). |
| **Display** | `.nullvalue [text\|default]` | — | Set display text for SQL `NULL` (default `"NULL"` in tables, `""` in CSV/TSV). |
| **Display** | `.headers [on\|off]` | — | Toggle column header rendering. |
| **Display** | `.timing [on\|off]` | `.timer`, `\timing` | Toggle `Time: <ms> ms` timing lines. |
| **Display** | `.echo [on\|off]` | — | Echo SQL statements before executing them (`.set echo`, default `off`). |
| **Execution** | `.perf [on\|off\|export [--no-sql] <file>]` | — | Toggle operator performance profile printing or export the next capture to `<file>`. |
| **Execution** | `.explain [on\|off]` | — | Toggle plan printing before query results. |
| **Preferences** | `.set [key [value]]` | — | Show or change REPL preferences (`format`, `expanded`, `max_rows`, `max_width`, `max_col_width`, `null_value`, `headers`, `show_types`, `float_digits`, `timing`, `echo`, `color`, `edit_mode`, `completion`, `history_hints`, `history_file`, `history_size`). |
| **Session** | `.connect [target\|local] [--token <tok> \| --token-file <path>]` | — | Switch live between `local` execution, a named `[connection.<name>]`, `flock://<name>`, or a remote HTTP(S) coordinator. |
| **Session** | `.output [path\|stdout]` | — | Redirect all subsequent query results to `path` or restore `stdout`. |
| **Session** | `.once <path>` | — | Write only the next query's output to `path`. |
| **Session** | `.read <path>` | `\i` | Execute SQL statements from `path`. |
| **Session** | `.history [N\|clear]` | — | Print the last `20` (or `N`) history entries, or clear saved history. |
| **Session** | `.cd [path]` | — | Change the process working directory. |
| **Session** | `.clear` | `clear` | Clear the terminal screen. |
| **Session** | `.quit` | `.exit`, `\q`, `quit`, `exit` | Exit the REPL. |

### TUI Data Explorer (`ResultGrid`) & Optional `? <question>` Hook

In an interactive terminal, opening a bare file (`goose ./orders.parquet`) or pressing **`Ctrl+O`** (`F2`) after any read-only query focuses the inline `ResultGrid` Data Explorer. Every keyboard or mouse action compiles and runs an undoable GooseDB SQL step without hiding the underlying query:

| Key / Action | Compiled SQL Step |
| --- | --- |
| `f` | Open column filter modal (`=`, `!=`, `>`, `>=`, `<`, `<=`, `ILIKE`). |
| `=` | Quick-filter the selected column to the highlighted cell value (`IS NULL` on `NULL` cells). |
| `s` or header click | Cycle sort on the selected column (`ASC` → `DESC` → cleared). |
| `g` | Group by the selected column and show the top 50 counts (`GROUP BY col AGGREGATE count() AS count ORDER BY count DESC LIMIT 50`). |
| `n` | Cycle null filter on the selected column (`IS NOT NULL` → `IS NULL` → cleared). |
| `S` | Toggle `SUMMARIZE` over the current pipeline. |
| `u` / `Backspace` | Undo the most recent exploration step. |
| `e` | Load the compiled SQL pipeline into the prompt editor for manual editing. |
| `x` / `Ctrl+S` | Export the current result (`csv`, `tsv`, `jsonl`, `json`, `markdown`). |

At the prompt, typing `? <question>` invokes the optional external command configured in `GOOSE_AI_CMD`, passing a bounded (`<= 16 KiB`) schema-only JSON payload (`version: 1`, `dialect: "goosedb"`, active catalog/schema, and column metadata—never row data or credentials) on `stdin`. The returned SQL populates the prompt editor for review and is never auto-executed. Bare `?` with no question text runs `.help`.

REPL history is written to `$GOOSE_HISTORY` (default `~/.goose_history`, `2,000` entries, mode `0600`). Lines starting with whitespace, `secret` blocks, URIs containing userinfo or query strings, and lines containing credential keywords (`PASSWORD`, `ACCESS_KEY`, `SECRET_KEY`, `CLIENT_SECRET`, `SAS_TOKEN`, `SESSION_TOKEN`, `API_KEY`, `BEARER`, `AUTHORIZATION`) are omitted automatically.
