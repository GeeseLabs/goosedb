---
title: CLI & Interactive REPL
description: Everyday workflow with the goose CLI — root Unix SQL filter, pure piped TSV, -o exports, inline TUI REPL, remote Flock operations, workspace checks, and background jobs.
---

# CLI & Interactive REPL

The single `goose` binary runs local in-process SQL, streams pure TSV into Unix pipelines, hosts an inline TUI REPL, validates `Goosefile` workspaces, profiles queries, connects to remote coordinators, and operates remote Flocks. Build `goose` from source with Rust `1.98.0+` (see [Installation & Platforms](./installation.md)).

## Root SQL Entry & Subcommands

`goose` itself is the SQL filter and interactive REPL (`goose [OPTIONS] [-c <SQL> | -f <FILE.sql>]`):

- With no subcommand and no `-c`/`-f`: an interactive TTY opens the inline TUI REPL; piped or redirected `stdin` executes SQL from `stdin` (or prints concise usage and exits `0` when `stdin` is empty).
- With `-c <SQL>` or `-f <FILE.sql>` and non-TTY `stdin`: `goose` auto-sniffs piped CSV, TSV, JSON, JSONL, Parquet, or `.goose` data on `stdin` and binds it as `_` (and `stdin`).
- With `-o, --output <PATH>`: writes results directly by extension (`.parquet`, `.goose`, `.csv`, `.tsv`, `.json`, `.jsonl`/`.ndjson`, `.md`) with silent `stdout` and atomic staging.
- Passing a bare positional SQL string or file path (such as `goose "SELECT 1"` or `goose ./orders.parquet`) prints a deterministic one-line `goose -c "..."` hint, while mistyped subcommands (such as `goose serv`) print spelling suggestions.

| Subcommand | Purpose |
| --- | --- |
| `goose` *(root)* | Run SQL (`-c`/`-f`/piped `stdin`), auto-sniff piped data as `_`, export with `-o`, profile with `--perf`/`--perf-out`, or open the inline TUI REPL |
| `goose completions` | Generate shell completions for `bash`, `zsh`, `fish`, or `powershell` |
| `goose mcp` | Serve bounded MCP (`2025-03-26`) catalog, plan, and SQL tools over stdio for AI clients |
| `goose ui [PATH]` | Launch the loopback local Web Console on `127.0.0.1`, auto-focusing `[PATH]` with a prefilled `SELECT * FROM ... LIMIT 100;` query and temporary spill directory |
| `goose serve` | Start a stateless HTTP coordinator exposing `/api/v1/*`, optional `--pg-port`, `/metrics`, and the Web Console (`-d`/`--catalog`, `-w`/`--workspace`, `--open`) |
| `goose worker` | Join a coordinator as a stateless worker daemon (`--join <URL>`) |
| `goose flock` | Operate a remote distributed Flock (`status`, `workers`, `drain <ID>`, `undrain <ID>`, `reload`) |
| `goose job` | List (`ls`), inspect (`show`), wait (`wait`), read/paginate/export (`result --limit/--offset/-o`), or cancel remote jobs |
| `goose workspace` | Initialize (`init`, mounts `.` by default) or validate (`check` with `--show`, `--schema`, `--online`) a local `Goosefile.toml` |

```sh
# Query sample data, export directly by extension, and summarize with SQL
goose -c "SELECT * FROM sample.tpch.orders" -o ./orders.parquet
goose -c "SUMMARIZE './orders.parquet'"
goose -d ./warehouse -c "CREATE TABLE orders AS FROM './orders.parquet'"

# Auto-sniff piped CSV/JSONL as `_` and compose cleanly with Unix pipelines
printf 'id,amount\n1,125\n2,340\n' | goose -c "SELECT id, amount FROM _ WHERE amount > 200"
n=$(goose -c "SELECT COUNT(*) FROM './orders.parquet'")

# Convert formats via `-o` and compare results with standard Unix `diff`
goose -c "SELECT * FROM './orders.parquet' WHERE o_orderstatus = 'F' LIMIT 100" -o ./orders_top.jsonl
diff <(goose -c "SELECT o_orderkey, o_totalprice FROM './before.parquet' ORDER BY 1") \
     <(goose -c "SELECT o_orderkey, o_totalprice FROM './after.parquet' ORDER BY 1")

# Run against a remote coordinator
goose -C http://127.0.0.1:8080 --token goose-dev-token -c "CALL sample_query('tpch', 6)"
```

Local `goose` auto-discovers `./Goosefile` or `./Goosefile.toml` unless `--no-workspace` is passed. Remote runs (`-C`/`--connect` or `GOOSE_CONNECT`) skip auto-discovery and send `-w` / `GOOSE_WORKSPACE` as a job overlay. When a server or sandbox rejects a path outside its configured roots or `--grant` scopes, the CLI prints a one-line copy-pasteable fix (`goose serve --grant ...`, `Goosefile.toml`, or `--input data=<local_path>`).

When syntax or type errors occur, `goose` prints the offending SQL line on `stderr` with 1-based column underlines while redacting statements that contain credentials.

## Output Formats, Pure Piped TSV & Exit Codes

Output defaults follow standard Unix TTY rules without inspecting ambient terminal environment variables:

- **TTY `stdout` (default `table`)**: Unicode box grid with column type subtitles and execution placement footer (`· local`, `· flock <name> (coordinator)`, or `· flock <name> (N workers)`). Pass `--ascii` for plain ASCII borders or `-x` / `--expanded` for vertical key-value cards.
- **Non-TTY `stdout` (pipes and redirects)**: When `--format`, `GOOSE_FORMAT`, `[client].format`, and `-x` are omitted, `goose` emits **headerless, borderless, footerless pure TSV** so `$(...)`, `| wc -l`, `| awk`, `| cut`, `| sort`, and `| diff` work out of the box. Pass `--header` to include column headers on piped TSV.
- **Explicit `--format <MODE>`**:
  - `table`, `markdown` (alias `md`), `csv`, `tsv`, `json` (envelope with `rows`, `columns`, `wall_ms`, and optional `profile`), `jsonl` (alias `ndjson`).
  - Explicit `--format csv` and `--format tsv` include column headers by default; pass `--no-header` to suppress them.

`goose` exits with `0` on success (including broken pipes such as `| head`), `1` on SQL/auth/transport errors, `2` on CLI flag parse errors, and `130` on `Ctrl-C`.

## Interactive Inline TUI REPL

Run `goose` in an interactive terminal to open the inline TUI REPL. Piped and redirected `stdin` execute non-interactively in plain text.

- **Native Scrollback & Zero Mouse Capture**: Runs inline (`Viewport::Inline`) without entering the alternate screen or enabling mouse capture, so native terminal scrollback, text selection, and copy-paste always work and completed results stay visible after exit. The prompt stays lightweight (`local ❯ ` or `flock:<name> ❯ `) with a single-line status bar and self-erasing inline progress telemetry while a query runs (`Ctrl+C` cancels without exiting).
- **SQL-First Prompt, External Editor & Completion**: Press `Enter` to submit complete SQL (ending with `;` or `\G`, or single-line `SHOW`, `DESCRIBE`/`DESC`, `SUMMARIZE`, `USE`, `SET`, `RESET` without a semicolon) or auto-continue multiline SQL (`Shift+Enter` / `Alt+Enter` inserts a newline). Press `Ctrl+X Ctrl+E` to edit the current buffer in `$VISUAL`/`$EDITOR`. Type `.` or `table.` or press `Tab` to complete catalogs, schemas, tables, columns, local data files, and local file columns (`.parquet`, `.goose`, `.csv`, `.tsv`, `.jsonl`/`.ndjson`, `.json`). Accept dimmed history ghost hints with `Right` / `End`, browse history with `Up` / `Down`, or fuzzy-search `~/.goose_history` (mode `0600`) with `Ctrl+R`.
- **On-Demand Read-Only Inspector (`Ctrl+O`) & Auto Theme**: Startup auto-detects light or dark terminal backgrounds (`Paper Light` / `Studio Dark`; `Ctrl+T` / `F8` toggles; `NO_COLOR` selects `Mono`). Wide tables fold cleanly with a `^O inspect` hint; press `Ctrl+O` (`F2`) to open the read-only 2D Result, Plan, and Profile viewer (`1`–`3` switch tabs, `Enter` inspects a cell, `q` or `Esc` returns immediately). For full catalog tree browsing, launch `goose ui [PATH]`.

Only client-control dot-commands that SQL cannot replace remain in the REPL (typing a removed command such as `.tables`, `.summarize`, `.settings`, or `.perf` prints a one-line hint pointing to the equivalent SQL or CLI flag):

| Dot-Command | Aliases | Action |
| --- | --- | --- |
| `.help [cmd]` | `help`, `\h`, `\?` | Show client commands and sample queries |
| `.mode <fmt>` | `.format` | Switch output format (`table`, `markdown`, `csv`, `tsv`, `json`, `jsonl`) |
| `.expanded [off\|on\|auto]` | `\x` | Toggle vertical key-value cards (or end one statement with `\G`) |
| `.output [path\|stdout]` | — | Redirect all subsequent results to a file or back to `stdout` |
| `.once <path>` | — | Redirect only the next statement's result to a file |
| `.read <path>` | `\i` | Execute a SQL script file |
| `.connect [target\|local]` | `\c` | Switch between `local` (`:memory:` or directory), a coordinator URL, or a named `[connection.<name>]` |
| `.cd [path]` | — | Change the REPL working directory |
| `.clear` | `clear` | Clear the terminal screen |
| `.quit` | `.exit`, `.q`, `exit`, `quit`, `\q` | Exit the REPL |

## Workspace Validation, Remote Flocks & Background Jobs

Initialize and validate a local `Goosefile.toml` (with `init` defaulting to mounting `"."` and `check` verifying local mount paths exist):

```sh
goose workspace init
goose workspace check
goose workspace check ./Goosefile.toml --posture remote --format json
goose workspace check --show --format json
goose workspace check --schema
```

Operate a remote coordinator and its worker pool with `goose flock`:

```sh
export GOOSE_CONNECT=http://127.0.0.1:8080 GOOSE_TOKEN=goose-dev-token
goose flock status
goose flock workers
goose flock drain worker-1 --wait --timeout 60s
goose flock undrain worker-1
goose flock reload
```

Submit long-running statements asynchronously with `--detach` and manage them with `goose job`:

```sh
id=$(goose --detach -c "CALL sample_query('tpch', 1)")
goose job wait "$id"
goose job result "$id" --limit 20 --offset 0
goose job result "$id" -o result.jsonl
```

Through a named `[connection.<name>]` in `goose.toml`, `--detach` prints `<connection>:<job_id>`, so later commands need no connection flags. `@last` names the latest submission and `--tag` assigns a short alias. Query a retained result on the coordinator with `--input prior=@daily`, or join it with local data through `job('<ref>')`, which caches a local `.goose` copy:

```sh
goose -C prod --detach --tag daily -c "SELECT region, sum(amount) AS total FROM sales GROUP BY 1"
goose job wait @daily
goose -C prod --input prior=@daily -c "SELECT count(*) FROM prior"
# Unset GOOSE_CONNECT so the local `job('@daily')` join executes against your local workspace
unset GOOSE_CONNECT
goose -w ./Goosefile.toml -c "SELECT * FROM job('@daily') JOIN targets USING (region)"
```

## Resource Flags, `--cache-dir` Scopes & Config Files

Pass `--threads`, `--memory-limit`, `--scratch-dir`, and `--cache-dir` on root `goose`, `goose serve`, and `goose worker` (`goose ui` accepts `--threads`, `--memory-limit`, and `--scratch-dir`, and allocates an exit-cleaned temporary spill directory automatically when `--scratch-dir` is omitted). When `--cache-dir <DIR>` (or `--scratch-dir`) is enabled, GooseDB isolates cache files inside `<DIR>/<scope>` — defaulting to `<DIR>/sql` for root `goose`, `<DIR>/coordinator` for `goose serve`, and `<DIR>/workers/<blake3>` for `goose worker` — so co-located processes never contend on cache locks.

Client and server settings follow 4 precedence layers: built-in defaults → `~/.config/goose/goose.toml` → `--config <FILE>` → `GOOSE_*` env vars and CLI flags. Named connections follow a declarative `~/.ssh/config`-style model in `goose.toml` (`[connection.<name>]`), selected per command via `-C`/`--connect` or per shell session via `GOOSE_CONNECT`:

```toml
[execution]
threads = 4

[connection.prod]
endpoint = "https://goosedb.example.com"
token_file = "prod.token"
```

- Full subcommand flag and TOML reference: [CLI Subcommands, Flags & TOML](../reference/cli.md)
- Memory limits, object caching, and disk spill: [Memory Budgets, Cache & Spill](./caching-and-spill.md)
- `EXPLAIN ANALYZE`, `--perf` / `--perf-out`, and flow traces: [Profiling & Observability](./profiling.md)
- Coordinator and worker JSON stderr logs: [Operations Runbook](./cluster/operations-runbook.md)
