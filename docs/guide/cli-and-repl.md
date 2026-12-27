---
title: CLI & Interactive REPL
description: Everyday workflow with the goose CLI — subcommands, SQL shorthands, interactive REPL dot-commands, output modes, workspace validation, and remote background jobs.
---

# CLI & Interactive REPL

The single `goose` binary runs local in-process SQL, connects to remote coordinators, validates `Goosefile` workspaces, profiles queries, and hosts stateless coordinator and worker nodes. Build `goose` from source with Rust `1.98.0+` (see [Installation & Platforms](./installation.md)).

## Subcommands & Shorthands

| Subcommand | Purpose |
| --- | --- |
| `goose sql` | Run SQL or composable pipelines, preview bare files/directories, auto-sniff piped `stdin`, or open the TUI REPL |
| `goose inspect` | Profile schema, row counts, distinct counts, top values, numeric percentiles, and data diagnostics |
| `goose convert` | Convert between CSV, TSV, JSON/JSONL, Parquet, and `.goose` across files, URIs, and stdio (`--show-sql` dry-run) |
| `goose diff` | Compare schemas, row counts, column summaries, and keyed or multiset row deltas (`0` identical, `1` diff, `2` error) |
| `goose completions` | Generate shell completions for `bash`, `zsh`, `fish`, or `powershell` |
| `goose mcp` | Serve bounded MCP (`2025-03-26`) catalog, plan, and SQL tools over stdio for AI clients |
| `goose copy` | Load a local file or `stdin` (`-`) into a local or remote table (`--overwrite` or `--append`) |
| `goose ui` | Launch the loopback local Web Console on `127.0.0.1` (`--watch` hot-reloads `Goosefile`) |
| `goose serve` | Start a stateless HTTP coordinator exposing `/api/v1/*`, optional `--pg-port`, `/metrics`, and the Web Console |
| `goose worker` | Join a coordinator as a stateless worker (`--join`) or manage workers (`list`, `drain`, `undrain`) |
| `goose perf` | Capture thread timelines, operator metrics, and CPU stack samples in an offline HTML/JSONL report |
| `goose workspace` | Manage a `Goosefile` with `init`, `check`, `plan`, `diff`, `schema`, `save`, and `reload` |
| `goose job` | List (`ls`), inspect (`show`), wait (`wait`), preview (`preview`), query (`sql`), fetch (`result`/`fetch`), or cancel jobs |
| `goose flock` | Manage shared local Flocks (`profiles`, `up`, `ls`, `status`, `down`) joined via `--connect flock://<name>` |
| `goose config` | Show effective client settings (`show`) or export redacted TOML/JSON configuration (`export`) |

When the first argument is not a subcommand, `goose` defaults to `goose sql`, supporting bare-file previews, `<data_file> "<SQL>"` shorthands, piped `stdin` auto-sniffing (`_` / `stdin`), and composable `FROM`-first pipelines:

```sh
goose ./orders.parquet                                                    # TTY opens explorer; pipe prints preview
goose ./orders.parquet "FROM _ WHERE o_totalprice > 250000 LIMIT 5"
printf 'id,amount\n1,125\n2,340\n' | goose "FROM _ WHERE amount > 200" --format jsonl
goose "FROM './orders.parquet' GROUP BY o_orderstatus AGGREGATE count() AS orders ORDER BY orders DESC"
goose convert ./orders.parquet ./orders.csv --where "o_orderstatus = 'F'" --limit 100 --overwrite
goose diff ./before.parquet ./after.parquet --key o_orderkey
goose --connect http://127.0.0.1:8080 --token goose-dev-token "CALL sample_query('tpch', 6)"
```

Local `goose sql` auto-discovers `./Goosefile` or a single TOML, YAML or JSON variant unless `--no-workspace` is passed. Remote runs (`--connect` or `GOOSE_CONNECT`) skip auto-discovery and send `-w` / `GOOSE_WORKSPACE` as a job overlay.

When syntax or type errors occur, `goose` prints the offending SQL line on `stderr` with 1-based column underlines while redacting statements that contain credentials.

## Output Formats & Exit Codes

Select an output mode with `--format <MODE>` (default `box` on a TTY, `table` when piped):

- **Human & docs**: `box` (Unicode grid with column types), `table` (ASCII grid), `markdown` (GitHub pipe table), `line` (`column = value` blocks).
- **Machine & ETL**: `jsonl` (`ndjson`), `json` (envelope with `rows`, `columns`, `wall_ms`, and optional `profile`), `csv`, `tsv`.

`goose` exits with `0` on success (including broken pipes such as `| head`), `1` on SQL/auth/transport errors, `2` on CLI flag parse errors, and `130` on `Ctrl-C`.

## Interactive TUI REPL

Run `goose` (or `goose sql`) in an interactive terminal to open the modern inline TUI REPL. Piped and redirected `stdin` continue to run non-interactively in plain text.

- **Native Scrollback & Inline Results**: Runs inline in your terminal without entering the alternate screen or capturing the mouse, so native scrollback, text selection, and copy-paste work naturally and completed output stays visible after exit. Every query commits syntax-highlighted SQL, crisp hairline tables with column type subtitles, execution timing, and bytes scanned to scrollback, while live scan/CPU progress renders above the prompt (`Ctrl+C` cancels without exiting).
- **Auto-Growing Prompt & Stage-Aware Completions**: Press `Enter` to run complete SQL (ending with `;` or `\G`) or dot-commands, or auto-continue incomplete multiline SQL (`Shift+Enter` / `Alt+Enter` forces a newline). Type `.` or `table.` or press `Tab` for a floating completion menu that expands level by level (`catalog.` → `schema.` → `table` → `column`, directory paths, `.set` keys/values, and stage-aware column tracking across composable `FROM ... SELECT ... AGGREGATE ... WINDOW ... JOIN ...` pipelines — press `Right`/`Enter` to drill down and `Left` to step back), accept dimmed history ghost hints with `Right` / `End`, browse history with `Up` / `Down`, or fuzzy-search `~/.goose_history` (mode `0600`) with `Ctrl+R`.
- **Inline Data Explorer (`ResultGrid`) & Auto Light/Dark Theme**: Startup auto-detects light or dark terminal backgrounds (OSC 11 / `COLORFGBG`) and selects **Paper Light** or **Studio Dark** automatically (`Ctrl+T` / `F8` toggles anytime; `NO_COLOR` selects `Mono`). Press `Ctrl+O` (`F2`) — or run `goose ./orders.parquet` in a TTY — to focus the inline 2D `ResultGrid` Data Explorer: press `f` for column filters, `=` for exact cell match, `s` (or click a column header) to cycle sort, `g` for group-by top-50 counts, `n` to cycle null filters, `S` to toggle `SUMMARIZE`, `u` (`Backspace`) to undo, `e` to load the compiled SQL pipeline into the prompt editor, `x` (`Ctrl+S`) to export, and `Enter` for the Cell Inspector (`Variant`, Plan, and White-Box Operator Profile bars). Press `Ctrl+B` for the Catalog & Schema Explorer (`/` filter, `Enter` preview, `i` insert), `F1` for shortcuts, and `Ctrl+Q` to exit (`Esc` collapses any panel back to the prompt without touching scrollback).
- **Optional Natural-Language Hook (`? <question>`)**: Set `GOOSE_AI_CMD` to an external helper executable and type `? <question>` at the prompt. GooseDB pipes a bounded (`<= 16 KiB`) schema-only JSON payload (`dialect: "goosedb"`, active catalog/schema, and column types — never row values or credentials) to `stdin` and places the returned SQL into the prompt editor without auto-executing it. Bare `?` runs `.help`.

All dot-commands work directly at the prompt (and in piped scripts):

| Dot-Command | Aliases | Action |
| --- | --- | --- |
| `.help [cmd]` | `help`, `?`, `\?` | Show grouped REPL commands and sample queries |
| `.catalogs` / `.use <catalog[.ns]>` / `.tables [pattern]` | `\l` / — / `\dt` | List mounted catalogs, switch active catalog/namespace (or run SQL `USE <catalog>[.<ns>]`), or list tables |
| `.schema [table]` / `.describe <target>` / `.summarize <target>` | `\d` | Run `DESCRIBE` or `SUMMARIZE` on a table or file |
| `.workspace [show\|init\|load <file>\|save [path]\|reset]` | — | Inspect, create, load or save a `Goosefile` |
| `.set [key [value]]` / `.settings [key]` / `.config export` | — | Inspect or change unified REPL settings and SQL workspace settings, or export redacted client TOML/JSON config |
| `.mode <fmt>` / `.expanded [off\|on\|auto]` / `.maxrows <N\|off>` / `.timer [on\|off]` | `\x` / `\timing` | Quick-toggles for format, expanded cards (or trailing `\G`), row cap, or timing |
| `.explain [on\|off]` / `.perf [on\|off\|export [--no-sql] FILE]` | — | Toggle query plans or export per-query HTML operator profiles |
| `.connect [target\|local]` | — | Switch live between embedded `local`, a local `.goose`/directory, or an HTTP(S) coordinator |
| `.read <path>` / `.output [path\|stdout]` / `.once <path>` | `\i` | Execute a SQL script or redirect results to a file |
| `.quit` | `exit`, `quit`, `\q` | Exit the REPL |

## Workspace Validation & Remote Background Jobs

Validate and inspect a `Goosefile` in CI before deploying:

```sh
goose workspace check
goose workspace check ./Goosefile --posture remote --format json
goose workspace plan --format json
goose workspace schema
```

Submit long-running statements to a coordinator without holding the terminal open using `--detach` and `goose job`:

```sh
export GOOSE_CONNECT=http://127.0.0.1:8080 GOOSE_TOKEN=goose-dev-token
id=$(goose sql --detach "CALL sample_query('tpch', 1)")
goose job wait "$id"
goose job result "$id" --format jsonl > result.jsonl
```

Through a named connection or Flock, `--detach` prints `<connection>:<job_id>`, so later commands need no connection flags. `@last` names the latest submission and `--tag` gives one a name. Query the retained result on the coordinator with `goose job sql`, or join it with local data through `job('<ref>')`, which reads a cached `.goose` copy:

```sh
goose sql --connect flock://analytics --detach --tag daily "SELECT region, sum(amount) AS total FROM sales GROUP BY 1"
goose job wait @daily
goose job sql @daily "SELECT count(*) FROM prior"
goose sql -c "SELECT * FROM job('@daily') JOIN targets USING (region)"
```

## Resource Flags, `--cache-dir` Scopes & Config Files

Pass `--threads`, `--memory-limit`, `--scratch-dir`, and `--cache-dir` on any local command. When `--cache-dir <DIR>` (or `--scratch-dir`) is enabled, GooseDB isolates cache files inside `<DIR>/<scope>` — defaulting to `<DIR>/sql` for `goose sql`, `<DIR>/coordinator` for `goose serve`, and `<DIR>/workers/<blake3>` for `goose worker` — so co-located processes never contend on cache locks.

Client defaults can also live in `~/.config/goose/config.toml` or `./goose.toml` (inspect effective values with `goose config show`).

- Full subcommand flag and TOML reference: [CLI Subcommands, Flags & TOML](../reference/cli.md)
- Memory limits, object caching, and disk spill: [Memory Budgets, Cache & Spill](./caching-and-spill.md)
- `EXPLAIN ANALYZE`, `goose perf`, and flow traces: [Profiling & Observability](./profiling.md)
- Coordinator and worker JSON stderr logs: [Operations Runbook](./cluster/operations-runbook.md)
