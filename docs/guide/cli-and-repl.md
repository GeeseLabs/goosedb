---
title: CLI & Interactive REPL
description: Everyday workflow with the goose CLI — subcommands, SQL shorthands, interactive REPL dot-commands, output modes, workspace validation, and remote background jobs.
---

# CLI & Interactive REPL

The single `goose` binary runs local in-process SQL, connects to remote coordinators, validates `Goosefile` workspaces, profiles queries, and hosts stateless coordinator and worker nodes. Build `goose` from source with Rust `1.98.0+` (see [Installation & Platforms](./installation.md)).

## Subcommands & Shorthands

| Subcommand | Purpose |
| --- | --- |
| `goose sql` | Run SQL, preview bare files/directories, auto-sniff piped `stdin`, profile with `--perf` / `--perf-out`, or open the TUI REPL |
| `goose inspect` | Profile schema, row counts, distinct counts, top values, numeric percentiles, and data diagnostics |
| `goose diff` | Compare schemas, row counts, column summaries, and keyed or multiset row deltas (`0` identical, `1` diff, `2` error) |
| `goose copy` | Copy or convert between CSV, TSV, JSON (local/stdout array), JSONL, Parquet (`.parquet`/`.pq`), `.goose`, `stdin`/`stdout` (`-`), and local or remote tables (`--where`, `--limit`, `--show-sql`, `-C`/`--connect`) |
| `goose completions` | Generate shell completions for `bash`, `zsh`, `fish`, or `powershell` |
| `goose mcp` | Serve bounded MCP (`2025-03-26`) catalog, plan, and SQL tools over stdio for AI clients |
| `goose ui` | Launch the loopback local Web Console on `127.0.0.1` (`--watch` hot-reloads `Goosefile`) |
| `goose serve` | Start a stateless HTTP coordinator exposing `/api/v1/*`, optional `--pg-port`, `/metrics`, and the Web Console (`--open` launches the browser) |
| `goose worker` | Join a coordinator as a stateless worker (`--join`) or manage workers (`list`, `drain`, `undrain`) |
| `goose workspace` | Manage a `Goosefile` with `init`, `check` (`--show`, `--schema`), `diff`, and `reload` |
| `goose job` | List (`ls`), inspect (`show`), wait (`wait`), read/paginate/export (`result --limit/--offset/-o`), or cancel jobs |
| `goose flock` | Manage shared local Flocks (`profiles`, `up`, `ls`, `status`, `down`) joined via `-C` / `--connect flock://<name>` |

When the first argument is not a subcommand, `goose` defaults to `goose sql`, supporting bare-file previews, `<data_file> "<SQL>"` shorthands, new local warehouse directories (`goose ./warehouse "CREATE TABLE ..."`), and piped `stdin` auto-sniffing (`_` / `stdin`). Mistyped subcommands such as `goose serv` print spelling suggestions instead of running as SQL, and running bare `goose` with empty non-TTY `stdin` prints concise usage and exits `0`:

```sh
goose ./orders.parquet                                                    # TTY opens explorer; pipe prints preview
goose ./orders.parquet "SELECT * FROM _ WHERE o_totalprice > 250000 LIMIT 5"
goose ./warehouse "CREATE TABLE orders AS FROM './orders.parquet'"        # creates ./warehouse directory on first run
printf 'id,amount\n1,125\n2,340\n' | goose "SELECT id, amount FROM _ WHERE amount > 200" --format jsonl
goose "SELECT o_orderstatus, COUNT(*) AS orders FROM './orders.parquet' GROUP BY o_orderstatus ORDER BY orders DESC"
goose copy ./orders.parquet ./orders.csv --where "o_orderstatus = 'F'" --limit 100 --overwrite
goose diff ./before.parquet ./after.parquet --key o_orderkey
goose -C http://127.0.0.1:8080 --token goose-dev-token "CALL sample_query('tpch', 6)"
```

Local `goose sql` auto-discovers `./Goosefile` or `./Goosefile.toml` unless `--no-workspace` is passed. Remote runs (`-C`/`--connect` or `GOOSE_CONNECT`) skip auto-discovery and send `-w` / `GOOSE_WORKSPACE` as a job overlay. When a server or sandbox rejects a path outside its configured roots or `--grant` scopes, the CLI prints a one-line copy-pasteable fix (`goose serve --grant ...`, `Goosefile.toml`, or `--input data=<local_path>`).

When syntax or type errors occur, `goose` prints the offending SQL line on `stderr` with 1-based column underlines while redacting statements that contain credentials.

## Output Formats, Display Modifiers & Exit Codes

Select an orthogonal data format with `--format <MODE>` (default `table`):

- **Human & docs**: `table` (Unicode box grid on TTY, ASCII grid when piped or with `--ascii`), `markdown` (alias `md`, GitHub pipe table).
- **Machine & ETL**: `csv`, `tsv`, `json` (envelope with `rows`, `columns`, `wall_ms`, and optional `profile`), `jsonl` (alias `ndjson`).
- **Display & behavioral modifiers**: `-x` / `--expanded` renders vertical key-value record cards, `--ascii` forces plain ASCII borders on TTYs, and `--agent` defaults omitted `--format` to compact typed Markdown with bounded rows, emits a `[goose] elapsed=... placement=...` cost summary on `stderr`, and composes cleanly with any explicit format (such as `--agent --format jsonl`). Interactive table and expanded footers also show execution placement (`· local`, `· flock <name> (coordinator)`, or `· flock <name> (N workers)`).

`goose` exits with `0` on success (including broken pipes such as `| head`), `1` on SQL/auth/transport errors, `2` on CLI flag parse errors, and `130` on `Ctrl-C`.

## Interactive TUI REPL

Run `goose` (or `goose sql`) in an interactive terminal to open the modern inline TUI REPL. Piped and redirected `stdin` continue to run non-interactively in plain text.

- **Native Scrollback & Inline Results**: Runs inline in your terminal without entering the alternate screen or capturing the mouse, so native scrollback, text selection, and copy-paste work naturally and completed output stays visible after exit. Every query commits syntax-highlighted SQL, crisp hairline tables with column type subtitles, execution timing, and bytes scanned to scrollback, while live scan/CPU progress renders above the prompt (`Ctrl+C` cancels without exiting).
- **Auto-Growing Prompt & Query-Aware Completions**: Press `Enter` to run complete SQL (ending with `;` or `\G`) or dot-commands, or auto-continue incomplete multiline SQL (`Shift+Enter` / `Alt+Enter` forces a newline). Type `.` or `table.` or press `Tab` for a floating completion menu that expands level by level (`catalog.` → `schema.` → `table` → `column`, directory paths, `.set` keys/values, and active relation columns — press `Right`/`Enter` to drill down and `Left` to step back), accept dimmed history ghost hints with `Right` / `End`, browse history with `Up` / `Down`, or fuzzy-search `~/.goose_history` (mode `0600`) with `Ctrl+R`.
- **Inline Data Explorer (`ResultGrid`) & Auto Light/Dark Theme**: Startup auto-detects light or dark terminal backgrounds (OSC 11 / `COLORFGBG`) and selects **Paper Light** or **Studio Dark** automatically (`Ctrl+T` / `F8` toggles anytime; `NO_COLOR` selects `Mono`). Press `Ctrl+O` (`F2`) — or run `goose ./orders.parquet` in a TTY — to focus the inline 2D `ResultGrid` Data Explorer: press `f` for column filters, `=` for exact cell match, `s` to cycle sort (column-header click sorting is available in the mouse-enabled alternate-screen fallback), `g` for group-by top-50 counts, `n` to cycle null filters, `S` to toggle `SUMMARIZE`, `u` (`Backspace`) to undo, `e` to load the compiled SQL query into the prompt editor, `x` (`Ctrl+S`) to export, and `Enter` for the Cell Inspector (`Variant`, Plan, and White-Box Operator Profile bars). Press `Ctrl+B` for the Catalog & Schema Explorer (`/` filter, `Enter` preview, `i` insert), `F1` for shortcuts, and `Ctrl+Q` to exit (`Esc` collapses any panel back to the prompt without touching scrollback).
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
| `.connect [target\|local]` | — | Switch live between embedded `local` (`:memory:` or a local catalog directory) and an HTTP(S) coordinator or Flock |
| `.read <path>` / `.output [path\|stdout]` / `.once <path>` | `\i` | Execute a SQL script or redirect results to a file |
| `.quit` | `exit`, `quit`, `\q` | Exit the REPL |

## Workspace Validation & Remote Background Jobs

Validate and inspect a `Goosefile` in CI before deploying:

```sh
goose workspace check
goose workspace check ./Goosefile --posture remote --format json
goose workspace check --show --format json
goose workspace check --schema
```

Submit long-running statements to a coordinator without holding the terminal open using `--detach` and `goose job`:

```sh
export GOOSE_CONNECT=http://127.0.0.1:8080 GOOSE_TOKEN=goose-dev-token
id=$(goose sql --detach "CALL sample_query('tpch', 1)")
goose job wait "$id"
goose job result "$id" --limit 20 --offset 0
goose job result "$id" -o result.jsonl
```

Through a named connection or Flock, `--detach` prints `<connection>:<job_id>`, so later commands need no connection flags. `@last` names the latest submission and `--tag` gives one a name. Query a retained result on the coordinator with `--input prior=@daily`, or join it with local data through `job('<ref>')`, which auto-caches a local `.goose` copy:

```sh
goose sql -C flock://analytics --detach --tag daily "SELECT region, sum(amount) AS total FROM sales GROUP BY 1"
goose job wait @daily
goose -C flock://analytics --input prior=@daily "SELECT count(*) FROM prior"
# Unset GOOSE_CONNECT so the local `job('@daily')` join executes against your local workspace
unset GOOSE_CONNECT
goose sql -w ./Goosefile.toml -c "SELECT * FROM job('@daily') JOIN targets USING (region)"
```

## Resource Flags, `--cache-dir` Scopes & Config Files

Pass `--threads`, `--memory-limit`, `--scratch-dir`, and `--cache-dir` on `goose sql`, `goose serve`, and `goose worker` (`goose ui` accepts `--threads`, `--memory-limit`, and `--scratch-dir`, not `--cache-dir`; zero-SQL verbs such as `inspect`, `copy`, and `diff` do not accept these execution flags directly and inherit defaults from `goose.toml` / `GOOSE_*`). When `--cache-dir <DIR>` (or `--scratch-dir`) is enabled, GooseDB isolates cache files inside `<DIR>/<scope>` — defaulting to `<DIR>/sql` for `goose sql`, `<DIR>/coordinator` for `goose serve`, and `<DIR>/workers/<blake3>` for `goose worker` — so co-located processes never contend on cache locks.

Client and server settings follow 4 clean precedence layers: built-in defaults → `~/.config/goose/goose.toml` → `--config <FILE>` → `GOOSE_*` env vars and CLI flags. Inside the REPL, inspect or export client settings with `.set` and `.config export`.

- Full subcommand flag and TOML reference: [CLI Subcommands, Flags & TOML](../reference/cli.md)
- Memory limits, object caching, and disk spill: [Memory Budgets, Cache & Spill](./caching-and-spill.md)
- `EXPLAIN ANALYZE`, `--perf` / `--perf-out`, and flow traces: [Profiling & Observability](./profiling.md)
- Coordinator and worker JSON stderr logs: [Operations Runbook](./cluster/operations-runbook.md)
