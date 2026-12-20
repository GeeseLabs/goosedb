# CLI Reference (`goose`)

The single `goose` binary runs interactive and batch SQL, coordinates distributed HTTP clusters, executes worker stages, captures operator profiles, manages remote jobs, and validates `Goosefile` workspaces. Passing a warehouse path or SQL string directly to `goose` invokes `goose sql` automatically.

## Subcommands Overview

| Subcommand | Purpose |
| --- | --- |
| `goose inspect` | Inspect local data or a workspace relation. |
| `goose sql` (default) | Interactive SQL REPL and non-interactive local or remote query runner. |
| `goose serve` | Starts the HTTP/1.1 Jobs API coordinator, Prometheus `/metrics`, and embedded Web Console. |
| `goose worker` | Starts a stateless distributed execution worker and registers it with a coordinator. |
| `goose profile` | Captures an offline HTML/SVG execution, CPU, and memory timeline for one query, or re-exports a saved capture. |
| `goose config` | Displays effective client settings and their configuration sources (`goose config show`). |
| `goose job` | Lists, inspects, waits on, previews, cancels, or downloads results for remote coordinator jobs. |
| `goose flock` | Manages shared local Flocks (`up`, `ls`, `status`, `down`) that clients join via `--flock <NAME>`. |
| `goose workspace` | Validates (`check`), summarizes (`plan`), or compares (`diff`) a declarative `Goosefile`. |

## Global Flags

Configuration and authentication flags apply across `goose sql`, `goose config show`, and `goose job`:

| Flag | Env Var | Default | Description |
| --- | --- | --- | --- |
| `--config <FILE>` | `GOOSE_CONFIG` (`GOOSE_SERVER_CONFIG` on `serve`/`worker`) | Implicit layers | Explicit TOML configuration file path. |
| `--no-config` | `GOOSE_NO_CONFIG=1` | `false` | Skip implicit `/etc/goose/config.toml`, XDG user config, and `./goose.toml` files. |
| `--connection <NAME>` or `--flock <NAME>` | `GOOSE_CONNECTION` | `[client].connection` | Named coordinator entry from `[connection.<NAME>]` (conflicts with `--endpoint` and `--warehouse`). |
| `--endpoint <URL>` | `GOOSE_ENDPOINT` | none | Remote coordinator HTTP(S) base URL. |
| `--token <TOKEN>` | `GOOSE_TOKEN` | none | Bearer token for coordinator authentication (conflicts with `--token-file`). |
| `--token-file <PATH>` | `GOOSE_TOKEN_FILE` | none | File containing the Bearer token (conflicts with `--token`; keep mode `0600` on Unix). |

## Subcommand Flags

### `goose inspect`

```sh
goose inspect sales.parquet --sample 3
goose inspect ./exports --format json --sample 0
goose inspect lake.orders -w Goosefile.toml --format agent
```

Inspect a local Parquet, CSV, JSON, JSONL, NDJSON or `.goose` file, a directory, or a relation in a Goosefile. A local path takes precedence over a relation name. Directories collect supported files recursively in path order, skipping hidden entries and symlinks. A `.goose` file contributes one relation per table. Inspection scans all rows in batches to measure counts and null fractions. Sampling limits preview data only. The default is five rows across the target, with a maximum of 1,000. Use zero to omit samples.

Text is the default. JSON and agent output contain `version`, `target`, `row_count` and `relations`. Each relation contains `name`, `schema`, `row_count`, `rows` and `truncated`. Column descriptors include the type, nullability, null count, null fraction and observed minimum and maximum for ordered types. The null fraction is null for empty inputs.

### Query previews and evidence

```sh
goose sql --format agent --evidence-out ./run-01 -c "SELECT id FROM orders ORDER BY id"
```

The agent format emits one compact JSON object per query. Version 1 uses positional row arrays in schema order, preserving duplicate column names. `row_count` counts the full result, `returned_rows` counts the preview and `truncated` indicates omitted rows. Batch previews contain at most 100 rows. Interactive previews use the REPL row limit when set. `summary` includes query ID, elapsed milliseconds, routing mode, scan bytes and pruning counters.

Use `--evidence-out` for one foreground SQL statement. Supply a new local directory under an existing parent. The client stages the following files together and publishes the directory by rename.

- `query.sql` contains the submitted statement.
- `metadata.json` contains the schema, execution summary and counts for the complete result.
- `rows.jsonl` contains one positional JSON array per row, including rows omitted from the preview.

Connection settings, credentials and execution plans are excluded from the metadata. The exporter refuses recognized credential markers in SQL, field names and result values. Treat the directory as sensitive query data. Do not select secrets for export. Existing destinations, parent traversal and symlinks in the destination path are rejected.

### Reuse results and bind script parameters

```sh
goose sql --scratch-dir ./drafts --format agent --input sales=sales.csv \
  --param floor=10 -c 'SELECT id, amount FROM sales WHERE amount >= :floor'
# Copy summary.scratch_id from the first response into RESULT_ID.
goose sql --scratch-dir ./drafts --input prior="$RESULT_ID" \
  -c 'SELECT sum(amount) AS total FROM prior'
goose sql --param low=10 --param high=50 --format agent \
  -c 'SELECT :low AS lower_bound; SELECT $high AS upper_bound'
```

An explicit SQL `--scratch-dir` retains each foreground tabular result in a new `<query_id>.goose` file with one table named `result`. The client saves the full result before printing the preview. Agent output includes `summary.scratch_id`. Other formats print the filename on stderr. Environment and configuration defaults alone never enable retention. Use a private directory under an existing parent and remove drafts when finished. The exporter rejects recognized credential markers. Keep secrets out of parameters and result data.

Locally, repeat `--input` to bind regular CSV, JSON, JSONL, NDJSON, Parquet or single-table Goose files as session views. A bare ID selects a draft in the explicit scratch directory. Paths cannot traverse parents or symlinks. With a coordinator, inputs refer to retained remote jobs and local files are never uploaded.

Bind `:name` or `$name` in SQL supplied by `-c`, `-f` or stdin. Values use JSON scalar syntax, with unquoted text treated as a string. Use `--param 'code="001"'` to force a string. Parameters supply values only. Quoted text and comments remain unchanged. Binding covers the entire script before execution. Statements run in order and stop on error. Earlier completed statements and drafts are retained. Use `--format agent` for one JSON object per result, each with its own execution summary.

### `goose sql`

```sh
goose [WAREHOUSE] [SQL] [OPTIONS]
goose sql [WAREHOUSE] [SQL] [OPTIONS]
```

| Flag | Short / Alias | Env Var | Default | Description |
| --- | --- | --- | --- | --- |
| `--warehouse <DIR_OR_URI>` | `--database`, `<WAREHOUSE>` | `GOOSE_WAREHOUSE` | `:memory:` | `.goose` file, local directory, object-store URI, or `sample://...` URI. |
| `--workspace <FILE>` | `-w` | `GOOSE_WORKSPACE` | Auto-discovered locally | `Goosefile` path or URI (`./Goosefile` or a single TOML, YAML or JSON variant locally; never auto-discovered with `--endpoint`). |
| `--no-workspace` | — | — | `false` | Disable automatic local `Goosefile` discovery. |
| `--command <SQL>` | `-c`, `<SQL>` | — | Interactive REPL | Execute SQL string and exit. |
| `--file <FILE>` | `-f` | — | none | Execute SQL statements from `FILE` (`-f -` reads `stdin`). |
| `--detach` | — | — | `false` | Submit a remote job and print its reference without waiting: `<connection>:<job_id>` through a named connection or Flock, otherwise the job ID. `--format json` prints `{job_id, coordinator_id, ref}`. |
| `--tag <NAME>` | — | — | none | With `--detach`, remember the job as `@<NAME>`. |
| `--input <ALIAS=FILE_OR_ID>` | — | — | none | Bind a file, local draft ID, remote job ID or job reference as a relation (repeatable). |
| `--param <NAME=VALUE>` | — | — | none | Bind a named scalar across SQL statements (repeatable). |
| `--coordinator-id <ID>` | — | — | none | Pin remote SQL submission and `--input` references to a specific coordinator instance (HTTP 409 on mismatch). |
| `--format <FMT>` | — | — | `box` (TTY) / `table` | `box`, `table`, `markdown`, `agent`, `json`, `jsonl` (`ndjson`), `csv`, `tsv`, or `line`. |
| `--no-header` | `--no-headers` | — | `false` | Omit column headers in tabular output (`table`, `box`, `markdown`, `csv`, `tsv`, `line`). |
| `--timing` / `--no-timing` | — | `GOOSE_TIMING=1` | `false` | Enable or suppress elapsed `Time: <ms> ms` output on `stderr`. |
| `--explain` | — | — | `false` | Print logical and physical plans to `stderr`. |
| `--profile` | — | — | `false` | Print operator execution profile to `stderr` (embedded under `profile` in `--format json`). |
| `--evidence-out <DIR>` | — | — | none | Publish SQL, metadata and the complete result to a new directory. |
| `--export <FILE>` | — | — | none | Export captured profile report (requires `--profile`; add `--no-sql` to redact query text). |
| `--threads <N>` | — | `GOOSE_THREADS` | Host CPUs | Morsel execution thread count (`>= 1`). |
| `--memory-limit <SIZE>` | — | `GOOSE_MEMORY_LIMIT` | Unbounded (`L / 2` in cgroup) | Per-query execution memory pool cap. |
| `--scratch-dir <DIR>` | — | `GOOSE_SCRATCH_DIR` | none (zero disk writes) | The explicit SQL flag also retains result files. Enables `<DIR>/spill` and defaults `<DIR>/cache` (except on Linux `tmpfs`/`ramfs`). |
| `--cache-dir <DIR>` | — | `GOOSE_CACHE_DIR` | `<scratch-dir>/cache` | L2 disk object cache directory. |
| `--cache-disk <SIZE>` | — | `GOOSE_CACHE_DISK` | `M / 8`, at most `8GiB` (`1GiB` if `M` is unknown) | L2 disk object cache capacity (`256 KiB` blocks). `M` is the cgroup limit, otherwise host memory. |
| `--cache-memory <SIZE>` | — | `GOOSE_CACHE_MEMORY` | `M / 16` clamped to `256MiB`–`2GiB`; `M / 4` if `M` ≤ `1GiB` (`256MiB` if `M` is unknown) | In-RAM object cache capacity. |

#### Elapsed time in scripts

Unless you override agent mode, non-interactive SQL detects environment
variables including `CODEX_CI`. A nonempty value other than `0`, `false`, `off`
or `no` (case insensitive) enables agent mode, which can emit a
`[goose] elapsed=…` summary on stderr. `--no-timing` controls regular timing
only. Use `goose sql --no-agent --format jsonl -c 'SELECT 1 AS n' > rows.jsonl`
to disable agent mode and save only stdout while keeping errors visible.

### `goose flock profiles`

List recommended physical Flock profiles (`dev`, `small`, `medium`, `large`) along with local host capacity and optional request validation. Clients (`goose`, `goose sql`, `goose job`) never specify sizing; physical limits and elasticity belong exclusively to Flock management.

```sh
goose flock profiles
goose flock profiles --profile dev --max-workers 1 --format json
goose flock up analytics --profile dev --idle-secs 300 --format json
goose --flock analytics "SELECT 42"
```

### `goose serve`

`goose serve` never auto-loads `./Goosefile`; pass `-w Goosefile` or configure `[server].workspace`. Non-loopback bind addresses require client authentication unless `--insecure-no-auth` is set explicitly.

| Flag | Alias / Env Var | TOML Key | Default | Description |
| --- | --- | --- | --- | --- |
| `--http <HOST:PORT>` | `--listen`, `--bind` / `GOOSE_HTTP_ADDR` | `[server].http` | `127.0.0.1:8080` | HTTP listener address for `/api/v1/*`, `/metrics`, and the Web Console. |
| `--workspace <FILE>` | `-w` / `GOOSE_WORKSPACE` | `[server].workspace` | none | Baseline `Goosefile` (`SIGHUP` reloads atomically on Unix). |
| `--warehouse <DIR_OR_URI>` | `<WAREHOUSE>` / `GOOSE_WAREHOUSE` | `[server].warehouse` | none | Baseline warehouse path or URI. |
| `--token <TOKEN>` / `--token-file <PATH>` | `GOOSE_TOKEN` / `GOOSE_TOKEN_FILE` | `[auth].token_file` | none | Static client Bearer credential. |
| `--cluster-token-file <PATH>` | `GOOSE_CLUSTER_TOKEN_FILE` | `[auth].cluster_token_file` | Falls back to single static `--token*` | Shared secret authenticating `/api/v1/internal/worker/*` and direct TCP shuffle. |
| `--dev-token` | — | — | `false` | Generate a one-time 256-bit Bearer token and print it to `stderr`. |
| `--insecure-no-auth` | `GOOSE_INSECURE_NO_AUTH` | — | `false` | Allow unauthenticated non-loopback listening (logs a startup warning). |
| `--allow-local-paths` | `GOOSE_ALLOW_LOCAL_PATHS` | `[server].allow_local_paths` | `false` | Permit local filesystem reads outside declared mounts. |
| `--read-only` | `GOOSE_READ_ONLY` | `[server].read_only` | `false` | Restrict SQL and API access to read-only queries and disable client workspace/notebook writes. |
| `--cors-allow-origin <ORIGIN>` | `GOOSE_CORS_ALLOW_ORIGIN` | `[server].cors_allow_origins` | `[]` | Allowed cross-origin browser origins (repeatable). |
| `--shuffle-mode <MODE>` | `GOOSE_SHUFFLE_MODE` | `[server].shuffle_mode` | `auto` | Distributed shuffle transport: `auto` (`direct-tcp` when all workers expose direct TCP, `object-store` automatically for multi-worker tunnel pools), `direct-tcp`, or `object-store`. |
| `--shuffle-uri <URI>` | `GOOSE_SHUFFLE_URI` | `[server].shuffle_uri` | `<warehouse>/_goose_shuffle` (remote warehouse) | Remote object-store URI for `object-store` shuffle mode (local paths are rejected; use `--scratch-dir` for local spill and cache). |
| `--default-timeout-secs <N>` | — | `[server].default_timeout_secs` | none | Default per-job execution deadline in seconds. |
| `--default-max-scan <SIZE>` | `GOOSE_DEFAULT_MAX_SCAN` | `[server].default_max_scan` | none | Default per-job scan byte budget. |
| `--auto-compact` | — | `[server].auto_compact` | `false` | Enable background maintenance checks on writable mounts. |
| `--drain-timeout-secs <N>` | `GOOSE_DRAIN_TIMEOUT_SECS` | `[server].drain_timeout_secs` | `25` | Grace window for in-flight jobs on `SIGTERM`. |
| `--idle-exit-secs <N>` | `GOOSE_IDLE_EXIT_SECS` | `[server].idle_exit_secs` | none | Exit cleanly after `N` idle seconds with zero active jobs. |
| `--provisioner <KIND>` | `GOOSE_PROVISIONER` | `[pool].provisioner` | `manual` | Worker scaling backend (`manual` or `webhook`). |
| `--no-prewarm` | — | — | `false` | Suppress speculative worker starts for cold queries that execute on the coordinator. Sized local Flocks enable this flag. |
| `--min-workers <N>` / `--max-workers <N>` | `GOOSE_MIN_WORKERS` / `GOOSE_MAX_WORKERS` | `[pool].min_workers` / `max_workers` | `0` / `16` | Desired worker pool bounds for autoscaling. |
| `--idle-ttl-secs <N>` | `GOOSE_IDLE_TTL_SECS` | `[pool].idle_ttl_secs` | `120` | Worker idle TTL before scale-in drain recommendation. |
| `--max-local-scan <SIZE>` | `GOOSE_MAX_LOCAL_SCAN` | `[pool].max_local_scan` | Unset | Require a worker lease when the estimated scan exceeds this size, including on cold pools and after provisioning timeouts. |
| `--scale-out-threshold <SIZE>` | `GOOSE_SCALE_OUT_THRESHOLD` | `[pool].scale_out_threshold` | `64MiB` | Estimated scan bytes above which queries fan out across workers. |

`goose serve` also accepts `--config` (`GOOSE_SERVER_CONFIG`), `--threads`, `--memory-limit`, `--scratch-dir`, and `--cache-*`.

### `goose worker`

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
| `--memory-limit <SIZE>` | `GOOSE_MEMORY_LIMIT` | Unbounded (`L / 8` per slot in cgroup) | Per-stage execution memory limit. |
| `--scratch-dir <DIR>` / `--cache-*` | `GOOSE_SCRATCH_DIR` / `GOOSE_CACHE_*` | none | Local spill directory and two-tier object cache limits. |
| `--drain-timeout-secs <N>` | `GOOSE_DRAIN_TIMEOUT_SECS` | `25` | Maximum seconds to drain active stages on `SIGTERM`. |
| `--idle-exit-secs <N>` | `GOOSE_IDLE_EXIT_SECS` | none | Self-exit after `N` seconds with zero active stages. |

### `goose profile`

```sh
goose profile "<SQL>" --out ./capture-dir [--svg] [--memory] [--no-sql]
goose profile -f query.sql --out ./capture-dir --endpoint https://goose.example.com
goose profile export ./capture-dir --out report.html [--no-sql]
```

| Flag / Subcommand | Description |
| --- | --- |
| `<SQL>` / `-f, --file <FILE>` | Single SQL statement or query file to execute and profile. |
| `--out <PATH>` | Output capture directory (or `.html` / `.svg` file for `goose profile export`). |
| `--svg` | Write a static vector timeline and sampled CPU flamegraph alongside the capture (local only). |
| `--memory` / `--memory-interval-ms <MS>` | Sample process RSS and allocator statistics every `MS` ms (default `15`, clamped `5..=1000`; local only). |
| `--no-sql` | Redact SQL query text and operator expression labels from the exported report. |
| `--endpoint <URL>` | Collect operator metrics and per-worker shuffle stats from a remote coordinator. |
| `--workspace`, `--threads`, `--memory-limit`, `--scratch-dir` | Local workspace and execution resource overrides for the profiled run. |
| `export <CAPTURE> --out <FILE>` | Render a previously saved capture directory to an offline `.html` or `.svg` file. |

### `goose config`, `goose job` & `goose workspace`

| Command | Flags & Arguments | Behavior |
| --- | --- | --- |
| `goose config show` | Global config/connection flags + `goose sql` option overrides | Prints effective client settings and their resolved sources without reading token contents. |
| `goose job ls` | `--endpoint`/`--connection`, `--token*`, `--verbose` | Prints compact caller job records from `/api/v1/jobs` as JSON (pass `-v`/`--verbose` for full query plans and profiles). |
| `goose job show <REF>` | `<REF>` or `--tag`, `--coordinator-id`, `--verbose`, auth flags | Prints the compact JSON job record and progress counters (pass `-v`/`--verbose` for full plans and profiles). |
| `goose job wait <REF>` | `<REF>` or `--tag`, `--coordinator-id`, `--verbose`, auth flags | Long-polls until the job finishes and prints the compact job summary; exits non-zero if `FAILED` or `CANCELLED`. |
| `goose job cancel <REF>` | `<REF>` or `--tag`, `--coordinator-id`, `--verbose`, auth flags | Sends `DELETE /api/v1/jobs/<ID>` and prints the updated JSON record. |
| `goose job result <REF>` | `<REF>` or `--tag`, `--format <FMT>`, `--coordinator-id`, auth flags | Streams and formats results for a `SUCCEEDED` job (`box`, `csv`, `jsonl`, etc.). |
| `goose job preview <REF>` | `--limit <N>`, `--offset <N>`, `--format <FMT>`, `--coordinator-id` | Fetches a bounded page of a retained job result without downloading the full table (`--format json` includes `offset`, `limit`, `returned_rows`, `total_job_rows`, and `has_more`). |
| `goose job sql <REF> <SQL>` | `--alias <NAME>` (default `prior`), `--format <FMT>`, `--coordinator-id` | Runs a read query on the job's coordinator with the retained result bound as `prior`. |
| `goose job fetch <REF>` | `--cache-dir`, `--cache-disk`, `--coordinator-id` | Downloads the retained result into `<cache_dir>/jobs/<state_id>/<job_id>.goose` and prints `{job_id, ref, path, cached}`. Results larger than `--cache-disk` are refused. |
| `goose flock profiles` | `--profile`, `--threads`, `--memory-limit`, `--min-workers`, `--max-workers`, `--json`/`--format json` | Lists recommended physical Flock profiles and checks local host capacity without starting compute. |
| `goose flock up <NAME>` | `--profile`, `--threads`, `--memory-limit`, `--min-workers`, `--max-workers`, `--idle-secs <S>`, `-w <FILE>`, `--scale-out-threshold <SIZE>`, `--max-local-scan <SIZE>`, `--json`/`--format json` | Starts a detached shared local Flock in the background (state under `$GOOSE_FLOCK_DIR` or `$XDG_CACHE_HOME/goose/flocks`, auto-exits on idle unless `--idle-secs 0`) that any CLI, Goosefile, or `pygoose.connect(flock=...)` session can join. Queries reach data through catalogs in the `-w` Goosefile, not caller file paths. Warm workers run scans above `--scale-out-threshold` (default `64MiB`); scans above `--max-local-scan` always lease a worker. |
| `goose flock ls` | `--json`/`--format json` | Lists running shared local Flocks. |
| `goose flock status <NAME>` | `--json`/`--format json` | Queries live coordinator and healthy worker counts for a local Flock. |
| `goose flock down <NAME>` | `--json`/`--format json` | Drains and stops a running local Flock and cleans up its state directory. |
| `goose workspace check [FILE]` | `--online`, `--profile NAME`, `--posture trusted\|remote`, `--format text\|json` | Validates offline by default. Add `--online` to check read access. |
| `goose workspace plan [FILE]` | `--profile NAME`, `--posture trusted\|remote`, `--format text\|json` | Prints the resolved workspace and field origins with literal credentials masked. |
| `goose workspace init [FILE]` | Default `Goosefile.toml` | Creates a starter without overwriting existing files. |
| `goose workspace save [FILE]` | `-w SOURCE`, `--profile NAME`, `-c DECLARATIONS` | Export to a new file (default `Goosefile.toml`). |
| `goose workspace diff OLD NEW` | `--profile NAME` | Lists changed resources. |
| `goose workspace schema` | — | Prints JSON Schema. |

### Job references and the local result cache

Every `goose job` command that targets one job accepts a reference instead of a job ID:

| Reference | Meaning |
| --- | --- |
| `job_…` | A job ID on the selected connection. |
| `<connection>:<job_id>` | A job submitted through a named connection or Flock. The command connects there without `--connection`. |
| `@last` | The most recent `goose sql --detach` submission on this machine. |
| `@<tag>` or `--tag <tag>` | The most recent submission recorded with `--tag <tag>`. |

`goose sql --detach` appends `{job_id, compute, tag, coordinator_id, state_id}` to `recent_jobs.jsonl` next to the Flock registry (`$GOOSE_FLOCK_DIR/../recent_jobs.jsonl`, default `~/.cache/goose/recent_jobs.jsonl`). The history keeps the latest 1,000 submissions and never stores SQL or credentials.

Non-interactive local SQL (`-c`, `-f` or positional SQL) reads a retained result through the `job('<ref>')` table function, a `--input ALIAS=<ref>` binding or a Goosefile table with `uri = "job:<ref>"`. The client stores each result once as a read-only `.goose` file under `<cache_dir>/jobs/<state_id>/<job_id>.goose` (falling back to the coordinator ID on servers that do not report a state ID) and evicts least recently used files beyond `--cache-disk`. A cached result stays readable after the coordinator stops or its results expire.

```sh
goose sql --flock analytics --detach --tag daily "SELECT region, sum(amount) AS total FROM sales GROUP BY 1"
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

Unknown TOML keys fail validation immediately. Byte-size strings accept integer values with `B`, `K`/`KB`, `M`/`MB`, `G`/`GB`, `T`/`TB` or `Ki`/`KiB`, `Mi`/`MiB`, `Gi`/`GiB`, `Ti`/`TiB`. When a Linux cgroup memory limit `L` is active, defaults scale automatically (`--memory-limit` = `L / 2` for `sql` and `L / 8` per slot for `serve`/`worker`; `--cache-memory` = `L / 16` clamped to `256MiB`–`2GiB`, or `L / 4` when `L` ≤ `1GiB`; `--cache-disk` = `L / 8`, at most `8GiB`). Without a cgroup limit, the cache defaults scale the same way with host memory, and fall back to `256MiB` and `1GiB` only when it cannot be detected.

| TOML Section | Supported Keys |
| --- | --- |
| `[client]` | `connection`, `warehouse`, `workspace`, `scratch_dir`, `endpoint`, `token_file` |
| `[connection.<name>]` | `endpoint`, `token_file` (resolved relative to the declaring TOML file) |
| `[execution]` | `threads`, `memory_limit` |
| `[cache]` | `cache_dir`, `cache_disk`, `cache_memory` |
| `[output]` | `format`, `timing` |
| `[repl]` | `format`, `history_hints`, `edit_mode` (`"emacs"` \| `"vi"`), `history_file`, `history_size`, `color` |
| `[server]` | `http`, `workspace`, `warehouse`, `allow_local_paths`, `read_only`, `cors_allow_origins`, `shuffle_mode`, `shuffle_uri`, `worker_transport`, `auto_compact`, `default_timeout_secs`, `default_max_scan`, `max_cell_input_rows`, `max_cell_input_bytes`, `notebooks_dir`, `drain_timeout_secs`, `idle_exit_secs` |
| `[auth]` | `token_file`, `cluster_token_file`, `tokens`, `hmac_secret_file`, `hmac_issuer`, `hmac_audience`, `oidc_issuer`, `oidc_audience`, `oidc_jwks_uri`, `tenant_claim` |
| `[pool]` | `provisioner`, `min_workers`, `max_workers`, `idle_ttl_secs`, `scale_out_threshold`, `max_local_scan`, `provisioner_webhook`, `provisioner_webhook_token` |

## Output Formats & Exit Codes

| Output Mode | Behavior |
| --- | --- |
| `box` | Default TTY mode: Unicode grid with column type subheaders, right-aligned numbers, and terminal-width clipping. |
| `table` | Default non-TTY mode: unclipped ASCII `+---+` grid. |
| `markdown` | GitHub-flavored Markdown pipe table with right-aligned numeric columns. |
| `line` | Vertical `column = value` record blocks. |
| `csv` / `tsv` | RFC 4180 CSV or escaped TSV (`NULL` renders as `""` unless overridden in the REPL). |
| `json` | Envelope object containing `query_id`, `routing_mode`, `wall_ms`, `total_rows`, `columns`, `rows`, `sink_summary`, `encode_report`, and `profile`. |
| `jsonl` (`ndjson`) | One JSON object per row (`Variant` inlined as JSON, `NULL` as `null`). |

| Exit Code | Meaning |
| --- | --- |
| `0` | Command succeeded, `--help`/`--version` printed, or downstream pipe closed cleanly (for example `head`). |
| `1` | SQL execution, authentication, configuration, transport, or `goose workspace check` validation failure. |
| `2` | CLI argument parse error or unreadable workspace input file. |
| `130` | Interrupted by `SIGINT` (`Ctrl-C`) during non-interactive execution. |

## Interactive REPL Dot-Commands

Start the REPL by running `goose` or `goose sql` without `-c`, `-f`, or positional SQL. The local prompt accepts `ATTACH`, `DETACH`, `CREATE VIEW`, `DROP VIEW`, `USE`, `SET` and `UNSET`. Load catalogs and credentials from a [Goosefile](./workspace-dsl.md) with `.workspace load FILE`.

| Group | Command | Aliases | Behavior |
| --- | --- | --- | --- |
| **General** | `.help [command]` | `help`, `?`, `\?` | Show grouped command reference and sample SQL recipes. |
| **Catalog** | `.tables [pattern]` | `\dt` | List tables matching `*`, `%`, `?` wildcards or a substring. |
| **Catalog** | `.databases` | `\l` | Execute `SHOW DATABASES`. |
| **Catalog** | `.schema [table]` | `\d` | List all tables or run `DESCRIBE <table>`. |
| **Catalog** | `.describe <table>` | — | Run `DESCRIBE <table>`. |
| **Catalog** | `.summarize <table>` | — | Run `SUMMARIZE <table>`. |
| **Settings** | `.settings [key]` | — | Inspect effective SQL session settings (`timezone`, `stage_execution_mode`) and their sources. |
| **Workspace** | `.workspace [show\|init [path]\|load <file>\|save [path]\|reset]` | — | Show redacted workspace state, scaffold a `Goosefile`, load a file, save the current session, or reset interactive edits. |
| **Display** | `.mode [format]` | `.format` | Show or change the active output format. |
| **Display** | `.maxrows [N\|off]` | — | Cap displayed rows in human-formatted modes (default `40` on a TTY). |
| **Display** | `.width [cols\|auto]` | — | Override terminal wrap width. |
| **Display** | `.nullvalue [text]` | — | Set display text for SQL `NULL` (default `"NULL"` in tables, `""` in CSV/TSV). |
| **Display** | `.headers [on\|off]` | `.header` | Toggle column header rendering. |
| **Display** | `.timer [on\|off]` | `\timing` | Toggle `Time: <ms> ms` timing lines. |
| **Display** | `.profile [on\|off\|--export FILE]` | — | Toggle operator profile printing or export the next profile to `FILE`. |
| **Display** | `.explain [on\|off]` | — | Toggle plan printing before query results. |
| **Display** | `.echo [on\|off]` | — | Echo each SQL statement before execution. |
| **Preferences** | `.set <key> <value>` | — | Set session UI preferences (`edit_mode`, `history_hints`, `history_file`, `history_size`, `color`, `format`, `timing`). |
| **Session** | `.connect <target> [--token <tok> \| --token-file <path>]` | — | Switch live between `:memory:`, a local `.goose` file or directory, or a remote HTTP(S) coordinator. |
| **Session** | `.output [path\|stdout]` | — | Redirect all subsequent query results to `path` or restore `stdout`. |
| **Session** | `.once <path>` | — | Write only the next query's output to `path`. |
| **Session** | `.read <path>` | `\i` | Execute SQL statements from `path`. |
| **Session** | `.history [N\|clear]` | — | Print the last `20` (or `N`) history entries, or clear saved history. |
| **Session** | `.cd [path]` | — | Change the process working directory. |
| **Session** | `.clear` | `clear` | Clear the terminal screen. |
| **Session** | `.quit` | `.exit`, `\q`, `quit`, `exit` | Exit the REPL. |

REPL history is written to `$GOOSE_HISTORY` (default `~/.goose_history`, `2,000` entries, mode `0600`). Lines starting with whitespace, `secret` blocks, URIs containing userinfo or query strings, and lines containing credential keywords (`PASSWORD`, `ACCESS_KEY`, `SECRET_KEY`, `CLIENT_SECRET`, `SAS_TOKEN`, `SESSION_TOKEN`, `API_KEY`, `BEARER`, `AUTHORIZATION`) are omitted automatically.
