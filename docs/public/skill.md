---
name: goosedb
description: Install, configure, and operate GooseDB (pygoose Python engine, goose CLI, and remote Flock clusters) to query Parquet, Apache Iceberg, CSV, and JSONL with bounded memory and machine-readable output.
---

# GooseDB Agent Skill

Use this skill when installing GooseDB in a user's workspace, querying local or cloud Parquet / Apache Iceberg / CSV / JSONL datasets, writing `Goosefile` workspaces, or operating a GooseDB coordinator and worker cluster.

## 3-request agent quickstart

Use a running coordinator. If it requires authentication, add `-H "Authorization: Bearer $GOOSE_TOKEN"` to each request.

```sh
base=${GOOSE_CONNECT:-http://127.0.0.1:8080}
curl -sS "$base/api/v1"
curl -sS "$base/api/v1/query" -H 'Content-Type: application/json' \
  -d '{"sql":"SELECT catalog_name, schema_name, table_name, format FROM system.tables ORDER BY 1, 2, 3","ephemeral":true}'
curl -sS "$base/api/v1/query" -H 'Content-Type: application/json' \
  -d '{"sql":"SELECT r_name FROM sample.tpch.region ORDER BY 1 LIMIT $n","params":{"n":3}}'
```

- Start with `GET /api/v1` or `GET /` with `Accept: application/json`. Check `service`, `version`, `dialect`, `read_only`, `dry_run`, `endpoints` and `limits`.
- Introspect catalogs, schemas, tables, views, columns, table properties, session settings, and built-in functions via SQL `system.{catalogs,schemas,tables,views,columns,table_properties,settings,functions}` (or `SHOW CATALOGS` / `SHOW TABLES` / `DESCRIBE <rel>`) over `POST /api/v1/query` with `"ephemeral": true` (hidden from default `GET /api/v1/jobs`). For Apache Iceberg snapshot, file, manifest, partition, history, and row-diff metadata, query `iceberg_{snapshots,files,manifests,partitions,history,diff}('<table_or_uri>')`.
- Preview rows or search SQL functions via `POST /api/v1/query` (e.g., `SELECT * FROM sample.tpch.region LIMIT 5`, `SELECT * FROM system.functions WHERE function_name ILIKE '%date%'`).
- Send `sql` and optional scalar `params` to `POST /api/v1/query`. Set `dry_run: true` to check permissions and inspect the schema, plan summary and estimates without executing SQL or creating a job. A non-empty `workspace` requires override permission. Use `limits` for resource caps and `X-Goose-Timeout-Ms` to shorten the deadline.
- `max_rows` defaults to 1,000. With `dry_run: false` (default), a 200 response returns rows inline with a 1 MiB page budget, allowing an oversized first row or diagnostics; follow `next` if truncated. With `dry_run: true`, a 200 response returns metadata only (`dry_run`, `schema`, `read_only`, `estimated_scan_bytes`, `estimated_rows`, `plan_summary`) without executing SQL. Omitting `wait_ms` waits for completion up to the effective query timeout (plus grace); pass an explicit `wait_ms` (`0..=30000`) to enable short-poll `202` responses and follow the `next` link after the suggested delay.
- Keep authorization and replay each `next` method, URL, headers and body. JSON pages from `GET /api/v1/jobs/{id}/results` include `has_more` and `next_offset`; to filter, sort, or summarize a retained result, submit SQL with `inputs`. Stop when `next` disappears.
- Query errors fit in less than 1 KiB. Read the `error` object for the code, message, `retryable` flag and `next_action`. On 405 use the method in `Allow`.

See the [HTTP reference](https://goosedb.org/reference/api/protocols-and-console) for response fields and limits.

## 1. Save This Skill Locally (Optional)

If the user asks to install the GooseDB skill for future sessions, save this file to the standard agent skills directory:

```sh
mkdir -p ~/.agents/skills/goosedb
curl -fsSL https://goosedb.org/skill.md -o ~/.agents/skills/goosedb/SKILL.md
```

For project-scoped or Claude Code setups, place the same file at `.claude/skills/goosedb/SKILL.md` (or `.agents/skills/goosedb/SKILL.md`).

## 2. Inspect Environment & Install GooseDB

Choose the interface that fits the workspace (installing both Python and CLI is fine when useful):

### A. Python Engine (`pygoose`) — in-process SQL, PyArrow, Polars, notebooks

Requires Python 3.10+ on Linux `x86_64`/`aarch64` (`glibc >= 2.28`), macOS 14+ Apple Silicon (`arm64`), or Windows `x86_64` (`win_amd64`). Zero third-party Python dependencies; the wheel bundles `libgoose_dataframe`.

```sh
# Use uv if available, otherwise pip inside the active virtualenv (pass --pre for v1.0 release candidates)
uv pip install --prerelease=allow pygoose || python3 -m pip install --pre pygoose

# Verify installation and run an offline built-in query
python3 -c 'import pygoose; print("pygoose", pygoose.version()); pygoose.sql("SELECT r_name FROM sample.tpch.region ORDER BY 1").show()'
```

### B. Standalone CLI (`goose`) — shell queries, local server, background jobs, profiling

Installs the prebuilt SHA-256-verified binary to `~/.local/bin/goose` on Linux (`glibc` or auto-detected static `musl`; override with `GOOSE_LIBC=musl`) and macOS (override directory with `GOOSE_INSTALL_DIR`, pass `--pre` for release candidates, or pin a tag with `GOOSE_VERSION`). On Windows x64, download `goose-<tag>-x86_64-pc-windows-msvc.zip` from GitHub Releases:

```sh
curl -fsSL https://goosedb.org/install.sh | sh -s -- --pre
export PATH="$HOME/.local/bin:$PATH"

# Verify installation
goose --version
goose sql --format jsonl "SELECT r_name FROM sample.tpch.region ORDER BY 1"
```

If the host OS/architecture has no prebuilt binary, build from source with Rust 1.98+:

```sh
git clone https://github.com/GeeseLabs/GooseDB.git && cd GooseDB
cargo build --locked --release -p goose-cli
```

### C. Zero-Install Live Read-Only Check (Built-in TPC-H Sample)

To test GooseDB SQL over HTTP against the live read-only sandbox (including the built-in 60,000-row `sample.tpch.lineitem` dataset) without installing anything locally:

```sh
curl -sS https://play.goosedb.org/api/v1/query \
  -H 'Content-Type: application/json' \
  -d '{"sql":"SELECT l_returnflag, COUNT(*) AS n FROM sample.tpch.lineitem GROUP BY 1 ORDER BY 1","wait_ms":15000}'
```

## 3. Agent-Native Workflows

### Machine-readable CLI queries, zero-SQL verbs & MCP (`2025-03-26`)

Pass `--agent`, `--format jsonl`, or `--format json` when parsing CLI output in scripts or tool calls (`--agent` defaults to compact typed Markdown and emits a `[goose] elapsed=...` cost summary on `stderr`, and composes cleanly with `--agent --format jsonl`). GooseDB writes query rows to `stdout` and timing/progress diagnostics to `stderr`, so structured `stdout` stays clean.

```sh
# Query local Parquet, Iceberg, CSV, or JSONL with standard SQL
goose sql --agent "SELECT * FROM './events/*.parquet' WHERE status >= 500 LIMIT 20"
goose sql --format jsonl "SELECT COUNT(*) AS n FROM read_iceberg('./warehouse/orders')"

# Auto-sniff piped CSV/TSV/JSONL/Parquet on stdin as `_` (or `stdin`), inspect, copy/convert, and diff
printf 'id,amount\n1,125\n2,340\n' | goose --format jsonl "SELECT id, amount FROM _ WHERE amount > 200"
goose inspect ./events/ --format json --sample 3
goose copy ./raw.csv ./clean.parquet --where "amount > 0" --compression zstd --overwrite
goose diff ./before.parquet ./after.parquet --key id --format json

# Start the built-in stdio MCP 2025-03-26 server (read-only by default; 8 bounded tools)
goose mcp --workspace ./Goosefile.toml --max-scan-bytes 64MiB
```

### Detached remote jobs (long-running cluster queries)

When connected to a coordinator (`GOOSE_CONNECT` + `GOOSE_TOKEN`), prefer the detached job loop for large scans so you can inspect status, preview bounded pages, and chain results without pulling large payloads back to the agent host:

```sh
export GOOSE_CONNECT="http://127.0.0.1:8080"

# Submit detached job -> {"job_id": "...", "coordinator_id": "..."}
goose sql --detach --format json "SELECT l_returnflag, COUNT(*) AS n FROM sample.tpch.lineitem GROUP BY 1"

# Poll, paginate, export, or cancel
goose job show <JOB_ID>
goose job result <JOB_ID> --limit 20 --offset 0
goose job result <JOB_ID> --format jsonl
goose job result <JOB_ID> -o result.parquet
goose job cancel <JOB_ID>

# Query retained remote results directly without downloading them
goose sql --input agg=<JOB_ID> --format jsonl "SELECT * FROM agg ORDER BY 1"

# Submit an idempotent remote maintenance or managed write job
goose sql --write-origin managed:gooseflow --idempotency-key compact-orders-01 \
  "OPTIMIZE TABLE lake.sales.orders"
```

### Embedded Python (`pygoose`)

```python
import pygoose

# One-shot query with zero-copy Arrow / Polars conversion
rows = pygoose.sql("SELECT r_name FROM sample.tpch.region ORDER BY 1").to_pylist()
# arrow_tbl = pygoose.sql("...").to_arrow()
# polars_df = pygoose.sql("...").to_polars()

# Bounded, read-only session with parameterized SQL or lazy Relation chains
with pygoose.connect(memory_limit_bytes=512 * 1024 * 1024, read_only=True) as db:
    res = (
        db.table("sample.market.trades")
        .filter("side = $side", params={"side": "buy"})
        .limit(5)
        .to_pylist()
    )
    print(res)
```

### Workspaces (`Goosefile.toml`) & Open Tables

Declare catalogs, tables, views, and scoped credentials in `./Goosefile.toml`. Auto-discovered project files downgrade writable mounts (`read_only = false`) to read-only with a warning so read queries stay safe; pass `-w Goosefile.toml` explicitly to enable writes after reviewing the file:

```toml
[auth.prod_s3]
type = "aws_chain"
scope = "s3://company-lake/"
region = "us-east-1"

[defaults]
catalog = "lake"

[catalogs.raw]
uri = "./events"

[catalogs.lake]
type = "cas"
uri = "./warehouse"
read_only = false

[profiles.prod.catalogs.lake]
type = "cas"
uri = "s3://company-lake/warehouse"
auth = "prod_s3"
read_only = false
```

```sh
goose workspace check
goose workspace check --show
```

### Managed Writes, Idempotency & Persisted Views

- **Strict submission envelope (`POST /api/v1/query` & `POST /api/v1/jobs`)**: Both routes share the same strict submission schema (`deny_unknown_fields`), enforce a Single-DML script guard (at most one mutating DDL/DML statement per non-transactional multi-statement script; `400 invalid_sql` otherwise), accept `ephemeral: true` for read-only helper queries hidden from default `GET /api/v1/jobs` (`?include_internal=true` reveals them), and honor `write_origin` gated by `authorize_write_origin` RBAC (defaulting to `"adhoc"`, echoed on `JobRecord.write_origin`; CLI `goose sql -C <target>` passes `--write-origin adhoc|override|managed:<owner>` and `--idempotency-key <key>`). Omit `write_origin` for ad hoc writes; pass `"write_origin": {"managed": "<owner>"}` (requires `query:write` or `query:maintain` with role `managed-writer:<owner>`, `cluster:admin`, or an unauthenticated local server — with `query:maintain`-only callers restricted to statement-level `OPTIMIZE`) to stamp, mutate, or compact `goose.managed_by`-owned Iceberg tables and views, or `"write_origin": "override"` (authenticated `cluster:admin` only).
- **Upload integrity (`POST /api/v1/uploads`)**: Optional `X-Content-SHA256` (64-hex SHA-256) verifies staged upload bytes on arrival (`400` malformed, `422` mismatch), and the `201` receipt returns the verified `sha256` digest.
- **Retryable idempotency & snapshot replay**: Reusing an `idempotency_key` with the same payload replays in-flight or `SUCCEEDED` jobs, allows clean re-execution after `FAILED` or `CANCELLED`, and checks `goose.idempotency_key` in Iceberg snapshot summaries to prevent duplicate commits across retries or coordinator restarts (returning `503` on uncertain durability without locking the key).
- **Atomic CAS commits & compaction health**: `INSERT INTO tbl WITH ('commit.batch' = 'b1', 'expected_version' = '123') SELECT ...` (with Iceberg `'summary.<k>'` and `'expected_snapshot_id'` aliases) fails fast with `409 cas_conflict` on version mismatch (use `'0'` or `'null'` when expecting no prior version), while pure physical `replace` `OPTIMIZE` commits fast-forward cleanly across `expected_version` / `expected_snapshot_id` when schema and partition spec are unchanged. `CREATE OR REPLACE TABLE tbl WITH ('retired.key' = NULL) AS ...` preserves existing properties (including `goose.managed_by`), clears explicitly nulled keys, and preserves compatible column field IDs; `adhoc` writes cannot squat `goose.managed_by` on create or replace. Iceberg snapshot summaries emit four canonical compaction health watermarks: `goose.small_data_files`, `goose.puffin_dv_files`, `goose.delete_row_ratio`, and `goose.unclustered_bytes` (inspectable via `iceberg_snapshots('tbl')`).
- **Persisted views (`SECURITY INVOKER`)**: `CREATE [OR REPLACE] VIEW` / `DROP VIEW` / `SHOW VIEWS` bind live upstream query types at execution time and never expose raw view SQL in `SHOW VIEWS`, `system.views`, or `information_schema.views`.

### Query Plans & Profiling

```sh
goose sql "EXPLAIN ANALYZE SELECT o_orderstatus, COUNT(*) FROM sample.tpch.orders GROUP BY 1"
goose --perf "SELECT l_returnflag, COUNT(*) FROM sample.tpch.lineitem GROUP BY 1"
goose --perf-out report.html "SELECT l_returnflag, COUNT(*) FROM sample.tpch.lineitem GROUP BY 1"
```

## 4. Guardrails & Common Pitfalls

- **File paths vs. catalog tables**: Wrap file paths and globs in single quotes (`FROM './orders.parquet'`) or use `read_parquet(...)` / `read_iceberg(...)`. Unquoted names (`FROM orders`) resolve mounted catalog tables.
- **Stable storage formats**: Use Parquet or Apache Iceberg for durable cross-version storage. Treat the native `.goose` file format as experimental.
- **Credentials**: Never inline cloud keys in SQL. Declare scoped `[auth.*]` blocks using `env` or `file` references in `Goosefile.toml`.
- **Resource bounds**: When running exploratory queries on unknown datasets, add `LIMIT`, `--memory-limit` / `memory_limit_bytes`, or `--read-only` / `read_only=True`.
- **Coordinator + workers**: Start a local cluster with `goose serve --http 127.0.0.1:8080` and `goose worker --join http://127.0.0.1:8080`, or via `docker compose -f deploy/compose.yaml up -d` (add `-f deploy/compose.local.yaml --build` when building from local source).

## 5. Authoritative References

- Compact docs index for LLMs: `https://goosedb.org/llms.txt`
- Full English docs (single Markdown): `https://goosedb.org/llms-full.txt`
- Quickstart guide: `https://goosedb.org/guide/quickstart`
- Installation & platforms: `https://goosedb.org/guide/installation`
- v1.0 stability policy: `https://goosedb.org/reference/stability`
- `goose.toml` & `GOOSE_*` env reference: `https://goosedb.org/reference/configuration`
- System views & session settings: `https://goosedb.org/reference/sql/system-views`
- GitHub repository: `https://github.com/GeeseLabs/GooseDB`
