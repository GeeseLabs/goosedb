---
title: Reference Catalog
description: Structured 6-category technical reference for GooseDB with quick-lookup catalogs and runnable examples across SQL, CLI, Goosefile, HTTP API, Profile Format, Python/C11, and storage formats.
---

# Reference Catalog

Authoritative technical specifications for GooseDB, organized into **6 categories** with copy-pasteable minimal examples so you can jump straight to the exact clause, flag, endpoint, or format rule you need.

## Quick Lookup: Find It in 5 Seconds

| Looking for… | Jump to | Minimal example |
| --- | --- | --- |
| `SELECT`, `QUALIFY`, `ASOF JOIN`, `PIVOT`, time travel | [Query Syntax](./sql/queries.md) | `SELECT region, COUNT(*) AS n FROM orders WHERE status = 'F' GROUP BY region;` |
| Built-in scalar, `Variant`, aggregate, window & `iceberg_*` table functions | [Functions Reference](./sql/functions.md) | `SELECT DATE_BIN(INTERVAL '5 minutes', ts), APPROX_COUNT_DISTINCT(uid) FROM events;` |
| Checked arithmetic, casts, `TRY_*`, `Decimal128`, `Variant` | [Data Types](./sql/data-types.md) · [Type Rules](./sql/type-rules.md) | `SELECT TRY_CAST('42' AS BIGINT), PARSE_JSON('{"k":1}')['k']::INT;` |
| `CREATE TABLE`, `CLONE`, `INSERT`, `UPDATE`, `DELETE`, `MERGE`, `COPY`, `OPTIMIZE`, `system.*` | [DDL, DML & Maintenance](./sql/dml-and-ddl.md) | `COPY (SELECT * FROM sales) TO './out.parquet' WITH (FORMAT PARQUET, COMPRESSION 'ZSTD(3)');` |
| `goose` subcommands, zero-SQL verbs, MCP, REPL/TUI, `goose.toml` | [CLI Reference](./cli.md) | `goose ./orders.parquet` · `goose diff a.parquet b.parquet --key id` |
| Declarative catalogs, `[auth.*]` credentials, `[profiles.*]` | [Workspace DSL (`Goosefile`)](./workspace-dsl.md) | `goose workspace check ./Goosefile.toml --posture remote --format json` |
| HTTP `/api/v1/query`, `/api/v1/jobs`, `/metrics`, Web Console | [HTTP API, Metrics & Console](./api/protocols-and-console.md) | `curl -sS "$URL/api/v1/query" -H 'Content-Type: application/json' -d '{"sql":"SELECT 1"}'` |
| Canonical `.gprof.jsonl` profile schema & compaction rules | [Profile Format (`goose-profile-v1`)](./profile-format.md) | `goose --perf-out query.gprof.jsonl "CALL sample_query('tpch', 6)"` |
| `pygoose` sessions, lazy `Relation`, Arrow `PyCapsule`, remote `Job` | [Python API (`pygoose`)](./clients/python.md) | `pygoose.read("./orders.parquet").filter("amount > 0").to_pylist()` |
| 16-symbol C11 ABI (`goose.h`) & Arrow C Stream | [C11 ABI (`goose.h`)](./clients/c-abi.md) | `goose_db_open` → `goose_session_query_arrow_stream` → `goose_session_last_error_json` |
| Parquet, Iceberg v1–v3, CSV/JSONL & native `.goose` options | [Open Formats](./formats/open-formats.md) · [`.goose` Format](./formats/goose-format.md) | `SELECT * FROM read_iceberg('s3://bucket/warehouse/orders', snapshot_id = 42);` |
| SemVer tiers, `GOOSE_*` env allowlist & shared terms | [v1.0 Stability](./stability.md) · [Glossary](./glossary.md) | Tier-1 `GOOSE_CONNECT`, `GOOSE_TOKEN`, `GOOSE_WORKSPACE`, `GOOSE_STATE_URI` |

---

## 01 · Contracts & Glossary

| Page | Covers |
| --- | --- |
| [v1.0 Stability & Env Vars](./stability.md) | Five product invariants, Tier 1/2/3 SemVer commitments, `bsize` unit rules, C11 `struct_size` evolution, and the public Tier-1 `GOOSE_*` environment variable allowlist. |
| [Glossary](./glossary.md) | Canonical definitions for Flock, morsel, stage, exchange, GooseFrame, TrustPosture, and other engine terms used across Guide, Reference, and Architecture. |

## 02 · SQL Language

| Page | Covers |
| --- | --- |
| [Query Syntax](./sql/queries.md) | `SELECT` & leading `FROM`, `* EXCLUDE/REPLACE/RENAME/ILIKE`, `COLUMNS('regex')`, `JOIN` / `ASOF JOIN`, Iceberg `AT (VERSION \| TIMESTAMP \| BRANCH \| TAG => ...)`, `GROUP BY ALL` / `ROLLUP` / `CUBE`, `QUALIFY`, `PIVOT` / `UNPIVOT`, `UNNEST`, CTEs, and experimental composable pipelines (`ScopeQL`). |
| [Data Types & Expressions](./sql/data-types.md) | Full type matrix (`Int8`–`UInt64`, `Decimal128`, `Date32`, `TimestampMicros`, `Binary`, `Variant`), literals, checked overflow, `TRY_*` helpers, bitwise, and `Variant` indexing. |
| [SQL Type Rules](./sql/type-rules.md) | Implicit widening, variadic common types (`CASE`, `COALESCE`, `VALUES`), `DIV` vs. `/`, function overload resolution, and `NOT IN` three-valued logic. |
| [Functions Reference](./sql/functions.md) | Complete index of numeric, string/binary/regex, date/timestamp/time-series, conditional/hash/encoding, array/map/`Variant`, aggregate, window, `read_<format>`, and `iceberg_*` table functions. |
| [DDL, DML & Maintenance](./sql/dml-and-ddl.md) | `CREATE TABLE ... USING <format>`, zero-copy `CLONE`, `CREATE TEMP TABLE`, `INSERT [OVERWRITE]`, `UPDATE`, `DELETE`, `MERGE INTO`, `COPY ... WITH (...)`, `REGISTER TABLE`, `CREATE VIEW`, `ALTER TABLE ... SET PROPERTIES`, `OPTIMIZE TABLE`, `system.*` views, `SHOW`, `DESCRIBE`, `SET`/`RESET`. |

```sql
-- Representative analytical query: Iceberg scan + Variant extract + QUALIFY
FROM sample.tpch.orders
SELECT
  o_orderpriority AS priority,
  DATE_TRUNC('month', o_orderdate) AS month,
  COUNT(*) AS orders,
  SUM(o_totalprice) AS revenue
GROUP BY ALL
QUALIFY ROW_NUMBER() OVER (PARTITION BY priority ORDER BY revenue DESC) <= 3
ORDER BY priority, revenue DESC;
```

## 03 · CLI & Configuration

| Page | Covers |
| --- | --- |
| [CLI Reference (`goose`)](./cli.md) | All 12 subcommands (`mcp`, `inspect`, `diff`, `copy`, `completions`, `sql`, `ui`, `serve`, `worker`, `job`, `flock`, `workspace`), bare-file & stdin auto-sniffing, 5-section `goose.toml` precedence, 6 orthogonal output formats + `-x`/`--agent`, exit codes, and TUI Data Explorer / REPL dot-commands. |
| [Workspace DSL (`Goosefile`)](./workspace-dsl.md) | Declarative `[catalogs.*]`, `[tables.*]`, `[views.*]`, `[auth.*]`, `[limits]`, `[profiles.*]`, `include`, `job:<ref>` tables, and `TrustedHost` vs. `RemoteUntrusted` boundaries. |

```sh
# Validate workspace, run a query as Markdown, and hot-reload a coordinator
goose workspace check ./Goosefile.toml --format json
goose sql -w ./Goosefile.toml "SELECT region, COUNT(*) FROM sales GROUP BY 1" --format markdown
goose workspace reload -C http://127.0.0.1:8080 --token "$GOOSE_ADMIN_TOKEN"
```

## 04 · Service Protocols & Console

| Page | Covers |
| --- | --- |
| [HTTP API, Metrics & Console](./api/protocols-and-console.md) | `/api/v1/query`, `/api/v1/jobs` (control, streaming `/results`, `/profile`), `/api/v1/uploads`, `/api/v1/cluster`, Prometheus `/metrics`, and the 4-workspace embedded Web Console (`SQL ⌘1`, `Jobs ⌘2`, `Cluster ⌘3`, `Profile ⌘4`). |
| [Profile Format (`goose-profile-v1`)](./profile-format.md) | Canonical `.gprof.jsonl` NDJSON schema (`header`, `tick`, `mem`, `lanes`, `summary`), 4-stage deterministic byte-budget compaction (`16 MiB` default / `64 MiB` cap), SQL redaction, and CLI/HTTP export. |

```sh
# Dry-run SQL over HTTP, then fetch a redacted goose-profile-v1 capture
curl -fsS -X POST http://127.0.0.1:8080/api/v1/query \
  -H 'Content-Type: application/json' \
  -d '{"sql":"SELECT COUNT(*) FROM sample.tpch.orders","dry_run":true}'

curl -fsS "http://127.0.0.1:8080/api/v1/jobs/$JOB_ID/profile?redacted=true&max_bytes=4194304" \
  -o query.gprof.jsonl
```

## 05 · Client APIs & ABI

| Page | Covers |
| --- | --- |
| [Python API (`pygoose`)](./clients/python.md) | `connect`, `Session` (with `.fork()`), `read`, `table`, `sql`, lazy `Relation` builder (`.write(...)`), `Job`, `QueryResult`, `pygoose.dbapi` (PEP 249 `Cursor` & exceptions), `Flock` compute routing, and zero-copy Arrow `PyCapsule` interop. |
| [C11 ABI (`goose.h`)](./clients/c-abi.md) | All 16 `GOOSE_API` functions, `struct_size` ABI compatibility, structured JSON error reports (`goose_session_last_error_json`), and Arrow C Data / Stream ownership rules. |

```python
import pygoose

with pygoose.connect() as db:
    rows = db.sql("SELECT r_regionkey, r_name FROM sample.tpch.region ORDER BY 1").fetchall()
```

## 06 · Storage & Formats

| Page | Covers |
| --- | --- |
| [Open Formats (Parquet, Iceberg, CSV, JSON)](./formats/open-formats.md) | Read/write options for Parquet, Apache Iceberg (v1–v3 read, v2–v3 write), CSV/TSV, JSONL/NDJSON, compression codecs, and remote URI schemes (`s3://`, `gs://`, `az://`, `oss://`). |
| [Native `.goose` Format](./formats/goose-format.md) | Single-file columnar format, supported SQL types, per-column `ENCODING`/`COMPRESSION` overrides, multi-level pruning, and `OPTIMIZE` compaction (binary wire layout in [Architecture Ch. 10](../architecture/goose-format-spec.md)). |

```sql
-- Read Iceberg at a pinned snapshot and materialize a compressed Parquet export
COPY (
  SELECT * FROM read_iceberg('./warehouse/sales/orders', snapshot_id => 48291042)
) TO './orders_snapshot.parquet' WITH (FORMAT PARQUET, COMPRESSION 'ZSTD(3)');
```
