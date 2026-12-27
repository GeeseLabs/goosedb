---
title: Reference
description: Authoritative v1.0 technical reference for GooseDB across SQL, CLI, Goosefile.toml, goose.toml, HTTP API, Python, Go, TypeScript, C11 ABI, and storage formats.
---

# Reference

This directory provides exact syntax, schemas, flags, wire formats, and stability contracts for GooseDB `v1.0`. Every signature and configuration key reflects the shipping implementation; for task-oriented walkthroughs, see the [Guide](../guide/index.md).

## Quick Lookup

| Topic | Reference Page | Example |
| --- | --- | --- |
| `SELECT`, `QUALIFY`, `ASOF JOIN`, `PIVOT`, time travel | [SELECT & Queries](./sql/queries.md) | `SELECT region, COUNT(*) AS n FROM orders WHERE status = 'F' GROUP BY region;` |
| `CREATE TABLE`, `CLONE`, `INSERT`, `MERGE`, `COPY`, `OPTIMIZE` | [DDL, DML & OPTIMIZE](./sql/dml-and-ddl.md) | `COPY (SELECT * FROM sales) TO './out.parquet' WITH (FORMAT PARQUET, COMPRESSION 'ZSTD(3)');` |
| `system.*`, `information_schema.*`, `SHOW`, `DESCRIBE`, `SET` | [System Views & Settings](./sql/system-views.md) | `SELECT catalog_name, schema_name, table_name, format FROM system.tables;` |
| Columnar types, `Decimal128`, `Variant`, `TRY_CAST` | [Data Types](./sql/data-types.md) | `SELECT TRY_CAST('42' AS BIGINT), PARSE_JSON('{"k":1}')['k']::INT;` |
| Common-type widening, `DIV` vs. `/`, overloads, `NOT IN` | [Type Coercion Rules](./sql/type-rules.md) | `SELECT -7 DIV 2 AS int_quot, -7 / 2 AS float_quot;` |
| Scalar, aggregate, window, `read_<format>` & `iceberg_*` functions | [Functions](./sql/functions.md) | `SELECT * FROM iceberg_snapshots('lake.sales.orders');` |
| `goose` subcommands, zero-SQL verbs, MCP, REPL & TUI | [CLI (`goose`)](./cli.md) | `goose inspect ./orders.parquet` · `goose diff a.parquet b.parquet --key id` |
| Declarative catalogs (`cas`, `iceberg_rest`, `remote`), `[auth.*]` | [`Goosefile.toml`](./workspace-dsl.md) | `goose workspace check ./Goosefile.toml --show --format json` |
| 5-section `goose.toml` schema, precedence & `GOOSE_*` env vars | [`goose.toml` & Env Vars](./configuration.md) | `GOOSE_MEMORY_LIMIT=4GiB goose --config ./goose.toml "SELECT 1"` |
| `/api/v1/query`, `/api/v1/jobs`, `/api/v1/uploads`, Console | [HTTP API & Web Console](./api/protocols-and-console.md) | `curl -fsS "$URL/api/v1/query" -H 'Content-Type: application/json' -d '{"sql":"SELECT 1"}'` |
| `pygoose` sessions, lazy `Relation`, Arrow `PyCapsule`, `dbapi` | [Python (`pygoose`)](./clients/python.md) | `pygoose.read("./orders.parquet").filter("amount > 0").to_pylist()` |
| Zero-dependency Go (`sdks/go`) & TypeScript (`sdks/typescript`) clients | [Go & TypeScript SDKs](./clients/sdks.md) | `db.Query(ctx, "SELECT r_name FROM sample.tpch.region WHERE r_regionkey = $k", ...)` |
| 16-symbol C11 header (`goose.h`) & Arrow C Stream ownership | [C11 ABI (`goose.h`)](./clients/c-abi.md) | `goose_db_open` → `goose_session_query_arrow_stream` → `goose_session_last_error_json` |
| Parquet, Apache Iceberg v1–v3, CSV, TSV, JSONL & Avro | [Parquet, Iceberg, CSV & JSONL](./formats/open-formats.md) | `SELECT * FROM read_iceberg('s3://bucket/warehouse/orders', snapshot_id => 42);` |
| Single-file columnar `.goose` container (experimental) | [Native `.goose` Format](./formats/goose-format.md) | `COPY (SELECT * FROM sales) TO './sales.goose' WITH (FORMAT GOOSE, OVERWRITE TRUE);` |
| Streamable `.gprof.jsonl` (`goose-profile-v1`) execution profiles | [Profile Format (`.gprof.jsonl`)](./profile-format.md) | `goose --perf-out query.gprof.jsonl "CALL sample_query('tpch', 6)"` |
| SemVer tiers, architectural invariants & canonical vocabulary | [v1.0 Stability Policy](./stability.md) · [Glossary](./glossary.md) | Tier-1 SQL, CLI, HTTP `/api/v1/*`, `Goosefile.toml`, `goose.toml`, C11 ABI, `pygoose` |

---

## SQL

| Page | Scope |
| --- | --- |
| [SELECT & Queries](./sql/queries.md) | `WITH [RECURSIVE]`, `SELECT [DISTINCT \| DISTINCT ON]`, `* EXCLUDE/REPLACE/RENAME/ILIKE`, `COLUMNS('regex')`, `JOIN` / `LATERAL` / `ASOF JOIN`, `AT (VERSION \| TIMESTAMP \| BRANCH \| TAG => ...)`, `GROUP BY ALL` / `ROLLUP` / `CUBE` / `GROUPING SETS`, `WINDOW` & `QUALIFY`, `PIVOT` / `UNPIVOT`, `UNNEST`, `TABLESAMPLE`, and `SUMMARIZE`. |
| [DDL, DML & OPTIMIZE](./sql/dml-and-ddl.md) | `CREATE [OR REPLACE] [TEMP] TABLE ... [USING <format>] [PARTITION BY (...)] [LOCATION '...'] [WITH (...)]`, zero-copy `CLONE`, `REGISTER TABLE`, `CREATE/DROP SCHEMA`, `CREATE/DROP VIEW`, `ALTER TABLE`, `DROP TABLE [PURGE]`, `INSERT [OVERWRITE] ... [WITH (expected_version = ..., commit.<k> = ...)]`, row-level `UPDATE` / `DELETE` / `MERGE INTO`, `COPY ... TO/FROM`, and `OPTIMIZE`. |
| [System Views & Settings](./sql/system-views.md) | Built-in read-only `system.{catalogs,schemas,tables,views,columns,table_properties,settings,functions}` and `information_schema.{schemata,tables,views,columns}`, `SHOW`, `DESCRIBE`, and `SET` / `RESET` session settings. |
| [Data Types](./sql/data-types.md) | Fixed-width signed/unsigned integers, IEEE 754 floats, `Decimal(1..=38, s)`, `Utf8`, `Binary`, UTC `Date32` & `TimestampMicros`, semi-structured `Variant`, checked overflow, and `TRY_*` conversion helpers. |
| [Type Coercion Rules](./sql/type-rules.md) | Order-independent variadic common-type resolution, `DIV` vs. `/`, function overload selection, total floating-point ordering, and three-valued `NOT IN` semantics. |
| [Functions](./sql/functions.md) | Numeric, string/binary/regex, UTC temporal/time-series, conditional/hash/encoding, array/map/`Variant`, aggregate, window, `read_<format>`, and `iceberg_{snapshots,history,files,manifests,partitions,diff}` functions. |

```sql
SELECT
  o_orderpriority AS priority,
  DATE_TRUNC('month', o_orderdate) AS order_month,
  COUNT(*) AS orders,
  SUM(o_totalprice) AS revenue
FROM sample.tpch.orders
GROUP BY ALL
QUALIFY ROW_NUMBER() OVER (PARTITION BY priority ORDER BY revenue DESC) <= 3
ORDER BY priority, revenue DESC;
```

## CLI & Configuration

| Page | Scope |
| --- | --- |
| [CLI (`goose`)](./cli.md) | All 12 subcommands (`sql`, `inspect`, `copy`, `diff`, `completions`, `mcp`, `ui`, `serve`, `worker`, `job`, `flock`, `workspace`), bare-file and piped-`stdin` shorthands, 6 orthogonal output formats, `--agent` mode, exit codes, and REPL / TUI Data Explorer commands. |
| [`Goosefile.toml`](./workspace-dsl.md) | Declarative `[catalogs.<name>]` (`cas` / `iceberg`, `iceberg_rest`, `directory`, `goose`, `sample`, `remote`), `[tables.<name>]`, `[views.<name>]`, `[auth.<name>]`, `[limits]`, `[profiles.<name>]`, `include`, `job:<ref>` tables, and trust postures. |
| [`goose.toml` & Env Vars](./configuration.md) | 4-layer configuration precedence, complete 5-section `goose.toml` schema (`[client]`, `[connection.<name>]`, `[execution]`, `[server]`, `[auth]`), automatic cgroup/host memory scaling, and the public Tier-1 `GOOSE_*` environment variable allowlist. |

```sh
goose workspace check ./Goosefile.toml --format json
goose sql -w ./Goosefile.toml "SELECT region, COUNT(*) AS n FROM sales GROUP BY region" --format markdown
goose workspace reload -C http://127.0.0.1:8080 --token-file ./admin.token
```

## APIs & SDKs

| Page | Scope |
| --- | --- |
| [HTTP API & Web Console](./api/protocols-and-console.md) | `/api/v1` manifest, synchronous/short-poll `POST /api/v1/query` (`dry_run`, `ephemeral`), `POST/GET/DELETE /api/v1/jobs*` (`/results`, `/profile`), SHA-256 verified `/api/v1/uploads*`, `/api/v1/cluster*`, `/metrics`, and the 4-tab embedded Web Console. |
| [Python (`pygoose`)](./clients/python.md) | Zero-dependency embedded, remote HTTP, and Flock `Session`s (`.fork()`), lazy `Relation` builder (`.write()`), `QueryResult` Arrow `PyCapsule` interop, `Job`, and `pygoose.dbapi` (PEP 249). |
| [Go & TypeScript SDKs](./clients/sdks.md) | Zero-dependency Go (`github.com/GeeseLabs/GooseDB/sdks/go`) and TypeScript (`sdks/typescript/goose.ts`) HTTP clients with lossless 64-bit/decimal decoding, `DryRun`/`validate`, two-phase uploads, `write_origin`, and context/`AbortSignal` cancellation. |
| [C11 ABI (`goose.h`)](./clients/c-abi.md) | All 16 `GOOSE_API` symbols, `struct_size` prefix-compatibility rules, statement-local Arrow table bindings, structured JSON error reports, and Arrow C Data / Stream ownership contracts. |

## Formats

| Page | Scope |
| --- | --- |
| [Parquet, Iceberg, CSV & JSONL](./formats/open-formats.md) | Read/write options, encodings, pruning, zero-ops `cas` (`_catalog/`) and REST Iceberg v1–v3 tables, `goose.managed_by` writer fencing, compaction health watermarks, CSV/TSV/JSONL/Avro options, and remote URI schemes. |
| [Native `.goose` Format](./formats/goose-format.md) | Experimental single-file columnar format (`GOOSEDB1`), supported SQL types, per-column `ENCODING` / `COMPRESSION` overrides, and three-level stripe/page/symbol pruning. |
| [Profile Format (`.gprof.jsonl`)](./profile-format.md) | Streamable `goose-profile-v1` NDJSON schema (`header`, `tick`, `mem`, `lanes`, `summary`), 4-stage byte-budget compaction, SQL redaction, and CLI/HTTP export. |

## Appendix

| Page | Scope |
| --- | --- |
| [v1.0 Stability Policy](./stability.md) | Five architectural product invariants, Tier 1 / Tier 2 / Tier 3 SemVer compatibility guarantees, JSON/TOML wire evolution rules, `bsize` byte-unit rules, and C11 `struct_size` evolution. |
| [Glossary](./glossary.md) | Canonical public definitions (`Database`, `Flock`, `Session`, `Workspace`, `Catalog`, `Job`, `profile` vs. `node-size` vs. `perf`) and engine architecture terms. |
