---
title: Reference
description: Complete technical reference for GooseDB SQL, built-in functions, CLI, Goosefile, Python and C11 clients, file formats, HTTP API, metrics, Web Console, and terminology.
---

# Reference

Technical specifications for GooseDB's SQL dialect, built-in functions, `goose` CLI, `Goosefile` Goosefile, embedded and remote clients, storage formats, HTTP Jobs API, and terminology.

## Stability & Contracts

| Page | Covers |
| --- | --- |
| [v1.0 Stability & Interface Contracts](./stability.md) | Five product invariants, Tier 1/2/3 SemVer commitments, `bsize` unit rules, C11 `struct_size` evolution, and public `GOOSE_*` env allowlist |

## SQL

| Page | Covers |
| --- | --- |
| [Data Types & Expressions](./sql/data-types.md) | Type matrix, literals, checked overflow, casts, `TRY`, bitwise operators, and semi-structured `Variant` |
| [SQL Type Rules](./sql/type-rules.md) | Implicit widening, variadic common types, `DIV` vs `/`, function overload resolution, and `NOT IN` semantics |
| [Query Syntax](./sql/queries.md) | `SELECT`, leading `FROM`, wildcard modifiers, subscripting, `JOIN` / `ASOF JOIN`, `GROUP BY`, `WINDOW`, `QUALIFY`, `PIVOT` / `UNPIVOT`, CTEs, and subqueries |
| [Functions Reference](./sql/functions.md) | Built-in numeric, string/regex, temporal, conditional, `Variant`, aggregate, window, and table functions |
| [DDL, DML & Maintenance](./sql/dml-and-ddl.md) | `CREATE TABLE`, `INSERT [OVERWRITE]`, `COPY TO`, `REGISTER TABLE`, `DROP TABLE`, `OPTIMIZE`, and catalog introspection |

## CLI & Workspaces

| Page | Covers |
| --- | --- |
| [CLI Reference (`goose`)](./cli.md) | All 10 subcommands (`inspect`, `sql`, `ui`, `serve`, `worker`, `perf`, `config`, `job`, `flock`, `workspace`), flags, `goose.toml`, output modes, exit codes, and REPL dot-commands |
| [Goosefile (`Goosefile`)](./workspace-dsl.md) | Declarative mounts, scoped secrets, session settings, and `TrustedHost` vs `RemoteUntrusted` security boundaries |

## Client SDKs & Embedded ABI

| Page | Covers |
| --- | --- |
| [Python API (`pygoose`)](./clients/python.md) | `connect`, `Database`, `Session`, `Cursor`, `QueryResult`, `RemoteSession`, `Job`, and zero-copy Arrow / DataFrame interop |
| [C11 ABI (`goose.h`)](./clients/c-abi.md) | All 16 `GOOSE_API` functions, `struct_size` ABI compatibility, structured JSON error reports, and Arrow C Stream ownership contracts |

## Storage & File Formats

| Page | Covers |
| --- | --- |
| [Open Table & File Formats](./formats/open-formats.md) | Parquet, Apache Iceberg (v1–v3), CSV/TSV, JSONL/NDJSON, and remote object storage URI schemes |
| [Native `.goose` Format](./formats/goose-format.md) | Single-file multi-table storage, supported SQL types, encodings, codecs, write profiles, and `OPTIMIZE` compaction |

## HTTP API, Metrics & Web Console

| Page | Covers |
| --- | --- |
| [Protocols, Metrics & Web Console](./api/protocols-and-console.md) | `/api/v1/jobs` control and data planes, notebook storage endpoints, Prometheus `/metrics`, and the embedded Web Console |

## Terminology

| Page | Covers |
| --- | --- |
| [Glossary](./glossary.md) | Short definitions of terms used across the Guide, Reference, and Architecture docs |
