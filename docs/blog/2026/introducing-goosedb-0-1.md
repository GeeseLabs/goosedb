---
title: Introducing GooseDB 0.1
date: 2026-12-07
author: [goosedb-team]
tags: [release, announcement, benchmarks]
summary: >-
  GooseDB is an open-source analytical SQL engine written in Rust. It queries Parquet, Iceberg, CSV, JSONL, and .goose files in-process, from the CLI, or across stateless workers. Here is what works in 0.1 and what does not yet.
translation: /zh/blog/2026/introducing-goosedb-0-1
draft: true
outline: deep
---

# Introducing GooseDB 0.1

GooseDB is an open-source analytical SQL engine written in Rust and licensed under Apache-2.0. It queries Parquet, Apache Iceberg (v1–v3) [VERIFY], CSV/TSV, JSON Lines, and `.goose` working sets directly where they live — on local disk or on S3, GCS, Azure Blob Storage, and HTTP(S) [VERIFY] — without requiring an ingest pipeline or an external catalog daemon.

Version 0.1 is the first public release. This post covers how GooseDB runs across modes, the execution guarantees built into the engine, our single-machine SF100 benchmark results against DuckDB 2.0.1, and the explicit trade-offs of v0.1.

## Three ways to run the same engine

GooseDB uses one SQL binder, one optimizer, and one vectorized operator library across three deployment surfaces:

- **CLI and REPL (`goose`, `goose sql`)**: Explore local files and object storage, persist working sets into `.goose` containers, inspect `EXPLAIN ANALYZE`, and capture offline HTML profiles with `goose perf`.
- **Embedded library (`pygoose`, Rust `goose-dataframe`, C11 `goose.h`)**: Run queries in-process with zero Python runtime dependencies (`dependencies = []`) and stream results zero-copy via the Apache Arrow C Stream interface into PyArrow, Polars, or pandas.
- **Stateless cluster (`goose serve` + `goose worker`)**: Expose a shared HTTP `/api/v1/jobs` gateway, Prometheus `/metrics`, and a self-contained offline Web Console. Workers hold no catalog state between queries, exchange shuffle partitions directly over TCP, and can scale to zero when idle [VERIFY].

The same SQL logic test suite runs queries both in-process and distributed over TCP so local and cluster execution preserve the same SQL semantics.

## Built around explicit resource budgets

An analytical engine embedded in an application or shared across tenants should not crash the host when a query grows unexpectedly.

- **Per-query memory caps and external spill**: Every query runs under a tracked memory pool. Hash aggregation, Grace hash joins, external sorts, window functions, and set operations reserve memory before allocating and spill LZ4-compressed blocks to `--scratch-dir` when a reservation is refused. Without `--scratch-dir`, disk stays untouched and memory exhaustion returns a typed `MemoryLimitExceeded` error instead of an OOM kill.
- **Scan budgets and deadlines**: Queries can set `max_scan_bytes` to cap logical decompressed bytes and a deadline for deterministic cancellation.
- **Declarative `Goosefile` workspaces**: Mounts, scoped credentials, and session settings live in a `Goosefile` checked with `goose workspace check` / `plan` / `diff`, keeping secrets out of SQL scripts.
- **Zero-file sample catalog**: Built-in read-only `sample` datasets (`tpch`, `telemetry`, `market`) let you run `goose "CALL tpch(6)"` immediately without downloading files.

## Single-machine SF100 benchmark snapshot

On **2026-12-07**, we compared GooseDB revision `bb209dd6` (`pygoose`) against DuckDB `2.0.1` across all **121 TPC-H (22) and TPC-DS (99) queries at SF100** on local Zstandard Parquet files (16 pinned physical cores, 96 GiB memory limit, 3 alternating cold paired runs per query with `posix_fadvise` + `mincore == 0` cache eviction, 0 bytes spilled, and row-by-row output parity verified on all `363/363` runs):

| Metric | GooseDB (`bb209dd6`) | DuckDB `2.0.1` |
| --- | ---: | ---: |
| Total wall time (121 queries) | **161.3 s** (-19.8%) | 201.2 s |
| Queries faster | **103 / 121** (TPC-H 20/22, TPC-DS 83/99) | 18 / 121 |
| Geometric-mean time ratio | **0.77×** | 1.00× |
| Total CPU time | **1,696.2 s** (-17.3%) | 2,051.1 s |
| Peak RSS (geomean ratio) | **0.62×** | 1.00× |

GooseDB is not faster on every query: **18 of 121 queries were slower** than DuckDB 2.0.1, and 8 of those were slower by more than 10% and more than 100 ms (`DS75`, `Q01`, `DS04`, `DS74`, `DS02`, `DS11`, `DS47`, `DS39`).

See [SF100 Benchmarks](../../benchmarks/index.md) for the interactive per-query breakdown and [Reproduce Benchmarks](../../benchmarks/reproduce.md) for the exact `scripts/bench/paired_cold.py` commands.

## What is not in 0.1 yet

Before depending on GooseDB 0.1 in production, note its current boundaries:

- **Pre-1.0 formats and wire protocol**: The `.goose` container format and worker protocol are at v1 and may change before 1.0. Coordinators and workers must upgrade together when the worker protocol changes.
- **Analytical, not OLTP**: No row-level `UPDATE`, `DELETE`, `MERGE`, or multi-statement transactions (`BEGIN`/`COMMIT`). Replace tables or partitions with `INSERT OVERWRITE` or `CREATE OR REPLACE TABLE`.
- **SQL gaps**: No `CREATE VIEW`, `CREATE SCHEMA`, `ALTER TABLE`, `TRUNCATE`, recursive CTEs, or `TIME` type. Timestamps store UTC microseconds without preserving the original offset; `DECIMAL` supports up to 38 digits.
- **Focused formats and clients**: Supports Parquet, Iceberg, CSV/TSV, JSONL, and `.goose`. No Delta Lake, ORC, Avro tables, PostgreSQL wire protocol, JDBC, or ODBC.
- **Append-only `.goose` working sets**: Run `OPTIMIZE` after overwrites to compact deleted data and reclaim space.
- **Prebuilt platform coverage**: Prebuilt binaries and `pygoose` wheels target Linux x86-64/arm64 (`manylinux_2_28`, glibc ≥ 2.28) and macOS 14+ Apple silicon.
- **Cluster maturity**: Coordinator job history is held in memory (not persisted across restarts), and published benchmarks currently cover single-machine execution only.

## Try it

```sh
# Python (3.10+, zero Python dependencies)
pip install pygoose
python3 -c 'import pygoose; pygoose.sql("CALL tpch(6)").show()'
```

Or build the CLI from source (Rust 1.98+):

```sh
cargo build --locked --release -p goose-cli
./target/release/goose "CALL tpch(6)"
```

Continue with the [Quickstart](../../guide/quickstart.md), browse the [Reference](../../reference/index.md), or read the [Architecture](../../architecture/index.md) docs.
