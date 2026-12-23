---
title: Architecture
description: How GooseDB is built — crate boundaries, SQL front end, vectorized execution, spilling, distributed stages, storage, and security.
---

# Architecture

GooseDB is an analytical SQL engine written in Rust. The same engine runs embedded in a process (the `goose` CLI, `pygoose`, and the C11 library) or distributed across a coordinator and stateless workers. This overview explains how a query flows through the system and why the workspace crates are split the way they are; shared terms are defined in the [Glossary](../reference/glossary.md).

## How a query runs

<ArchDiagram id="query-lifecycle" />

1. **Parse.** The parser turns SQL text into a syntax tree and records byte spans so diagnostics point at the exact source location. → [SQL front end](./sql.md)
2. **Bind.** The binder looks names up in the catalog, picks function overloads, and inserts implicit casts so every expression has a resolved type. → [Types, vectors and functions](./types.md)
3. **Rewrite.** The optimizer applies relational rewrites that are always profitable: constant folding, filter pushdown, unused-column pruning, and turning correlated subqueries into joins. → [Optimizer](./optimizer.md)
4. **Choose the topology.** GooseDB decides whether the query runs in-process or on workers, and how many workers share the scan. Join order is chosen after this step because the cheapest join tree depends on the execution topology. → [Optimizer](./optimizer.md)
5. **Physical plan.** The physical planner selects algorithms (hash join, sort, aggregation strategy) and places data exchanges where rows must move between workers. → [Physical planning](./physical-plan.md)
6. **Execute.** Work is cut into small units called [*morsels*](../reference/glossary.md) (slices of rows, typically part of a Parquet row group or `.goose` stripe) and scheduled on a shared thread pool so one slow query cannot block others. Operators that exceed their memory budget spill compressed blocks to disk. → [Execution engine](./execution.md), [Memory and spilling](./memory.md)
7. **Distribute (optional).** For a distributed query, the coordinator splits the physical plan into *stages* connected by exchanges and dispatches them to workers. Workers hold no catalog or session state between queries. → [Distributed execution](./distributed.md)
8. **Read and write data.** Engine file, catalog, and object-store access goes through `goose-io`, which also owns caching, credentials, and I/O admission. For a registered Iceberg table, planning resolves the SQL name to one metadata snapshot before scanning. → [Storage and formats](./storage.md), [`.goose` Wire Specification](./goose-format-spec.md)

## Crates and why the boundaries are where they are

The rule behind the split is strict: **the engine core never touches the outside world.** Parsing, planning, and execution know nothing about files, networks, async runtimes, or serialization; everything that performs I/O sits at the edge and enters through traits. This keeps the core deterministic and testable while letting the same engine run embedded or distributed, enforced by `cargo x lint` (`xtask/src/policy.rs`).

**Core (zero I/O):**

- **`goose-ir`**: the shared vocabulary — logical plans, expressions, schemas, error codes, statistics, and `GlobalContext`. Every other crate depends on it, so it depends on almost nothing.
- **`goose-vector`**: columnar data in memory — 64-byte aligned buffers, string views, selection masks, and `GooseFrame` — plus the storage traits through which the engine reads and writes without depending on storage crates. → [Types, vectors and functions](./types.md)
- **`goose-function`**: scalar, aggregate, and window functions with their type rules, kept in one shared registry for both the binder and the executor.
- **`goose-optimizer`**: logical rewrites, CTE planning, and topology-aware join ordering over plans and statistics. → [Optimizer](./optimizer.md)
- **`goose-exec`**: physical planning, the morsel scheduler, memory accounting, spilling, and the distributed stage runtime. → [Physical planning](./physical-plan.md), [Execution engine](./execution.md)

**Edge (interfaces, I/O, and services):**

- **`goose-sql`**: SQL lexer, parser, and binder. Pure and synchronous, kept separate from the core so grammar dependencies stay isolated. → [SQL front end](./sql.md)
- **`goose-format`**: portable experimental native `.goose` single-table columnar format (`FILE_VERSION = 1`, `GOOSEDB1`), column encodings, and pruning indexes.
- **`goose-parquet`** reads one file at a time. It maps schemas, prunes row groups and pages, and decodes projected columns.
- **`goose-io`**: Parquet scans and writes, Iceberg, CSV/TSV/JSONL, and native `.goose` storage integration; object stores via OpenDAL; the two-tier cache; credentials and auth delegation; and `Goosefile` parsing and validation. It is the only crate allowed to use OpenDAL and `cache2`, and it never depends on the planner or executor. → [Storage and formats](./storage.md), [`.goose` Wire Specification](./goose-format-spec.md)
- **`goose-dataframe`**: the embeddable Rust API (`Database`, `Session`) and the 16-symbol C11 ABI (`goose.h`). It wires the engine core to `goose-io`. → [Embedding API](./embedding.md)
- **`goose-control`**: the stateless HTTP coordinator service — job API, cluster membership, Prometheus metrics, and the embedded Web Console. → [Coordinator service and CLI](./coordinator.md)
- **`goose-cli`**: the single `goose` binary and its ten subcommands. → [Coordinator service and CLI](./coordinator.md)

**Testing and benchmarks:** → [Testing](./testing.md)

- **`goose-test-utils`**: row-by-row reference oracle, `.slt` runner, and multi-mode differential parity suites.
- **`goose-bench`**: regression and query-suite benchmarks run with `cargo x bench`.
- **`goose-test-s3`**: S3 object-store interoperability tests.

Full dependency matrix and host-access rules: [Crate boundaries](./crates.md).

## Cross-cutting mechanisms

| Topic | One-line summary | Page |
| --- | --- | --- |
| Allowed dependencies | `cargo x lint` checks every crate's normal dependencies, host boundary, and library rules. | [Crate boundaries](./crates.md) |
| Memory and spilling | Every query reserves from a bounded memory pool before allocating and spills to disk when refused. | [Memory and spilling](./memory.md) |
| Scheduling | One shared thread pool schedules morsels fairly across concurrent queries in short quanta. | [Execution engine](./execution.md) |
| Data exchange and retry | Workers exchange shuffle data over direct TCP or object storage; stages retry cleanly before result publication. | [Distributed execution](./distributed.md) |
| I/O admission | Object-store, disk, and shuffle transfers share byte-weighted fair queues per device. | [Storage and formats](./storage.md#io-scheduling) |
| Native `.goose` wire format | Experimental single-table columnar layout (`FILE_VERSION = 1`, `GOOSEDB1`), paged encodings, and skip indexes. | [`.goose` Wire Specification](./goose-format-spec.md) |
| Embedding and C11 ABI | In-process sessions, Arrow C Stream interchange, `pygoose`, and remote SDKs. | [Embedding API](./embedding.md) |
| Coordinator and CLI | Stateless HTTP `/api/v1/jobs` service, streaming Arrow IPC results, and `goose` CLI subcommands. | [Coordinator service and CLI](./coordinator.md) |
| Security | Bearer authentication, tenant isolation, and SSRF confinement for untrusted remote workspaces. | [Security](./security.md) |
| Observability | `EXPLAIN ANALYZE`, `goose perf`, `goose-flow-v0` live trace sampling, and Prometheus `/metrics`. | [Observability](./observability.md) |
| Verification | Differential row-wise oracle, four-mode `.slt` suites, adversarial fuzzing, and release gates. | [Testing](./testing.md) |

## On-demand compute

[Flock compute control plane](./compute-control-plane.md) describes lazy coordinator startup, worker scaling and the lifetime of job references.

## Repository summary and verification

A compact single-file summary lives in [ARCHITECTURE.md](https://github.com/GeeseLabs/GooseDB/blob/main/ARCHITECTURE.md) at the repository root. Every engine and documentation change is checked against the verification gates in the [Contributing guide](../contributing/index.md) and [CONTRIBUTING.md](https://github.com/GeeseLabs/GooseDB/blob/main/CONTRIBUTING.md#verification-gates).
