---
title: "1. Life of a Query & System Architecture"
description: How GooseDB turns SQL into streaming columnar batches — the no-I/O core bet, an end-to-end query walkthrough, crate ownership, and chapter map.
---

# 1. Life of a Query & System Architecture

Most analytical SQL engines split early in their life into two separate codebases: a lightweight in-process library for laptops and notebooks, and a heavyweight distributed service for clusters. Once those two paths diverge, they drift on type promotion, null handling, memory accounting, and performance behavior—queries that work locally fail mysteriously on a cluster, and bug fixes land in one engine months before the other.

GooseDB is built on a single architectural bet: **one pure, synchronous, zero-I/O engine core runs everywhere**—embedded inside `pygoose`, the C11 library, and the `goose` CLI, or scaled across a stateless HTTP coordinator and homogeneous worker pool. Everything that touches files, sockets, object storage, credentials, or an async runtime lives at the edge and enters the core strictly through traits.

This book follows a query from raw SQL text down to 64-byte aligned vectors, morsel scheduling, external spill, object-store caching, and distributed stages. Shared terminology is defined in the [Glossary](../reference/glossary.md).

## Follow One Query End to End

To see how the subsystems fit together, trace a single analytical query over an Iceberg `orders` table joined with a dimension table `customers`, running on either one machine or a 16-worker Flock:

```sql
SELECT c.region, COUNT(*) AS n, SUM(o.amount) AS revenue
FROM orders o
JOIN customers c ON o.customer_id = c.id
WHERE o.order_date >= DATE '2026-01-01'
GROUP BY c.region
ORDER BY revenue DESC
LIMIT 20;
```

<ArchDiagram id="query-lifecycle" />

1. **Parse (`goose-sql`).** The lexer stamps every token with a UTF-8 byte span. A predictive rule-based parser plus a Pratt expression parser builds an untyped AST without touching the disk or catalog. If syntax fails, the parser replays the failing tokens once to assemble precise expected-token diagnostics. → [Ch. 3: SQL Front End](./sql.md)
2. **Bind & type-check (`goose-sql`, `goose-function`).** The binder resolves `orders` and `customers` against the active catalog snapshot, looks up `COUNT`, `SUM`, and `>=` in the single shared function registry, inserts any required implicit casts, and rewrites column names into dense `ColumnId`s. Quoted identifiers keep their exact spelling; byte spans survive into binding errors. → [Ch. 3: SQL Front End](./sql.md), [Ch. 4: Types, Vectors & Functions](./types.md)
3. **Pass 1: Topology-independent rewrite (`goose-optimizer`).** Before knowing how many machines will execute the query, the optimizer runs `optimize_pre_routing`: it decorrelates subqueries, normalizes single-use CTEs, folds constants, pushes `order_date >= DATE '2026-01-01'` into the `orders` scan, prunes every column except `customer_id`, `amount`, and `region`, and derives `LogicalProperties` (uniqueness, constants, infallibility, ordering). → [Ch. 5: Two-Pass Optimizer](./optimizer.md)
4. **Admission & Pass 2: Topology-aware join order (`goose-optimizer`, `goose-control`).** Now the runtime chooses *where* the query runs—in-process or across `N` stateless workers—and loads snapshot statistics (such as Iceberg manifest bounds or Puffin Theta sketches). Only now does `finalize_for_topology` run `JoinReorder`, because a join tree that wins in shared memory can lose badly once network shuffle enters the cost model. → [Ch. 5: Two-Pass Optimizer](./optimizer.md)
5. **Physical planning (`goose-exec`).** The physical planner lowers logical nodes to concrete operators (`HashJoin`, `HashAgg`, `TopN`), enforces distribution/uniqueness/ordering properties in one pass, decides whether `customers` is small enough to broadcast, and records filter lineage so the `customers` build side can push a runtime filter back into the `orders` scan. → [Ch. 6: Physical Planning](./physical-plan.md)
6. **Vectorized morsel execution (`goose-exec`).** Work is sliced into *morsels*—bounded slices of Parquet row groups or `.goose` stripes—and dispatched across a shared `MorselThreadPool`. Drivers run in 2.5 ms weighted-fair-queuing quanta so one heavy report cannot starve interactive queries. Before allocating hash tables or sort buffers, every operator reserves bytes from a hierarchical `MemoryPool`; refusal routes state into compressed 4 MiB spill chunks under `--scratch-dir`. → [Ch. 7: Morsel Execution Engine](./execution.md), [Ch. 8: Memory & External Spill](./memory.md)
7. **Distributed stages & adaptive refinement (optional, `goose-exec`, `goose-control`).** On a cluster, the coordinator compiles the physical plan into a `StageDag`, assigns scan ranges to workers with bounded-load rendezvous hashing (`c = 1.25`) to keep worker caches hot, and streams or materializes exchanges over direct TCP or object storage. In `batch` mode, adaptive execution (AQE) can promote a small build side to broadcast, coalesce sparse partitions, or split a skewed bucket mid-flight. → [Ch. 11: Distributed Stages & Shuffle](./distributed.md)
8. **Storage I/O & result streaming (`goose-io`, `goose-dataframe`).** Every byte read from S3, Iceberg, Parquet, or `.goose` passes through `goose-io`, where `TrustPosture`, `SecretRegistry`, the two-tier object cache (`metadata.cache` + `blocks.cache`), and `HostIoScheduler` enforce security and fair I/O admission. Final rows leave as 64-byte aligned `GooseFrame`s (`GSF1`) paced by backpressure credit—streamed into CLI tables, Arrow C Streams (`pygoose` / C11), or HTTP Arrow IPC / NDJSON. → [Ch. 9: Storage, Cache & I/O Scheduling](./storage.md), [Ch. 14: Embedding & C11 ABI](./embedding.md)

## How This Book Is Organized

Read straight through to understand the entire engine, or jump directly to the part that owns the behavior you are investigating:

| Part | Chapters | What you will learn |
| --- | --- | --- |
| **Part I · Big Picture** | [Ch. 1 Life of a Query](./index.md), [Ch. 2 Crate Boundaries](./crates.md) | Why the no-I/O core exists, how `cargo x lint` enforces workspace walls, and how `GlobalContext` makes host calls deterministic. |
| **Part II · Compile & Plan** | [Ch. 3 SQL Front End](./sql.md), [Ch. 4 Types & Vectors](./types.md), [Ch. 5 Two-Pass Optimizer](./optimizer.md), [Ch. 6 Physical Planning](./physical-plan.md) | How SQL becomes typed IR, 64B aligned columnar memory, why join ordering splits around admission, and how physical properties insert exchanges and runtime filters. |
| **Part III · Execute & Govern** | [Ch. 7 Morsel Engine](./execution.md), [Ch. 8 Memory & Spill](./memory.md) | How the WFQ thread pool schedules morsels, how hash agg/join kernels stay cache-resident, and how RAII memory pools trigger Grace join and external merge spill. |
| **Part IV · Storage & Formats** | [Ch. 9 Storage & Cache](./storage.md), [Ch. 10 `.goose` Wire Spec](./goose-format-spec.md) | How `goose-io` isolates trust postures, commits Iceberg CAS revisions, arms bounded prefetch, schedules device I/O, and encodes `.goose` files. |
| **Part V · Scale-Out & Surfaces** | [Ch. 11 Distributed](./distributed.md), [Ch. 12 Flock Control Plane](./compute-control-plane.md), [Ch. 13 Coordinator & CLI](./coordinator.md), [Ch. 14 Embedding & C11](./embedding.md), [Ch. 15 Security](./security.md), [Ch. 16 Observability](./observability.md), [Ch. 17 Testing](./testing.md) | How stateless workers run `StageDag`s and three-tier shuffle, how Flocks manage ephemeral compute, how HTTP/C11/Python embedders attach, and how `goose-profile-v1` and 4-mode parity testing keep the engine honest. |

<a id="crates-and-why-the-boundaries-are-where-they-are"></a>

## Crates and Why the Boundaries Are Where They Are

The rule behind the workspace split is strict: **the engine core never touches the outside world.** Parsing, planning, and execution know nothing about files, networks, async runtimes, or serialization; everything that performs I/O sits at the edge and enters through traits. This keeps the core deterministic and testable while letting the same engine run embedded or distributed, enforced mechanically by `cargo x lint` (`xtask/src/policy.rs`).

**Core (zero I/O):**

- **`goose-ir`**: the shared vocabulary—logical plans, expressions, schemas, error codes, statistics, and `GlobalContext`. Every other crate depends on it, so it depends on almost nothing.
- **`goose-vector`**: columnar data in memory—64-byte aligned buffers, 16-byte string/binary views, selection masks, and `GooseFrame`—plus the storage traits through which the engine reads and writes without depending on storage crates. → [Ch. 4: Types, Vectors & Functions](./types.md)
- **`goose-function`**: scalar, aggregate, and window functions with their type rules and range-pruning bounds, kept in one shared registry for both the binder and the executor.
- **`goose-optimizer`**: logical rewrites, CTE planning, and topology-aware join ordering over plans and statistics. → [Ch. 5: Two-Pass Optimizer](./optimizer.md)
- **`goose-exec`**: physical planning, the morsel scheduler, memory accounting, spilling, and the distributed stage runtime. → [Ch. 6: Physical Planning](./physical-plan.md), [Ch. 7: Morsel Execution Engine](./execution.md)

**Edge (interfaces, I/O, and services):**

- **`goose-sql`**: SQL lexer, parser, and binder. Pure and synchronous, kept separate from the core so grammar dependencies stay isolated. → [Ch. 3: SQL Front End](./sql.md)
- **`goose-format`**: portable experimental native `.goose` single-table columnar format (`FILE_VERSION = 1`, `GOOSEDB1`), column encodings, and pruning indexes.
- **`goose-parquet`**: reads one Parquet file at a time, mapping schemas, pruning row groups and pages, and decoding projected columns without pulling in async runtimes.
- **`goose-io`**: Parquet scans and writes, Iceberg, CSV/TSV/JSONL, and native `.goose` storage integration; object stores via OpenDAL; the two-tier cache (`cache2`); credentials and auth delegation; and `Goosefile` parsing and validation. It is the only crate allowed to use OpenDAL and `cache2`, and it never depends on the planner or executor. → [Ch. 9: Storage, Cache & I/O Scheduling](./storage.md), [Ch. 10: `.goose` Wire Specification](./goose-format-spec.md)
- **`goose-dataframe`**: the embeddable Rust API (`Database`, `Session`) and the 16-symbol C11 ABI (`goose.h`). It is the single crate that wires the engine core to `goose-io`. → [Ch. 14: Embedding & C11 ABI](./embedding.md)
- **`goose-control`**: the stateless HTTP coordinator service—`/api/v1/jobs`, cluster membership, hot-reloadable workspaces, Prometheus metrics, and the embedded Web Console. → [Ch. 13: Coordinator & CLI](./coordinator.md)
- **`goose-cli`**: the single `goose` binary and its ten subcommands. → [Ch. 13: Coordinator & CLI](./coordinator.md)

**Testing and benchmarks:** → [Ch. 17: Verification & Testing](./testing.md)

- **`goose-test-utils`**: row-by-row reference oracle, `.slt` runner, and multi-mode differential parity suites.
- **`goose-bench`**: regression and query-suite benchmarks run with `cargo x bench`.
- **`goose-test-s3`**: S3 object-store interoperability tests.

Full dependency matrix and host-access rules: [Ch. 2: Crate Boundaries & Dependency Discipline](./crates.md).

## Cross-Cutting Mechanisms at a Glance

| Mechanism | Design invariant | Chapter |
| --- | --- | --- |
| Dependency walls | `cargo x lint` enforces exact dependency allowlists, zero-I/O core, and `GlobalContext` host isolation. | [Ch. 2: Crate Boundaries](./crates.md) |
| Memory & spill | Operators reserve bytes in a hierarchical `MemoryPool` before allocating; refusal spills compressed 4 MiB chunks. | [Ch. 8: Memory & Spill](./memory.md) |
| Fair scheduling | One `MorselThreadPool` shares CPU in 2.5 ms WFQ quanta; `HostIoScheduler` mirrors WFQ per device. | [Ch. 7: Execution](./execution.md), [Ch. 9: Storage](./storage.md#io-scheduling) |
| Exchange & recovery | Pull-based three-tier reservoir shuffle (`HotLocal`/TCP/disk/S3); stages retry cleanly before result publication. | [Ch. 11: Distributed](./distributed.md) |
| On-demand compute | Process-local Flocks lazily start coordinators, attach static workers, and expire job references on exit. | [Ch. 12: Flock Control Plane](./compute-control-plane.md) |
| Security boundary | `RemoteUntrusted` workspaces cannot read host env/files or reach internal IPs; Bearer scopes and catalog policies gate every route. | [Ch. 15: Security](./security.md) |
| Unified profiling | Zero-overhead hooks feed `goose-profile-v1` (`.gprof.jsonl`), deterministic 4-stage compaction, and the Console Profile Player. | [Ch. 16: Observability](./observability.md) |
| 4-mode verification | Every `.slt` query runs against 1-driver, 4-driver, tight-memory spill, and TCP worker modes plus a row-wise oracle. | [Ch. 17: Testing](./testing.md) |

## Repository Summary & Further Reading

- Compact single-file summary at the repo root: [ARCHITECTURE.md](https://github.com/GeeseLabs/GooseDB/blob/main/ARCHITECTURE.md).
- Verification gates for every code and doc change: [Contributing guide](../contributing/index.md) and [CONTRIBUTING.md](https://github.com/GeeseLabs/GooseDB/blob/main/CONTRIBUTING.md#verification-gates).
- Related engineering essay: [The Ultimate Query Engine, in 2026](../blog/2026/why-we-build-goosedb.md).
- **Next chapter:** [2. Crate Boundaries & Dependency Discipline →](./crates.md)
