---
title: Glossary
description: Canonical public vocabulary and internal engine terminology for GooseDB v1.0.
---

# Glossary

This glossary defines the canonical public and architectural vocabulary used across GooseDB's CLI, SQL dialect, configuration files, HTTP APIs, SDKs, and documentation.

## Core Public Concepts

```text
Database / Flock  ──▶  Session  ──▶  Workspace (Catalog)  +  Job
```

| Concept | Role | Definition | Reference |
| --- | --- | --- | --- |
| **Database / Flock** | Execution host | `Database` is an in-process embedded engine owning shared caches and a morsel thread pool; `Flock` is one zero-external-database coordinator plus a static worker pool executing over a shared workspace. | [C11 ABI](./clients/c-abi.md), [Flock Control Plane](../architecture/compute-control-plane.md) |
| **Session** | Execution context | An isolated Copy-on-Write SQL session opened on a `Database`, remote coordinator, or `Flock`, holding temporary tables, workspace overlays, monotonic sandbox settings, and tenant identity. | [Python (`pygoose`)](./clients/python.md) |
| **Workspace (`Catalog`)** | Data & policy spec | A declarative [`Goosefile.toml`](./workspace-dsl.md) binding named **Catalog**s (`cas` / `iceberg`, `iceberg_rest`, `directory`, `sample`, `remote`), tables, views, scoped credentials, limits, and profile overlays. | [`Goosefile.toml`](./workspace-dsl.md) |
| **Job** | Tracked execution | A submitted SQL execution (`submit()` / `POST /api/v1/jobs` / `goose --detach -c ...`) with `wait()`, `result()`, `progress()`, and `cancel()`, resource limits, idempotency keys, and streaming or materialized results. | [HTTP API & Web Console](./api/protocols-and-console.md) |
| **Table & View** | Data relations | A persisted or temporary relation inside a **Catalog**. CAS and Iceberg tables support atomic versioned commits and `goose.managed_by` writer fencing; persisted views execute as `SECURITY INVOKER`. | [DDL, DML & OPTIMIZE](./sql/dml-and-ddl.md) |

## Disambiguated Public Terms

| Term | Canonical Meaning | Never Used For |
| --- | --- | --- |
| **`Catalog`** | Public name for any attached namespace tree in SQL (`SHOW CATALOGS`, `system.catalogs`), `Goosefile.toml` (`[catalogs.<name>]`), and CLI (`--catalog`). | Internal storage runtime attachments (*mount* is internal to `goose-io`). |
| **`profile`** | Named environment overlay inside `Goosefile.toml` (`[profiles.<name>]`, selected via `--profile` / `GOOSE_PROFILE`). | Execution performance captures (use **`perf`**) or physical hardware presets (use **`node-size`**). |
| **`node-size`** | Physical per-node compute preset (`threads` and `memory_limit`, configured at startup or via `pygoose.Flock`). | Workspace `profile` overlays or query performance captures. |
| **`perf`** | Execution performance profiling (`--perf`, `--perf-out`, SQL `EXPLAIN ANALYZE`) producing [`goose-profile-v1`](./profile-format.md) captures. | Workspace overlays (`.profile` is never a CLI or REPL command). |

## Architecture & Engine Terms

| Term | Definition | Architecture Chapter |
| --- | --- | --- |
| Admission | Coordinator decision whether a job runs immediately, queues, or routes locally vs. across workers. | [Ch. 5: Optimizer](../architecture/optimizer.md) |
| Adaptive execution (AQE) | Mid-query stage replanning (broadcast switching, partition coalescing, skew splitting) from observed intermediate sizes. | [Ch. 11: Distributed Stages & Shuffle](../architecture/distributed.md#adaptive-execution) |
| Binder | Front-end phase resolving identifiers to `ColumnId`s and assigning exact types against the catalog. | [Ch. 3: SQL Front End](../architecture/sql.md) |
| Core crates | Pure synchronous engine crates (`goose-common`, `goose-types`, `goose-variant`, `goose-value`, `goose-ir`, `goose-vector`, `goose-function`, `goose-parser`, `goose-optimizer`, `goose-exec`) with zero I/O or async dependencies. | [Ch. 2: Crate Boundaries](../architecture/crates.md) |
| Credit | Receiver-granted byte/batch budget pacing Direct TCP shuffle and result streaming backpressure. | [Ch. 11: Distributed Stages & Shuffle](../architecture/distributed.md#credit-paced-root-result-streaming) |
| Driver | One synchronous pipeline worker instance scheduled on one thread of `MorselThreadPool`. | [Ch. 7: Morsel Execution Engine](../architecture/execution.md#scheduler) |
| Exchange | Plan boundary transferring partitioned or broadcast batches across threads or workers. | [Ch. 6: Physical Planning](../architecture/physical-plan.md#enforcing-four-physical-properties-together-properties-rs) |
| Fixed point | Iterating a rule pass until a complete pass produces zero plan changes. | [Ch. 5: Optimizer](../architecture/optimizer.md) |
| `GlobalContext` | Sole host OS boundary (`goose_common::GlobalContext`) for env, clock, entropy, parallelism, cgroups, and simulation (`SimRuntime`). | [Ch. 2: Crate Boundaries](../architecture/crates.md#host-access-one-globalcontext-doorway) |
| `GooseFrame` | Internal binary columnar batch wire frame (`GSF1`) used for shuffle and disk spill. | [Ch. 4: Types, Vectors & Functions](../architecture/types.md#gooseframe-gsf1-zero-copy-across-shuffle-and-spill) |
| Grace hash join | Partitioned external hash join spilling build and probe partitions under `MemoryPool` pressure. | [Ch. 8: Memory & External Spill](../architecture/memory.md#walkthrough-grace-hash-join-under-tight-memory) |
| `MemoryPool` | Hierarchical byte reservation ledger enforcing query and operator memory limits before allocation. | [Ch. 8: Memory & External Spill](../architecture/memory.md#hierarchical-raii-memory-pools) |
| Morsel | Scheduled slice of rows (typically from one Parquet row group or `.goose` stripe) processed by a driver quantum. | [Ch. 7: Morsel Execution Engine](../architecture/execution.md) |
| Mount | Internal `goose-io` runtime storage handle backing a public `Catalog`. | [Ch. 9: Storage, Cache & I/O Scheduling](../architecture/storage.md#mounts-lazy-catalog-resolution) |
| Pipeline | Chain of streaming vectorized operators passing batches in memory without blocking barriers. | [Ch. 7: Morsel Execution Engine](../architecture/execution.md) |
| Rendezvous hashing | Deterministic highest-random-weight worker assignment maximizing L1/L2 object-cache locality across runs. | [Ch. 11: Distributed Stages & Shuffle](../architecture/distributed.md#scan-placement-keeping-stateless-worker-caches-hot) |
| Runtime filter | Dynamic min/max or membership filter built on a hash join's build side and pushed into probe scans. | [Ch. 7: Morsel Execution Engine](../architecture/execution.md#runtime-filters-pushing-join-selectivity-back-into-scans) |
| Selection mask | `SelectivityVector` bitmap marking active lanes in a batch so filters avoid copying data buffers. | [Ch. 4: Types, Vectors & Functions](../architecture/types.md#selection-masks-lazy-compaction-after-filters) |
| Shuffle | Hash-repartitioning intermediate batches across 64 virtual buckets over Direct TCP or `--shuffle-uri`. | [Ch. 11: Distributed Stages & Shuffle](../architecture/distributed.md#three-tier-reservoir-shuffle-never-oom-never-guess-cardinality) |
| Source span | Half-open UTF-8 byte offset range (`SourceSpan`) preserved from lexing through HTTP diagnostics. | [Ch. 3: SQL Front End](../architecture/sql.md) |
| Spill | Writing compressed operator state to `--scratch-dir/spill` (and optional `--remote-spill-uri`) when `MemoryPool` refuses growth. | [Ch. 8: Memory & External Spill](../architecture/memory.md#spilling) |
| Stage | Distributed plan fragment executing within workers between network exchanges. | [Ch. 11: Distributed Stages & Shuffle](../architecture/distributed.md) |
| Stage execution mode | `auto`, `interactive` (pipelined whole-query scan-checkpoint retry), or `batch` (materialized stage-fragment replay + AQE). | [Ch. 11: Distributed Stages & Shuffle](../architecture/distributed.md#stage-execution-modes) |
| Tenant | Fair-sharing and quota attribution identity (`tenant_id` / `X-Goose-Tenant`). | [Ch. 15: Security & Multi-Tenancy](../architecture/security.md#layer-2-scopes-table-authorization-multi-tenant-fairness) |
| Trust posture | `TrustedHost`, `UntrustedProject`, or `RemoteUntrusted` validation rules applied when loading a `Goosefile.toml`. | [Ch. 9: Storage, Cache & I/O Scheduling](../architecture/storage.md#workspace) |
| WFQ | Three-layer Weighted Fair Queuing across CPU quanta, object-store range I/O, and cluster job admission. | [Ch. 7: Morsel Execution Engine](../architecture/execution.md#scheduler) |
| Zone map | Per-row-group, stripe, or page min/max column bounds used to prune storage reads before decoding. | [Ch. 9: Storage, Cache & I/O Scheduling](../architecture/storage.md) |
