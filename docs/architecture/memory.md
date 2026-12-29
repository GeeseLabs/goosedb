---
title: "8. Memory Budgets, Admission & External Spill"
description: How GooseDB enforces hard memory limits with hierarchical RAII MemoryPools, cgroup awareness, 4 MiB LZ4+CRC32 spill chunks, Grace hash join handoff, and jemalloc purging.
---

# 8. Memory Budgets, Admission & External Spill

Analytical queries are famous for memory cliffs: a query runs smoothly in 1.5 GiB until a skewed join or high-cardinality `GROUP BY` allocates one buffer too many and the Linux OOM killer terminates the entire worker process—killing every other healthy query sharing that container with it.

GooseDB prevents process-wide OOMs with one strict discipline: **reserve before you allocate, and treat refusal as a normal control-flow signal to spill.** Every stateful operator negotiates bytes against a hierarchical `MemoryPool` backed by the container's real cgroup limit; when memory is tight, operators flush compressed 4 MiB blocks to `--scratch-dir` and finish cleanly instead of crashing.

<ArchDiagram id="memory-and-spill" />

## Hierarchical RAII Memory Pools

`MemoryPool` tracks reserved bytes in a three-level tree mirroring execution ownership:

1. **Worker Root Pool**: backed by `ContainerMemory` (reading the container's cgroup memory limit once and sharing it across the process). On a worker, **everything shares this single root budget**: active stages, the shuffle inbox holding received frames, packed shuffle directory/writer workspaces, and frames retained for replay. Local result materialization also checks admission against it.
2. **Query Pool**: per-query sub-budget under the root pool.
3. **Stage Pool**: per-stage sub-budget under the query pool.

Two invariants make accounting leak-free and deadlock-resistant:

- **RAII reservations:** every reservation is a Rust guard object (`MemoryReservation`). Dropping it—whether a stage finishes normally, errors out, or is cancelled mid-flight—immediately returns those bytes to every ancestor pool.
- **Ancestor-aware `available_bytes()`:** calling `available_bytes()` walks the full ancestor chain up to the root pool, so a spill decision always sees the **tightest** active limit (whether the stage cap, query cap, or node-wide pressure from sibling queries).
- **Shared buffers counted once:** as described in [Ch. 4: Types & Vectors](./types.md#vectors-and-buffers), reference-counted buffers shared across multiple vectors are billed exactly once.

<a id="spilling"></a>

## External Spill: 4 MiB LZ4+CRC32 Chunks With Crash Hygiene

Spilling activates whenever `--scratch-dir` is configured, wiring `DiskSpillRuntime` (`goose-io/src/spill.rs`) into the engine core through the `SpillRuntime` trait.

Walk through what happens when a hash aggregate or sort hits `MemoryPool` refusal:

1. **`SpillArbiter` intervenes** (`memory_pool/spill_arbiter.rs`): instead of failing the query, the operator transitions from in-memory accumulation to spill mode.
2. **Compressed, checksummed chunk writes:** state is serialized as aligned `GooseFrame`s into **4 MiB chunks**, each **LZ4-compressed** and protected by a **CRC32 checksum** so silent scratch-disk corruption is caught immediately on read-back.
3. **Crash-safe file cleanup via `flock`:** every spill file holds an advisory Unix **`flock`**. If a process is hard-killed (`SIGKILL`) or a node reboots, subsequent startups distinguish live spill files from orphaned ones deterministically and reclaim dead scratch space automatically.

Five operator families support spilling:

| Operator | Spill strategy |
| --- | --- |
| **Sort** | Writes sorted runs to scratch; finishes with a pull-based external k-way merge (`MergeCursor`). |
| **Hash aggregation** | Partitions incoming rows **4- to 64-way** by hash key and aggregates spilled partitions sequentially. |
| **Hash join** | Transitions to a partitioned **Grace hash join** (below). |
| **Window functions** | Spills large partition frames while preserving partition ordering. |
| **Set operations & `DISTINCT`** | Partitioned spill matching hash aggregation. |

## Walkthrough: Grace Hash Join Under Tight Memory

When a hash join's build side refuses to fit in `MemoryPool`, it switches to a **Grace hash join** (`operators/hash_join/spill.rs`) so only **one partition** ever needs to be memory-resident at a time:

1. **Direct partitioning:** both build and probe inputs push rows directly into hash-partitioned spill buffers rather than building one giant table.
2. **Per-partition key summaries (`SpillKeyRange` & exact bitsets):** as each build partition seals to disk, the join records its min/max key range (`SpillKeyRange`)—and when a sealed partition fits an **exact key bitset**, probe rows that miss the bitset are discarded immediately without ever reading that partition back from disk. Membership and uniqueness checks can often be answered from the bitset alone.
3. **Reserve-first stateful boundary:** before loading a partition to probe, the join explicitly reserves its working memory from `MemoryPool`.
4. **Cooperative `GracePull` handoff:** if one partition is larger than others, idle drivers can cooperatively take over remaining partitions via **`GracePull`**, keeping multi-core utilization high even while spilling.

<a id="process-allocator"></a>

## Process Allocator & Cross-FFI Lifetime Safety

The `goose` CLI statically links the embedded engine library (`goose-dataframe`), so CLI queries, local servers, and embedded Rust/C/Python callers share the exact same Rust allocator:

- **Linux (`glibc`, x86-64 and arm64):** uses **jemalloc** with prefixed symbols and **background page purging**, returning freed arenas to the OS promptly between bursty queries. Operators can tune compiled defaults before startup via `_RJEM_MALLOC_CONF`.
- **Other targets (including macOS):** uses the system allocator.
- **Cross-FFI Arrow release callbacks:** every Arrow C Data buffer exported to Python (`pygoose`) or C11 callers carries a release callback bound to the exact allocator that created it—so even if a Python DataFrame outlives the GooseDB `Session`, freeing it later safely returns memory to the right allocator without corruption.

## Why Three Memory Numbers Never Match

Operators monitoring a busy worker frequently notice three different numbers for "memory used":

1. **Query `MemoryPool` reservations**: the logical bytes reserved by active operators and shuffle buffers against the budget.
2. **Allocator residency** (jemalloc active/resident stats): physical pages held by allocator slabs, including cached/reusable arenas awaiting background purge.
3. **Operating system RSS**: total resident pages mapped into the process, including executable code, shared libraries, thread stacks, and mmap'd pages.

These measure **three genuinely different layers** of process memory. They are not expected to be equal—and `goose-profile-v1` records both `MemoryPool` `mem_bytes` and allocator/RSS `mem` samples side by side so you can distinguish operator pressure from allocator retention ([Ch. 16: Observability](./observability.md)).

## Code Entry Points & Next Steps

- `crates/goose-exec/src/memory_pool.rs`: hierarchical `MemoryPool` and RAII `MemoryReservation`.
- `crates/goose-vector/src/container_memory.rs` and `crates/goose-io/src/memory.rs`: cgroup `ContainerMemory` detection and local materialization admission.
- `crates/goose-io/src/spill.rs`: `DiskSpillRuntime` (4 MiB LZ4+CRC32 chunks and `flock` hygiene).
- `crates/goose-exec/src/memory_pool/spill_arbiter.rs` and `memory_pool/spill_buffer.rs`: spill admission and buffering.
- `crates/goose-exec/src/operators/hash_join/spill.rs`: Grace hash join, `SpillKeyRange`, and `GracePull`.
- `crates/goose-dataframe/src/allocator.rs`: jemalloc configuration and Arrow C Data release callbacks.
- **Previous:** [← 7. Morsel Execution Engine](./execution.md) · **Next:** [9. Storage, Cache & I/O Scheduling →](./storage.md)
