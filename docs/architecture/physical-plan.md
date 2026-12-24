---
title: "6. Physical Planning & Property Enforcement"
description: How goose-exec lowers optimized logical plans into physical operators, enforces distribution, uniqueness, ordering, and runtime-filter lineage in one pass, and picks join/aggregation strategies.
---

# 6. Physical Planning & Property Enforcement

An optimized logical plan says *what* to compute and in *what join order*, but not *how* to execute it: which side of an outer join builds the hash table, whether `COUNT(DISTINCT)` should deduplicate in two stages or locally, where rows must cross machines via an exchange, or which scans can safely accept a runtime filter built from a downstream join.

GooseDB's physical planner lives in **`goose-exec/src/planner/`** and runs identically for **both local and distributed queries**. Instead of maintaining separate "local planner" and "cluster planner" codebases, both topologies emit the same physical operators—local queries simply satisfy distribution requirements within one machine while distributed queries insert exchanges that [Ch. 11: Distributed Stages & Shuffle](./distributed.md) compiles into stages.

## Lowering Pipeline: Modular Steps Over One Plan Tree

Each responsibility in `crates/goose-exec/src/planner/` is isolated into a focused module:

| Module | Responsibility |
| --- | --- |
| `physical` | Lowers logical plan nodes into concrete physical operators. |
| `properties` | Enforces distribution, uniqueness, ordering, and filter-lineage invariants in one pass. |
| `join`, `aggregate`, `order` | Selects concrete join, aggregation, and sort algorithms. |
| `build_side` | Binds join build strategies for sides whose rows must be preserved. |
| `prune` | Eliminates residual columns no physical operator consumes. |
| `eager` | Runs eager physical planning transforms. |
| `cardinality`, `size` | Computes row-count and decoded in-memory byte estimates. |
| `display` | Renders physical plans for `EXPLAIN` and profiles. |

## Enforcing Four Physical Properties Together (`properties.rs`)

Separating distribution enforcement, sort placement, uniqueness tracking, and runtime-filter routing into ad-hoc passes causes subtle order-of-operations bugs—for example, a hash exchange inserted late destroys an earlier sort order, or stacked identical hash exchanges shuffle data twice unnecessarily.

`properties.rs` solves this by enforcing **four physical properties together**:

### 1. Distribution & Exchange Collapsing

Whenever an operator requires rows to be co-located by key (a distributed hash join, grouped aggregate, or window partition), the planner inserts an **exchange** node to repartition or broadcast rows across workers.

- **Collapsing redundant shuffles:** if two hash exchanges on the exact same keys end up stacked with only projections between them, a postorder walk (`collapse_hash_exchange`) eliminates the duplicate exchange so data crosses the network once.
- **Correlated `IN` / `NOT IN` mark joins:** SQL's three-valued logic for `NOT IN` breaks if a matching row and a `NULL` from different files land on different workers. The planner guarantees that **all candidate rows for a given outer binding reach the same worker**—either broadcasting a small build input or repartitioning both sides on hash-compatible equality keys from the correlation—so final membership evaluation stays strictly local per binding. When no suitable correlation key exists, it broadcasts the build input.

### 2. Local vs. Global Uniqueness

`UniqueKeySet` distinguishes two scopes of uniqueness:

- **`local` uniqueness**: guaranteed within a single partition/worker.
- **`global` uniqueness**: guaranteed across the entire query output.

Tracking both lets downstream operators skip redundant hash deduplication or finalize groups immediately (`StreamStep::UniqueGroup` in [Ch. 7: Execution](./execution.md)) without falsely assuming a locally unique key is globally unique across workers.

### 3. Ordering Preservation

Required `ORDER BY` clauses install sort operators **after** hash deduplication and **after** exchanges so that network merges or hash-table iterations cannot scramble the final order.

### 4. Runtime Filter Lineage (`LineageUse`, `ProbeScope`)

A *runtime filter* is constructed dynamically from a join's build side while the query runs and pushed back to prune the probe side's scan before rows are even decoded. To make sure filters are never applied across an incompatible boundary (such as an outer join that introduces `NULL`s), `properties.rs` records explicit filter lineage (`LineageUse`, `ProbeScope`), tracing which scans may safely receive keys from which joins—and allowing the key domain of one grouped probe or build aggregation to be published to another.

## Choosing Concrete Operator Strategies

### `COUNT(DISTINCT)` Strategy (`aggregate.rs`)

Counting distinct values at scale involves a classic memory-vs.-shuffle trade-off. Depending on execution topology and memory budget, `aggregate.rs` chooses by cost between:

- **Two-stage `(group, value)` deduplication**: first deduplicates `(group, value)` pairs across partitions/workers, then counts per group—bounding memory on skewed high-cardinality groups.
- **Compact local `COUNT(DISTINCT)`**: maintains compact per-group distinct sets directly when cardinality and memory allow.

### Join Build Strategy (`build_side.rs`)

Before stages are dispatched, `build_side.rs` compares the resident memory footprint of candidate build sides and binds specialized strategies for outer/semi/inequality joins where unmatched rows must be tracked:

- **Membership and witness joins**: record which build keys matched during probing so unmatched outer rows can be emitted cleanly at the end of the pipeline.
- **Sharded summarization (`WitnessSpec::sharded`)**: avoids contention when tracking witnesses for inequality joins across parallel drivers.
- **Contiguous witness groups (`WitnessGroups`)**: lays witness state out contiguously in memory for cache-friendly emission.

<a id="cardinality-and-size"></a>

## Cardinality & Decoded Byte Sizing

`cardinality.rs` and `size.rs` call the **exact same `goose-ir::stats` derivations** used by `goose-optimizer`, preventing optimizer/planner cost drift. Crucially, `size.rs` models **decoded in-memory row width** (including `StringView` and vector overhead) rather than compressed Parquet file bytes, so broadcast thresholds and memory-budget checks match what operators will actually reserve in `MemoryPool`.

## Recording Stage Execution Mode

Finally, the physical plan stamps the requested `StageExecutionMode` (`auto`, `interactive`, or `batch`), which local queries ignore and distributed execution uses to decide whether exchanges pipeline directly or materialize for checkpoint replay and adaptive execution ([Ch. 11: Distributed Stages & Shuffle](./distributed.md#stage-execution-modes)).

## Code Entry Points & Further Reading

- `crates/goose-exec/src/planner.rs` and `crates/goose-exec/src/planner/`: physical lowering and display.
- `crates/goose-exec/src/planner/properties.rs`: distribution, `collapse_hash_exchange`, uniqueness, ordering, and filter lineage.
- `crates/goose-exec/src/planner/aggregate.rs` and `build_side.rs`: `COUNT(DISTINCT)` and join build-side strategy selection.
- `crates/goose-exec/src/planner/cardinality.rs` and `size.rs`: shared cardinality and decoded byte sizing.
- Related engineering deep-dive: [Zero C++ changed: building a three-tier cross-stage runtime filter in pure SQL](../blog/2026/pure-sql-runtime-filter.md).
- **Previous:** [← 5. Two-Pass Optimizer](./optimizer.md) · **Next:** [7. Morsel Execution Engine →](./execution.md)
