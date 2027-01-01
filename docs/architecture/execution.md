---
title: "7. Morsel-Driven Execution Engine"
description: How goose-exec executes physical plans on one machine — storage traits, WFQ 2.5 ms morsel scheduling, scan tail work stealing, specialized hash agg/join kernels, runtime filters, and credit-paced streaming.
---

# 7. Morsel-Driven Execution Engine

A classic volcano-style iterator pulls one tuple at a time across virtual function calls and binds one OS thread per query. That fails twice on modern multi-core hardware: per-row virtual dispatch starves CPU pipelines, and dedicated threads per query let one large analytical scan monopolize every core while short interactive queries sit queued behind it.

GooseDB's execution engine in **`goose-exec`** is **morsel-driven, vectorized, and multi-tenant by design**. Instead of assigning fixed partitions to static threads, it slices scans into small work units called *morsels*—bounded slices of a Parquet row group or `.goose` stripe—and runs operator *pipelines* across one shared thread pool governed by weighted fair queuing.

<ArchDiagram id="morsel-execution-engine" />

<a id="storage-traits"></a>

## How the Core Talks to Storage Without Touching I/O

Because `goose-exec` sits below the no-I/O wall ([Ch. 2: Crate Boundaries](./crates.md)), it never opens a file, allocates a socket, or imports `tokio`. Every external interaction passes through five traits defined in **`goose-vector::source`**:

| Trait | Role in execution |
| --- | --- |
| `TableSource` | Produces scan morsels and supports tail work stealing. |
| `SinkRuntime` | Consumes output batches for `CREATE TABLE AS`, `INSERT`, and `COPY`. |
| `SpillRuntime` | Persists and reloads compressed spill chunks when memory is refused ([Ch. 8: Memory](./memory.md)). |
| `ShuffleStore` | Reads and writes distributed shuffle segments. |
| `WorkerStorageProvider` | Binds per-stage storage handles on a stateless worker. |

Concrete implementations live in `goose-io` and are injected at the edge by `goose-dataframe` or `goose-control`.

<a id="scheduler"></a>

## Scheduling: 2.5 ms WFQ Quanta on One Shared Thread Pool

A **driver** executes one pipeline (a chain of non-blocking operators passing `RowVector` batches without materializing intermediates) on one worker thread. `MorselDispatcher` hands morsels to drivers, while **`MorselThreadPool`** multiplexes drivers from all active queries onto CPU cores using **weighted fair queuing (WFQ)**:

- Each query carries a **`TenantTag`** with a scheduling weight, tracked by a virtual clock (**`WfqClock`**).
- A running driver executes for a **2.5 ms CPU quantum** (`DEFAULT_CPU_QUANTUM_NS`) before checking `should_yield()`.
- On the uncontended fast path, `should_yield()` costs **~1 nanosecond**—effectively invisible inside vectorized loops.
- Under contention, a driver that has outspent its fair share parks cleanly until its turn arrives, woken by a generational **`DriverSignal`** whose generation counter guarantees a stale wakeup can never be mistaken for a fresh one.

This exact WFQ abstraction repeats at all three resource layers in GooseDB: CPU here in `MorselThreadPool`, device/network bandwidth in `HostIoScheduler` ([Ch. 9: Storage](./storage.md#io-scheduling)), and query admission in `goose-control` ([Ch. 15: Security](./security.md)).

## Scan Work Stealing: Eliminating Single-Core Long Tails

Near the end of a large table scan, one slow row group can leave 15 of 16 cores idle waiting for the last driver to finish.

GooseDB eliminates scan long tails via cooperative **tail work stealing**: when idle drivers look for work and remaining scan work is small, `TableSource` exposes `scan_tail_rows` and **`split_scan_tail`**, splitting remaining unread rows cleanly at **aligned Parquet page boundaries**. Critically, the **`MemoryReservation` already held for the split slice transfers atomically** to the stealing driver—so memory is never double-reserved during a handoff.

## Inside the Core Operators

### Vector expressions and the 64-row CPU tile

At stage launch, `TileCompiler` groups compatible filters, projections, row numbering and limits into a `TileProgram`. Drivers process a tile of up to 64 rows at a time so a single machine word can represent the active rows. Each operator retains its own input and output counts.

`ExprCompiler` binds expressions to input columns. `LaneLowerer` gives each intermediate value a single definition. Once the last instruction that needs that value finishes, another value can reuse its physical register. Each register has a validity mask, separate from the active rows.

Dense tiles keep their original row positions. When few rows survive a filter, a driver can collect their row numbers and read the next columns only for those rows. It drains the remaining rows before releasing the input batch. A pass-through column can share the input selection or dictionary values.

Once the build side is ready, a hash join can tell whether a key has more than one match. If each key has at most one match, a probe writes a build row number into the tile. A later filter or join reads only the fields it needs from that row. A missing left-join match yields NULL for every build field. Empty lookups and single-row cross joins can supply constants directly.

A residual predicate is part of the join. A right or full join marks a build row as matched after the predicate accepts it, before any later filter runs. If a later filter drops that result, the final scan of unmatched build rows must still skip it. For a right semi join, only the driver that claims the first visit emits the build row.

If a key can have multiple matches, a cursor tracks the current probe lane and its next build row. It walks the bucket in order, skipping candidates that fail the key comparison. A tile with at most one candidate per lane can continue directly. For larger buckets, the cursor copies the live values and row handles into a new lane domain. The join checks its residual there. For a left join it remembers whether any candidate matched, so a mismatch spanning several tiles still produces exactly one null-extended row.

The driver forwards a full output batch while the cursor still owns the input. It then resumes at the next pair, or stops if the consumer is finished. It checks for cancellation even if every candidate fails the residual. Parallel cross joins use disjoint intervals of the pair sequence and the same cursor.

A limit upstream of a projection removes excess rows before a fallible expression runs. If a calculation fails, the driver uses the operands in the current tile or the failing row's original position to recover the SQL error. To check an operator boundary, set `ExecutionConfig::max_fused_steps` to `1`. Each step then produces a separate batch using the same expression kernels.

In `SELECT (x + y) * 2, (x + y) + 3`, the sum can stay in one register. Adding `x + y` to the output requires a full column for the sum. The `lane_ir` benchmarks exercise both projections with identical input data so you can measure the cost of that column.

For fully active batches of at least 4,096 rows, a standalone projection can use whole-column kernels if the referenced inputs are flat and all expressions use only `BIGINT` columns, literals, addition, subtraction and multiplication. Every arithmetic result must be an output. Under those conditions the kernels can write straight into the final columns. If allocation tracking pushes this evaluation over budget, the executor releases its reservations and tries the lane program once.

The last block can materialize a batch, update aggregate state or scatter row indices into radix partitions. For a fixed-width aggregate, group keys, hashes and arguments are live registers in the same program as the preceding operators. The driver computes them once. If the table fills, the uncommitted lanes stay in the current frame while the driver grows the index, spills groups or splits the remaining lanes. A full radix partition returns the mask of rows already routed so a retry skips them.

A streaming partial aggregate can emit a key more than once because a later stage merges its partial states. If at least seven out of eight input rows formed new groups after a sample of 1,024 rows, the next growth request flushes those groups. The driver can then reuse the key and accumulator arrays for one partial per input row without probing the index. A nullable direct key that needs a separate NULL group restores indexed grouping. Each flush respects the output batch size and transfers its memory charge to the pull consumer.

The aggregate driver advances its input cursor only after accepting a tile. On a handoff it transfers the accumulated prefix and feeds only the unconsumed rows to the ordinary operators. Before migrating existing groups, the driver checks the pending expressions in batch order. This prevents a migration failure from hiding a SQL error even when the handoff began with a rejected input layout or a memory limit. Each physical filter keeps its own row counts.

In a single-stage aggregate, `SUM(x) FILTER (WHERE p)` and `COUNT(x) FILTER (WHERE p)` can share a register for the same bound BIGINT expression and predicate. Only true rows reach a fallible argument or a later filter conjunct. A guarded value stays local to that predicate. Filtered `COUNT(*)` counts true rows even when `x` is NULL. Grouping and unfiltered aggregates still see every active row. A group with no matches returns NULL for the filtered sum and zero for both filtered counts.

### Hash Aggregation (`AggHashTable<K>`)

`AggHashTable<K>` is specialized by key width and stores keys packed column-wise to maximize cache density:

- Fixed-width columns are built through a shared **`FixedColumnBuilder`**.
- **Tag-accelerated string keys:** string keys embed upper hash tag bits inline (`TAG_SLOTS`), rejecting almost all non-matching probes without touching the string arena.
- **`StringArena` zero-copy adoption:** when input slabs match the arena's allocation or are sufficiently dense, `StringArena` adopts them directly instead of copying bytes, growing in 1 MiB tail pages only when needed. `Variant` keys are similarly slab-backed.
- **Borrowed extrema:** `MIN`/`MAX` over strings borrow views directly via `ViewExtrema` without copying string payloads.
- **Pre-aggregation & specialized paths:** batches dominated by repeated integer keys pre-combine before probing the main table; `COUNT(DISTINCT)` uses a contiguous array over narrow integers and 64 KiB pages over `Utf8`; short-pair groups live in a persistent `short_pair_groups` table; decimal accumulators are sized in a single pass.
- **Unique-group fast path:** when the planner proves each incoming group is already unique, the tile program forwards its key and finalizes the partial state without probing a hash table. Multi-column states such as wide sums and statistical moments retain their original finalization rules.

### Joins (`HashJoinTable`, `AsofJoin`, `SubqueryJoin`)

`HashJoinTable` packs scalar and decimal keys tightly and layers several late-materialization and fusion optimizations:

- Supports **`IS NOT DISTINCT FROM`** keys (where `NULL` matches `NULL`).
- Unique-key builds construct in parallel as either a **direct index** or a **flat table**.
- Selected decimal products execute **fused directly inside the join** rather than materializing an extra intermediate vector.
- **Late payload recovery:** residual payload columns are projected only after a match succeeds; when a unique-key join feeds `HashAgg -> TopN`, payload columns are not even fetched at the join—they are recovered later, across multiple join hops, fused directly into the final ranking step.
- Contiguous **`WitnessGroups`** track matched build rows for outer/semi/anti joins.
- Specialized operators handle **`AsofJoin`** (streaming time-series `ASOF JOIN`) and **`SubqueryJoin`** (residual correlated joins).

### Window, Sort & Top-N

- **`WindowExec`**: handles general partitioned/ordered frames; a decimal window over an entire partition with no `ORDER BY` broadcasts its scalar result directly over unchanged input batches.
- **`Sort`**: normalizes multi-column sort keys into leading-bit-comparable byte representations for cache-friendly radix/comparison sorting; sorts that exceed memory transition to pull-based external merging (**`MergeCursor`**, **`SortOutput`**).
- **`TopN`**: maintains a bounded heap retaining only the surviving rows, avoiding full sorts.

### Runtime Filters: Pushing Join Selectivity Back Into Scans

While a join builds its hash table on the smaller side (for instance, filtered `customers`), the build operator simultaneously constructs a **runtime filter**—a **bitset**, **Bloom filter**, **zone map**, or **sibling grouped-build key domain**—and attaches it to the probe side's scan (`orders`).

As probe morsels arrive, `TableSource` uses the filter to skip entire `.goose` stripes, Parquet row groups, or Iceberg data files before decoding non-key columns. Across distributed stages, these filters cross machines as `KeyRange` summaries ([Ch. 11: Distributed Stages & Shuffle](./distributed.md#cross-stage-filters)).

## Output Boundaries & Credit-Paced Result Streaming

Completed aggregations and materialized roots hand their batches to a shared **output scheduler** that coordinates order requirements, exchange concurrency, memory budgets, cancellation checks, and calling-driver credit checkpoints:

- Committed unordered hash exchanges fan batches across multiple writers in parallel.
- Ordered outputs, live transfers, and order-dependent partitioners retain a single writer so row order stays intact.
- Streaming pipelines emit any unmatched outer-join rows before transferring open writers to the output scheduler for final flushing; closing a writer never commits an exchange prematurely. (Profile telemetry for this boundary is detailed in [Ch. 16: Observability](./observability.md#output-scheduling).)

For **local streaming queries** (such as iterating a `QueryStream` in Rust or `pygoose`), the caller leases a result producer that holds **credit for exactly one output batch**. If the consumer pauses while holding a batch, the producer pauses automatically and releases its thread back to `MorselThreadPool` for other queries. Each execution context retains up to one idle producer per available CPU for fast reuse on subsequent streams.

## Code Entry Points & Further Reading

Local queries and worker stages share `execute_node_stream` in `crates/goose-exec/src/engine.rs`. Follow a batch through the engine in this order.

| Files under `crates/goose-exec/src/` | What to look for |
| --- | --- |
| `engine/pipeline/decompose.rs` | Which operators run together and where a pipeline ends. |
| `engine/steps.rs`, `engine/pipeline.rs` | The source, streaming transformations and each driver's sink. |
| `primitives/tile/`, `primitives/lane_ir/allocation.rs` | How a stage binds row handles, assigns physical registers and writes output batches. |
| `engine/pipeline/stage.rs`, `pool.rs`, `pool/morsel.rs` | How a stage starts drivers, assigns scan work and schedules 2.5 ms WFQ quanta. |
| `operators/`, `primitives/` | How operators maintain state and vector kernels process batches. |

- `crates/goose-ir/src/wfq.rs`: `WfqClock` and `TenantTag`.
- `crates/goose-vector/src/source.rs` and `runtime_filter/`: storage traits and runtime filter structures.
- Related engineering deep-dives:
  - [Single-node performance, part 1: 121 queries vs DuckDB at SF100](../blog/2026/single-node-performance.md)
  - [One core out of sixteen: who is running?](../blog/2026/thread-heat.md)
- **Previous:** [← 6. Physical Planning](./physical-plan.md) · **Next:** [8. Memory & External Spill →](./memory.md)
