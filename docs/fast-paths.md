---
title: Specialized Execution Paths
description: Inventory of the specialized aggregation and join paths in goose-exec, the generic path that replaces each one, and the diagnostic switches used to measure them.
---

# Specialized execution paths

GooseDB aggregates and joins through one generic path each, plus specialized paths that run when a query has a particular shape. This page lists every specialized path in `goose-exec` aggregation and join code, where it is selected, and what replaces it when it is switched off. It exists so each path can be kept only when switching it off slows relevant TPC-H or TPC-DS queries by at least 5%.

## Switching a path off

`ExecutionConfig::fast_paths` is a diagnostic field. Its `disabled` set names paths that fall back to their generic path. The default set is empty. The same field counts how often each enabled path was selected. Clones of a configuration share the counters, so a session reports the paths its queries selected.

- Rust callers use `ExecutionConfig::with_disabled_fast_paths`.
- `cargo x bench --disable-fast-path <id>[,<id>]` runs a suite with those paths off. The report records the disabled set, and a comparison with a different set is reported as a configuration mismatch.
- `cargo x bench --fast-path-matrix <all|id[,id]>` runs a baseline, then reruns the queries that selected each path with that path off. It prints a Markdown table and fails when any result differs.
- `scripts/bench-fast-paths.sh [SF] [QUERIES] [ITERATIONS] [PATHS] [THREADS]` generates TPC-H data and runs the matrix.

A count is taken only when the path actually runs, so a disabled path never counts. A TCP worker builds its own configuration, so the switches cover local execution and in-process workers. The ids below are the values accepted by the flags.

## Verification

`cargo test -p goose-dataframe --test behavior fast_path_switches` runs the 22 TPC-H queries at scale factor 0.01 on one and four drivers. It records the paths each query selected, then reruns the query with each of those paths off. Rows must be identical: in order when the query has an ORDER BY, as a sorted multiset otherwise. The snapshot `crates/goose-dataframe/tests/snapshots/fast_path_switches.snap` pins the paths each query selects on one driver.

## Switched paths

In the last column, **Observed** lists the TPC-H queries that selected the path in the one-driver snapshot run over the built-in sample catalog at scale factor 0.01. **SF5 Parquet** lists the TPC-H and TPC-DS queries that selected it in local eight-driver Parquet runs at scale factor 5. **Expected** notes paths that only activate in distributed plans, over native `.goose` scans, or under tighter memory limits.

A selection point lists every line that consults the switch. Paths are grouped by the layer that selects them.

### Aggregation: physical planner

| Id | Selection point | Selected when | Generic path when off | TPC-H / TPC-DS |
| --- | --- | --- | --- | --- |
| `agg-pair-count` | `crates/goose-exec/src/planner/aggregate.rs:352` | Every aggregate is a decomposable single-argument `DISTINCT` over the same key expression (with optional identical `FILTER`). With groups, the plan is distributed, the input is at least half the memory limit, or a non-`COUNT` distinct aggregate has an estimated 65,536 or more distinct keys. Without groups, the plan is local and the key has an estimated 65,536 or more distinct values. | A single aggregate with a distinct set per group, or one set per driver merged on one thread. | TPC-H Q16 under a memory limit or distributed. TPC-DS Q16, Q94, Q95 (distributed). |
| `agg-distributed-distinct` | `crates/goose-exec/src/planner/aggregate.rs:176` | A distributed aggregate has DISTINCT arguments that can be split across an exchange. | A single-phase aggregate after gathering the input. | Distributed only. TPC-DS Q16, Q94, Q95. |
| `agg-eager` | `crates/goose-exec/src/planner/aggregate.rs:196` | Decomposable aggregates over an inner-join tree are cheaper to pre-aggregate below the joins. | Aggregate above the joins. | SF5 Parquet: TPC-H Q10; 25 TPC-DS queries (including DS04, DS11, DS22, DS67). |

### Aggregation: grouping dispatcher

The dispatcher is `execute_grouping_filtered_inner` in `engine/grouping/execute.rs`. The generic path for every row of this table is `execute_standard_grouping` (`engine/grouping/standard.rs`) over the per-driver `AggregateSink`.

| Id | Selection point | Selected when | Generic path when off | TPC-H / TPC-DS |
| --- | --- | --- | --- | --- |
| `agg-unique-final` | `crates/goose-exec/src/engine/grouping/execute.rs:226,242,317,328` | A Final aggregate reads partial groups that are unique through filters and unique-key inner joins. | Final hash aggregation. | SF5 Parquet: TPC-DS DS04, DS11, DS23, DS66, DS74, DS77. |
| `agg-extrema-witness` | `crates/goose-exec/src/engine/grouping/execute.rs:283` | Ungrouped MIN/MAX of scanned columns whose table proves exact endpoints. | A full scan. | Expected: native `.goose` scans with exact min/max metadata. |
| `agg-union-semi-filter` | `crates/goose-exec/src/engine/grouping/execute.rs:291,296` | An aggregate over two or more left joins on the same probe key, followed by a filter that rejects rows unmatched on every side. | No pre-filter; the later filter removes the same groups. | SF5 Parquet: TPC-DS DS78. |
| `agg-deferred-keys` | `crates/goose-exec/src/engine/grouping/execute.rs:371` | Group keys that are build-side columns of a unique-key join and unused by aggregates. | Group on every key. | Observed: TPC-H Q03, Q18. SF5 Parquet: TPC-H Q03, Q18; TPC-DS DS23, DS46. |
| `agg-group-dictionary` | `crates/goose-exec/src/engine/grouping/execute.rs:388` | A text group key comes from a unique integer-key join build at least four times smaller than the probe. | Group on the text values. | Observed: TPC-H Q16. SF5 Parquet: TPC-H Q16; 21 TPC-DS queries. |
| `agg-unique-key-passthrough` | `crates/goose-exec/src/engine/grouping/execute.rs:427,469` | The input joins a grouped aggregate on a group key and the collected input proves the key unique. | The collected input is replayed into hash grouping. | SF5 Parquet: TPC-H Q10. |
| `agg-partial-passthrough` | `crates/goose-exec/src/engine/grouping/execute.rs:487` | A distributed Partial aggregate over a scan whose sampled keys are at least 90% unique. | Partial hash aggregation. | Expected: distributed only (e.g., TPC-H Q18 subquery). |
| `agg-disjoint-ranges` | `crates/goose-exec/src/engine/grouping/execute.rs:546,580` | One integer key over a plain scan whose splits cover disjoint key ranges, with a fused HAVING or as a distributed Partial. | Hash aggregation across drivers. | SF5 Parquet: TPC-H Q18. |
| `agg-scan-pushdown` | `crates/goose-exec/src/engine/grouping/execute.rs:604,619` | Ungrouped COUNT, MIN, MAX and SUM forms over a plain scan that every morsel can compute. | Scan rows into a global aggregate. | Expected: native `.goose` scans (e.g., TPC-H Q06). |
| `agg-narrow-decimal-scan` | `crates/goose-exec/src/engine/grouping/execute.rs:651,654` | Decimal columns of precision 18 or less read by an aggregate directly over a scan. | Decode to 128-bit decimals. | Expected: native `.goose` scans (e.g., TPC-H Q01). |
| `agg-having-fusion` | `crates/goose-exec/src/engine/grouping/execute.rs:534` | A HAVING filter directly above a grouped Single or Final aggregate. | A separate filter step. | Observed: TPC-H Q18. SF5 Parquet: TPC-H Q18; TPC-DS DS06, DS08, DS95. |
| `copartition-agg-join` | `crates/goose-exec/src/engine/pipeline/decompose.rs:159` | A join of two pure deduplicating aggregates keyed on the join keys, with at least 16 MiB of memory per driver. | Aggregate each side, then hash join. | SF5 Parquet: TPC-DS DS97. |

### Aggregation: other engine selection points

| Id | Selection point | Selected when | Generic path when off | TPC-H / TPC-DS |
| --- | --- | --- | --- | --- |
| `agg-streaming-partial` | `crates/goose-exec/src/engine/grouping/partial.rs:98` | The root of a distributed stage is a Partial aggregate whose states can be flushed repeatedly. | Materialized partial aggregation. | Distributed only: most TPC-H aggregates. |
| `agg-rollup-grouped-input` | `crates/goose-exec/src/engine.rs:1022` | A ROLLUP whose finest level groups by the child aggregate's keys. | The child runs as an ordinary input. | SF5 Parquet: TPC-DS DS05, DS14, DS18, DS67, DS70, DS77, DS80. |

### Aggregation: hash aggregation operator

These run inside `HashAggExec` (`operators/hash_agg/`). The generic path is the adaptive local or partitioned hash table and `filtered::update_with`.

| Id | Selection point | Selected when | Generic path when off | TPC-H / TPC-DS |
| --- | --- | --- | --- | --- |
| `agg-fused-decimal` | `crates/goose-exec/src/operators/hash_agg/exec.rs:1785,1802,1827` | Every aggregate is SUM/AVG of a decimal product form or COUNT(*), there are at most 16 groups, and the state is global or keyed by two dictionary columns. | Evaluate arguments, then update each accumulator. | Observed: TPC-H Q19. SF5 Parquet: TPC-H Q01, Q19. |
| `agg-radix` | `crates/goose-exec/src/operators/hash_agg/exec.rs:792,1542,1632` | Several drivers group on many distinct keys: at least 75% of rows start a group, or memory runs short. | Per-driver partitioned tables merged at the end. | SF5 Parquet: TPC-H Q11, Q13; 23 TPC-DS queries. |
| `agg-dictionary-pairs` | `crates/goose-exec/src/operators/hash_agg/exec.rs:1198,1203` | Two dictionary-encoded keys with at most 64 code pairs. | Hash both keys. | SF5 Parquet: TPC-H Q01 when `agg-fused-decimal` is disabled. |

### Joins

The generic join builds a `HashJoinTable` with hashed keys (`Storage::Generic`) in `engine/pipeline/join_build.rs` and probes it with `HashJoinTable::probe_with_scratch`. Scalar and mark joins use the subquery join executor.

| Id | Selection point | Selected when | Generic path when off | TPC-H / TPC-DS |
| --- | --- | --- | --- | --- |
| `join-direct-lookup` | `crates/goose-exec/src/operators/hash_join/lookup.rs:496,523` | One integer build key whose value span fits the direct-table memory budget and size heuristic. | A packed 64-bit hashed table. | Observed: 18 TPC-H queries. SF5 Parquet: 13 TPC-H queries; 80 TPC-DS queries. |
| `join-direct-probe` | `crates/goose-exec/src/operators/hash_join/probe.rs:865,869` | A unique direct-mapped build probed by an inner, left, semi or anti join without a residual. | The general probe loop. | Observed: 16 TPC-H queries. SF5 Parquet: 11 TPC-H queries; 70 TPC-DS queries. |
| `join-existence-bitset` | `crates/goose-exec/src/operators/hash_join/build.rs:1309,1329`<br>`crates/goose-exec/src/operators/hash_join/lookup.rs:466,485` | A semi/anti join or EXISTS mark join that needs only the existence of one integer key. | A direct or hashed table. | Observed: TPC-H Q04, Q20, Q22. SF5 Parquet: TPC-H Q22; TPC-DS DS10, DS16, DS33, DS35. |
| `join-packed-keys` | `crates/goose-exec/src/operators/hash_join/lookup.rs:568,584` | Two or more integer build keys whose value ranges fit in 128 bits. | Hashed keys. | Observed: TPC-H Q05, Q09, Q20. SF5 Parquet: TPC-H Q05, Q09, Q20; 18 TPC-DS queries. |
| `join-sharded-build` | `crates/goose-exec/src/operators/hash_join/lookup.rs:619,636` | More than 131,072 build rows and several drivers. | Atomic chaining of every row. | SF5 Parquet: 9 TPC-H queries; 13 TPC-DS queries. |
| `join-block-probe` | `crates/goose-exec/src/operators/hash_join/probe.rs:901,1296` | A packed 64-bit build with at least 131,072 buckets. | The general probe loop. | SF5 Parquet: 9 TPC-H queries; 14 TPC-DS queries. |
| `join-dictionary-probe` | `crates/goose-exec/src/operators/hash_join/probe.rs:822` | One dictionary-encoded probe key with fewer values than rows. | Probe each row's key. | SF5 Parquet: TPC-DS DS08. |
| `join-right-semi-early-stop` | `crates/goose-exec/src/engine/pipeline/stage.rs:184` | A right semi join behind infallible steps. | Read the whole probe. | SF5 Parquet: TPC-H Q04; 8 TPC-DS queries. |
| `join-elided-exact-filter` | `crates/goose-exec/src/engine/pipeline/join_build.rs:322` | A single-key inner or semi join that outputs no build columns, has unique keys and an exact runtime filter the scan accepts. | Hash join. | SF5 Parquet: 7 TPC-H queries; 73 TPC-DS queries. |
| `join-reversed-membership` | `crates/goose-exec/src/engine/pipeline/decompose.rs:81` | A small preserved side of a semi or anti join filters the build scan first. | Hash join with the build on the right. | Observed: TPC-H Q04, Q22. SF5 Parquet: TPC-H Q22; 10 TPC-DS queries. |
| `join-witness` | `crates/goose-exec/src/engine/pipeline/decompose.rs:80` | A semi/anti join with one integer key and one integer inequality residual over a small preserved side. | Hash join with a residual. | Observed: TPC-H Q21. SF5 Parquet: TPC-H Q21; TPC-DS DS16, DS94. |
| `join-witness-stacked` | `crates/goose-exec/src/engine/witness.rs:69` | Two nested witness joins on the same table and key. | Plain witness joins. | Observed: TPC-H Q21. SF5 Parquet: TPC-H Q21. |
| `join-not-in-fused` | `crates/goose-exec/src/engine/pipeline/decompose.rs:114`<br>`crates/goose-exec/src/engine/steps.rs:264` | `NOT IN` over an uncorrelated single-key subquery. | A mark join followed by a filter. | Observed: TPC-H Q16. SF5 Parquet: TPC-H Q16. |
| `join-scalar-constant` | `crates/goose-exec/src/engine.rs:760`<br>`crates/goose-exec/src/operators/subquery_join.rs:454` | An uncorrelated fixed-width scalar subquery. | The per-row subquery join loop. | Observed: TPC-H Q15, Q22. SF5 Parquet: TPC-H Q15, Q22; 6 TPC-DS queries. |
| `join-in-membership-index` | `crates/goose-exec/src/operators/subquery_join.rs:394` | An `IN` mark join without a fallible residual. | Per-row equality over the subquery domain. | SF5 Parquet: TPC-DS DS45. |
| `join-set-op-dedup` | `crates/goose-exec/src/engine/set_op_dedup.rs:351,465` | `INTERSECT` or `EXCEPT` (without `ALL`): a key-only distinct aggregate over a null-safe semi or anti join without a residual. | A semi or anti join followed by a hash aggregate. | Expected: TPC-DS DS08, DS14, DS38 (`INTERSECT`) and DS87 (`EXCEPT`); not yet measured. |
| `join-cross-fanout` | `crates/goose-exec/src/engine/pipeline/cross_fanout.rs:128,242` | A keyless cross join whose pipeline source started fewer drivers than are available, with at least 65,536 projected probe-by-build pairs, and an unordered sink. | Probe on the source driver only. | Not yet measured. |

### Windows

| Id | Selection point | Selected when | Generic path when off | TPC-H / TPC-DS |
| --- | --- | --- | --- | --- |
| `window-prefix-scan` | `crates/goose-exec/src/operators/window.rs:927,1564` | Unbounded `SUM`, `COUNT` or `AVG` windows ending at the current row over one or two fixed-width ordering keys. Input batches that are already ordered and non-overlapping skip the sort. | Sort row indices, materialize peer ranges and evaluate each frame. | Not yet measured. |

## Paths without a switch

| Path | Selection point | Reason |
| --- | --- | --- |
| Floating-point global SUM over a whole batch | `operators/hash_agg/slot/update.rs` (`SumF64`) | No identical fallback. The row-by-row fallback rounds differently. |
| AS OF join | `engine/pipeline/source.rs` (`PhysicalPlan::AsofJoin`) | No generic equivalent: only the sort-merge cursor implements AS OF semantics. |
| Subquery join executor for mark and scalar joins | `engine.rs` (`execute_subquery_join`) | Mandatory: the hash join rejects mark and scalar joins. Its optional parts have switches above. |
| Grace hash join, aggregate spill and raw DISTINCT spill | `engine/pipeline/join_build.rs`, `engine/grouping/execute.rs` | Resource fallbacks under memory pressure, not alternate algorithms. |
| ROLLUP cascade | `operators/hash_agg/rollup.rs` | The only implementation of ROLLUP plans the planner emits. |
| Packed group keys and single-key group stores | `operators/hash_agg/exec.rs` (`Layout::static_fixed`, `new_driver_state`) | The layout also fixes the hash function used by promotion, radix staging and spill. A switch needs those paths audited first. |
| Accumulator kernels | `operators/hash_agg/filtered.rs`, `numeric.rs`, `slot/update.rs`, `count_distinct.rs`, `table/stores.rs` | Decimal SUM/AVG pairs, small-decimal lanes, dense global folds, shifted sums, conditional and compiled arguments, grouped integer distinct sets, dense integer indexes and run reuse. They sit below `update_with`, which has no access to the operator configuration. |
| Runtime filters | `engine/pipeline/join_filters.rs`, `engine/pipeline/source.rs` | Advisory filters with six producers. They prune input rather than replace an aggregation or join algorithm. |
