---
title: "6. Physical Planning & Property Enforcement"
description: How GooseDB compares physical operators, proves their output properties, and adds exchanges and sorts where needed.
---

# 6. Physical Planning & Property Enforcement

GooseDB uses the same planner for local and distributed queries. Starting from the optimized logical plan, it compares operator implementations and decides where rows must move between workers. The [distributed coordinator](./distributed.md) splits the selected tree at exchanges.

## From a logical node to a physical operator

`PhysicalPlanner` starts a bounded search at the root. At each logical node the search asks its children for alternative plans and compares the total cost of each candidate, including any exchange or sort required by its parent.

| Module under `crates/goose-exec/src/planner/` | Responsibility |
| --- | --- |
| `physical` | Defines the operator tree, its schema and child traversal. |
| `search`, `search/intern` | Cache winners by logical node, scope, property request and relevant CTE bindings. |
| `search/operators` | Dispatches logical nodes and compares candidates. |
| `search/cte`, `search/demand`, `search/trace` | Resolve CTE bindings, track required columns and record candidate decisions. |
| `search/order`, `search/window` | Plan sorts, limits, Top-N and windows. |
| `join`, `aggregate`, `aggregate/eager` | Build alternatives for joins, grouped aggregation and pre-aggregation below a join. |
| `properties` | Derives what an operator delivers and checks the parent's requirements. |
| `cost`, `cost/profile` | Compare cumulative costs and price individual operations. |
| `prune`, `join/build_side` | Drop unused join outputs and prepare build strategies on the chosen tree. |
| `physical/verify`, `physical/display` | Validate the physical tree and render it for EXPLAIN and profiles. |

A **requirement** must hold for a candidate to win. A **preference** can improve a candidate's rank if it saves a parent shuffle. Both use the same operator builders. Their caches are separate because a preferred plan can still need a shuffle at its parent.

The preference cache also accounts for how many bytes the parent would shuffle. Two windows over the same join can partition by the same key and keep different numbers of rows. A local Top-1 may leave so little data to move that broadcasting the smaller join input wins. A larger Top-K can favor repartitioning both join inputs instead.

The search memo reuses common table expression (CTE) bindings only where referenced. A cost bound prunes candidates that cannot win. If the state budget runs out, the search takes a greedy path through the same builders.

<a id="enforcing-four-physical-properties-together-properties-rs"></a>

## Distribution and ordering

`RequiredProps` flows down the tree. `DeliveredProps` flows up with each candidate. The search can use proven column equivalences, constants and functional dependencies. A functional dependency means one set of column values determines another.

The two distribution checks answer different questions. Consider a grouped aggregate over columns `a` and `b` with a fixed worker count.

| Input hash keys | Co-locates equal groups | Matches the exact hash layout `(a, b)` |
| --- | --- | --- |
| `(a)` | Yes | No |
| `(b, a)` | Yes | No |
| `(a, a)` | Yes | No |
| `(a, b)` | Yes | Yes |

`DeliveredDist` represents search keys. `PhysicalLayout` uses typed expressions that the stage can actually evaluate. They share positional matching, alias remapping and intersection across union branches. Losing every alias of one hash position invalidates the entire hash layout. A logical dependency alone cannot prove the worker that owns a row.

`UNION` aligns branches by output position. A materialized CTE can reorder columns that retain their `ColumnId`s. When all columns receive fresh IDs, the planner checks the column count, types and nullability before mapping aliases by position. Search, plan verification and execution share `CteReplay`. For a hash key such as `CAST(b AS DOUBLE)`, each must be able to resolve `b` to exactly one consumer column.

`EnforceAction` describes the missing steps. An exchange invalidates input order, so a required sort follows it. The exchange builder folds a redundant hash exchange only through direct column projections with matching keys and worker counts. A concrete operator boundary uses `OutputLayout` to enforce partitioning and, when requested, deduplication before the final sort.

For correlated `IN` and `NOT IN`, the worker evaluating a binding must see all its candidate rows, including NULLs. GooseDB can broadcast the build input or repartition both sides on compatible correlation keys. Without a suitable correlation key, broadcasting preserves SQL's three-valued membership result.

## Uniqueness and runtime filters

`KeyFacts` tracks which keys are unique within a partition and which are unique across the result. A broadcast can preserve uniqueness within one copy. Gathering those copies can introduce duplicates. These proofs let [execution](./execution.md) skip redundant deduplication or emit a unique group immediately.

A runtime filter uses values from the build side of a join to prune probe rows. `filter_lineage` traces the requested columns through safe operators to their source scans. The proof must survive projections and respect null-introducing join boundaries. It also governs when a grouped probe or build can publish a key domain to another aggregation.

## Choosing operator strategies

For `COUNT(DISTINCT)`, the aggregate planner can merge compact local sets or deduplicate group and value pairs before counting per group. The choice affects the amount of state held for a skewed group and the bytes exchanged.

Before dispatch, the planner compares the resident size of eligible join builds. Membership and witness strategies track matched rows when the build side must be preserved. `WitnessSpec::sharded` splits work across drivers and `WitnessGroups` stores related state contiguously.

A `HashJoin` node may also admit a sorted implementation. `SortedJoinPlan` gives an inequality sweep priority over a merge join because the sweep can reorder its inputs. A merge join requires matching key permutations, sort directions and NULL placement. The pipeline uses driver count, memory headroom and downstream ordering needs to choose whether to open that source. Only the guaranteed prefix can satisfy a downstream order.

<a id="cardinality-and-size"></a>

## Cardinality and decoded byte sizing

The physical planner shares row-count estimates from `goose-ir` with the logical optimizer. It estimates decoded in-memory widths, including string views and vector overhead, for broadcast and memory decisions. `PhysicalCost` combines network, work and state estimates into a weighted score and breaks ties deterministically.

## Stage execution mode

The [distributed coordinator](./distributed.md#stage-execution-modes) reads `StageExecutionMode` from the execution configuration. The auto, interactive and batch settings guide whether stages overlap or materialize exchanges for replay.

## Code entry points

- `crates/goose-exec/src/planner.rs` starts planning and prepares the selected tree.
- `planner/search.rs` manages the search budget, costs and memoized winners.
- `planner/properties/distribution.rs` and `planner/properties/enforcer.rs` match layouts and construct exchanges and sorts.
- `planner/aggregate.rs` and `planner/join/build_side.rs` choose aggregation and build strategies.
- `planner/join/sorted.rs` and `engine/pipeline/sorted_join_source.rs` check sorted join eligibility and open the selected source.
- `planner/cost/cardinality.rs` and `planner/cost/size.rs` estimate row counts and decoded sizes.

Read more about [cross-stage runtime filters](../blog/2026/pure-sql-runtime-filter.md).

[← 5. Two-Pass Optimizer](./optimizer.md) · [7. Morsel Execution Engine →](./execution.md)
