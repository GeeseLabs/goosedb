---
title: "5. Two-Pass Optimizer & Plan Verification"
description: Why GooseDB splits logical optimization around cluster admission, how LogicalProperties and CTE sharing work, bounded-frontier join reordering, and debug-build invariant verification.
---

# 5. Two-Pass Optimizer & Plan Verification

Most query optimizers run as a single monolithic black box before the runtime ever looks at the cluster. That breaks down immediately in an engine that runs both embedded on one laptop and distributed across dozens of stateless workers:

- Before admission, the coordinator does not yet know whether a query is small enough to stay local or how many workers are available—yet it *must* simplify subqueries, prune dead columns, and deduplicate shared CTEs first so admission prices the real scan volume rather than a bloated raw AST.
- Conversely, choosing the optimal **join order** before knowing the worker count bakes in the wrong cost model: a bushy or broadcast-friendly join tree that wins over 16 workers with network shuffles can be strictly worse than a left-deep hash pipeline in shared local memory.

`goose-optimizer` resolves this tension by splitting optimization cleanly around admission into **two passes**, seeing only logical plans and `goose-ir::stats`—never touching data files or network sockets.

<ArchDiagram id="two-pass-optimizer" />

- **Pass 1 — Before routing (`optimize_pre_routing`)**: every rewrite that is unconditionally profitable regardless of topology.
- **Pass 2 — After admission (`finalize_for_topology`)**: bounded-frontier join ordering tailored to the chosen local or multi-worker topology, followed by topology-dependent cleanup.

*Admission* is the step where the coordinator decides whether a query can run now and which workers will run it (see [Ch. 11: Distributed Stages & Shuffle](./distributed.md)).

## Pass 1: Topology-Independent Rewrites (`optimize_pre_routing`)

Pass 1 normalizes the bound plan and drives a fixed-point rewrite loop—repeating until a full round changes zero nodes.

### Subquery Decorrelation & Shared-Source Window Rewrites

Correlated subqueries and single-use CTEs are normalized into relational joins and plain operators so downstream pushdown and join reordering can see the entire graph.

A frequent analytical pattern compares each row against an aggregate over the *same* table—for example, `WHERE o.amount > (SELECT AVG(amount) FROM orders o2 WHERE o2.region = o.region)`. Scanning `orders` twice doubles I/O. The optimizer detects both global and key-correlated scalar aggregates over a shared source and rewrites them into a single partitioned **`Window`** over one scan. Explicit guards preserve exact SQL semantics when inputs contain `NULL` or when a group is empty, and a synthetic **`tag_dimension`** prevents the rewrite from changing row multiplicity.

### Rule-Based Fixed Point & `LogicalProperties`

A fixed-point loop runs constant folding, filter pushdown, length-only projection pushdown (`LENGTH` / `OCTET_LENGTH` / empty-string predicates), equivalence-class reasoning, and unused-column projection pruning.

Rather than letting each rule re-walk subtrees to guess whether an expression can error or whether a column is unique, GooseDB computes one shared structure in a single pass—**`LogicalProperties`**—tracking four facts per plan node:

1. **`infallible`**: whether evaluating the node can raise a runtime error (for instance, checked integer overflow or division by zero).
2. **`UniqueKeySet`**: which column subsets are provably unique at this node.
3. **Constant columns**: columns proven constant without altering their representation.
4. **Known row ordering**: existing sort orders that survive through the node.

Rules that depend on these invariants rewrite through `rewrite_with_properties`, eliminating whole classes of unsafe pushdowns across fallible expressions.

<a id="common-table-expressions"></a>

## Common Table Expressions: Inline vs. Share

How a CTE executes is a cost and correctness decision, not a blind textual substitution. After the binder resolves lexical scopes ([Ch. 3: SQL Front End](./sql.md#common-table-expressions-in-the-binder)), Pass 1 applies four clear rules:

- **Single use → inline.** A CTE referenced once is always inlined into its consumer.
- **Pure scan/filter/project repeats → inline.** Even when referenced multiple times, a CTE whose definition contains only aliases, *total* filters (defined for every row without throwing), and projections is inlined—allowing each consumer to push down its own join filters and prune different columns independently.
- **Stateful or fallible multi-use → share (`WithCtes` + `CteRef`).** When a multi-use CTE includes an aggregate, join, limit, or fallible expression, it stays a single shared producer. Identical membership checks on the same group are deduplicated, and admission prices the shared scan **once per lexical definition** rather than multiplying it by the reference count.
- **Explicit `MATERIALIZED` → always share.** A CTE written `WITH x AS MATERIALIZED (...)` is always evaluated once and shared.

## Pass 2: Topology-Aware Join Reordering (`finalize_for_topology`)

Once admission selects either local execution or a concrete worker pool, `finalize_for_topology` runs **`JoinReorder`**:

1. **Bounded-frontier search:** enumerates connected subsets of the join graph while capping the candidate frontier so wide multi-way joins stay predictable in compile time.
2. **Shared enumeration across pools:** connected subsets are enumerated once and evaluated across single-worker and multi-worker cost models without repeating graph exploration.
3. **Post-join cleanup:** once the join tree is fixed, GooseDB re-runs join-order-dependent rewrites—fresh filter pushdown, join reductions, and final projection pruning—before handing the optimized logical plan to the physical planner.

## Statistics Without File I/O

Cardinality estimates live in shared code under **`goose-ir::stats`**, ensuring `goose-optimizer` and the [physical planner](./physical-plan.md#cardinality-and-size) never disagree on row counts. For Apache Iceberg tables, pre-prepared snapshot statistics (manifest column ranges and Puffin Theta distinct-count sketches loaded into memory by `goose-io`; see [Ch. 9: Storage](./storage.md#iceberg-planning-statistics)) feed straight into `JoinReorder` without the optimizer ever issuing an I/O call.

## Plan Verification: Catching Optimizer Bugs at the Rule That Created Them

Optimizer bugs are notoriously hard to debug if they surface ten stages later as an executor panic or wrong row count. GooseDB enforces structural soundness directly after every rewrite in debug builds:

- **`LogicalPlan::verify`** checks self-contained structural invariants: every column reference resolves against its input; every stored schema matches the schema derived from its inputs and expressions (stored fields may widen to nullable where derivation proves non-null, never the reverse); predicates are `Boolean`; join keys are comparable; set inputs and `VALUES` match their schemas; every `CteRef` points to a preceding definition in an enclosing `WithCtes`. In the `Optimized` phase, it also forbids binder-only remnants like raw subqueries or outer references.
- **`goose_optimizer::verify::verify_plan`** additionally type-checks every operator, function, aggregate, `CASE`, and cast against `goose-function` (including decimal precision and scale) and flags any column still referenced by name instead of `ColumnId`.

In **debug builds**, GooseDB verifies the bound input, re-verifies after **every single rule application that reports a change**, and verifies the final `Optimized` output. A violation immediately fails with an internal error naming the offending rule, the failing node, and the before/after plans. Hand-built test plans that intentionally start unverified bypass the checks, and tests can opt into tracking known defects with `tolerate_known_violations`. **Release builds** skip these verification passes for zero runtime overhead.

## Code Entry Points & Further Reading

- `crates/goose-optimizer/src/lib.rs`: `optimize_pre_routing` and `finalize_for_topology`.
- `crates/goose-optimizer/src/rules/`, `join_reorder/`, `subquery/`, `cte.rs`: rewrite passes, join search, decorrelation, and CTE sharing.
- `crates/goose-ir/src/properties.rs` and `crates/goose-ir/src/stats/`: `LogicalProperties` and shared cardinality derivations.
- `crates/goose-ir/src/verify.rs` and `crates/goose-optimizer/src/verify.rs`: structural and type plan verification.
- Related engineering deep-dives:
  - [Cardinality estimation: the annoying part of join ordering](../blog/2026/cardinality-estimation.md)
  - [Subtraction is harder than addition: shrinking our query compiler stack](../blog/2026/compiler-subtraction.md)
- **Previous:** [← 4. Types, Vectors & Functions](./types.md) · **Next:** [6. Physical Planning →](./physical-plan.md)
