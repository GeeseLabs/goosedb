---
title: "Subtraction is harder than addition: shrinking our query compiler stack"
date: 2026-12-18
order: 11
author: [goosedb-team]
hideAuthor: true
editorial: true
readingTime: "12 min read"
tags: [optimizer, engineering, performance]
summary: "Over one week we cut 12 IR variants (LogicalPlan 21 to 13, Expr 22 to 18), enforced zero data-file I/O during planning, drove optimizer non-convergence on a 2,500-seed metamorphic fuzzer to zero, rebuilt the physical search on a shared PlanMemo with an empirically calibrated CostProfile, and wired kill switches onto all 36 specialized execution fast paths — deleting three, then quietly bringing two back."
translation: /zh/blog/2026/compiler-subtraction
outline: [2, 3]
aside: true
sidebar: false
prev:
  text: "Zero C++ changed: building a three-tier cross-stage runtime filter in pure SQL on duckdb-scales-zero"
  link: /blog/2026/pure-sql-runtime-filter
next:
  text: "Memory safety by proof, not cardinality guesses"
  link: /blog/2026/memory-safety-by-proof
---

This week we stopped adding new operators to GooseDB and spent the whole stretch taking things out instead. We trimmed `LogicalPlan` from 21 variants down to 13, cut `Expr` from 22 down to 18, removed online data-file sampling from the planner, wired kill switches onto every specialized fast path in the execution engine, and deleted three fast paths that failed to clear a 5% bar — only to bring two of them back two days later in a cleaner shape. **Adding a shortcut is easy; shrinking a compiler is hard.**

Most query engines put on weight the same way. On day one you add a dedicated node for `DISTINCT`; on day two you add another for `TOP N`; on day three you write a custom hash-probe loop to shave a few milliseconds off one benchmark query. Each addition looks nearly free on the afternoon it lands. Six months later, every new optimizer rule has to handle twenty-odd plan variants, column lookups still carry a legacy fallback by name alongside numeric IDs, and the logical optimizer and physical planner recompute stats and guess costs on their own because nobody wants to touch the older half of the pipeline. This post walks through what happened when we took a sieve to the whole compiler stack — IR, logical optimizer, physical search, cost model, and execution fast paths — where subtraction paid off right away, and where one cut nearly threw away something we actually needed.

## Leaving syntax sugar at the door: 21 logical nodes down to 13

When you're building a SQL engine fast, the easiest habit is letting the IR mirror SQL syntax. SQL has `SELECT DISTINCT`, so the IR gets a `Distinct` node. SQL has `ORDER BY ... LIMIT`, so it gets `TopN`. Set operations get `SetOperation`, `ROLLUP` and `UNPIVOT` get `Expand`, subquery aliases and `AS` get `SubqueryAlias` and `Expr::Alias`, and even side-effecting writes (`INSERT`, `COPY`, `CREATE TABLE AS`) end up inside `LogicalPlan::Sink`.

You pay for that shortcut on every pass that follows. Each extra node means one more branch to maintain across property derivation, predicate pushdown, column pruning, equivalence propagation, CTE sharing, and physical lowering. Miss one branch in one rule and you either miss an optimization or quietly return the wrong rows. Worse, most of those "special" nodes aren't new concepts in relational algebra at all.

So we trimmed `LogicalPlan` and `Expr` down to a minimal orthogonal core, and deleted the old name-based column fallback altogether. Every column reference now runs on single-track SSA `ColumnId`s, and even when the same CTE is referenced twice in one query, each reference gets its own fresh set of column IDs so sibling consumers can't cross-contaminate each other's predicates or nullability facts.

<CompilerIrShrinkWidget>
Figure 1 · IR subtraction and the shared-PlanMemo, zero-I/O compiler pipeline. Switch tabs to inspect every removed LogicalPlan (21 → 13) and Expr (22 → 18) variant alongside the four-stage pipeline.
</CompilerIrShrinkWidget>

| IR layer | Before | After | Removed variants and where they went |
| --- | ---: | ---: | --- |
| `LogicalPlan` | 21 | 13 | Dropped `SubqueryAlias` (qualifiers live on `Schema`), `EmptyRelation` (0-row `Values`), `TopN` (`Limit(Sort)`), `Distinct` (zero-aggregate `Aggregate`), `Sink` (lifted to the statement layer so `LogicalPlan` stays purely relational), `AsofJoin` (merged into `Join` via a tagged kind), `SetOperation` (`INTERSECT`/`EXCEPT` lowered to null-safe semi/anti joins, leaving `Union` strictly `ALL`-only), and `Expand` (`ROLLUP`/`CUBE` moved into `Aggregate` grouping sets; `UNPIVOT` lowered during binding) |
| `Expr` | 22 | 18 | Dropped `Alias` (output names live solely on `Schema`), `Wildcard` (`COUNT(*)` handled directly during binding), plus `Grouping` and `WindowFunction` (kept strictly inside the SQL binder) |

Along the way we also cleaned up `Join` itself. Join predicates used to be split across two fields — a list of equi-join key pairs and a residual filter — which meant rules had to keep both halves in sync as they rewrote expressions. Now `Join` holds a single `condition`, with 3-valued `IN` mark equality separated cleanly under its own join kind, and a shared prefix-safe splitter extracts executable equi-keys on demand.

The nice part about deleting redundant IR nodes is that existing rules start firing in places they used to miss, without writing new optimization code. Lowering non-empty `SELECT DISTINCT` to an `Aggregate` with an empty aggregate list automatically turned on semi-join pruning and projection merging that already existed for `Aggregate`, dropping 9 redundant projections each from TPC-DS Q38 and Q87 for free. There's one textbook edge case to watch: a `SELECT DISTINCT` over a zero-column schema must lower to `Limit(1)` instead of a scalar `Aggregate`, otherwise an empty zero-column input would turn into one fabricated row.

Removing `Expr::Alias` even caught a bug that had been hiding in plain sight. Across the codebase we deleted more than seventy defensive unalias checks. One infallibility check had missed unwrapping an alias around `COUNT(*) AS cnt`, so aliased `COUNT(*)` aggregates were quietly marked fallible; once the wrapper variant no longer existed, the bug vanished along with the seventy workarounds. Dropping the redundant output-name field from `WindowExpr` killed another hack too — a normalization pass that used to overwrite window output names with `"0"`, `"1"`, and so on just to make structural equality work.

## Twenty-odd rules in one pipeline love fighting each other

Once the IR is small, the harder optimizer bugs stop hiding behind boilerplate. Hand-written unit tests are good at checking whether a single rule fires on a clean input, yet once twenty-odd rules run together in a multi-stage pipeline, two subtler problems take over: downstream rules fail to recognize `1 = a` as the same predicate as `a = 1`, or rule A pushes a node down only for rule B to pull it straight back up until the driver hits its round cap.

We locked this down with three checks. First, canonicalization became an explicit `Canonicalize` pass paired with a standalone verifier: literals move to the right of comparisons, `AND`/`OR` chains flatten and sort deterministically by column identity while stopping at fallible short-circuit barriers, floating-point re-association stays off-limits so `-0.0` and `NaN` bit patterns stay intact, and integer folding like `(a + 2) + 3` only fires when logical properties prove no overflow is possible. Debug builds run the verifier after every rule that modifies a plan, and all 22 registered rules carry merged SQL-plus-plan snapshots (over 140 cases) enforced with three-way semantic parity — a row-by-row reference interpreter, rule enabled, and rule disabled — plus strict single-pass idempotence, meaning running the optimizer a second time on its own output must return the exact same tree.

Hand-written cases still won't catch every interaction between stages, so we added a deterministic, seeded SQL metamorphic fuzzer. It generates nine query families over five nasty fixture tables packed with `NULL`, `-0.0`, `+0.0`, `NaN`, infinities, empty inputs, and guarded division-by-zero barriers. For every seed it checks five arms against each other: the unoptimized reference interpreter, full optimization plus idempotence, random rule-ablation subsets, semantically equivalent SQL rewrites (such as switching `AS` to `AS MATERIALIZED` or wrapping predicates in 3-valued tautologies), and 1-driver versus 4-driver parallel execution.

The fuzzer paid for itself almost immediately by exposing real ping-pong loops across stages. Join reductions and final projection pruning were pulling and pushing the same bare-column projection over semi-joins, while join reordering and predicate pushdown disagreed on where two-sided `OR` predicates belonged on inner joins — one stuffed them into the join condition, the other lifted them back into a `Filter`. Fixing those handoffs and wrapping the stages in a budgeted fixpoint loop brought a 2,500-seed deep soak down to zero non-fixpoint plans and zero semantic mismatches. While we were in projection pruning, letting it narrow filtered join inputs before joins and exchanges also cut 7 shuffles across TPC-H SF1 and 43 net shuffles across TPC-DS SF1.

With convergence sorted out, compile time became the next bottleneck. While adding a bounded functional-dependency lattice (up to 32 dependencies per node, letting `GROUP BY k, k + 1` shrink its unique key down to `[k]`), we spotted an exponential trap in property derivation: on a 20-layer diamond CTE, traversing a branch removed the CTE from the cache, turning derivation into O(2^20) work. Switching to a scoped cache with an explicit cycle guard dropped visits on that 20-layer diamond below 120.

On top of that, we added a lightweight bottom-up subtree interner and scoped `PlanMemo` in the IR layer. Equivalent subtrees get compact 32-bit IDs, and proven logical properties live in a separate table from heuristic row estimates so cardinality guesses can never leak into soundness proofs. With the optimizer wired onto `PlanMemo`, five-run medians on a release build (4-worker configuration) moved like this:

<CompilerMemoBenchWidget>
Figure 2 · PlanMemo compile-time speedup and heap allocation reduction (release build, 4-worker configuration, median of 5 runs). Toggle between per-rule latency on TPC-DS 99Q and suite totals including 20-layer diamond CTEs.
</CompilerMemoBenchWidget>

| Compile workload (release, 4 workers) | Before | After | Change |
| --- | ---: | ---: | --- |
| TPC-DS 99 queries, total compile time | 949.99 ms | **728.48 ms** | **-23.3% (1.30×)** |
| TPC-DS per-query p95 | 33.58 ms | 21.68 ms | -35.4% |
| TPC-DS slowest query (Q64) | 67.1 ms | 36.5 ms | -45.6% |
| TPC-DS heap allocations / bytes | 12.50M / 1,244.17 MiB | 8.40M / 814.92 MiB | -32.8% / -34.5% |
| 20-layer diamond `UNION ALL` CTE | 6.41 ms (13.38 MiB) | 3.25 ms (4.74 MiB) | -49.2% (-64.6% bytes) |
| 20-layer diamond `JOIN` CTE | 5.46 ms (10.91 MiB) | 3.13 ms (5.12 MiB) | -42.7% (-53.1% bytes) |

The cache hit rates explain where the time went: across TPC-DS's 99 queries, subtree interning hit 84.7% of the time (101,603 hits against 18,380 misses) and logical properties hit 68.9% (27,587 hits against 12,450 misses). A single compile pass over the suite dropped 4.10 million heap allocations and 429.25 MiB of churn.

## Not a single data byte during planning, and one unified physical search

With the logical side cleaned up, we turned to the physical planner. Two old habits had been bothering us there. Estimating correlated filter selectivity could quietly read underlying data files mid-planning whenever online micro-sampling was enabled, and the physical planner threw away everything the logical optimizer had already derived, walking the tree again from scratch while relying on scattered pre-search heuristics to guess broadcast sides and shared CTE placement.

We killed the hidden storage reads first. Planning a query or running `EXPLAIN` against Parquet, `.goose`, or Iceberg should never touch a single byte of a data file — otherwise an object-store hiccup stalls `EXPLAIN` itself. Every table source now computes a zero-I/O statistics version fingerprint from resident metadata, file sizes, and snapshot IDs, while correlated filter sampling moved into an explicit offline cache checked against that fingerprint. On a cache miss or table update, planning falls back silently to resident metadata with zero I/O. To keep storage reads from sneaking back in later, integration tests wrap a simulated object store in a counting spy and assert strictly 0 data-file GETs and 0 data-file bytes across logical optimization, 1/4/16-worker physical planning, and `EXPLAIN`.

Next, we passed the warm `PlanMemo` straight from the logical optimizer into the physical planner with zero copies. In a 4-worker debug profile over TPC-DS's 99 queries, the physical planner hit 100% on subtree interning (203,117 hits, 0 misses) and 97.9% on logical properties (9,442 hits, 203 misses). Those passthrough hit rates were measured on an unoptimized debug build — great for verifying reuse structure, though absolute compile times belong to the release numbers above.

With a shared memo in place, we replaced the old guess-first heuristics with a single top-down branch-and-bound search keyed by a compact 16-byte state ID. That let us drop the old 128-node caching cutoff and delete roughly 500 lines of pre-search CTE routing heuristics, pulling three decisions into one cumulative cost comparison:

1. A linear column-demand pre-pass computes the exact post-pruning width each subtree actually sends upward, so join outputs, broadcasts, and shuffles are priced on demanded columns instead of raw `left + right` schemas.
2. Physical distribution properties are keyed by `ColumnId` and consult logical equivalences and functional-dependency closures directly — if an input is partitioned on `order_id` and logical properties prove `order_id -> cust_id`, aggregating on `cust_id` skips the shuffle.
3. Shared CTEs no longer rely on one-off placement guesses; the search compares natural materialize-then-shuffle, shared broadcast, and up to three consumer hash partitionings by real total cost (`definition + all consumers`).

Across the suite, TPC-H's 22 queries showed zero regressions while nearly twenty complex TPC-DS distributed plans got measurably cleaner. Q14 reused shared broadcast CTEs through projections and eliminated 12 duplicate broadcast exchanges; Q31 pre-partitioned two shared CTEs on the county key and removed shuffles across five downstream joins; Q33 collapsed five two-phase aggregates into single-stage zero-exchange aggregates; and Q96 used the at-most-one-row property to drop a redundant sort sitting above a global `COUNT(*)`.

## Stop guessing cost weights — measure your own operators

A clean search engine still picks bad plans if the cost multipliers inside it are guesses. Rules of thumb like "sort is 5× scan, hash build is 4× probe" drift fast once you're running on a vectorized Rust engine.

We wrote a reproducible release microbenchmark on GooseDB's own physical operators using 1M-row (22.89 MiB) and 500K-row (11.44 MiB) `Int64` tables, a 4-worker in-process cluster, and a 4 MiB disk-spill pool. Every measured operator rate was converted into deterministic fixed-point integer milli-units (`1,000` equals `1.00×` baseline scan work per byte, computed in `u128` so cross-platform float rounding never jitters plan choices).

<CompilerCostProfileWidget>
Figure 3 · Empirically calibrated CostProfile operator scale (baseline scan 262.7 µs/MiB = 1.00×). Dashed overlays mark 1-driver raw measurements before multi-driver damping; hover or click any row for details.
</CompilerCostProfileWidget>

| Operator / dimension | Measured release rate or factor | Default `CostProfile` | Notes |
| --- | ---: | ---: | --- |
| Baseline scan (1M rows) | 262.7 µs/MiB | 1.00× | Reference line (6.01 ms / 22.89 MiB) |
| Filter / Project incremental | 49.6 µs/MiB | 0.20× | Measured ~0.19×, rounded to 0.20× |
| HashJoin probe / build | 1-driver build 3,882.9 µs/MiB | 0.40× probe / 8.00× build | 1-driver build is ~14.8×, damped to 8.00× for parallel multi-driver builds |
| HashAgg input / high-NDV state | Input 179.4 / state 6,445.7 µs/MiB | 0.70× input / 12.00× state | 250K-group state is ~24.5×, damped to 12.00× for parallel agg |
| `TopN(100)` vs full `Sort` | 325.7 vs 3,416.9 µs/MiB | 1.25× vs 13.00× | Measured 10.49× gap; previously priced together |
| `Window` | 6,493.9 µs/MiB | 24.00× | Measured ~24.7×, far heavier than plain sort |
| Exchange framing floor (4 workers) | ~366 µs / extra worker | 64 KiB / worker | Prevents over-splitting tiny stages |
| Broadcast N-copy build amp | 485 µs/MiB vs 976 µs/MiB on 10 Gbps | 0.50× extra wire byte | 8-core build time is roughly half of 10 Gbps wire time |
| Disk spill slowdown (4 MiB pool) | Sort 2.74×, HashAgg 4.22× | 3.50× | Applied when estimated state exceeds half the memory limit |

Two numbers jump right off the table: bounded `TopN` and full `Sort` sit 10.49× apart in practice (`3,416.9 / 325.7`), and high-cardinality hash-aggregate state costs an order of magnitude more per byte than scanning. Two caveats belong right next to the table too. We intentionally damped single-driver hash build (`3,882.9 / 262.7 ≈ 14.8×`) and high-NDV aggregate state (`6,445.7 / 262.7 ≈ 24.5×`) down to `8.00×` and `12.00×` to reflect multi-driver parallel execution, and `CostProfile` is a static calibrated default (overridable in config) with no online feedback loop. Wired into the planner, it produced zero plan regressions across TPC-H, TPC-DS, and our 20-query analytic suite while letting custom hardware override weights without touching planner code.

## Kill switches on 36 fast paths: cutting three, then bringing two back

If the story stopped there, it would read a bit too much like a clean victory lap. The real lesson of the week came at the end, when we turned the same skepticism onto specialized fast paths inside the execution engine.

Vectorized engines grow specialized aggregation and join paths like barnacles. We inventoried every live optional fast path in execution — 36 in all — and put a bitmask kill switch plus an atomic hit counter on each one, checked only at selection boundaries so hot loops pay nothing. Then we set one plain rule: if turning a fast path off on fixed hardware doesn't slow relevant TPC-H or TPC-DS queries by at least 5%, it hasn't earned its maintenance cost.

Running the full ablation matrix on a Ryzen 9 5900X (8 threads, release build) over TPC-H SF5 (22 queries) and TPC-DS SF5 (98 queries) with full row-checksum checks produced zero mismatches and split the 36 paths into three groups.

Twenty-five paths clearly earned their keep, some by staggering margins. Eager pre-aggregation below inner joins cost +50.1% on TPC-H Q10 and +673.4% across 25 TPC-DS queries when switched off (Q22 alone slowed by 12,411.8%). Witness semi/anti joins were worth +128.1% on Q21 and +227.8% across two TPC-DS queries. Skipping final hash aggregation on proven-unique keys saved +98.4% across six TPC-DS queries, and keeping compact integer build keys in a direct lookup array saved +7.6% on 13 TPC-H queries and +8.7% on 80 TPC-DS queries.

Seven paths never fired on local SF5 Parquet: three distributed-only paths, two native `.goose` scan paths, and two that only trigger under tight memory limits or storage-proved min/max endpoints. Because we hadn't measured the regimes they were built for, we left all seven alone.

That left four paths sitting below 5% on both suite totals: inline short-string hash aggregation (+2.3% TPC-H, -3.7% TPC-DS), the specialized direct unique-key join probe loop (-0.4% / -0.4%), the 64-row three-stage block join probe (-6.1% / -0.0%), and sharded multi-driver hash build (-2.8% / -0.9%). We spared sharded build because 8-thread SF5 isn't where 16-thread SF100 atomic contention shows up. The other three we deleted outright, cutting 732 net lines of code.

The interleaved A/B/A/B regression run right after looked almost too good: TPC-H SF5 total actually dropped from 2,479.20 ms to 2,391.84 ms (-3.52%, geomean -2.81%), while TPC-DS SF5 total nudged up by just +2.23% (6,707.94 to 6,857.28 ms, geomean +0.51%, or -0.07% on the mean of medians). Looking at the summary table alone, we looked seven hundred lines lighter for free.

The twist showed up as soon as we opened the per-query breakdown. **Suite totals and geomeans had hidden real tail regressions on large hash tables.** On TPC-DS SF5, Q38, Q87, Q11, and Q78 all slowed noticeably — once the direct unique-key probe and 64-row split-phase block probe were gone, probing builds with at least 131,072 buckets fell back to a plain loop that couldn't overlap L3 and DRAM cache misses for memory-level parallelism. Better yet, digging through that same profile surfaced an unrelated bug in group-dictionary encoding: single-phase pre-aggregations were overestimating incoming probe rows and encoding 277K-row dimension builds for tiny probes.

<CompilerAblationWidget>
Figure 4 · The geomean trap and 36 fast-path ablation triage. Default view contrasts the harmless-looking +0.51% suite geomean against per-query tail recoveries; switch tabs for the full 36-path breakdown and top winners.
</CompilerAblationWidget>

So we settled on an unglamorous, honest compromise. The inline short-string aggregate really wasn't pulling its weight and stayed buried. The two join probes came back in a streamlined form — factoring out their shared block-gather stage to drop the old boilerplate — alongside the group-dictionary fix. Re-running three interleaved A/B rounds (noting that this build includes both the restored streamlined probes and the group-dictionary fix, measured against the post-`PlanMemo` baseline rather than the earlier pre-deletion binary) pulled TPC-H SF5 down from 2,378.71 ms to 2,319.34 ms (-59.37 ms, -2.50%) and TPC-DS SF5 from 7,211.98 ms to 6,901.93 ms (roughly -310 ms, -4.30%). Looking at those tail queries directly, Q38 dropped from 158.49 ms to 113.98 ms (-28.1%), Q87 dropped from 158.04 ms to 114.52 ms (-27.5%), Q11 fell 16.2%, and Q78 fell 13.9%.

It felt like a detour for an afternoon, yet the detour was the point. Without the ablation switches, we'd never know which 25 of those 36 paths were carrying real weight and which one was dead baggage; and without checking per-query tails behind a harmless-looking +0.51% geomean, we would have quietly shipped a 28% regression on two queries.

---

Cleaning up an IR and a fast-path table feels a lot like sorting out a workbench drawer. You never notice how many odd-sized wrenches you've tossed in until the drawer refuses to shut and you have to dump the whole thing on the bench and test each piece. Emptying the drawer finally gets rid of the rusted clutter — and every now and then you accidentally toss the one bent wrench that actually reaches the rear bolt, and only realize it when you try every bolt one by one instead of averaging the toolbox.

To be honest, getting the drawer to close is only the end of this round of subtraction, not the end of the compiler work. While the ledger is clean, it's worth putting the gaps this rewrite didn't solve right out on the table.

The most obvious gap is that our heuristic choices still need work. Rule ordering across the three-stage logical pipeline, deciding whether to inline or keep a CTE, benefit thresholds for eager pre-aggregation, and choosing among subquery decorrelation rewrites still lean heavily on fixed stage boundaries and hand-tuned cutoffs. Even on the physical side, our freshly calibrated `CostProfile` is still a static weight table. When a query hits strongly correlated columns, heavy skew, or cardinality drift several joins up the tree, local runtime adaptation can soften part of the hit, yet the planner itself still has no cardinality feedback loop across runs — if compile time picks the wrong overall shape, the execution engine still has to grind through the whole tree.

Digging one layer deeper, our search space is still far from complete. Today's `PlanMemo` interns subtrees and caches properties, and the branch-and-bound physical planner picks distributions, broadcasts, and shared CTE layouts over a logical tree whose shape is already locked in, rather than searching across equivalence classes. A wall still sits between logical rewrites and physical cost: reordering across outer- and semi-join boundaries outside inner-join islands, pushing aggregates down versus pulling them up, trading CTE inlining against distributed materialization, and competing subquery decorrelation shapes are all committed destructively in place during logical passes instead of competing side by side with physical distribution in one cost space. Even inside the current search, capping shared CTE candidates at three consumer hash keys and the functional-dependency lattice at 32 entries are conservative ceilings that heavier analytical workloads will eventually hit. Tearing down that wall and pushing both our heuristics and our search space further — without blowing up compile latency — is what the next few rounds of optimizer work are really about.

Meanwhile, two pieces of verification work from this week are still on the docket. Those seven unmeasured distributed, native-format, and spill fast paths — plus sharded hash build at SF100 and 16 threads — still need dedicated ablation runs on real multi-node clusters. Catching slow shapes by eyeballing individual query tails is still too reactive as well; next we're turning one-sided equivalence misses, sibling-operator imbalance, and dropped parallelism into property-based microbenchmarks so the engine flags slow paths on its own.

<p class="blog-foot">Execution ablation and regression runs used release builds with thin LTO on one 16-thread Linux x86_64 host (AMD Ryzen 9 5900X), running TPC-H SF5 (22 queries) and TPC-DS SF5 (98 queries) Parquet at 8 threads with interleaved A/B pairs and exact row-checksum verification. Compile-time benchmarks ran TPC-DS 99 queries and 20-layer diamond CTEs on a release build configured for 4 workers (median of 5 runs after warmup), with heap allocations counted over a single full optimization pass via a system allocator wrapper. Operator cost weights were calibrated in release mode on 1M- and 500K-row synthetic Int64 tables, a 4-worker in-process cluster, and a 4 MiB disk-spill pool. Warm PlanMemo passthrough hit rates into the physical planner were measured on a debug build and characterize cache reuse rather than release wall-clock latency.</p>
