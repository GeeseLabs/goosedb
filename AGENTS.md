# GooseDB engineering guidelines

Read [CONTRIBUTING.md](CONTRIBUTING.md) before planning or changing the repository. It defines the development workflow, engine constraints, testing, documentation, and PR conventions. Use [ARCHITECTURE.md](ARCHITECTURE.md) to locate the subsystem involved.

## Source, test, and snapshot layout (`cargo x policy`)

- Keep production code under `crates/<crate>/src/` and avoid single-entry nested module directories (`foo/mod.rs` with a single child file).
- Keep `src/` completely free of `.snap` files and `snapshots/` directories (mechanically enforced by `cargo x policy`).
- Place all new integration, behavior, differential, and snapshot tests under `crates/<crate>/tests/` (with snapshots under `crates/<crate>/tests/snapshots/`). Reserve inline `#[cfg(test)]` blocks in `src/` strictly for private invariants that cannot be tested through public interfaces.

## Rust modules and enum layout

- Keep the crate root focused on subsystem entry points and public exports. Place implementation files under the module that owns the behavior. Use `foo.rs` for the entry point and `foo/` for its children. Keep module declarations together near the top and document where to start reading a nontrivial subsystem.
- Group enum variants by responsibility or lifecycle. Keep related alternatives, request and response pairs, and variants of the same operation adjacent. For example, keep `Sort`, `TopN` and `Limit` together in `PhysicalPlan`. Insert new variants into the matching group when order permits.
- Separate groups with **one blank line**. Keep a small, cohesive enum compact. Use a short `//` heading only when the group boundary needs explanation. Keep each variant's documentation and attributes attached to it. Apply the same grouping to fields of large struct variants and to macro inputs that generate enums.
- Use the same group order in corresponding enums, such as pipeline sink descriptions and per-driver sink states. Keep exhaustive matches in that order when it helps comparison and preserves match precedence.
- Check for order-sensitive uses before moving variants or fields. Keep declaration order fixed when it determines wire or archive tags (including `rkyv`), ABI layout, externally used discriminants, bit positions, table indices or derived ordering. Use spacing and comments in those enums. Treat intentional changes to these contracts as separate compatibility changes with tests.
- After moving modules, update source links and path-based policy checks without widening their allowances. After formatting, check both the default library (`cargo check -p <crate> --lib`) and its feature-gated exports (`cargo check -p <crate> --all-targets --all-features`). Workspace tests can enable `test-utils` and hide missing imports in a default build.

## Thread-local and process-global state discipline (`cargo x policy`)

- **`thread_local!` is strictly for performance optimization**: allowed only for reusable thread-local scratch buffers, slab/quota batching caches, or lock-free hot counters. Clearing or disabling any `thread_local!` must never alter query results, host/tenant/auth isolation, deadlines, cancellation, catalog visibility, or error classification. Do not introduce `tokio::task_local!` for runtime state; existing state-carrying `thread_local!` and `task_local!` sites are ratcheted down toward zero in `xtask/src/policy/allowlists.rs`.
- **Process-global statics (`static`, `OnceLock`, `LazyLock`) are strictly for immutable static facts**: allowed only for read-only hardware/container capability probes (CPU count, SIMD tier, OS page size, cgroup limits, kernel feature probes), immutable builtin lookup tables, allocator hooks, or unobservable monotonic opaque ID counters. Never store live runtime resources (thread pools, I/O runtimes, caches, spill governors, connection pools, mutable metrics, or `GlobalContext::global()`/`TypeId` dynamic extension bags) in process globals; derive and pass runtime, instance, session, and per-query state explicitly down the call tree.

## Single Source of Truth (SSOT)

Every core concept in the repository must have exactly one authoritative implementation. Do not add parallel shadow formulas, duplicate state copies, or picky fast paths that silently fall back to an inconsistent slow path:

- **Join cost model and `PlanMemo` / `CostProfile`**: All join enumerators (binary, exact DP, distributed partitioned DP, IDP, hypergraph DP, and plan cost checks) and cardinality/NDV estimators must converge onto `PlanMemo`, `JoinCostModel`, and a single shared `CostProfile` with real projected build-side and intermediate byte widths.
- **Table statistics**: `SnapshotStatistics` must stream-merge complete column bounds across single- and multi-manifest, partitioned, and evolved tables without arbitrarily returning empty stats on non-trivial layouts.
- **Column identity and schema lookup**: Resolve physical columns by `ColumnId` / Iceberg `field_id` rather than brittle physical-position `is_identity` checks, and rely on `Schema`'s built-in `O(1)` lookup index instead of ad-hoc linear scans over `Vec<Field>`.
- **Dual-regime expression evaluation**: Share one scalar/cast/overflow/decimal/three-valued-logic semantic core in `goose-function` across constant folding, statistics evaluation, and batch execution. In `expr_compile`, dispatch adaptively between vectorized kernels (preserving the clean `primitives/lane_ir` 64-lane register-fusion boundary for vectorization-friendly subtrees) and zero-heap borrowed active-row evaluation for vectorization-unfriendly subtrees (deep `CASE`, short-circuiting branches, sparse active masks, recursive `Variant`, and complex variable-length strings).
- **Execution data structures**: Converge hash aggregation, hash join, window, and set operators onto a single shared key packer, row store / tuple arena, open-addressing hash table, pipeline batch coalescer, and `MemoryPool` accounting ledger rather than duplicating operator-local variants.
- **Host ceiling vs. memory pressure**: A host or `ContainerMemory` ceiling is not memory pressure. Operators must buffer in RAM against `MemoryPool` reservations and spill only under actual reservation pressure, never on unconditional `is_bounded()` checks or zero-byte soft-limit shortcuts.

## Optimizer debugging and PR requirements

- When investigating any optimizer bug, missed rewrite, plan regression, or verification error, run `cargo x trace-opt "<SQL>"` first (with `--facts`, `--all-passes`, `--why-not <rule|all>`, and `--verify`) to pinpoint the first diverging pass before editing code.
- Every optimizer PR must include both a **positive** transform-trace snapshot (showing the rule firing with `initial -> [pass + facts] -> final`) and a **negative** guard trace snapshot (showing the rule staying unchanged under a safety guard with `--all-passes` / `--why-not`) under `crates/goose-optimizer/tests/`.

## Two-stage negative-path testing and test consolidation

Every feature or bug-fix PR follows a two-stage testing discipline:

1. **Stage 1 — Recursive boundary closure (during development)**:
   - Actively probe and fix negative and boundary failure modes for the touched subsystem until a full pass turns up no new real corner cases.
   - Check the applicable failure surfaces: tight memory budgets and failed `MemoryReservation::try_grow` / `try_resize` rollbacks (never silently drop reservation results via `let _ =`, bare `.ok();`, `.unwrap_or(())`/`.unwrap_or_default()`, or `drop(...)` — enforced by `cargo x policy`), truncated or corrupted streams and mid-stream I/O errors, cancellation / `SIGTERM` graceful drain / peer disconnect, stale-owner or terminal-state fencing, extreme scalar values (`> 2^53` integers, `±0.0`, `NaN`, `±inf`, `i64::MIN`, empty strings, all-`NULL` batches), and cross-catalog / workspace context switches.
2. **Stage 2 — Pre-merge test ablation and consolidation**:
   - Before opening or merging the PR, ablate redundant one-off point tests and consolidate them into compact, fast **property tests** (deterministic generator + reference model/invariant check) or **compressed threshold / fault-injection matrices** (reusing `goose_test_kit::fault` / `goose_test_utils::fault` primitives such as `TruncatingReader` and `FailAfterNBytes`).
   - `goose_test_kit::fault` is available without dev-dependency cycles across the workspace (`goose-io`, `goose-dataframe`, and higher layers); `FailAfterNBytes` and `tight_memory_pool` live under `goose_exec::test_utils::fault` and are re-exported by `goose_test_utils::fault` under `test-utils`.
   - `cargo x policy` locks the `MemoryReservation` discard allowlist at 0 and rejects new wall-clock `thread::sleep` / `tokio::time::sleep` calls in `crates/*/tests/`. Synchronize on barriers, channels, notifications, or a virtual clock so suites stay fast and deterministic; only a test of a real timeout or process lifecycle may raise its count in `TEST_WALL_CLOCK_SLEEP_ALLOWLIST`.
   - Keep the committed suite lean and fast while ensuring every retained case still fails loudly if the underlying fix is reverted.

Update the contributor guide when the workflow changes. Run its applicable verification commands before handing off a change.
