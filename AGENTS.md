# GooseDB engineering guidelines

Read [CONTRIBUTING.md](CONTRIBUTING.md) before planning or changing the repository. It defines the development workflow, engine constraints, testing, documentation, and PR conventions. Use [ARCHITECTURE.md](ARCHITECTURE.md) to locate the subsystem involved.

## Source, test, and snapshot layout (`cargo x policy`)

- Keep production code under `crates/<crate>/src/` and avoid single-entry nested module directories (`foo/mod.rs` with a single child file).
- Keep `src/` completely free of `.snap` files and `snapshots/` directories (mechanically enforced by `cargo x policy`).
- Place all new integration, behavior, differential, and snapshot tests under `crates/<crate>/tests/` (with snapshots under `crates/<crate>/tests/snapshots/`). Reserve inline `#[cfg(test)]` blocks in `src/` strictly for private invariants that cannot be tested through public interfaces.

## Single Source of Truth (SSOT)

Every core concept in the repository must have exactly one authoritative implementation. Do not add parallel shadow formulas, duplicate state copies, or picky fast paths that silently fall back to an inconsistent slow path:

- **Join cost model**: All join enumerators (binary, exact DP, distributed partitioned DP, IDP, hypergraph DP, and plan cost checks) must share `JoinCostModel` with real projected build-side and intermediate byte widths.
- **Table statistics**: `SnapshotStatistics` must stream-merge complete column bounds across single- and multi-manifest, partitioned, and evolved tables without arbitrarily returning empty stats on non-trivial layouts.
- **Column identity and schema lookup**: Resolve physical columns by `ColumnId` / Iceberg `field_id` rather than brittle physical-position `is_identity` checks, and rely on `Schema`'s built-in `O(1)` lookup index instead of ad-hoc linear scans over `Vec<Field>`.
- **Execution and memory**: Share one vector expression evaluation core across constant folding and batch execution, one pipeline batch coalescer, and one `MemoryPool` accounting ledger.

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
