---
title: "2. Crate Boundaries & Dependency Discipline"
description: Why GooseDB splits into zero-I/O core crates and edge crates, how cargo x lint enforces exact dependency allowlists, and how GlobalContext isolates host access.
---

# 2. Crate Boundaries & Dependency Discipline

Architectural diagrams rot quickly if they live only in documentation. In a large Rust workspace, a single convenient `use tokio::...` or `std::env::var` inside a planner or operator quietly couples execution logic to the host OS, makes deterministic unit tests impossible, and bloats compile times across the whole tree.

GooseDB treats its crate graph as an **executable invariant**. The workspace splits into 14 crates plus the `xtask` build helper, and `cargo x lint` (`xtask/src/policy.rs`) fails CI whenever any crate crosses a forbidden dependency wall, reads the host directly outside the designated boundary, or violates library error-handling rules.

The minimum supported Rust version is **1.98** (`rust-version` in the workspace `Cargo.toml`).

<ArchDiagram id="crate-boundaries" />

## The Core Design Bet: One No-I/O Wall

Look at the red boundary line in the diagram above. Every crate below that line—`goose-ir`, `goose-vector`, `goose-function`, `goose-optimizer`, and `goose-exec`—is **strictly synchronous and free of I/O**.

Why pay the boilerplate cost of defining storage traits in `goose-vector` and wiring them at the edge in `goose-dataframe`?

1. **Deterministic testing without mocks or sockets.** Because `goose-optimizer` and `goose-exec` cannot import `tokio`, `opendal`, or `std::time::Instant`, tests can feed in-memory table sources, deterministic clocks, and tight synthetic memory pools and reproduce race or spill bugs identically on every machine.
2. **One engine, many surfaces.** Whether a query starts in `pygoose`, C11 `goose.h`, `goose sql`, or a distributed HTTP coordinator (`goose-control`), it executes the exact same `goose-sql → goose-optimizer → goose-exec` core.
3. **Compile-time and binary-size containment.** Changes to HTTP routing, Parquet decoding, or OpenDAL transports do not trigger recompilation of the optimizer or execution kernels; `goose-cli` never pulls Arrow or Parquet crates directly.

## How Policy Enforcement Works

`cargo x lint` checks two invariants across the workspace:

- **Workspace inheritance**: every member crate inherits dependency versions and sources from the root `Cargo.toml` so no two crates silently link competing versions of the same dependency.
- **Exact allowlists vs. forbidden lists**: for the nine core and library crates, `xtask/src/policy.rs` maintains an **exact allowlist** of normal dependencies—adding or removing even a single crate fails `cargo x lint` until the architectural change is explicitly reviewed and added to the policy table. Edge crates (`goose-parquet`, `goose-io`, `goose-cli`) are guarded by forbidden lists, while test/benchmark crates (`goose-test-utils`, `goose-bench`, `goose-test-s3`) remain unchecked for development convenience.

## Dependency Matrix

| Crate | Allowed normal dependencies | Rule kind |
| --- | --- | --- |
| `goose-ir` | `hashcrew`, `stacksafe` | Exact |
| `goose-vector` | `goose-ir`, `exn`, `macroweave` | Exact |
| `goose-function` | `goose-ir`, `goose-vector`, `exn`, `regex`, `stacksafe` | Exact |
| `goose-optimizer` | `goose-function`, `goose-ir`, `goose-vector`, `stacksafe` | Exact |
| `goose-sql` | `goose-function`, `goose-ir`, `exn`, `nom`, `nom-rule`, `stacksafe` | Exact |
| `goose-exec` | `goose-function`, `goose-ir`, `goose-vector`, `crossbeam-deque`, `datasketches`, `exn`, `fastant`, `parking_lot`, `stacksafe` | Exact |
| `goose-dataframe` | `goose-exec`, `goose-function`, `goose-io`, `goose-ir`, `goose-optimizer`, `goose-sql`, `goose-vector`, `exn`, `parking_lot`, `tikv-jemallocator` | Exact |
| `goose-control` | `asyncband`, `blake3`, `goose-dataframe`, `goose-exec`, `goose-io`, `goose-ir`, `goose-optimizer`, `goose-sql`, `goose-vector`, `bytes`, `exn`, `fastant`, `fastrace`, `libc`, `log`, `parking_lot`, `serde`, `serde_json`, `tokio` | Exact |
| `goose-format` | `bytes`, `crc32fast`, `exn`, `goose-function`, `goose-ir`, `goose-vector`, `lz4_flex`, `rkyv`, `zstd` | Exact |
| `goose-parquet` | Synchronous Parquet and Arrow decoding, core data crates and page codecs | Forbidden list |
| `goose-io` | Any, except the crates listed under "Forbidden dependencies" | Forbidden list |
| `goose-cli` | Any, except the crates listed under "Forbidden dependencies" | Forbidden list |
| `goose-test-utils` | Workspace crates plus `exn`, `stacksafe` and `tempfile` | Not checked |
| `goose-bench` | Workspace crates plus `exn`, `fastant`, `parking_lot`, `serde` and `serde_json` | Not checked |
| `goose-test-s3` | Dev-dependencies only | Not checked |

## Forbidden Dependencies and Why Each Wall Exists

**I/O-only crates (confined to `goose-io`).** Compression codecs, caching, and remote object transports must not leak across the workspace. Only `goose-io` may depend on these 11 crates (with narrow codec exceptions: `goose-format` uses `crc32fast`, `lz4_flex`, and `zstd` for native `.goose` pages; `goose-parquet` uses `snap` and `zstd` for Parquet pages):

- `arrow-ipc`
- `cache2`, `crc32fast`
- `flate2`, `lz4_flex`
- `opendal`, `opendal-http-transport-reqwest`
- `roaring`, `snap`
- `zstd`

**Five core crates (`goose-ir`, `goose-vector`, `goose-function`, `goose-optimizer`, `goose-exec`).** In addition to all I/O-only crates, the core may never depend on:

- `goose-io`, `goose-format`, `goose-parquet`
- `tokio`, `serde`
- `arrow-array`, `arrow-buffer`, `arrow-schema`, `parquet`

**Format crates (`goose-format`, `goose-parquet`).** Both are strictly synchronous single-file codec crates: they exclude storage and network clients, async runtimes, Iceberg, and every crate above `goose-vector`/`goose-function`. `goose-format` additionally excludes Parquet and Arrow.

**Storage edge (`goose-io`).** `goose-io` may depend on the three data-vocabulary crates (`goose-ir`, `goose-vector`, `goose-function`) so it can decode directly into `RowVector`s and evaluate range pruning, but it may **never** depend upward on `goose-sql`, `goose-optimizer`, `goose-exec`, `goose-dataframe`, `goose-control`, or `goose-cli`.

**Upper layers.**

- `goose-dataframe` (the embeddable library) may not depend on `goose-control` or `goose-cli`.
- `goose-control` (the coordinator service) may not depend on `goose-cli`.
- `goose-cli` may not depend on Arrow or Parquet crates (`arrow-array`, `arrow-buffer`, `arrow-ipc`, `arrow-schema`, `parquet`, `goose-format`, `goose-parquet`)—all format handling stays behind `goose-dataframe` and `goose-io`.

## Host Access: One `GlobalContext` Doorway

Even without external I/O crates, ordinary Rust standard-library calls like `std::env::var`, `SystemTime::now`, `available_parallelism`, or reading `/sys/fs/cgroup` quietly smuggle non-determinism into tests and break multi-database isolation in embedded hosts.

GooseDB funnels every host read through a single injected handle: **`goose_ir::GlobalContext`**. It runs in two modes:

- **`System`**: reads the real OS environment, clock, CPU count, and cgroup memory limits.
- **`Hermetic`**: returns fixed, caller-supplied values so unit and behavior tests control wall clocks, CPU counts, and cgroup envelopes deterministically.

`cargo x lint` enforces this boundary mechanically: direct host calls are rejected everywhere except two audited files: `crates/goose-ir/src/global.rs` and `crates/goose-dataframe/build.rs`.

## Library Code Hygiene

Across all nine library crates (`goose-ir` through `goose-control`), `cargo x lint` scans `src/` for four structural rules:

1. **No stringly-typed errors** (`Result<_, String>` is rejected); errors must carry typed error enums/structs with structured codes and spans.
2. **No `println!` or `eprintln!`**; library code communicates through return values, structured streams, or structured logging.
3. **No `#[tokio::test]` outside test-only modules** (code under `#[cfg(test)]` or `#[cfg(all(test, ...))]` is exempt; code under `#[cfg(any(test, feature = "..."))]` compiles into feature builds and is checked as library code).
4. **No silent lint suppressions**: workspace Clippy denies `#[allow(...)]` (requiring `#[expect(..., reason = "...")]`), and `cargo x lint` forbids suppressing `clippy::disallowed_methods` or `clippy::disallowed_types` outside the two host-boundary files.

## Code Entry Points & Next Steps

- `xtask/src/policy.rs`: dependency allowlists, forbidden lists, and source-code policy checks.
- `Cargo.toml`: workspace members, shared dependency versions, and Clippy lint levels.
- `crates/goose-ir/src/global.rs`: `GlobalContext` (`System` and `Hermetic` host boundary).
- **Previous:** [← 1. Life of a Query](./index.md) · **Next:** [3. SQL Front End →](./sql.md)
