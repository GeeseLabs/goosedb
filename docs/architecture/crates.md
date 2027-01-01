---
title: "2. Crate Boundaries & Dependency Discipline"
description: Why GooseDB splits into zero-I/O core crates and edge crates, how cargo x lint enforces exact dependency allowlists, and how GlobalContext isolates host access.
---

# 2. Crate Boundaries & Dependency Discipline

Architectural diagrams rot quickly if they live only in documentation. In a large Rust workspace, a single convenient `use tokio::...` or `std::env::var` inside a planner or operator quietly couples execution logic to the host OS, makes deterministic unit tests impossible, and bloats compile times across the whole tree.

GooseDB treats its crate graph as an **executable invariant**. The workspace splits into 26 crates under `crates/` plus the `xtask` build helper (27 workspace packages, alongside the separate `fuzz/` workspace), and `cargo x lint` (`xtask/src/policy/`) fails CI whenever any crate drifts from its exact dependency allowlist, crosses a forbidden wall, introduces a dev-dependency cycle, leaks test/benchmark features into a shipping crate, reads the host directly outside the designated boundary, or violates library code-hygiene rules.

The minimum supported Rust version is **1.98** (`rust-version` in the workspace `Cargo.toml`).

<ArchDiagram id="crate-boundaries" />

## The Core Design Bet: One No-I/O Wall

Look at the red boundary line in the diagram above. Every core crate below that line is **free of external storage/async I/O dependencies** (`tokio`, `opendal`, `serde`, `arrow-*`, `parquet`, `IO_ONLY`) and **free of `std::fs` / `std::net` calls** (`CORE_NET_ALLOWLIST = &[]`): the pure synchronous CPU crates (`goose-types`, `goose-variant`, `goose-value`, `goose-ir`, `goose-vector`, `goose-function`, `goose-optimizer`, `goose-parser`, `goose-exec`) perform zero host filesystem or socket I/O, and `goose-common` isolates the explicit host-OS boundary (`System` vs `Hermetic` clock, env, and cgroup probes). Distributed stage DAG scheduling, AQE, the three-tier shuffle reservoir, and framed TCP/tunnel worker transport live in `goose-distributed` strictly above `goose-exec` without pulling async runtimes or storage clients.

Why pay the boilerplate cost of defining storage traits in `goose-vector` and wiring them at the edge in `goose-session`?

1. **Deterministic testing without mocks or sockets.** Because `goose-optimizer` and `goose-exec` cannot import `tokio`, `opendal`, or `std::time::Instant`, tests can feed in-memory table sources, deterministic clocks, and tight synthetic memory pools and reproduce race or spill bugs identically on every machine.
2. **One engine, many surfaces.** Whether a query starts in `pygoose`, C11 `goose.h`, the `goose` CLI, or a distributed HTTP coordinator (`goose-control`), it executes the exact same `goose-parser → goose-sql → goose-optimizer → goose-exec` core.
3. **Compile-time and binary-size containment.** Changes to HTTP routing, distributed TCP framing, Parquet decoding, or OpenDAL transports do not trigger recompilation of the optimizer or local execution kernels; `goose-cli` never pulls Arrow, Parquet, format, or sample-dataset crates directly, and optional features like `goose-lakehouse/workspace-schema` keep schema-generation proc-macros out of the embedded library. Pure in-memory crates (`goose-parser`, `goose-types`, `goose-value`, `goose-variant`) remain open where natural (`goose-control`/`goose-cli -> goose-parser`) to avoid duplicated lexers or runtime callback injection.

## How Policy Enforcement Works

`cargo x policy` (run as part of `cargo x lint`) enforces six mechanical invariants across the workspace:

- **Workspace inheritance and zero dead root dependencies**: every member crate inherits dependency versions and sources from `[workspace.dependencies]` in the root `Cargo.toml`, and every root workspace dependency must be inherited by at least one member.
- **100% exact normal-dependency allowlists**: every single workspace package has an **exact allowlist** of normal direct dependencies in `xtask/src/policy/deps.rs`—adding or removing even one dependency fails CI until the change is reviewed and updated in the policy table. Forbidden walls and `IO_ONLY` isolation rules provide a second line of defense.
- **Zero workspace dev-dependency cycles**: `DEV_DEP_CYCLE_ALLOWLIST` (`xtask/src/policy/allowlists.rs`) is locked at **0 (`&[]`)**—no crate may dev-depend on a higher crate that transitively reaches it through normal dependencies. Shared low-level test helpers live in the cycle-free `goose-test-kit` crate.
- **Feature hygiene**: Cargo's own resolved shipping build graph (`cargo tree -e features,normal --locked`) must never activate `test-utils`, `bench-internals`, `credential-test-fixtures`, or `goose-test-utils/fuzz`, and libraries plus `goose-cli` must never pull in `goose-test-utils`.
- **Single host boundary and runtime isolation**: direct OS/env/clock/entropy/spawn calls are gated by `HOST_BOUNDARIES` and `UNMANAGED_ALLOWLIST`.
- **Thread-local and process-global state discipline**: `thread_local!` is restricted to pure performance caches (never query/tenant/deadline/catalog/error state), `tokio::task_local!` is forbidden for runtime state, and process-global statics (`static` / `OnceLock` / `LazyLock`) are restricted to immutable hardware probes, builtin static tables, allocator hooks, and opaque ID counters. `xtask/src/policy/globals.rs` enforces this as a monotonic per-file declaration-count ratchet (`THREAD_LOCAL_ALLOWLIST`, `TASK_LOCAL_ALLOWLIST`, `PROCESS_SINGLETON_ALLOWLIST`) to prevent new regressions; it is a syntactic ratchet rather than a semantic proof over legacy allowlisted entries.

## Dependency Matrix

Every package below is checked against an **exact** normal direct dependency allowlist in `xtask/src/policy/deps.rs`:

| Crate | Allowed normal dependencies | Layer / role |
| --- | --- | --- |
| `goose-common` | `hashcrew`, `rkyv` | Core: `GlobalContext`, `SimRuntime`, SIMD boundary, byte-size parsing |
| `goose-types` | `goose-common`, `rkyv` | Core: logical `DataType` definitions |
| `goose-variant` | `goose-common`, `goose-types`, `rkyv`, `stacksafe` | Core: semi-structured `Variant` codecs |
| `goose-value` | `goose-common`, `goose-types`, `goose-variant`, `rkyv` | Core: `ScalarValue` and comparison semantics |
| `goose-ir` | `goose-common`, `goose-types`, `goose-value`, `goose-variant`, `rkyv`, `stacksafe` | Core: logical plans, expressions, schemas, error codes, stats |
| `goose-vector` | `exn`, `goose-ir`, `macroweave`, `rkyv` | Core: columnar vectors, spill workspace, storage traits |
| `goose-function` | `base64`, `exn`, `goose-ir`, `goose-vector`, `hashcrew`, `jiff`, `macroweave`, `regex`, `stacksafe` | Core: scalar, aggregate, and window kernels |
| `goose-optimizer` | `goose-function`, `goose-ir`, `stacksafe` | Core: logical rewrites and join ordering |
| `goose-parser` | `exn`, `goose-common`, `nom`, `nom-rule`, `stacksafe` | Core: SQL lexer, parser, and AST |
| `goose-sql` | `exn`, `goose-function`, `goose-ir`, `goose-parser`, `stacksafe` | Front end: SQL binder and type-checker |
| `goose-exec` | `crossbeam-deque`, `datasketches`, `exn`, `fastant`, `goose-function`, `goose-ir`, `goose-vector`, `parking_lot`, `rkyv`, `stacksafe` | Core: physical planner, pure local morsel engine, memory pools, stage trait seams |
| `goose-distributed` | `exn`, `fastant`, `goose-exec`, `goose-function`, `goose-ir`, `goose-vector`, `lz4_flex`, `parking_lot`, `rkyv`, `stacksafe` | Distributed runtime: `StageDag`, AQE, three-tier shuffle reservoir, framed TCP/tunnel transport, wire chunk codecs |
| `goose-format` | `bytes`, `crc32fast`, `exn`, `hashcrew`, `lz4_flex`, `rkyv`, `zstd` | Standalone format SDK (0 internal `goose-*` deps): native `.goose` 1.0 metadata, container framing, pure encodings, and skip indexes |
| `goose-parquet` | `arrow-array`, `arrow-schema`, `bytes`, `exn`, `goose-function`, `goose-ir`, `goose-vector`, `lz4_flex`, `parking_lot`, `parquet`, `snap`, `zstd` | Codec: synchronous Parquet decoding and pruning |
| `goose-sample` | `exn`, `goose-ir`, `goose-vector`, `serde`, `serde_json` | Data: bundled sample datasets and sample URI helpers |
| `goose-io` | Exact 41-crate storage/transport allowlist (forbids `goose-format`, `goose-iceberg-*`, `goose-lakehouse`, `roaring`, `datasketches`, `schemars`, `toml`) | Storage substrate: OpenDAL object transport, cache2, spill, shuffle store, Parquet/CSV/JSON/Avro/Arrow I/O, core credentials & grants |
| `goose-lakehouse` | Exact 41-crate lakehouse allowlist (`schemars` optional behind `workspace-schema`; forbids `opendal`, `cache2`, `arrow-ipc`, `io-uring`, `tokio`) | Lakehouse & workspace layer: native `.goose` table reader/writer, Apache Iceberg v1–v3 catalogs/DML/compaction, dataset sinks, `FormatDriver` SPI, `Goosefile` workspaces & mounts |
| `goose-session` | `exn`, `goose-distributed`, `goose-exec`, `goose-io`, `goose-ir`, `goose-lakehouse`, `goose-optimizer`, `goose-sample`, `goose-sql`, `goose-vector`, `parking_lot` | Session runtime: `SessionContext`, catalog/mount wiring, DDL/DML/maintenance, pull streams |
| `goose-dataframe` | `exn`, `goose-exec`, `goose-io`, `goose-ir`, `goose-lakehouse`, `goose-session`, `goose-sql`, `goose-vector`, `parking_lot`, `tikv-jemallocator` (Linux glibc x86_64/aarch64) | Embedded API: `Database`, `Session`, `QueryStream`, C11 ABI (`goose.h`) |
| `goosedb` | `exn`, `goose-dataframe` | Public Rust facade crate |
| `goose-control` | `asyncband`, `blake3`, `bytes`, `exn`, `fastant`, `goose-distributed`, `goose-exec`, `goose-io`, `goose-ir`, `goose-lakehouse`, `goose-optimizer`, `goose-sample`, `goose-session`, `goose-sql`, `goose-vector`, `libc`, `log`, `parking_lot`, `serde`, `serde_json`, `tokio` | Coordinator service: HTTP API, PGWire, worker WebSocket channel, Web Console |
| `goose-cli` | Exact 27-crate CLI/TUI/client allowlist (`goose-lakehouse/workspace-schema`, `tokio/signal`) | Single `goose` binary and subcommands |
| `goose-test-kit` | `exn`, `goose-ir`, `goose-vector`, `tempfile` | Cycle-free test support: `ResultPolicy`, pure I/O fault injectors, low-level fixtures |
| `goose-test-utils` | `exn`, `goose-dataframe`, `goose-distributed`, `goose-exec`, `goose-function`, `goose-io`, `goose-ir`, `goose-lakehouse`, `goose-session`, `goose-sql`, `goose-test-kit`, `goose-vector`, `stacksafe` (opt-in `fuzz`, `test-utils`) | Reference oracle, `.slt` runner, `goose-dst`, cross-layer parity suites |
| `goose-bench` | `exn`, `fastant`, `goose-dataframe`, `goose-exec`, `goose-io`, `goose-ir`, `goose-lakehouse`, `goose-session`, `goose-test-utils`, `goose-vector`, `parking_lot`, `serde`, `serde_json` (opt-in `bench-internals`) | Regression and micro-benchmark suites |
| `goose-test-s3` | None (dev-dependencies only) | S3 interoperability tests |
| `x` (`xtask`) | `serde`, `serde_json`, `toml` | Build, test, benchmark, and policy automation |

## Forbidden Dependencies and Why Each Wall Exists

**I/O-only crates (confined to `goose-io`).** Compression codecs, caching, and remote object transports must not leak across the workspace. Only `goose-io` may depend on these 10 crates (with narrow exceptions: `goose-distributed` uses `lz4_flex` for shuffle wire chunks; `goose-format` uses `crc32fast`, `lz4_flex`, and `zstd` for native `.goose` pages; `goose-parquet` uses `lz4_flex`, `snap`, and `zstd` for Parquet pages; `goose-lakehouse` uses `crc32fast`, `flate2`, `lz4_flex`, `roaring`, and `zstd` for `.goose` / Iceberg manifests & deletion vectors):

- `arrow-ipc`
- `cache2`, `crc32fast`
- `flate2`, `lz4_flex`
- `opendal`, `opendal-http-transport-reqwest`
- `roaring`, `snap`
- `zstd`

**Ten core crates (`goose-common`, `goose-types`, `goose-variant`, `goose-value`, `goose-ir`, `goose-vector`, `goose-function`, `goose-optimizer`, `goose-parser`, `goose-exec`).** In addition to all I/O-only crates, the core may never depend on:

- `goose-distributed`, `goose-format`, `goose-io`, `goose-parquet`, `goose-sample`
- `tokio`, `serde`
- `arrow-array`, `arrow-buffer`, `arrow-schema`, `parquet`

**Distributed execution runtime (`goose-distributed`).** `goose-distributed` depends downward on `goose-exec` (plus `lz4_flex` for shuffle wire chunk compression), while forbidding `goose-format`, `goose-io`, `goose-parquet`, `goose-sample`, `goose-session`, `goose-dataframe`, `goose-control`, `goose-cli`, `tokio`, `serde`, `arrow-*`, `parquet`, and all other `IO_ONLY` crates.

**Format crates (`goose-format`, `goose-parquet`).** Both are strictly synchronous single-file codec crates: they exclude storage and network clients, async runtimes, and Iceberg. `goose-format` is additionally isolated as a standalone `.goose` 1.0 format SDK with **zero internal `goose-*` dependencies** (only `bytes`, `crc32fast`, `exn`, `hashcrew`, `lz4_flex`, `rkyv`, and `zstd`), excluding Parquet, Arrow, and every GooseDB engine crate; `goose-parquet` excludes every crate above `goose-vector`/`goose-function`.

**Storage substrate (`goose-io`) and lakehouse layer (`goose-lakehouse`).** `goose-io` owns OpenDAL object transport, `cache2`, spill/shuffle storage, Parquet/CSV/JSON/Avro/Arrow I/O, and core credentials/grants; it forbids `goose-format`, `goose-iceberg-*`, `goose-lakehouse`, `roaring`, `datasketches`, `schemars`, `toml`, and every crate above it. `goose-lakehouse` sits strictly above `goose-io` and owns native `.goose` table I/O, Apache Iceberg v1–v3 catalogs/DML/compaction, dataset sinks, `FormatDriver` SPI, and `Goosefile` workspaces/mounts, while forbidding `opendal`, `cache2`, `arrow-ipc`, `io-uring`, `tokio`, and every upper crate (`goose-parser`, `goose-sql`, `goose-optimizer`, `goose-exec`, `goose-distributed`, `goose-session`, `goose-dataframe`, `goose-control`, `goose-cli`).

**Upper layers.**

- `goose-session` (the shared session runtime) may not depend on `goose-dataframe`, `goose-control`, or `goose-cli`.
- `goose-dataframe` (the embeddable library) may not depend on `goose-control` or `goose-cli`.
- `goose-control` (the coordinator service) may not depend on `goose-dataframe`, `goose-cli`, or `IO_ONLY` (it depends directly on `goose-session`, `goose-parser`, and core vocabulary crates).
- `goose-cli` may not depend on format, sample, Arrow, or Parquet crates (`goose-format`, `goose-parquet`, `goose-sample`, `IO_ONLY`, `arrow-array`, `arrow-buffer`, `arrow-ipc`, `arrow-schema`, `parquet`); it may depend directly on `goose-parser` for SQL lexing and statement splitting.

## Host Access & Global State Discipline

Even without external I/O crates, ordinary Rust standard-library calls like `std::env::var`, `SystemTime::now`, `available_parallelism`, or reading `/sys/fs/cgroup` quietly smuggle non-determinism into tests and break multi-database isolation in embedded hosts.

GooseDB keeps `goose-common` (`GlobalContext`) as the single host boundary running in two modes:

- **`System`**: reads the real OS environment, clock, CPU count, and cgroup memory limits.
- **`Hermetic`**: returns fixed, caller-supplied values so unit and behavior tests control wall clocks, CPU counts, and cgroup envelopes deterministically.

`cargo x lint` enforces these boundaries mechanically: direct host calls are rejected outside `HOST_BOUNDARIES`, and `xtask/src/policy/globals.rs` enforces a monotonic per-file declaration-count ratchet (`THREAD_LOCAL_ALLOWLIST`, `TASK_LOCAL_ALLOWLIST`, and `PROCESS_SINGLETON_ALLOWLIST` in `xtask/src/policy/allowlists.rs`) so reviewed legacy `thread_local!`, `tokio::task_local!`, and process-global stateful static declarations can only shrink toward zero (stopping regressions without claiming semantic verification of existing allowlisted entries). New query, tenant, deadline, catalog, error, or live runtime resource state must be passed explicitly rather than added to TLS or process-global singletons.

## Library Code Hygiene

Across all 21 library crates (`LIBRARIES` in `xtask/src/policy/allowlists.rs`), `cargo x lint` scans `src/` for four structural rules:

1. **No stringly-typed errors** (`Result<_, String>` is rejected); errors must carry typed error enums/structs with structured codes and spans.
2. **No `println!` or `eprintln!`**; library code communicates through return values, structured streams, or structured logging.
3. **No `#[tokio::test]` outside test-only modules** (code under `#[cfg(test)]` or `#[cfg(all(test, ...))]` is exempt; code under `#[cfg(any(test, feature = "..."))]` compiles into feature builds and is checked as library code).
4. **No silent lint suppressions**: workspace Clippy denies `#[allow(...)]` (requiring `#[expect(..., reason = "...")]`), and `cargo x lint` forbids suppressing `clippy::disallowed_methods` or `clippy::disallowed_types` outside the two host-boundary files.

## Code Entry Points & Next Steps

- `xtask/src/policy/`: exact dependency allowlists (`deps.rs`), ratchets (`allowlists.rs`), and source-code policy checks.
- `Cargo.toml`: workspace members, shared dependency versions, and Clippy lint levels.
- `crates/goose-common/src/global.rs`: `GlobalContext` (`System` and `Hermetic` host boundary).
- **Previous:** [← 1. Life of a Query](./index.md) · **Next:** [3. SQL Front End →](./sql.md)
