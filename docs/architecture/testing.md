---
title: "17. Verification, 4-Mode Parity & Testing"
description: How GooseDB catches subtle spill, concurrency, and distributed bugs — three-layer cargo x test, four-mode SQL logic tests against a row-by-row oracle, adversarial corruption suites, and formal Lean proofs.
---

# 17. Verification, 4-Mode Parity & Testing

The nastiest bugs in a vectorized distributed engine never show up in a happy-path unit test: they appear only when a hash join spills to disk under a 4 MiB budget, when a correlated `NOT IN` runs across four TCP workers, when a `.goose` file is truncated mid-stripe, or when an optimizer rule accidentally widens a decimal scale.

GooseDB's verification strategy is built around **differential parity across execution modes**. Rather than trusting hand-written expected numbers alone, the same SQL suite runs through a **simple row-by-row reference oracle** and across **four engine configurations**—single-driver local, 4-driver parallel local, tight-memory disk spill, and distributed TCP workers—flagging any divergence between modes immediately.

Full verification gates required on every change live in [CONTRIBUTING.md](https://github.com/GeeseLabs/GooseDB/blob/main/CONTRIBUTING.md#verification-gates).

## Three Test Layers (`cargo x test`)

Run the narrowest layer matching the contract you changed during development; full `cargo x test` runs all three layers plus doctests:

| Command | Scope & concrete examples |
| --- | --- |
| `cargo x test --layer unit` | Pure internal invariants—permit accounting, value/encoding round-trips, scheduler transitions, prefetch byte-budget admission. |
| `cargo x test --layer behavior` | Observable SQL results, error codes/spans, query plans, and public API contracts (including simulated-store tests using a paused `Hermetic` clock to verify per-stream vs. total bandwidth independently). |
| `cargo x test --layer integration` | Real files, object storage, worker processes, wire protocols, and cancellation (e.g., verifying that dropping remaining Parquet morsels cancels an in-flight read). |

## Four-Mode SQL Logic Tests (`.slt`) & Row-Wise Oracle

The `.slt` runner automatically discovers top-level suites under `tests/sqllogictest/`, giving each file an isolated session and directory:

- **Direct assertions + `query_oracle`:** in addition to static expectations, `query_oracle` evaluates the same query in the simple row-by-row reference engine in `goose-test-utils` and asserts identical output.
- **Multi-mode matrix:** the behavior layer executes standard suites on **1 local driver** and **4 local drivers**; the integration layer replays the exact same suites under a **tight memory budget (forcing spill)** and across **TCP workers** (`rbo.slt` runs with 1 driver; focused suites also exercise 2-row batches and in-process workers).

## Adversarial, Interop, Benchmark & Formal Verification Suites

Beyond `.slt`, specialized suites hammer every subtle boundary:

- **Direct 4-mode differential parity & adversarial SQL (`goose-dataframe/tests/sql_adversarial_diff.rs`):** fuzzes `NULL`, `NaN`, correlated subqueries, windows, `GROUPING SETS`, and outer-join corner cases against a plain-Rust value oracle.
- **Corrupt file resilience (`goose-io/tests/goose_db_corrupt_adversarial.rs`):** verifies that truncated, bit-flipped, and re-sealed `.goose` files fail deterministically with `DataCorruption` on both local and object-store reads.
- **Cross-format TPC-H matrix:** runs TPC-H across all storage formats (**264 runs** in total).
- **C11 ABI & Python verification:** `./scripts/verify-release.sh` audits all **16 `goose.h` exports** (including `goose_session_last_error_json`) and builds a C11 smoke binary; `python3 -m unittest discover -s python/tests` exercises both the dependency-free stdlib path and PyArrow Arrow C Stream interop.
- **S3 interoperability (`goose-test-s3`):** tests conditional writes, multipart aborts, and shuffle cleanup against a pinned S3 test service.
- **Regression & micro-benchmarks:** `cargo x bench` (`goose-bench`, including SSB and sink benchmarks) and Divan kernel benchmarks (`cargo bench -p goose-function --bench scalar`, `cargo bench -p goose-exec --features bench-internals --bench operators`).
- **AQE study harness:** `cargo test --release -p goose-control --test it aqe_study -- --ignored --nocapture` (`GOOSE_AQE_STUDY_SF`, `GOOSE_AQE_STUDY_REPS`) compares AQE off, on, and with build-side swap across 4 local workers.
- **Formal protocol proofs (`formal/memory-protocol/`):** Lean 4 proofs mechanically verify memory-pool bounds, dual-watermark non-oscillation, S3 overflow, hybrid cut safety, and cleanup liveness for the three-tier shuffle protocol.

## Standard Verification Commands

```sh
cargo x check
cargo x lint
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --workspace
RUSTFLAGS="-D warnings" cargo x test
RUSTUP_TOOLCHAIN=1.98.0 RUSTFLAGS="-D warnings" cargo x check
cargo x bench --quick
npm --prefix docs ci && npm --prefix docs run build
```

## Code Entry Points & Further Reading

- `crates/goose-test-kit/`: cycle-free `ResultPolicy` value comparisons, pure I/O fault injectors (`TruncatingReader`), and low-level vector/batch test fixtures usable across the workspace.
- `crates/goose-test-utils/`: row-by-row reference oracle, `.slt` runner, `goose-dst` simulator, cross-layer parity harness, and TPC-H generator.
- `tests/sqllogictest/`: multi-mode SQL logic test suites.
- `crates/goose-bench/` and `crates/goose-test-s3/`: regression benchmarks and S3 interop tests.
- `formal/memory-protocol/`: Lean 4 formal proofs for shuffle memory safety.
- Related engineering deep-dive: [How do we know it actually got faster?](../blog/2026/benchmark-faster.md).
- **Previous:** [← 16. Observability & Profile Pipeline](./observability.md) · **Back to start:** [1. Life of a Query →](./index.md)
