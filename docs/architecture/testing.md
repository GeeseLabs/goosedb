# Testing

GooseDB checks query results by running the same SQL in several execution modes and comparing the answers, with a simple row-by-row engine as the reference. A bug that appears only when a query spills, runs in parallel or runs on workers shows up as a difference between modes. The commands every change must pass are in [CONTRIBUTING.md](https://github.com/GeeseLabs/GooseDB/blob/main/CONTRIBUTING.md#verification-gates).

## Test layers

Run the smallest suite that exercises the contract you changed. The full `cargo x test` run includes all three layers and doctests.

| Command | Coverage |
| --- | --- |
| `cargo x test --layer unit` | Internal rules such as permit accounting, value encoding and scheduler transitions |
| `cargo x test --layer behavior` | Observable results such as SQL output, error codes, query plans and public API contracts |
| `cargo x test --layer integration` | Interactions among the engine, files, object storage, worker processes and protocols |

For example, the prefetch unit tests check which reads a byte budget admits. The simulated store behavior tests use a paused clock to verify per-stream and total bandwidth independently. A Parquet integration test starts a pending read and checks that dropping the remaining morsels cancels it.

## SQL logic tests

The runner discovers top-level `.slt` files under `tests/sqllogictest/`. Each file gets a fresh session and directory. Written expectations check results directly. The `query_oracle` directive compares the same query against the row-by-row evaluator in `goose-test-utils`.

The behavior layer runs each standard suite with one and four local drivers. The integration layer reuses those suites under a small memory budget for spill and on TCP workers. The `rbo.slt` plan suite uses one driver. Focused cases also cover two-row batches and in-process workers.

## Other suites

- Differential parity tests compare the four modes directly.
- `goose-exec/tests/sql_adversarial_diff.rs` checks NULL, NaN, subquery, window, grouping-set and outer-join edge cases against a reference evaluator written over plain Rust values, and `goose-io/tests/goose_db_corrupt_adversarial.rs` checks that truncated, bit-flipped and re-sealed `.goose` files fail cleanly on local and object-store reads.
- TPC-H runs across storage formats: 264 runs in total.
- `./scripts/verify-release.sh` checks all 16 `goose.h` exports (including `goose_session_last_error_json`) and builds a C11 smoke test.
- The Python tests (`python/tests/test_goose.py`) run with `python3 -m unittest discover -s python/tests`. They cover the standard-library path and the PyArrow Arrow C Stream path.
- `goose-test-s3` runs interoperability tests against a pinned S3 test service.
- `goose-bench` is a fixed-seed benchmark suite, run with `cargo x bench`. It includes SSB and sink benchmarks.
- Divan measures function and operator kernels on prepared inputs. Run `cargo bench -p goose-function --bench scalar` or `cargo bench -p goose-exec --features bench-internals --bench operators`. The [benchmark guide](https://github.com/GeeseLabs/GooseDB/blob/main/CONTRIBUTING.md#regression-benchmarks) covers checksum comparisons, smoke runs and the opt-in multi-driver sweeps.
- `cargo test --release -p goose-control --test it aqe_study -- --ignored --nocapture` compares distributed adaptive execution (off, on, and on with build-side swap) across TPC-H and three synthetic joins on four local workers. `GOOSE_AQE_STUDY_SF` and `GOOSE_AQE_STUDY_REPS` configure the scale factor and repetition count.

## Check commands

The full list is in [CONTRIBUTING.md](https://github.com/GeeseLabs/GooseDB/blob/main/CONTRIBUTING.md#verification-gates). The architecture docs also referred to these:

```sh
cargo x check
cargo x lint
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --workspace
RUSTFLAGS="-D warnings" cargo x test
RUSTUP_TOOLCHAIN=1.98.0 RUSTFLAGS="-D warnings" cargo x check
cargo x bench --quick
npm --prefix docs ci && npm --prefix docs run build
```

The last line builds this documentation site.

## Code entry points

- `crates/goose-test-utils/`: oracle, `.slt` runner, parity harness, TPC-H data.
- `tests/sqllogictest/`: SQL logic tests.
- `crates/goose-bench/`: benchmarks.
- `crates/goose-test-s3/`: S3 interoperability.
