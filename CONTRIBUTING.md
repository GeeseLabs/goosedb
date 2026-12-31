# Contributing to goose

goose runs SQL over open table and file formats on local disks and object storage. Query changes should preserve results across local and distributed execution and account for bytes read, peak memory, and intermediate rows.

goose targets **Rust 1.98.0 (MSRV)** on edition `2024` with `unsafe_op_in_unsafe_fn = "deny"`, `allow_attributes = "deny"`, and `allow_attributes_without_reason = "deny"`. Linting runs Clippy (with `clippy.toml` disallowed primitives) on all targets with all features and on libraries and binaries with default features, nightly `rustfmt`, `taplo`, `typos`, `hawkeye`, `cargo-deny`, and workspace dependency/source policy checks (`xtask/src/policy.rs`).

## Workspace

The engine crates live in `crates/`. Public SQL contracts are exercised in `tests/sqllogictest/` and cross-crate execution tests in `crates/goose-test-utils/tests/`. The language clients live in `python/` and `sdks/`. Run `cargo x --help` at the repository root for the supported development commands. The implementation is in [xtask](xtask/src/main.rs).

## Tooling Setup

```sh
rustup toolchain install 1.98.0 --profile minimal
rustup toolchain install stable --profile minimal --component clippy
rustup toolchain install nightly --profile minimal --component rustfmt
cargo install --locked hawkeye cargo-deny taplo-cli typos-cli
```

## Verification Gates

Run all workspace checks before opening a pull request (CI runs these alongside C ABI packaging verification and quick benchmarks):

```sh
cargo x policy
cargo x check
cargo x lint
uvx ruff@0.17.8 check python scripts benchmarks
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --workspace
RUSTFLAGS="-D warnings" cargo x test
RUSTUP_TOOLCHAIN=1.98.0 RUSTFLAGS="-D warnings" cargo x check
cargo x bench --quick
cargo build --bin goose && cargo build -p goose-dataframe && ./scripts/verify-release.sh target/debug
```

The Windows MSVC job runs `cargo x test --layer unit --no-fail-fast` so a failing target does not hide failures in other crates.

The macOS CI runner keeps all three test layers on one disk. To reproduce its smaller test binaries locally, set `CARGO_PROFILE_DEV_DEBUG=0`, `CARGO_PROFILE_TEST_DEBUG=0` and `CARGO_PROFILE_TEST_STRIP=symbols` before running the tests. Debug assertions remain enabled.

Pull requests that only change `docs/` (or `scripts/bench/export_site_json.py`) skip the engine gates in CI. They still run Ruff, `taplo format --check`, `typos`, `hawkeye check`, `cargo x policy` and the documentation site build, and every gate job still reports so required checks are satisfied. Pushes to `main` always run the full suite.

Use `cargo x lint --fix` to apply safe Clippy fixes, format Rust and TOML, and update Apache-2.0 headers, then re-run `cargo x lint`. When editing the embedded Web Console under `console/`, run `npm --prefix console run build` to regenerate the committed offline bundle at `crates/goose-control/assets/console.html` (Rust builds and Docker images do not require Node.js).

### Automatic CI issues

[Report CI failures](.github/workflows/ci-issues.yml) runs after a failed push to
`main` in CI or a failed scheduled Seeded SQL correctness run. It skips PRs,
manual runs, cancellations, the `required` summary and recognized runner or disk
failures. Only the reporting job can write issues. It uses the default branch
and reads job logs as data.

Reports include the commit, job links, a bounded diagnostic excerpt and a replay
command. Rust panics can include a backtrace, seed and minimized input when the
harness recorded them. The SQL sweep prefixes output with the direction so
parallel tests retain the correct seed interval. A time-limited search may
reach different queries on a different host. Check the linked job for the full output.

Keep the `ci-failure` label and the hidden markers when editing a report. The
reporter groups matching Rust test names, simulation scenarios or build diagnostics,
adds one comment per new run attempt and reopens completed issues on recurrence.
It adds an `area:*` label when filing an issue. Rerunning the reporter for the
same failure is safe. A successful CI run leaves issue triage to maintainers.

Preview an existing failed run with an authenticated GitHub CLI account. Replace
the example ID with the workflow run ID. This command makes no changes.

```sh
GITHUB_REPOSITORY=GeeseLabs/goosedb python3 -I scripts/ci_failures.py --run 51925496124
python3 -m unittest scripts/test_ci_failures.py
```

### Object storage interoperability

Run `cargo test --locked -p goose-test-s3` to check the OpenDAL client against
the pinned s1 service. `scripts/verify-wheel.sh` installs the same s1 tag and
runs the Parquet and Iceberg request budgets against the installed wheel. Set
`GOOSE_TEST_S3_BIN` to use an existing s1 binary when reproducing the gate locally.

To upgrade s1, update the `s1` tag under `[workspace.dependencies]` in the root
`Cargo.toml` and in `scripts/verify-wheel.sh` in the same PR, refresh the workspace lockfile, and
run both checks.

### Iceberg interoperability

Run the [PyIceberg suite](python/tests/iceberg_interop/README.md) after changing how GooseDB reads or
writes Iceberg tables. The `Iceberg interoperability` workflow runs it weekly and on pull requests that
change the Iceberg or control plane sources. Its known gaps are strict `xfail` tests, so a change that
closes one must also remove the marker.

## Regression Benchmarks

```sh
cargo x bench --quick
cargo x bench --save-baseline target/bench-before.json
cargo x bench --compare-baseline target/bench-before.json --max-regression-pct 10
```

Run the [Divan microbenchmarks](crates/goose-function/benches/scalar/main.rs) to measure the function registry on one thread. Each iteration evaluates one prebuilt batch of 4,096 rows and drops its output. Divan reports elapsed time per batch and throughput in rows per second (one item per row). Input construction, validation and hashing are outside the timed loop.

```sh
cargo bench -p goose-function --bench scalar
cargo bench -p goose-function --bench scalar -- patterns
cargo bench -p goose-function --bench scalar -- 'dictionary::upper_16$'
cargo bench -p goose-function --bench scalar -- --test
GOOSE_BENCH_CHECKSUM=1 cargo bench -q -p goose-function --bench scalar > hashes.txt
```

Filter by group (`functions`, `patterns` or `dictionary`) or by case name. Use `--test` for a smoke run. Checksum mode prints one hash per case and skips timing. The dictionary group varies the number of entries from 16 to 4,096. The 4,096-entry case exercises the fallback when every row has a distinct code. Use `length` as a control and check `plain_scan` in the SQL suite for the cost of summing lengths after a Parquet scan.

Use the same toolchain, benchmark sources and Divan settings on both revisions. When benchmarking an older revision, also bring over the benchmark target and its development dependency. Compare the two hash files with `diff` before comparing timings. Alternate run order across five pairs and report the median for each revision. Rebuild the baseline with Divan when replacing old measurements of thread CPU time per row.

The [operator benchmarks](crates/goose-exec/benches/operators/main.rs) use `bench-internals` to access hash aggregation state. The feature is off by default. Divan is a development dependency of both benchmark crates.

```sh
cargo bench -p goose-exec --features bench-internals --bench operators
GOOSE_BENCH_SMOKE=1 cargo bench -p goose-exec --features bench-internals --bench operators -- --test --include-ignored
cargo bench -p goose-exec --features bench-internals --bench operators -- --ignored ds04
```

Use the [lane IR benchmarks](crates/goose-exec/benches/operators/lane_ir.rs) to separate compilation from execution.

```sh
cargo bench -p goose-exec --features bench-internals --bench operators -- lane_ir
GOOSE_BENCH_STATS=1 cargo bench -p goose-exec --features bench-internals --bench operators -- --test lane_ir
cargo bench -p goose-exec --features bench-internals --bench operators -- lane_ir::aggregate
cargo bench -p goose-exec --features bench-internals --bench operators -- --ignored lane_ir::batch_size
```

- `lower` turns a prebound expression DAG and optional predicate into one register program. The timer includes schema cloning and program finalization. Type checking and input construction run before timing.
- `eval_tile_batch` runs that program with reusable registers. It checks selected rows, validity and values against the ordinary evaluator before timing. One iteration processes a 4,096-row input in 64-row tiles. Throughput counts active input rows, including rows rejected by a filter. `Gather` selects every eighth row, so it processes 512 rows. `Dictionary` uses the same logical input as `Dense`.
- `materialize` and `whole_batch` run the same precompiled projection through the tile interpreter and the whole-column evaluator, respectively. They exercise each backend directly, independent of dispatch in the standalone operator. Both include memory accounting and dropping the result. Throughput counts input rows. `Single` and `Aliases` project one or eight copies of a nullable sum into a single shared buffer. `AllOutputs` returns a non-null sum `s = x + y`, `s * 2` and `s + 3`. `InternalSum` returns only the last two, so the sum can stay in a register.
- `aggregate::tiles` consumes tile registers directly and `aggregate::ordinary` uses the standard grouping driver. Both compute `COUNT(v + 1)` and `SUM(v + 1)` on a nullable integer column. `One` and `Two` select one or two 64-bit key columns. `Repeated` cycles through eight groups and `Unique` creates one group per row. Each iteration times ingestion of one batch into a fresh driver, including expression evaluation, group lookup and insertion, accumulator updates and memory accounting. Input preparation, compilation, driver setup and teardown, finalization and checking against a scalar reference all run outside the timer. Throughput counts input rows.

`GOOSE_BENCH_STATS=1` prints per-case register and instruction counts, result hashes and peak reservations to stderr. Smoke mode uses 65 rows to exercise a partial tile. The opt-in `batch_size` group always uses its ten explicit sizes from 65 to 16,384 rows. It measures `AllOutputs` on each backend to show where whole-column evaluation starts to pay off on your machine. Compare timings only with matching inputs, hashes, compiler settings and thread counts.

The default operator run also measures global aggregates, dictionary grouping and 20 million probe keys. The `global` group replays 64 batches of 4,096 rows per sample. In `nullable`, every non-null boolean is true, so `ANY_VALUE` and `BOOL_OR` can finish early while `BOOL_AND` must inspect all valid values. In `extrema`, `ARG_MIN` and `ARG_MAX` use ascending floating-point keys and integer payloads with different null masks.

In `packed_rows`, block size 0 selects the scalar reference and 32 and 64 select block probes. The smoke command checks every configuration with smaller inputs. Leave `GOOSE_BENCH_SMOKE` unset for measurements.

The 16-driver experiments require `--ignored` and can use several GiB per case. Select `ds04` for repeated customer keys, `ds59` for seven sparse sums or `width` for the key and accumulator width sweep. The width strategies 0, 1 and 2 select partitioning, preaggregation and preaggregation with an 8 MiB compaction threshold. Each large case defaults to one sample and one iteration. Increase `--sample-count` for repeated measurements. Inputs are prepared before timing and every run checks the output group count against the generated keys.

Set `GOOSE_BENCH_STATS=1` and redirect stderr to a file for diagnostic runs. Aggregation cases report peak reserved bytes where metered. Multi-driver cases also report the last iteration's ingest and finalize times, output group count and radix statistics. Leave diagnostics off when comparing timings.

For complete queries, reuse the generated fact table to measure scalar expressions, grouped and filtered aggregates, and window offsets. Keep the same manifest and data directory for both binaries.

```sh
cargo x bench --rows 250000 --threads 1 --data-dir target/function-data --filter q01
python3 scripts/bench/function_suite.py target/function-data > target/functions.json
cargo x bench --threads 1 --query-suite target/functions.json --save-baseline target/functions-before.json
```

Use `--query-suite suite.json` to run SQL against an immutable local dataset. Paths resolve relative to the manifest. For example, this manifest benchmarks one Parquet table.

```json
{
  "dataset": "events-2026-01-01",
  "input_rows": 100000,
  "input_bytes": 3145728,
  "memory_limit_bytes": 1073741824,
  "tables": {"events": {"format": "parquet", "files": ["events.parquet"]}},
  "queries": {"event_count": "SELECT COUNT(*) FROM events"}
}
```

For an Iceberg table, supply `{"format":"iceberg","root":"events","snapshot_id":123}` as the table entry. A suite must specify its snapshot. A Parquet table can supply a `file_sizes` object mapping its declared paths to expected byte lengths; mismatches fail before timing. Every query result must reproduce exactly across warmup runs, measured iterations and baseline comparisons. A float column whose value depends on the order in which parallel drivers combine partial results can declare a bound under `float_tolerances`, keyed by query name: `{"columns": [1], "relative": 1e-9, "justification": "..."}` (or `"ulp"`). Built-in workloads declare theirs in [suite.rs](crates/goose-bench/src/suite.rs). The throughput columns use the declared size of the whole input. The baseline records the manifest, query checksums and timings. A filter must match a workload. The same filter selects baseline rows, and missing workloads fail comparison. The microbenchmark report uses `goose-bench --check-results` to compare two saved reports on stdin as a JSON array, including declared float tolerances. Older bundles without bounded values require matching full checksums. Compare runs with the same manifest and execution settings.

```sh
cargo x bench --query-suite suite.json --save-baseline before.json
cargo x bench --query-suite suite.json --compare-baseline before.json
```

### Measure a specialized execution path

[docs/fast-paths.md](docs/fast-paths.md) lists each specialized aggregation and join path, the generic path that replaces it, and its id. `--disable-fast-path <id>[,<id>]` runs a suite with those paths replaced. `--fast-path-matrix <all|id[,id]>` first runs a baseline. It then reruns the queries that selected each path with only that path disabled. It prints a Markdown table of medians and compares answers under the same column rules as a baseline. The script generates TPC-H data at the given scale factor and runs the matrix:

```sh
scripts/bench-fast-paths.sh 1 Q03,Q18 5 agg-radix,join-direct-lookup 8
```

`cargo test -p goose-dataframe --test behavior fast_path_switches` checks that every TPC-H query returns identical rows with each path it selected disabled, on one and four drivers.

### Compare join estimates across storage formats

Build the probe and pass a read-only query to the comparison script. The probe uses
one local driver to measure cardinalities. Use the benchmark runner for timings.

```sh
cargo build -p goose-bench --example join-estimates
python3 scripts/compare-join-estimates.py tables.json query.sql \
  --probe target/debug/examples/join-estimates --output results --expect expected.json
```

Each entry in `tables.json` names one table and supplies its local `data` Parquet
path, Iceberg `metadata` path and numeric `snapshot` ID. Store the same rows in
both formats. The directory mount reads `<name>.parquet` for each table.
Use distinct output column lists for the leaves of each join component so the
script can verify which input each bit identifies across all three bindings.

The report records each enumerated subset's price, point estimate, upper bound
and source. The optional expectations file supplies `subset_count` and
`observations`. Each observation has a `mode` (mounted, parquet or iceberg),
`component`, `mask`, and `actual` row count. Set `max_q_error` for a point
estimate or `max_cost_ratio` for a risk-adjusted price. A certified upper bound
is checked whenever present. To execute a binding as well, supply
`"profile_limits": {"iceberg": {"max_q_error": 10, "min_match_fraction": 0.5}}`.
The executed plan must also have zero observed bound violations.

### Sampled filter selectivity

Setting `GOOSE_MICRO_SAMPLE=1` lets the optimizer evaluate a scan's predicates on
at most 65,536 rows of a local source with at least 100,000 rows. It does this only
when the predicates constrain several columns or the estimate fell back to a default.
`GOOSE_MICRO_SAMPLE=all` also samples object storage. Sampling is off by default.
To compare plans, estimates, timings and results with and without sampling, run:

```sh
cargo build --release -p goose-bench --example micro-sample
target/release/examples/micro-sample gen data 4000000 1
target/release/examples/micro-sample run data synthetic 5
target/release/examples/micro-sample run data tpch 3 5 7 8 9
```

### Cold reference comparison

An external runner can check an independently measured cold reference. Supply the intended candidate revision, query names and number of paired process blocks. Each pair uses the same dataset revision, storage profile and execution resources. The runner checks the returned rows before it sets `answers_match`.

```sh
python3 scripts/check-query-reference.py pairs.json --revision "$REVISION" --queries scan filter aggregate --blocks 5
```

The JSON envelope contains `candidate_revision`, `reference_revision`, `dataset_revision`, `storage_profile`, `"phase":"cold"` and a `pairs` array. Each entry has `query`, zero-based `block`, `candidate_seconds`, `reference_seconds` and `answers_match`. Every named query must be within 10% of its reference median by default. The command also prints the geometric mean. Missing measurements and incorrect answers fail the comparison.

The nightly SF100 workflow uses a Linux runner labeled `sf100`. Set the repository variables `GOOSE_SF100_MANIFEST` and `GOOSE_SF100_BASELINE` to the paths of the prepared dataset manifest and its historical report on that runner. The workflow runs on the default branch at eight threads and archives both the first report and any repeat for 30 days. A slowdown must exceed the percentage threshold and three times the sum of the baseline and current median absolute deviations. The same workload must cross both thresholds on an automatic second run to fail. Configuration or answer mismatches fail immediately. A maintainer promotes a report only after reviewing its input revision, answers, execution settings and timings. Preserve the prior version and record the source commit and run ID when switching the runner baseline. Nightly runs never replace it automatically. An empty manifest variable leaves the nightly job disabled.

### Replaying seeded SQL checks

Each optimizer direction has an independent seed stream. To replay a failing
seed, use the direction and starting seed printed by the test. For example:

```sh
GOOSE_SQL_DIRECTION=subqueries GOOSE_SQL_TEST_SEED=17 GOOSE_SQL_TEST_CASES=1 \
  cargo test -p goose-test-utils --test optimizer_shapes -- --nocapture
```

Choose `joins`, `subqueries`, `aggregate_window`, `sets_ctes`, or `predicates`.
For a coverage failure, replay the whole reported interval so the denominator
matches. The tests count a seed once per rule that actually changed a plan.
They compare result rows against the bound-plan interpreter and repeat the
comparison with each rule disabled in turn. NoREC compares two equivalent
counts. CERT reports when adding a predicate increases a comparable
cardinality estimate.

The nightly GitHub-hosted workflow builds the test binaries once and divides
100,000 consecutive seeds per direction into 32 shards. It also runs the
original `seeded_sql` suite across the same seed interval. The workflow run
number selects the starting offset, so rerunning a job repeats its interval.

To compare the existing directional generator, independent random query trees
and coverage-guided mutations, run the opt-in planning search on a host with
a thread CPU clock:

```sh
GOOSE_SQL_SEARCH_CPU_MS=5000 cargo test --release -p goose-test-utils \
  --test optimizer_shapes compare_random_and_coverage -- --ignored --nocapture
```

Each search gets the same planning-thread CPU budget. The report includes
the number of candidate queries, distinct changed-rule sets and distinct
parent/child operator pairs. The guided search keeps queries that add coverage
and mutates their typed layers. After the timed portion, the test checks
retained queries against the interpreter with all rules enabled and with each
rule disabled in turn. A result mismatch prints the setup, original query and a
shorter query when removing layers preserves the optimizer stage and row
difference.

## Crate Dependency Boundaries

Declare dependency versions, paths and sources once in `[workspace.dependencies]` in the root `Cargo.toml`. Every member, including `xtask`, inherits them with `workspace = true`, and every entry in `[workspace.dependencies]` must be used by at least one member. Keep target conditions and member-specific features in the member manifest. `cargo x policy` checks inheritance for normal, build and development dependencies, including target-specific sections.

Use `[dev-dependencies]` for libraries needed only by tests, examples or Cargo benchmarks. A library or binary that runs outside the test harness needs its imports in `[dependencies]`, including the benchmark executables in `goose-bench` and the reusable fixtures in `goose-test-kit` and `goose-test-utils`. The fuzz targets have their own workspace root and lockfile in `fuzz/` (refresh `fuzz/Cargo.lock` whenever manifest changes affect transitive fuzz dependencies).

The policy enforces **exact normal direct dependency allowlists for all workspace packages** (`xtask/src/policy/deps.rs`), **zero workspace dev-dependency cycles** (`DEV_DEP_CYCLE_ALLOWLIST` in `xtask/src/policy/allowlists.rs` stays empty), **feature hygiene** (checked via Cargo's resolved `cargo tree -e features,normal --locked --target all` graph so shipping builds never activate `test-utils`, `bench-internals`, `credential-test-fixtures`, or `goose-test-utils/fuzz`, and libraries plus `goose-cli` never pull in `goose-test-utils`), and **per-file declaration-count ratchets for `thread_local!`, `task_local!`, and process-global singletons** (`xtask/src/policy/globals.rs`, a monotonic regression guard rather than a semantic proof over legacy allowlisted entries). `IO_ONLY` is `arrow-ipc`, `cache2`, `crc32fast`, `flate2`, `lz4_flex`, `opendal`, `opendal-http-transport-reqwest`, `roaring`, `snap`, and `zstd`.

- Core crates forbid normal dependencies on `goose-distributed`, `goose-format`, `goose-io`, `goose-parquet`, `goose-sample`, `tokio`, `serde`, `arrow-array`, `arrow-buffer`, `arrow-schema`, `parquet`, and every `IO_ONLY` crate: the pure CPU core (`goose-types`, `goose-variant`, `goose-value`, `goose-ir`, `goose-vector`, `goose-function`, `goose-optimizer`, `goose-parser`, `goose-exec`) stays strictly zero-I/O with zero `std::fs` or `std::net` code (`CORE_NET_ALLOWLIST = &[]`), and `goose-common` isolates the explicit host-OS boundary (`System` vs `Hermetic` clock, env, and cgroup probes). `goose-distributed` layers distributed stage DAG compilation, AQE, the three-tier shuffle reservoir, and framed TCP/tunnel worker transport strictly above `goose-exec` and pure in-memory `goose-format` without pulling async runtimes or storage clients. Upper crates may depend directly on core vocabulary crates (`goose-types`, `goose-value`, `goose-variant`) and `goose-parser` where natural rather than re-exporting shims or duplicating lexers.
- `goose-sql` owns the binder on top of `goose-parser`, `goose-function`, and `goose-ir`.
- `goose-format` owns portable native `.goose` metadata (`rkyv`), column encodings, and pruning indexes (`bytes`, `crc32fast`, `exn`, `goose-function`, `goose-ir`, `goose-vector`, `lz4_flex`, `rkyv`, `zstd` only). Keep storage clients, async runtimes, Parquet/Arrow, and higher engine layers out of this crate.
- `goose-parquet` owns synchronous Parquet decoding and pruning. It can use `lz4_flex`, `snap`, and `zstd` from `IO_ONLY` for page decompression. Keep storage clients, async runtimes, table formats and higher engine layers out of this crate.
- `goose-sample` owns bundled sample datasets and sample URI helpers.
- `goose-io` owns storage integration, `Goosefile` workspaces (`schemars` gated behind optional `workspace-schema`), and all remaining `IO_ONLY` dependencies. Must not depend on `goose-parser`, `goose-sql`, `goose-optimizer`, `goose-exec`, `goose-distributed`, `goose-session`, `goose-dataframe`, `goose-control`, or `goose-cli`.
- `goose-dataframe` owns the embedded Rust API, C11 ABI (`goose.h`), and the Rust allocator shared by the CLI and embedded library. Linux glibc on x86-64 and arm64 uses prefixed jemalloc. macOS and other targets use the system allocator. This crate must not depend on `goose-control` or `goose-cli`. `goosedb` is its thin public facade.
- `goose-control` owns the coordinator service (HTTP, PGWire, worker WebSocket channel, Web Console). Must not depend on `goose-cli` or `IO_ONLY` crates, and may depend directly on `goose-parser` and core vocabulary crates.
- `goose-cli` must not depend on `goose-format`, `goose-parquet`, `goose-sample`, `IO_ONLY` crates, `arrow-array`, `arrow-buffer`, `arrow-ipc`, `arrow-schema`, or `parquet`; it may depend directly on `goose-parser` for SQL lexing and statement splitting.
- `goose-test-kit` (`exn`, `goose-ir`, `goose-vector`, `tempfile` only) provides cycle-free value comparisons, pure I/O fault injectors, and low-level fixtures usable from any crate down to `goose-ir`/`goose-vector`.
- Test-only fixtures (`test-utils`, `credential-test-fixtures`, `bench-internals`) compile only under `cfg(test)` or opt-in features. Enable them only from `[dev-dependencies]` or opt-in features (`goose-test-utils` `fuzz`/`test-utils`, `goose-bench` `bench-internals`/`test-utils`), never from normal `[dependencies]` or `[features].default`. Workspace test runs enable them through dev-dependencies; run `cargo test -p goose-io --features test-utils` to include the simulated-store integration suites when testing `goose-io` alone.

See [docs/architecture/crates.md](docs/architecture/crates.md) for the complete 26-package dependency matrix.

## Query engine design

1. **General Optimization Only (Zero Overfitting)**: Every planner rule and execution optimization must derive from general relational properties (`LogicalProperties`), physical data layouts, and shared cost models. Never hardcode query templates, AST shapes, table names, or benchmark-specific shortcuts.
2. **Correctness & Pure Declarative SQL First**: Preserve exact type/NULL/overflow/NaN/decimal semantics, deterministic cancellation, and crash-safe recovery across all execution modes. Keep SQL strictly pure (`SELECT`/DML/DDL/`COPY`/`OPTIMIZE`); session mounts, secrets, settings, and `stage_execution_mode` (`auto | interactive | batch`) belong exclusively in `WorkspaceSpec`, `JobRequest`, and SDKs—never imperative SQL `SET`.
3. **Full Vectorization & Minimal Readable LOC**: Execute over 64-byte aligned vectors (`AlignedBuffer`, `SelectivityVector`, `GooseFrame`), compact width/macro-dispatched kernels (`macroweave`), and compiler auto-vectorization without hand-written CPU-specific intrinsics unless explicitly justified. Consolidate shared abstractions and prefer net-smaller, readable code over duplicated fast paths.
4. **Strict Crate DAG (`cargo x policy`)**:
   - `goose-common` (`GlobalContext`, `SimRuntime`) -> `goose-types` / `goose-variant` / `goose-value` -> `goose-ir` (`LogicalPlan`, `Expr`, `ErrorCode`) -> `goose-vector` (columns, `GooseFrame`, storage traits) -> `goose-function` (registry, `type_check`, kernels) -> `goose-parser` -> `goose-sql` | `goose-optimizer` | `goose-exec` (pure local morsel engine, `MemoryPool`, WFQ) -> `goose-distributed` (stage DAG, shuffle/AQE, TCP/tunnel transport; permitted to use pure in-memory `goose-format`).
   - `goose-io` supplies storage and scheduling to `goose-format` and `goose-parquet` through range readers and loaders. Core crates and `goose-cli` never depend on `IO_ONLY`, `arrow-*`, or `parquet`.
   - `goose-dataframe` (embedded `Database`/`Session`, 16-symbol C11 ABI, and facade `goosedb`) and `goose-control` (HTTP coordinators, active-active workers, Console) sit above the engine and storage layers; shared live runtime, instance, session, and per-query state should derive explicitly from a single root rather than duplicating state across embedded and server surfaces; `goose-cli` provides the single `goose` binary.
5. **Single Host Boundary, Explicit State Derivation & Foundational Stack**: Keep `goose-common` (`GlobalContext`, `SimRuntime`) strictly a pure host boundary (OS/env/clock/entropy/parallelism/cgroup/host-file reads), and derive/pass live runtime, instance, session, and per-query state explicitly rather than via `GlobalContext::global()`, `TypeId` dynamic extension bags, state-carrying `thread_local!`, `tokio::task_local!`, or mutable process-global singletons. Use `fastant::Instant`, `jiff`, `fastrace`, `logforth`, `exn::Result<T, CrateError>`, `asyncband`, `parking_lot`, and `cache2` (`chrono`, `std::time::Instant`, `tokio::sync::*`, `std::sync::{Mutex, RwLock, Condvar}` outside the dependency-free `goose-common`, `goose-ir`, and `goose-vector`, library `println!`/`eprintln!`, `Result<_, String>`, and `#[allow(...)]` are denied; use `#[expect(..., reason = "...")]` only when unavoidable).
6. **Strict Resource & Failure Governance**: Account every operator, exchange, and cache under `MemoryPool`, `ScanByteBudget`, `QueryDeadline`, 3-layer WFQ (`TenantTag`), and `DiskSpillRuntime`. Distinguish pipelined `interactive` pre-publication whole-query retry (`ScanCheckpoint`) from materialized `batch` stage-fragment replay.
7. **Clean-Sheet Repository Discipline**: Keep source, docs, tests, and commit messages self-contained—zero external engine/product names, comparative wording, `"inspired"` phrasing, or `docs/rfcs`. Keep external cross-engine harnesses outside the repository.

## Review checklist

Review the design before interpreting benchmark results.

1. Check the public entry point, how rules compose, and where the implementation enforces each invariant.
2. Use one implementation for each concept. For example, the binder consumes the parser's tokens and syntax tree.
3. Encode required transitions in types so a caller cannot omit a step and silently produce a wrong result.
4. Reject incompatible peers and formats with a stable error code before execution. Under memory pressure, spill the largest spillable consumer before returning a resource error.
5. Separate proven bounds from estimates. With only two row counts, their product bounds an equijoin. Plan choice accounts for the uncertainty of missing statistics. EXPLAIN shows the bound, the estimate and the source of each.
6. Name constants for their meaning and document their origin. Name modules for the layer they implement.
7. Write verifiable facts in documentation and commit messages. Associate measurements with the revision tested.
8. Describe the benefit of a rewrite in terms a reviewer can check, such as simpler rules, precise errors, or an invariant enforced by a type.

## Nine-Pillar Engineering Charter

| Pillar | Standard | Mechanical Gate |
| --- | --- | --- |
| 1. Crate boundaries | Keep core crates pure/synchronous and isolate codecs and storage in `goose-format`, `goose-parquet`, and `goose-io`. | `xtask/src/policy.rs` (`cargo x lint`) |
| 2. Foundational primitives | Use `fastant::Instant`, `jiff`, `fastrace`, `logforth`, `exn`, `asyncband`, and `cache2` (no `chrono`). | `clippy.toml` (`disallowed-types` / `disallowed-methods`) + `xtask/src/policy.rs` |
| 3. Typed errors & purity | Preserve `goose_ir::ErrorCode` end-to-end; forbid `Result<_, String>`, `println!`, and `eprintln!` in library crates. | `xtask/src/policy.rs` source policy checks |
| 4. Pure host boundary & explicit state derivation | Keep `goose-common` (`GlobalContext`) strictly a pure host boundary (env, clock, entropy, parallelism, cgroup, host files); derive and pass live runtime, instance, session, and per-query state explicitly rather than via process singletons or TLS; restrict `thread_local!` to performance caches (no `task_local!`) and process singletons to static facts/hardware probes; enforce path/endpoint confinement and URI/secret redaction. | `clippy.toml` `disallowed-methods` + `xtask/src/policy/allowlists.rs` (`HOST_BOUNDARIES`, `UNMANAGED_ALLOWLIST`, `THREAD_LOCAL_ALLOWLIST`, `TASK_LOCAL_ALLOWLIST`, `PROCESS_SINGLETON_ALLOWLIST`) |
| 5. Zero silent suppression | Fix warnings at the source; allow only reasoned `#[expect(..., reason = "...")]`; keep 13-line Apache-2.0 headers and clean dependencies. | `[workspace.lints.clippy]`, `hawkeye`, `cargo deny` |
| 6. Interface orthogonality & ABI | Keep CLI shorthands, SQL `OVERWRITE`/mount DDL, and protocol surfaces consistent; preserve the 16-symbol C11 ABI (`crates/goose-dataframe/include/goose.h`). | `scripts/verify-release.sh` in CI |
| 7. Principled execution | Base rewrites on relational properties and cost models; keep vector specialization under `MemoryPool`, selection-mask, deadline, and budget contracts. | Structural IDs, `MemoryPool` & spill tests |
| 8. Multi-mode verification | Validate semantics across local, distributed, spill, and protocol modes and guard regressions with deterministic benchmarks. | Differential oracle (`goose-test-utils`), `.slt`, `cargo x bench --quick` in CI |
| 9. Clean-sheet discipline | Keep code, docs, and commits self-contained without `docs/rfcs` or comparative wording. | `xtask/src/policy.rs` clean-sheet guard |

## Rust changes and regression tests

Follow the [Rust module and enum layout rules](AGENTS.md#rust-modules-and-enum-layout). After moving modules or conditional exports, check the affected library on its own with default features as well as with all features enabled. Workspace tests can enable additional features through dev-dependencies.

Name types for their role. Use `Options` for unvalidated caller input and `Config` for resolved settings. Logical and physical query plans have distinct engine contracts. Keep module interfaces small, avoid single-entry nested module directories (`foo/mod.rs` with one child), put imports at the top, and let [rustfmt.toml](rustfmt.toml) determine import grouping. Use the narrowest visibility that serves a production caller.

Place new integration, behavior, differential, and snapshot tests under each crate's `tests/` directory rather than growing inline `#[cfg(test)]` blocks inside `src/`. Any performance-sensitive PR (fast-path additions/removals, shuffle/exchange, memory/spill, or I/O scheduling) must include fixed-hardware before/after benchmark evidence in the PR description (reporting workload, scale, thread count, and latency/throughput delta) before merge.

### Test layers

Choose the smallest layer that can expose the regression. Give each test one reason to fail. Keep checks at a second layer when they establish a separate contract, such as cancellation releasing an active storage request after a query stops consuming rows.

| Command | Scope | Where to add a case |
| --- | --- | --- |
| `cargo x test --layer unit` | Private invariants, state transitions and algorithms | `tests/unit.rs` or `tests/unit/main.rs`. This also runs library, binary and test-enabled example harnesses. |
| `cargo x test --layer behavior` | Public API results, error codes, SQL semantics and plans | `tests/behavior.rs`, `tests/behavior/main.rs`, a focused contract suite, or `tests/sqllogictest/*.slt` |
| `cargo x test --layer integration` | Storage, worker coordination, spill, protocol and cross-mode interactions | `tests/it/main.rs` or a dedicated integration matrix |

Put `--layer` first after `test`. Append a name filter or `-- --list` to narrow or inspect a run. The runner discovers targets from Cargo metadata. External suites named `unit` run in unit. Suites named `it` and the standalone matrices in [external_test_layer](xtask/src/workspace.rs) run in integration. Other external suites run in behavior. Run `cargo x test` locally for all three layers and doctests. CI reports each layer in a separate step of the same OS and Rust version job and runs `cargo test --workspace --doc` for doctests. A failing layer leaves the other layers enabled so each reports its own failures.

Use a barrier, notification, or controlled clock for scheduling and latency. `cargo x policy` rejects new `thread::sleep` and `tokio::time::sleep` calls in `crates/*/tests/`; only a test of a real timeout or process lifecycle may raise its file's count in `TEST_WALL_CLOCK_SLEEP_ALLOWLIST` (`xtask/src/policy/allowlists.rs`). Set timeouts to bound waits for progress. Verify cache hits, admission, cleanup and work saved with returned data, counters or observed state. Use benchmarks for throughput comparisons.

The SQL runner gives each top-level `.slt` file its own test, session, workers and scratch directory, so files run concurrently. Add a new file to `slt_tests!` in [sql_logic.rs](crates/goose-test-utils/tests/common/sql_logic.rs); a check fails for a file without a test. Keep related setup and queries in one file. Behavior tests run standard suites with one and four local drivers. Integration tests repeat them under memory pressure and on TCP workers. The plan expectations in `rbo.slt` run with one driver. Each `query` declares one type character per output column, including for empty results. Use `rowsort` when order is unspecified and `nosort` to check an explicit order.

### Numerical result comparisons

Every result column compares exactly unless the test names a bound for it. Tests and verification harnesses compare typed values through [`ResultPolicy`](crates/goose-test-kit/src/comparison.rs) (re-exported by `goose-test-utils`). Each column takes `Comparison::Exact`, `Comparison::Ulp { max, justification }`, or `Comparison::Relative { max, justification }`.

| Class | Values | Comparison |
| --- | --- | --- |
| 0 | Integers, decimals, strings, binaries, booleans, temporal values, NULL, `COUNT`, `MIN`, `MAX`, single-threaded float results, and codec round trips | Exact |
| 1 | Float reductions with a fixed partition and merge topology | Bit-exact, or `Ulp` with the reason the order varies |
| 2 | Float `SUM`, `AVG`, `STDDEV`, `VARIANCE`, `COVAR` and `CORR` merged in arbitrary parallel order, and platform transcendental functions | `Ulp` or `Relative` with a justification |

A bound applies only to a floating-point column. `Relative` takes a finite `max` in (0, 1) and has no absolute floor near zero. `R` columns of a `.slt` query compare exactly: floats as their shortest round-trip text (`NaN`, `inf`, `-inf`, and `0` for either zero) and decimals with their full scale. A `query` or `query_oracle` takes a bound from a directive placed immediately before it, one per column: `policy <column> ulp <max> <justification>` or `policy <column> relative <max> <justification>`. The column is 1-based and must be a float column (type `R` in a `query`). The justification needs at least three words.

Float values follow SQL semantics by default: every `NaN` equals `NaN` and `-0.0` equals `0.0`. Codec, wire and spill round trips use `ResultPolicy::bitwise()` to require identical bit patterns.

`python3 scripts/check-test-tolerances.py` rejects absolute-difference comparisons, approximate-equality helpers, precision-limited formatting used for comparison, float coercion in comparison functions, module-level tolerance constants, unjustified bounds, and malformed `policy` lines. It checks Rust test code, `crates/goose-bench/src`, `crates/goose-test-utils/src`, Python scripts and tests, and `.slt` files. Estimator, sampling, data generator and timing checks that must stay approximate are listed in [scripts/test-tolerance-allowlist.json](scripts/test-tolerance-allowlist.json). Each entry names the path, rule and enclosing function and gives a justification. The check fails on an entry that matches no finding. Pass file paths to check only those files.

### Distributed layout property tests

Run `cargo test --locked -p goose-distributed --test unit layout_property` for the fixed-seed suite.
Filtered CI jobs check the same arguments with `-- --list` first and fail if no tests match.
Set `PROPTEST_CASES=10000` and `PROPTEST_RNG_SEED` to a recorded unsigned integer
to replay a longer run. The nightly SQL correctness workflow logs its random seed and
runs 10,000 cases per property, including the TCP adaptive join check. Proptest shrinks a failure and saves its seed in
`proptest-regressions/`; commit the regression file with the fix.

### Seeded SQL correctness tests

The workspace tests run 12 reproducible cases with one and four drivers. Each case generates nullable integer relations, a nested predicate and a join, checks the typed results against the row interpreter, and verifies that the true, false and unknown partitions together preserve every original row. Each seed includes matching keys, duplicate rows, and an unmatched left key. The test checks that at least one predicate keeps a group of two or more rows while filtering out other joined rows. For left joins it also checks the NULL-padded row. It compares every attempted predicate, including ones that filter out all rows. After eight random predicates it uses a predicate with known passing and failing rows. Run with `-- --nocapture` to see coverage counts for each driver configuration.

Run a longer sweep with `GOOSE_SQL_TEST_SEED=1000 GOOSE_SQL_TEST_CASES=1000 cargo test -p goose-test-utils --test seeded_sql`. To replay a failure, use the reported seed and set `GOOSE_SQL_TEST_CASES=1`. The failure includes SQL with the input rows inline.

The reference evaluator and execution engine share the bound plan, so a type inference or implicit cast error introduced during binding can affect both results equally.

Run `cargo test -p goose-test-utils --test sql_ecosystem_pushdown_grill` for
the fixed layered queries and the one- and four-worker physical plans in
`tests/optimizer/ecosystem/`. To update these plans after an intentional
change, rerun with `UPDATE_SNAPSHOTS=1` and review the diff. A generated
failure reports the case number and SQL. Use `generated(i)` with that case
number to reproduce its query independently.

### Deterministic simulation

A `SimRuntime` (`crates/goose-common/src/runtime/`) installed with `GlobalContext::isolated().simulation(runtime)` replaces the monotonic clock, entropy, and table hash seeds for everything that reads the context. Under it, `MorselThreadPool` runs every logical driver of a scope on the calling thread: the seed chooses the next runnable driver, a quantum lasts a seeded number of `QuantumBudget::should_yield` calls, each call advances virtual time by one unit, and the clock jumps to the next timer when no driver can run. Credit-paced shuffle producers, blocking-root shuffle output, and result streams run as coroutines that hand control back and forth with the scheduler or consumer, so exactly one thread runs at a time and a result stream holds at most one batch. They keep a host thread for their stack only because the exchange inbox and shuffle writer wait for credit inside synchronous calls; both sides wait only on the hand-off itself, never on a timed wait or sleep, and a coroutine's checkpoints draw on its driver's quantum. Keep that strict turn-taking until those paths become resumable state machines. The first error of a scope retires its siblings, and every blocked driver looks at its source again whenever timer events run. `QueryDeadline` uses `GlobalContext::monotonic_ns`, so deadlines follow virtual time. Unfinished drivers with nothing runnable and no timer stop the run as a deadlock; an exhausted event budget stops it as a livelock. Each failure reports the seed, scenario, virtual time, last event, last injected fault, violated invariant, and trace digest. Without a runtime, the host pool, WFQ scheduling, and randomized hashing are unchanged.

```sh
GOOSE_DST_SEED=42 cargo run -p goose-test-utils --bin goose-dst
GOOSE_DST_SEED=1000 GOOSE_DST_SEEDS=200 GOOSE_DST_SCENARIO=sql cargo run --release -p goose-test-utils --bin goose-dst
cargo test -p goose-test-utils --bin goose-dst
```

Each passing run prints one line with its trace and result digests; the same seed prints the same line in every process. Network and storage simulations schedule `SimEvent`s on the runtime's timer wheel, draw from their own `EntropyDomain`, and ask `SimRuntime::inject` whether a `FaultPoint` fires. `cargo x policy` rejects a new production call site that reads the host clock, draws host entropy, or spawns a host thread or task outside `GlobalContext` and the runtime. Existing call sites are listed with per-file counts in `UNMANAGED_ALLOWLIST` (`xtask/src/policy/allowlists.rs`); lower a count when a call site moves behind the runtime boundary.

### Adversarial SQL and `.goose` corruption suites

`cargo test -p goose-dataframe --test sql_adversarial_diff` compares SQL results with a reference
evaluator written directly over Rust structs, independent of the binder and planner. Its tables
mix fixed edge rows (NULLs, empty strings, `i64::MAX`, NaN, signed zeros, infinities, decimal
bounds, duplicate and skewed keys) with seeded random rows. The queries cover three-valued
logic, `NOT IN` and quantified subqueries, correlated subqueries, shadowed CTE names, window
frames, `ROLLUP`/`CUBE`/`GROUPING SETS` with `HAVING`, guarded division, and outer, semi, anti
and non-equi joins, each on one driver and on four drivers with tiny batches. Expected
semantics follow [the type rules](docs/reference/sql/type-rules.md).

`cargo test -p goose-io --test goose_db_corrupt_adversarial` truncates, bit-flips and re-seals
valid multi-stripe `.goose` files and reads them through the local-file reader and an in-memory
object store. A read must fail with an error or return exactly the original rows. One test
repeats the absurd row-count cases in a child process limited to 2 GiB of address space, so an
allocation sized from untrusted metadata fails the test instead of passing on overcommit.

### Fuzzing untrusted input

`fuzz/` holds coverage-guided targets for the `Variant`, `.goose`, distributed wire, HTTP, SQL,
and Arrow C Data Interface decoders. It is a separate Cargo workspace that needs nightly
`cargo-fuzz`. The workspace tests also replay each target's seeds and a fixed set of
mutations (`cargo test -p goose-test-utils --test fuzz_smoke`). When you change a decoder or
parser, run its target for a few minutes. Add a seeded regression test for any crash it
finds. See [fuzz/README.md](fuzz/README.md).

### Optimizer plan snapshots and transform traces

SQL fixtures in `tests/optimizer/` run through the public EXPLAIN entry point and snapshot
both logical and physical plans. Run `cargo test -p goose-dataframe sql_optimizer_plans`.
Focused optimizer rule tests compare the full indented plan, including scan projections,
pushed predicates and join keys. Run `cargo test -p goose-optimizer`. On a mismatch,
inspect the diff and the adjacent `.snap.new` file. To accept an intentional plan
change, run the affected test with `INSTA_UPDATE=always`, review the resulting
`.snap` diff, and commit it with the optimizer change.

When diagnosing an optimizer issue (missed rewrite, unexpected plan shape, fixed-point
drift, or verification failure), start by tracing the query with `cargo x trace-opt` to
locate the first diverging pass before modifying any rule:

```sh
cargo x trace-opt --facts --verify "CREATE TEMP TABLE t(a INT, b INT); SELECT a FROM t WHERE a = b AND a = 1"
cargo x trace-opt --all-passes --why-not JoinReductions --tpch 0.01 "SELECT * FROM lineitem LIMIT 5"
```

Every optimizer PR must include both a **positive** transform-trace snapshot (rule fires:
`initial -> [pass + facts] -> final`) and a **negative** guard trace snapshot (rule does
not fire, verified with `--all-passes` / `--why-not`) under `crates/goose-optimizer/tests/`
(never under `src/`).

Debug builds verify the plan after every optimizer rule that changes it and fail the
query with an internal error that names the rule and shows the plan before and after it.
`cargo test -p goose-dataframe --test behavior plan_verification` checks every TPC-H and
TPC-DS query this way. Fix a rule that breaks a plan rather than relaxing the verifier.
A defect that must wait for a later change goes into
`crates/goose-test-utils/tests/common/known_violations.rs` with a reproducing query in
`known_rule_violations_still_reproduce`; remove both with the fix.

The real-statistics suite plans the TPC-H and TPC-DS queries from the SF1 statistics in
`tests/optimizer/real_stats/` for one, four and sixteen workers. Each case in
`crates/goose-dataframe/tests/snapshots/` shows the SQL above its physical plans. Run
`cargo test -p goose-dataframe --test behavior physical_plans`.

### Physical plan alternatives

`ExecutionConfig::plan_overrides` ([config.rs](crates/goose-exec/src/config.rs)) forces a
join distribution, reverses join build sides, or fixes the number of aggregation phases. These
overrides are diagnostic and default to the cost-based choice.
`cargo test -p goose-test-utils --test physical_differential` runs the 22 TPC-H queries over the
SF 0.01 sample on one and four workers under each override. Every result must equal the
cost-based result exactly, and each override must change at least one plan. When a planner
choice gains a new alternative, add an override and a case there.

## Documentation and release notes

Follow the [documentation style guide](docs/contributing/doc-style.md) when writing guides, architecture pages, and changelog entries.

Describe observable results, errors, and resource ownership at the API boundary. Link to files with repository-relative paths. Keep setup and operating instructions current in [the guides](docs/). Put historical changes in [CHANGELOG.md](CHANGELOG.md).

Maintain the Unreleased section against the last published version. Group related changes by their effect on callers. A performance entry names the workload and data scale; a breaking change describes what the caller must update. Fold fixes made during development into the final description of that feature. Internal tooling changes belong in the PR description.

## Publishing a release

The release workflow refuses to build when the tag disagrees with `Cargo.toml`'s `[workspace.package].version` or `python/pyproject.toml`'s `project.version`, so bump both before tagging. The tag is `v<version>`; the publish job also checks that the archives carry that version.

Uploads go to PyPI through the `pypi` environment, which requires an approval. Two rules keep a version uploadable:

- **Never delete a file from PyPI.** A deleted filename cannot be reused, not even for the same version, so a release that loses its sdist cannot regain it; only a new version can carry it.
- **Test uploads use a development version** (for example `1.0.0.dev0`), never a version you intend to release. Uploading and removing a real version's file burns that filename permanently.

If a filename was already burned, publish the rest of the version rather than bumping just to restore one file, and say in the release notes which file is missing and where else it can be obtained.

## Commits and pull requests

Give each commit and pull request a subject of the form `type: imperative summary` or `type(scope): imperative summary`. Choose a [configured type](.github/semantic.yml) and use the scope to name the affected subsystem when it helps. For example, `fix(io): preserve null rows in dictionary scans`. Use the commit body to explain why when the subject alone leaves the reason unclear.

The title check covers pull requests. When squash-merging, verify that the resulting commit subject follows the same convention.

In the PR description, summarize the observable change, its motivation, and the checks you ran. Include the input and expected result for a query fix. For performance changes, report the comparison method, scale, thread count, and mechanism measured. Include design notes when a reviewer needs to understand a tradeoff.
