---
title: Reproduce Benchmarks
description: Step-by-step instructions and repository scripts to reproduce the paired GooseDB vs DuckDB 2.0.1 cold-cache SF100 benchmark chart.
---

# Reproduce Benchmarks

Everything needed to reproduce the [SF100 comparison chart](./index.md) between GooseDB and DuckDB `2.0.1` lives in `scripts/bench/` and runs locally without external services.

## 1. Check out the measured revision and install both engines

Requirements: Linux x86-64/arm64 (for `posix_fadvise` + `mincore` cold-cache verification), Rust toolchain (MSRV 1.98.0 or stable), and Python 3.10+.

```sh
git clone https://github.com/GeeseLabs/GooseDB.git
cd GooseDB
# Exact commit measured in the 2026-12-10 AWS i8g.4xlarge chart:
git checkout 3ed2aecf29a2da4d90f41dfe898012e665b0ffa1

# Build the GooseDB Python extension (`pygoose`) in release mode
cargo build --release -p goose-dataframe
pip install -e ./python

# Install the exact DuckDB baseline version
pip install duckdb==2.0.1
```

## 2. Generate local Zstandard Parquet datasets

Both engines read the exact same local Zstandard-compressed Parquet files.

For TPC-H (8 tables, 22 queries), use the repository's built-in generator:

```sh
# Quick smoke test at SF1 (~300 MB)
cargo x tpchgen --sf 1 --out ./data/tpch-sf1

# Full SF100 (~30 GB on disk)
cargo x tpchgen --sf 100 --out ./data/tpch-sf100
```

For TPC-DS (24 tables, 99 queries), generate SF100 tables as Zstandard Parquet files (`<table>.parquet` or `<table>/*.parquet`) under `./data/tpcds-sf100` using standard `dsdgen` + Parquet conversion, and place the query SQL map (`{"Q01": "SELECT ...", ...}` or `{"DS01": "SELECT ...", ...}`) in a JSON file.

## 3. Run the paired cold-cache comparison

The paired benchmark harness lives in the repository:

- `scripts/bench/paired_cold.py` — orchestrates alternating cold pairs in fresh isolated subprocesses.
- `scripts/bench/cache_state.py` — evicts every input Parquet file from the Linux page cache via `posix_fadvise(POSIX_FADV_DONTNEED)` and asserts `0` resident bytes via `mincore()` (no root required).
- `scripts/bench/check.py` — verifies row-by-row output parity (`abs_tol=1e-9, rel_tol=1e-10` for floating-point values) before accepting timings.

### How each engine is configured

Both engines run inside a fresh Python subprocess per query repetition under identical resource bounds:

- **GooseDB (`pygoose`)**:
  ```python
  db = pygoose.connect(
      workspace=f'[catalogs.data]\nuri="{parquet_dir}"\n[defaults]\ncatalog="data"',
      num_threads=16,
      memory_limit_bytes=96 << 30,
  )
  ```
  After execution, `db.progress()["spilled_bytes"]` is asserted to equal `0`.
- **DuckDB `2.0.1`**:
  ```python
  db = duckdb.connect(config={
      "threads": 16,
      "memory_limit": "96GiB",
      "temp_directory": "",
      "max_temp_directory_size": "0B",
  })
  for f in parquet_files:
      db.read_parquet(str(f)).create_view(f.stem)
  ```
  DuckDB profiling (`system.total_bytes_spilled`) is enabled and asserted to equal `0`.

### Running the exact 16-thread, 3-pair cold protocol

On a 16-physical-core Linux host (matching our AWS `i8g.4xlarge` Graviton4 / 128 GiB RAM / 96 GiB engine cap / 0-swap configuration; on SMT hosts add `taskset -c 0-30:2` to pin 16 physical cores):

```sh
python3 scripts/bench/paired_cold.py \
  --parquet-dir ./data/tpch-sf100 \
  --queries ./queries-tpch.json \
  --threads 16 \
  --memory-gib 96 \
  --pairs 3 \
  --duckdb-version 2.0.1 \
  --out ./sf100-tpch-paired.json
```

Repeat with `--parquet-dir ./data/tpcds-sf100 --queries ./queries-tpcds.json` for TPC-DS. Each query executes 3 alternating cold pairs (`goose → duck`, `duck → goose`, `goose → duck`), verifies `resident_input_bytes == 0` before every run, checks `spill_bytes == 0` on both engines, and validates exact row parity. Per-query wall time is the median of the 3 cold runs; suite totals sum those medians, and overall time/memory ratios are geometric means across queries.

The published chart ran `DS67` and `DS97` with 5 pairs instead of 3 (`367` pairs total). To repeat either query alone, add `--filter DS97 --pairs 5` to the TPC-DS command.

> If you run on macOS or a smaller laptop, adjust `--threads` and `--memory-gib` and pass `--allow-warm-cache` when Linux `mincore()` eviction is unavailable.

## 4. Add the run to the site history

The site keeps every published run under `docs/.vitepress/data/sf100-history/`: one compact `<revision>.json` per run plus `index.json`, which lists each run's totals, ratios, counts, and parity in GooseDB commit order. The homepage chart and the default view of `/benchmarks/` show the newest entry; the History chart on `/benchmarks/` shows all of them.

One command converts the raw paired JSON, writes `sf100-history/<revision>.json`, and rebuilds `index.json`:

```sh
python3 scripts/bench/export_site_json.py \
  --input ./sf100-paired.json \
  --date 2026-12-10
```

The script reads the GooseDB commit date from `git log`, so run it in a checkout that contains the measured revision. It rejects a run that is not marked complete, has any pair without exact parity, or spilled. Omit `--date` only when the measurement date is unknown; the page then shows the commit date and labels it as such. Re-running the command for the same revision replaces that run. To rebuild `index.json` after deleting a run file, use `--reindex`.

## 5. GooseDB-only nightly regression suite (`cargo x bench`)

Separate from the 16-thread, 3-pair GooseDB vs DuckDB chart above, the repository includes `cargo x bench` for fast GooseDB-only regression checks:

```sh
# Fast 8-workload local smoke check (~50k rows, 1 warmup, 3 iterations)
cargo x bench --quick

# Nightly CI regression command (from .github/workflows/sf100.yml: 8 threads, 5 iterations)
cargo x bench \
  --query-suite /path/to/sf100-manifest.json \
  --threads 8 \
  --warmup 1 \
  --iterations 5 \
  --save-baseline ./sf100-current.json \
  --compare-baseline ./sf100-baseline.json
```

Use `scripts/bench/paired_cold.py` (16 threads, 3 cold pairs) to reproduce the cross-engine chart on the homepage and `/benchmarks/`, and `cargo x bench` (8 threads, 5 warm iterations in CI) to catch single-engine regressions between commits.
