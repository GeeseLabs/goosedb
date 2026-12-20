# Property-Based Performance Micro-Benchmarks (`perf-props`)

Executable performance invariants with deterministic seeded query generators and semantic-preserving rewrites. Every case validates canonical result-hash consistency alongside its performance envelope and writes a `schema_version: 1` JSON receipt.

## Properties

| Property | Invariant | Full Profile Envelope |
| --- | --- | --- |
| **P1 · Algebraic & Rewrite Symmetry** | Equivalent forms (`e = t3 + d` vs `t3 = e - d` vs `t3 + d = e` vs `e - t3 = d`, join side commutativity, comma vs explicit `JOIN ON`, `ON` vs `WHERE`, `IN` vs `EXISTS`) return identical hashes | `slow / fast <= 1.5x` |
| **P2 · Sibling Operator Parity** | Sibling operators over identical `generate_series` distributions (`COUNT/SUM/AVG/MIN/MAX(DISTINCT)`, `UNION/INTERSECT/EXCEPT [ALL]`, window `SUM/COUNT/AVG/ROW_NUMBER/LAG/LEAD`) | `slow / fast <= 2.0x` |
| **P3 · Parallelism Utilization** | Zero-I/O `>= 10M` scan, `>= 250k` small-input multi-way fanout join, and single-file Parquet parallel scan | `cpu_avg_cores >= 0.4 * threads` |
| **P4 · Linear Row & Width Scaling** | Row scaling (`N -> 4N`) and schema width scaling (`256 -> 1k -> 4k -> 16k`, configurable to `32k` via `--max-width`) | Sub-quadratic step scaling & bounded RSS |
| **P5 · Reference & Regression Envelope** | Cross-engine `goose / duckdb` ratio and version-to-version `--baseline` / `--prev-bin` ratio | Configurable envelope (default `<= 2.0x` DuckDB, `<= 1.25x` baseline) |

## Usage

```sh
# Build release binary
cargo build --release -p goose-cli

# Fast local smoke pass
python3 benchmarks/perf_props/run.py --profile smoke --allow-busy

# Full sweep against DuckDB with Markdown report
python3 benchmarks/perf_props/run.py --profile full --engine both \
  --out benchmarks/perf_props/results/latest.json \
  --markdown benchmarks/perf_props/results/latest.md

# Gate against a prior receipt
python3 benchmarks/perf_props/run.py --profile full \
  --baseline benchmarks/perf_props/results/baseline.json

# Run unit tests
python3 -m unittest benchmarks/perf_props/test_perf_props.py
```
