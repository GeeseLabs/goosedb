# Operator and function micro-benchmarks

A deterministic suite that measures GooseDB one operator or one function
family at a time, and writes a JSON receipt that the docs site can show as is.

- **Self-contained.** Every query reads `generate_series`, so there is no
  data to download or generate, and any machine reproduces the same inputs.
- **Checked.** Every run must return the exact answer pinned in
  [`cases.py`](cases.py) (floating-point columns compare with a 1e-9 relative
  tolerance, `approx_count_distinct` within 2%). A fast wrong answer fails the
  case and makes the runner exit non-zero.
- **Fast.** The full suite takes about a minute on a 16 vCPU machine.
- **No dependencies** beyond Python 3.9+ and a release build of the CLI.

## Running

```bash
cargo build --release -p goose-cli
python3 benchmarks/ops_funcs/run.py
```

The receipt is written to `benchmarks/ops_funcs/results/latest.json`
(ignored by git). Useful options:

| Option | Effect |
| --- | --- |
| `--goose PATH` | CLI binary (default: `$GOOSE_BIN`, `target/release/goose`, then `PATH`) |
| `--filter TEXT` | Only cases whose id, category or name contains `TEXT` (repeatable) |
| `--kind operator\|function` | Only operators or only functions |
| `--threads N` | Execution threads (default: all CPUs) |
| `--warmup N` / `--runs N` | Unmeasured and measured runs per case (default: 1 and 3) |
| `--out PATH` | Receipt path |
| `--git-sha SHA` | Revision the binary was built from (default: `HEAD` of this checkout) |
| `--allow-busy` | Measure even when the host is already loaded (see below) |
| `--list` | Print the selected cases and exit |
| `--validate RECEIPT` | Check an existing receipt against the schema and exit |

To publish a run on the docs site:

```bash
python3 benchmarks/ops_funcs/run.py --out docs/.vitepress/data/ops-funcs-latest.json
```

Run the unit tests (catalog, result checks and schema) with:

```bash
python3 -m unittest benchmarks/ops_funcs/test_ops_funcs.py
```

## Registry coverage

The suite includes 47 larger workloads and 175 registry probes. Together they
exercise SQL for the default scalar, aggregate, window, binary and unary
entries in `crates/goose-function/src/registry.rs`. This measures whole SQL
queries, including input generation and result reduction. The optimizer may
rewrite an expression. Coverage does not imply that every overload, physical
kernel or execution path ran.

Run only the probes with `python3 benchmarks/ops_funcs/run.py --filter registry`.
Each reads 100,000 integers. Every decimal digit occurs 10,000 times, so
sums can be checked against a single ten-row cycle. Sampling uses a fixed
seed and checks cardinality. The two standard deviation cases use integer
and floating inputs to select different implementations.

Edit `registry.rs` to add probes. The generated table is checked in so running
the suite with a prebuilt CLI does not require a compiler. Its columns are
kind, family, entry, category, SQL, input rows and expected JSON scalar.
From the repository root, regenerate and check it with:

```bash
cd benchmarks/ops_funcs
mkdir -p results
rustc --edition 2024 registry.rs -o results/catalog
results/catalog > registry.tsv
cd ../..
cargo test --locked -p goose-function --test benchmark_registry
```

The workspace tests compare the table byte for byte and enumerate the live
function registry. Each entry needs a probe or a mapping to a larger case
in `crates/goose-function/tests/benchmark_registry.rs`.

## What is measured

Each case runs in a fresh `goose sql` process: `--warmup` unmeasured runs,
then `--runs` measured runs. The runner refuses to start when the 1-minute
load average already exceeds a quarter of the CPUs, because numbers taken on
a busy host are not comparable; `--allow-busy` overrides this for smoke runs.

| Field | Meaning |
| --- | --- |
| `median_ms`, `min_ms`, `max_ms` | Engine-reported query wall time across the measured runs (process start-up excluded) |
| `rows_processed` | Input rows read: both sides of a join or set operation, candidate pairs for the cross join |
| `bytes_scanned` | Logical input size: 8 bytes per INT64 value read |
| `throughput_mrows_per_sec`, `throughput_mb_per_sec` | `rows_processed` and `bytes_scanned` divided by `median_ms` |
| `peak_rss_mib` | Highest peak resident memory of the process over the measured runs |
| `cpu_avg_cores` | Median over the measured runs of (user + system CPU time) / process wall time |

`cpu_avg_cores` covers the whole process, including start-up, so it reads
slightly low for the shortest queries. Compare it with `meta.threads`: a
value near 1 points at a serial bottleneck.

## Cases

Operators: scan and filter (1% and 50% selectivity, dense arithmetic), hash
joins (1:1 unique keys, fact-to-dimension, semi, anti), a cross join with a
residual filter, set operations (`INTERSECT`, `EXCEPT`, `UNION ALL`, `UNION`),
aggregation (global, low- and high-cardinality `GROUP BY`, global and grouped
`COUNT(DISTINCT)`), full sort and TopN, and window operators (running `SUM`,
partitioned `ROW_NUMBER`).

Functions: string (`substr`, `lower`/`upper`, `concat`, `split_part`, `LIKE`,
`ILIKE`), regex (`regexp_matches`, `regexp_replace`), date/time
(`date_trunc`, `extract`, `date_add`/`date_diff`, string-to-timestamp casts,
`strptime`), JSON (`JSON_EXTRACT`, nested subscripts), cast and math
(int/string/double/decimal casts, bitwise operators, `sqrt`/`ln`), aggregate
functions (`percentile_cont`, `approx_count_distinct`, `string_agg`,
`array_agg`) and window functions (`lag`/`lead`, `rank`).

To add a case, append a `Case` to `OPERATORS` or `FUNCTIONS` in
[`cases.py`](cases.py) with its pinned answer, computed independently of
GooseDB, and keep the category within the set listed in
[`test_ops_funcs.py`](test_ops_funcs.py).

## Receipt schema (version 1)

The format is frozen; [`schema.py`](schema.py) builds and validates it.

```json
{
  "schema_version": 1,
  "suite": "ops-funcs",
  "meta": {
    "git_sha": "1ec8d805",
    "date_utc": "2026-12-18T08:00:00Z",
    "hardware": "16 vCPU x86_64 Linux",
    "threads": 16,
    "build_profile": "release",
    "warmup_runs": 1,
    "measured_runs": 3
  },
  "summary": { "total_cases": 47, "passed": 47, "failed": 0, "total_median_ms": 7402.5 },
  "cases": [
    {
      "id": "op-agg-count-distinct-int",
      "kind": "operator",
      "category": "Aggregate",
      "name": "COUNT(DISTINCT int64), 10M unique keys",
      "sql": "SELECT count(DISTINCT value) FROM generate_series(1, 10000000) t(value)",
      "rows_processed": 10000000,
      "bytes_scanned": 80000000,
      "median_ms": 135.5,
      "min_ms": 131.2,
      "max_ms": 140.8,
      "throughput_mrows_per_sec": 73.8,
      "throughput_mb_per_sec": 590.41,
      "peak_rss_mib": 223.7,
      "cpu_avg_cores": 6.9,
      "status": "ok",
      "notes": ""
    }
  ]
}
```

`kind` is `operator` or `function`. `status` is `ok` or `failed`; a failed
case keeps its zeroed measurements and explains the failure in `notes`.
`summary.total_median_ms` is the sum of `median_ms` over passing cases.
