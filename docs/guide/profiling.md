---
title: Profiling & Observability
description: Inspect query plans and diagnose bottlenecks with EXPLAIN ANALYZE, offline HTML operator reports, goose perf CPU flame graphs, and goose-flow-v0 timeline traces.
---

# Profiling & Observability

GooseDB provides four complementary ways to inspect query plans and execution bottlenecks without external APM agents: `EXPLAIN` plan trees, per-query HTML operator profiles, `goose perf` thread and CPU stack captures, and `goose-flow-v0` live dataflow traces.

## 1. `EXPLAIN` & `EXPLAIN ANALYZE`

Prefix any `SELECT`, `INSERT`, `COPY`, or `CREATE TABLE ... AS` statement with `EXPLAIN` to inspect the logical and physical plans without executing data movement, or `EXPLAIN ANALYZE` to run the query and print actual per-operator metrics:

```sql
EXPLAIN CALL sample_query('tpch', 6);
EXPLAIN ANALYZE SELECT o_orderstatus, COUNT(*) FROM sample.tpch.orders GROUP BY 1;
EXPLAIN ANALYZE VERBOSE CALL sample_query('tpch', 9);
```

- **`EXPLAIN ANALYZE`** prints a numbered physical operator tree with input and output row counts, accumulated operator wall time across worker threads, and planner cardinality estimates.
- A global `ORDER BY ... LIMIT` (`TopNExec`) reports its driver ingest time and its final merge time, including any spill preparation (`topn_ingest_ms`, `topn_merge_ms`; the operator's wall time is their sum, plus the time of a spilled sort that finishes the merge), sort-key comparisons that decide which rows are kept (`comparisons`: each threshold a row is tested against, the shared cutoff and the retained `fetch`-th row, counts separately, plus comparator calls ranking a batch's survivors, each survivor tested against the heap root, and each candidate tested while merging drivers; comparisons that only maintain heap order, sort the final candidates or run inside a spilled sort are not counted), candidates evicted by better rows (`replacements`), input rows copied into a candidate set, including copies discarded when a later memory charge is refused (`payload_copies`), and scan splits skipped because their statistics cannot reach the result (`topn_pruned_splits`). Skipped splits are accounted differently by progress and by the scan byte limit. Scan progress plans every surviving row group and counts a skipped one as completed when it is skipped, so progress still reaches 100%; the scan's `bytes_scanned` likewise reports the planned bytes, skipped row groups included. The finite `max_scan_bytes` ledger is charged only for bytes actually decompressed, so a skipped row group consumes none of it, and the scan's output rows count only the row groups actually read. Structured profiles and query history carry the same counters in a `topn` object (`ingest_ns`, `merge_ns`, `comparisons`, `replacements`, `payload_copies`, `pruned_splits`) on TopN nodes.
- **`EXPLAIN ANALYZE VERBOSE`** adds cardinality estimate provenance, certified upper bounds alongside point estimates, join search components, and local scan CPU sampling (`sampled_source_cpu_ms` vs. `sampled_source_wall_ms`).

### Choosing an output format

`FORMAT TEXT` is the default. Use `FORMAT JSON` to return one row with a single UTF-8 column named `plan`. The CLI prints the document directly.

```sql
EXPLAIN FORMAT JSON SELECT 1;
EXPLAIN ANALYZE FORMAT JSON SELECT 1;
```

The `Explain` root groups the optimized logical and physical plans. With `ANALYZE`, the `Execution Profile` root reports query totals and contains the observed operators. Each node has an `operator` name, an ordered `attributes` object and a `children` array. Measured nodes also have a `metrics` object. Attribute and metric values are strings.

## 2. Offline HTML Operator Profiles (`goose perf` & REPL `.perf`)

Capture a self-contained offline HTML operator tree from any local or remote query with `goose perf` (or inspect JSON profiles from `goose sql --perf --format json` / `job.profile` in `pygoose`):

```sh
goose perf --out ./capture "CALL sample_query('tpch', 9)"
goose perf export ./capture --out operators.html
```

In the interactive REPL, enable continuous profile export with `.perf export operators.html` (or `.perf export --no-sql operators.html` to omit SQL text and literals) and disable it with `.perf off`.

For distributed queries executed on workers (`goose perf --connect http://127.0.0.1:8080 --out ./capture ...`), open the **Critical path** panel in `operators.html`:
- **Saved at 2×** estimates how much earlier the final result would arrive if a given stage group ran twice as fast.
- **Show all groups** highlights parallel stage branches that bound the overall speedup.

Machine-readable operator trees are also embedded under the `profile` key when running `goose sql --perf --format json` or inspecting `job.profile` in `pygoose`.

## 3. Thread Timelines & CPU Flame Graphs (`goose perf`)

When operator counters point to a CPU-bound or stalled stage, `goose perf` executes one SQL statement in a dedicated process and captures exclusive thread intervals alongside `199 Hz` CPU stack samples (on Linux, CPU stack sampling uses `perf` when available and gracefully falls back to an operator-only timeline report with a notice if `perf` is missing or restricted):

```sh
# Build goose with debug symbols preserved so stack frames resolve cleanly
cargo rustc --release --locked -p goose-cli --bin goose -- -C strip=none

# Capture operator intervals, Perfetto trace, and CPU samples into ./capture/
target/release/goose perf --file query.sql --threads 4 --out capture
```

Each capture writes a fresh output directory containing:
- **`capture/profile.gprof.jsonl`** — Single-file `goose-profile-v1` NDJSON archive unifying the operator DAG, timeline lanes, memory samples, and distributed shuffle/critical-path summaries (see [Profile Format](../reference/profile-format.md)).
- **`capture/profile.html`** — Zero-dependency offline interactive viewer combining the operator tree, zoomable thread/driver timeline, wait reasons, and sampled CPU stacks.
- **`capture/trace.json`** — Chrome/Perfetto trace showing OS thread tracks and logical morsel drivers.
- **`capture/profile.json`** — Raw operator counts, exclusive thread CPU nanoseconds, and OS scheduler counters (Linux `procfs` context switches, runqueue time, page faults, and `host_vcpu_steal`; macOS instructions and cycles).
- **`capture/cpu.json`** — `199 Hz` stack recording compatible with `samply load capture/cpu.json` (requires `perf` access on Linux).

Re-export a saved capture directory or `.gprof.jsonl` profile to HTML, redacted `.gprof.jsonl`, or static SVG (`<= 16 MiB`) without re-running the query:

```sh
goose perf export capture --out query.gprof.jsonl
goose perf export capture --out report.html
goose perf export capture --out shared.html --no-sql
goose perf export query.gprof.jsonl --out report.html
goose perf export capture --out preview.svg
```

For queries run on a coordinator (`goose serve` / `goose ui`), download any job's `goose-profile-v1` archive directly via `GET /api/v1/jobs/{id}/profile` (append `?redacted=true` to strip SQL text and plans).

## 4. Recording `goose-flow-v0` Execution Timelines

GooseDB includes an opt-in low-overhead dataflow sampler that emits periodic `goose-flow-v0` JSON Lines traces for visual playback. Flow sampling activates only when **both** `GOOSE_FLOW_SAMPLE_MS` (positive integer milliseconds) and `GOOSE_FLOW_SAMPLE_OUT` (output `.jsonl` path) are set:

```sh
GOOSE_FLOW_SAMPLE_MS=20 GOOSE_FLOW_SAMPLE_OUT=trace.jsonl \
  goose "CALL sample_query('tpch', 9)"
```

You can use the same environment variables with `pygoose` scripts or `goose serve` / `goose worker` processes. When unset, the sampler allocates zero state and adds no per-batch accounting overhead.

Each `goose-flow-v0` trace records:
- **Header & plan topology**: A deterministic query hash (never raw SQL text), operator DAG nodes, and pipeline edges.
- **Periodic operator rows**: Cumulative `rows_in`, `rows_out`, `bytes_in`, and `bytes_out` per plan node at each `sample_ms` tick.
- **Worker resource rows**: Live `MemoryPool` reservations (`mem_bytes`), active on-disk spill (`disk_bytes`), cumulative remote `GET` volume (`s3_bytes_read`), buffered column prefetch (`prefetch_bytes`), `cpu_busy` utilization, and per-thread active operator IDs where supported.

Open [`/benchmarks/flow`](../benchmarks/flow.md) in your browser and drag `trace.jsonl` onto the canvas to scrub through live operator throughput, memory pressure, and thread heat over time.

See [Observability Architecture](../architecture/observability.md) for trace invariants and [Operations Runbook](./cluster/operations-runbook.md) for Prometheus `/metrics` and JSON execution logs.
