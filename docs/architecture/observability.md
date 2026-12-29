---
title: "16. Observability, goose-profile-v1 & Execution Profiling"
description: How GooseDB instruments queries with near-zero idle overhead — EXPLAIN ANALYZE, goose-profile-v1 NDJSON with 4-stage compaction, unified Profile Player, distributed shuffle & critical-path counterfactuals, and /metrics.
---

# 16. Observability, `goose-profile-v1` & Execution Profiling

Performance debugging in analytical engines usually suffers from fragmented, mutually incompatible telemetry: `EXPLAIN ANALYZE` shows static totals without telling you *when* a stall happened, CPU flame graphs have no operator DAG context, distributed captures blow up to hundreds of megabytes on 16-worker queries, and sharing a profile with another engineer risks leaking sensitive customer SQL.

GooseDB unifies query observability around one canonical, streamable artifact—**`goose-profile-v1` (`.gprof.jsonl`)**—backed by zero-overhead idle instrumentation hooks and one shared **Console Profile Player** that renders live cluster jobs, offline HTML reports, and local captures identically.

<ArchDiagram id="observability-pipeline" />

## Four Coordinated Surfaces

Every bottleneck traces directly to an operator node, OS thread, worker fragment, or I/O device across four surfaces:

1. **`EXPLAIN ANALYZE`**: joins optimizer row estimates directly to measured physical operator costs and Iceberg file/row-group pruning counts.
2. **`goose-profile-v1` (`.gprof.jsonl`) & `--perf` / `--perf-out`**: captures static operator metrics, live dataflow ticks, OS thread CPU heat, allocator/RSS curves, swimlanes, distributed shuffle edges, and critical-path counterfactuals into one bounded, redactable NDJSON file.
3. **Unified Console Profile Player (`Profile ⌘4` / offline HTML / `?mode=player`)**: replays dataflow over the plan DAG, plots per-thread CPU heatmaps and timeline swimlanes, and diffs two captures side by side.
4. **Prometheus `/metrics`**: exposes live fleet counters for tenants (`goose_tenant_*`), `HostIoScheduler` device queues, speculation, and cluster health.

## `goose-profile-v1`: One Format, Bounded Size, Safe Sharing

Full wire specification: [Profile Format Reference](../reference/profile-format.md).

A `.gprof.jsonl` file is UTF-8 newline-delimited JSON with a single `"t"` discriminator (`header`, `tick`, `mem`, `lanes`, `summary`) and explicit unit suffixes (`_ms`, `_ns`, `_us`, `_bytes`). Three architectural design decisions make it safe in production:

- **Capability-driven viewer chrome:** line 1 (`header`) declares `capabilities` (`["dag", "flow", "timeline", "memory", "shuffle", "critical_path", "plans"]`), so the Console Profile Player shows only the panels backed by real data—whether the capture came from a lightweight coordinator job (`GET /api/v1/jobs/{id}/profile`) or a local `goose --perf-out` capture.
- **Deterministic 4-stage byte-budget compaction:** every export enforces a strict byte cap (default **`16 MiB`**, configurable via `?max_bytes=` up to **`64 MiB`**). When raw telemetry exceeds the budget, the writer compacts deterministically while **always preserving the canonical plan DAG and terminal summary totals**:
  1. Coarsen adjacent swimlane bars (2× per pass) before dropping lanes.
  2. Uniformly decimate `tick` and `mem` time series while pinning each worker's first/last tick and peak-RSS sample.
  3. Trim verbose optional sections (`groups`, `driver_intervals`, `rbo_trace`, `plans`, raw `shuffle.edges` while keeping `critical_path` and `stages`).
  4. Record exact loss accounting in `summary.compaction` (`budget_bytes`, `original_bytes`, `final_bytes`, dropped counts) so the player displays an honest `Compacted` badge rather than pretending a downsampled capture is lossless.
- **First-class redaction (REPL `.perf export --no-sql` / HTTP `?redacted=true`):** strips raw SQL text, query plans, and operator literals before export and sets `header.redacted = true`, letting teams attach profiles to public bug reports without leaking query data.

## Analyzed Plans & Iceberg Pruning Accounting

An analyzed plan joins optimizer estimates to executed physical operators by matching operator kind and input relations. A total filter pushed into a uniquely identified scan preserves that scan's output domain so estimate-vs.-actual ratios remain aligned after pushdown. Text rendering numbers executed nodes so join-search output references leaves unambiguously (repeated scans remain unnumbered unless uniquely identified).

### Iceberg File & Row-Group Pruning

On an Iceberg scan, `planned_pruned_files=2/3` means pushed filters ruled out 2 of 3 live data files using **only snapshot and manifest metadata** (omitted if metadata is incomplete or uncached manifests exceed `256 KiB`; planning never reads data files, and correlated selectivity uses only offline version-checked cached samples).

`EXPLAIN ANALYZE` contrasts planning vs. runtime pruning:

- `planned_pruned_files=1/3   executed_pruned_files=2   executed_pruned_row_groups=3` indicates 1 file pruned at planning time, 1 additional file pruned dynamically by a runtime filter, and 3 row groups skipped inside the surviving file.
- Counts aggregate across workers (shared files count as pruned only under shared filters; local worker filters count skipped row groups in assigned ranges). If a skipped manifest lacks a reliable live-file count, `executed_pruned_files=unknown` appears alongside row-group counts and structured profiles set `file_counts_incomplete=true` (signaling a lower bound).
- Global `TopN` nodes additionally carry a `topn` summary (`ingest_ns`, `merge_ns`, key comparisons, replacements, payload copies, pruned scan splits).

## Measured Cost per Node & Local Profiling (`--perf` / `--perf-out`)

<a id="profiling-a-local-query"></a>

A local capture attributes exclusive thread CPU time and waits to each physical operator instance, summing instances per plan node and dividing CPU time by input rows (or output rows for sources). Costs stay explicitly unmeasured when an operator lacks identity, ran remotely, or lacked a usable thread clock.

Running `goose --perf` or `goose --perf-out <PATH>` instruments the statement directly inside the engine:

- Synchronous operator boundaries and scheduler transitions report into an optional observer in `goose-ir::timeline`.
- Nested spans attribute **exclusively** (child time is never double-counted in its parent), separating runnable-queue wait from physical-thread wait.
- `--perf-out` writes the artifact selected by file extension (`.gprof.jsonl`, `.html` with the embedded Console Profile Player, `.svg`, or `.json`), while REPL `.perf export [--no-sql] <file>` exports and optionally redacts the last interactive query. (See the [Profiling & Observability Guide](../guide/profiling.md).)

## Distributed Shuffle & Output Scheduling Telemetry

Running `goose --connect http://localhost:8080 --perf-out profile.gprof.jsonl 'SELECT …'` collects process-local worker counters without needing an external stack sampler.

`shuffle.edges` groups additive counters by `(exchange_id, logical_sender, logical_receiver)` (`null` marks shared work such as broadcast encoding or packed multi-bucket objects, counted once). `EXPLAIN ANALYZE` surfaces producer counters at `ShuffleExchange` and consumer counters at `ExchangeSource`. Missing workers mark collection incomplete; discarded root retries invalidate CPU percentages. Each worker and coordinator retains up to **8** detailed peers per exchange and **192** across the query—overflow rolls into `omitted_counters` (counted once in totals; exact up to 256 distinct hashes, ~6.3% RSE via smallest-256 hash beyond that).

| Counter | Unit & scope |
| --- | --- |
| `encoded_frames`, `raw_bytes`, `encoded_bytes` | Finalized chunks, pre-compression bytes, and post-decision bytes (zero-copy `HotLocal` skips encoding). |
| `sent_frames`, `received_frames` | Complete data messages in each direction. |
| `sent_bytes`, `received_bytes` | Encoded TCP payload (`*_wire_bytes` adds envelope + length prefix; excludes control traffic and TCP/IP headers). |
| `*_cpu_ns` | Thread CPU ns in encode, compression, decode, mux send/recv, or retained-frame RPC (excludes socket blocking/descheduled time; missing clocks increment `unavailable_cpu_samples`). |
| `credit_wait_ns`, `input_wait_ns` | Sender backpressure waiting on credit vs. streaming consumer unmet demand (concurrent streams may overlap). |
| `pull_read_ns`, `object_read_wait_ns` | Elapsed time fetching committed worker RPC frames or packed object windows. |
| `inbox_spill_bytes`, `retained_spill_bytes` | Receiver inbox spill and sender retention spill bytes. |
| `object_get_*`, `object_put_*` | Physical GET/PUT attempts, post-admission elapsed ns, bytes, and 6 exclusive latency buckets (`1, 5, 20, 100, 500 ms`; multipart init/complete use POST). |

On dedicated Linux benchmarks, `python3 scripts/measure-shuffle-profile.py --pid COORD --pid WORKER1 --pid WORKER2 --capture capture -- goose --connect http://localhost:8080 --perf-out capture/profile.gprof.jsonl …` computes shuffle CPU as a fraction of total user+sys CPU across those PIDs (comparable against `GOOSE_SHUFFLE_PROFILE=0` for overhead measurement).

<a id="output-scheduling"></a>

### Output Scheduling

Materialized shuffle roots report `metrics.output_schedule` on their producer (streaming pipelines report only post-probe tail work under `finish_only_runs` / remaining `batches`). Compare `requested`, `admitted`, and `active` driver slots alongside order/exchange/memory constraint counters; `wall_ns` and `finish_wall_ns` sum phase durations across workers (and cannot be subtracted from query wall time). When `cpu_samples == admitted` and `wall_ns > 0`, `cpu_ns / wall_ns` estimates duration-weighted mean busy cores per worker (`finish_cpu_ns` included). Worker and coordinator builds must match profile layout at admission.

## Fragment Long Tails & Critical-Path Counterfactuals

The distributed report flags any stage whose **maximum fragment duration exceeds `1.5×` its median**, pairing slowest-fragment input rows against stage medians and `phase_ns` breakdowns (execution CPU, upstream wait, send-credit wait, spill I/O, unobserved time, and tail time from driver 0 finishing to the last driver finishing—plus `driver_skew_ns` and `slowest_driver` for complete parallel scopes).

- Quantiles are exact nearest-rank up to 32 observations and 8-bin-per-power-of-two histograms beyond that (upper bound within `12.5%` of exact order statistic).
- `GOOSE_PROFILE_TASK_DETAILS=1` retains the first **24** completed attempts per stage (up to **64** stages, `16 KiB` shared stage/exchange budget, `1 MiB` serialized distributed capture cap, marking truncation cleanly while keeping `result.json` intact).

### Critical Path & What-If Counterfactuals (`shuffle.critical_path`)

Between first fragment dispatch and final coordinator reply, GooseDB traces the exact blocking dependency chain (`span_ns` = active group spans + dispatch gaps; streaming producer/consumer pairs with successful reservations collapse into one group) and replays **four independent counterfactuals** (`savings_ns` cannot be added across scenarios):

| Intervention | Replay rule |
| --- | --- |
| **Halve one group** | Halves that group's span alone (`half_span_savings_ns` measures net root speedup). |
| **Balance fragments** | Preserves launch offsets, sets each fragment to its stage mean duration (capped at original finish). |
| **Remove one sampled wait** | Subtracts that wait category per fragment before recomputing barrier maxima. |
| **Remove dispatch gaps** | Launches every group immediately when its last prerequisite completes. |

These counterfactuals hold the dependency graph fixed—they tell you *which* experiment to run next rather than pretending to simulate a brand-new plan.

## Live Execution Flow Sampling (`goose-flow-v0`)

When both `GOOSE_FLOW_SAMPLE_MS > 0` and `GOOSE_FLOW_SAMPLE_OUT` are set in `GlobalContext`, the flow sampler emits periodic snapshots of cumulative operator throughput (`rows_in`, `rows_out`, `bytes_in`, `bytes_out`), worker `MemoryPool` `mem_bytes`, spill `disk_bytes`, `s3_bytes_read`, `prefetch_bytes`, and `cpu_busy` (plus per-thread `threads` heat `{ id, cpu_busy, op }` on 64-bit Linux/macOS local runs) with an FNV-1a `query_hash` (never raw SQL). When disabled, hot operator loops check a single relaxed atomic (`ACTIVE_SAMPLERS`) with zero allocations and zero background threads.

## Fleet Metrics (`/metrics`)

Coordinators and workers expose Prometheus metrics at `/metrics`, including tenant-scoped `goose_tenant_*`, speculative execution counters, and `HostIoScheduler` per-device queues ([Ch. 9: Storage](./storage.md#io-scheduling)).

## Code Entry Points & Further Reading

- `crates/goose-control/src/profile_v1.rs`: `goose-profile-v1` NDJSON schema, 4-stage compaction, redaction, and `GET /api/v1/jobs/{id}/profile`.
- `crates/goose-cli/src/profile.rs` and `crates/goose-cli/src/profile/`: `--perf`, `--perf-out`, timeline recorder, and offline HTML/SVG exporter.
- `console/src/lib/profile.ts` and `console/src/components/ProfilePlayer.tsx`: unified Console Profile Player (`⌘4`, offline HTML, `?mode=player`).
- `crates/goose-ir/src/timeline.rs`, `crates/goose-exec/src/metrics.rs`, `crates/goose-exec/src/metrics/flow.rs`: timeline observer, operator/shuffle metrics, and `goose-flow-v0` sampler.
- `crates/goose-control/src/metrics.rs`: Prometheus `/metrics` endpoint.
- Related engineering deep-dives:
  - [Giving a query a heart monitor](../blog/2026/query-heart-monitor.md)
  - [One core out of sixteen: who is running?](../blog/2026/thread-heat.md)
- **Previous:** [← 15. Security & Multi-Tenancy](./security.md) · **Next:** [17. Verification & Testing →](./testing.md)
