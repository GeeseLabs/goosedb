---
title: Profile Format (.gprof.jsonl)
description: Specification for the goose-profile-v1 (.gprof.jsonl) NDJSON execution profile format, 4-stage byte-budget compaction, redaction contract, and CLI/HTTP export.
---

# Profile Format (`.gprof.jsonl`)

`goose-profile-v1` (`.gprof.jsonl` / `.gprof.jsonl.gz`) is GooseDB's streamable single-file execution profile format. It pairs one canonical operator DAG (`nodes`) with periodic dataflow ticks, memory samples, thread/driver timeline lanes, and terminal operator/shuffle summaries, powering both the Web Console **`Profile (⌘4)`** tab and standalone HTML/SVG exports.

## Wire Rules & Compatibility

- **Encoding**: UTF-8 newline-delimited JSON (`application/x-ndjson`), one JSON object per line discriminated by `"t"`.
- **Header invariant**: Line 1 is always `"t": "header"` with `"format": "goose-profile-v1"` and `"schema_version": 1`.
- **Forward compatibility**: Consumers ignore unknown `"t"` record types and unknown object fields; `1.x` writers only add optional fields without changing existing units or types.
- **Explicit units & 64-bit precision**: Field names carry explicit suffixes (`_ns`, `_us`, `_ms`, `_bytes`), and 64-bit identifiers (`query.id`, `local_operator_ids`) serialize as strings.

## Record Types

| `"t"` | Multiplicity | Core Fields |
| --- | --- | --- |
| `"header"` | Required (line 1) | `format` (`"goose-profile-v1"`), `schema_version` (`1`), `capabilities` (subset of `["dag","flow","timeline","memory","shuffle","critical_path","plans"]`), `redacted` (`bool`), `query` (`{ id, hash, sql?, routing_mode?, started_at_ms?, engine_version?, build_commit?, sample_ms?, workers? }`), `nodes` (`[{ id, parent_id?, children, kind, label, table?, pipeline?, stage_id?, local_operator_ids }]`), optional `plans` (`{ logical?, optimized?, physical?, rbo_trace? }`, omitted when `redacted: true`). |
| `"tick"` | `0..N` | `{ t_ms, worker, ops: [[node_id, rows_in, rows_out, bytes_in, bytes_out], ...], mem_bytes, disk_bytes, s3_bytes_read, prefetch_bytes?, cpu_busy, threads? }`. |
| `"mem"` | `0..N` | `{ t_ms, worker?, rss_bytes?, allocated_bytes?, active_bytes?, resident_bytes?, retained_bytes?, mapped_bytes?, top_ops? }`. |
| `"lanes"` | `0..N` | `{ title, unit, extent, window_us?, lanes }` (driver execution intervals and sampled CPU/heap flamecharts). |
| `"summary"` | `0..1` (terminal) | `{ status, wall_ms, error?, query_timing_ns?, operators: { "<node_id>": MetricsDto }, shuffle?, stage_memory?, memory_summary?, compaction?, groups?, driver_intervals?, dropped_intervals?, window_us? }`. |

## Physical operator identity

Within one execution, `header.nodes[].plan_id` identifies a physical operator by its position in the plan. A repeated scan of the same table has a distinct ID for each occurrence. Match it to `summary.operators[node_id].plan_id` to compare estimates with observed rows. The string node ID still joins the diagram with ticks. Worker-local IDs are scoped to a single worker.

## Fused pipelines

For fused operators, `header.nodes[].pipeline` and `summary.operators[node_id].pipeline_id` select a record in `summary.pipelines` by its numeric `id`. Each record lists `operator_ids` in execution order using physical plan IDs. It also reports block and register counts, fixed scratch bytes per driver, input rows, tiles and the number of tiles that used or bypassed packing.

`compute_wall_ns` sums the drivers’ measured intervals, excluding time spent delivering output downstream. With a thread CPU clock, `compute_cpu_ns` gives the corresponding CPU total. Every 64th tile contributes relative timings for the operators in that loop. `sampled_fused_cpu_ns` estimates an operator’s share of the measured total based on these samples. Compare `sampled_tiles` with `tiles` when interpreting short runs. Missing measurements are omitted.

## Standalone phases

`summary.operators[node_id].phases` records work outside fused loops in nanoseconds. For example, joins distinguish `build_cpu_ns` and `probe_cpu_ns`. Aggregates distinguish `ingest_cpu_ns` and `finalize_cpu_ns`. The CPU fields break down `self_cpu_ns`. Waits such as `wait_credit_ns` and `wait_spill_ns` are included in `wall_time_ns`. Adding these waits to wall time would count them twice. CPU fields are omitted if a contributing thread could not read its CPU clock.

## Operator memory

The final record stores per-operator metrics in `summary.operators`, keyed by the string node ID from the header. `active_reserved_bytes` counts outstanding reservations at snapshot time. `peak_reserved_bytes` is the high-water mark of bytes charged concurrently to that operator. A shared buffer remains charged to its original owner until the last reader releases it. Worker replicas report their largest peak. Peaks can occur at different times, so adding them does not give a query peak.

`spilled_bytes` and `spill_files` count writes over the operator's lifetime. Use these counters to distinguish a high memory peak from repeated spill and replay.

## Minimal Example

```json
{"t":"header","format":"goose-profile-v1","schema_version":1,"capabilities":["dag","flow","memory"],"redacted":false,"query":{"id":"job_01J...","hash":"9c4a12f0","sql":"SELECT COUNT(*) FROM orders","routing_mode":"LocalScaleUp","sample_ms":20},"nodes":[{"id":"op_0","parent_id":null,"children":["op_1"],"kind":"HashAgg","label":"HashAgg (global)","pipeline":1,"local_operator_ids":["0"]},{"id":"op_1","parent_id":"op_0","children":[],"kind":"ParquetScan","label":"Scan orders","table":"orders","pipeline":0,"local_operator_ids":["1"]}]}
{"t":"tick","t_ms":20,"worker":"local","ops":[["op_1",0,65536,0,524288],["op_0",65536,0,524288,0]],"mem_bytes":4194304,"disk_bytes":0,"s3_bytes_read":0,"cpu_busy":3.8}
{"t":"mem","t_ms":20,"worker":"local","rss_bytes":134217728,"allocated_bytes":16777216,"resident_bytes":33554432}
{"t":"summary","status":"SUCCEEDED","wall_ms":42,"operators":{"op_0":{"rows_in":65536,"rows_out":1,"wall_ns":4100000},"op_1":{"rows_in":0,"rows_out":65536,"wall_ns":36500000}}}
```

## Byte-Budget Compaction

Exports enforce a deterministic size budget (default **`16 MiB`**, configurable on HTTP via `?max_bytes=<bytes>` up to **`64 MiB`**). When a capture exceeds the budget, the writer compacts in four ordered stages while always preserving `header.nodes` and terminal `summary.operators` totals:

1. **Swimlane coarsening**: Merges adjacent timeline intervals (2× per pass) before dropping raw lanes.
2. **Time-series decimation**: Uniformly downsamples `tick` and `mem` streams while preserving each worker's first/last tick and peak-RSS sample.
3. **Detail trimming**: Drops optional `groups`, `driver_intervals`, `rbo_trace`, `plans`, and raw `shuffle.edges` (retaining `critical_path` and `stages`).
4. **Compaction ledger**: Populates `summary.compaction` (`budget_bytes`, `original_bytes`, `final_bytes`, `dropped_ticks`, `dropped_mem_samples`, `dropped_lane_bars`, `trimmed_sections`) so UIs surface an explicit `Compacted` badge.

## Exporting Profiles

```sh
# CLI export (.gprof.jsonl, .html, .svg, or .json — local or with -C/--connect)
goose --perf-out query.gprof.jsonl "SELECT COUNT(*) FROM sample.tpch.lineitem"
goose --perf-out report.html "SELECT COUNT(*) FROM sample.tpch.lineitem"

# Coordinator HTTP download with SQL/literal redaction and 4 MiB cap
curl -fsS "http://127.0.0.1:8080/api/v1/jobs/$JOB_ID/profile?redacted=true&max_bytes=4194304" \
  -o query.gprof.jsonl
```

In the interactive REPL, run `.perf export [--no-sql] query.gprof.jsonl` (or `.html` / `.svg` / `.json`).
