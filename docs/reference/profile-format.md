---
title: Profile Format (goose-profile-v1)
description: Specification for the goose-profile-v1 NDJSON execution profile format, redaction contract, HTTP endpoint, and CLI export workflows.
---

# Profile Format (`goose-profile-v1`)

`goose-profile-v1` is GooseDB's canonical, streamable, single-file execution profile format (`.gprof.jsonl` / `.gprof.jsonl.gz`). It unifies static operator metrics, live dataflow ticks, OS/driver timeline lanes, memory telemetry, and distributed shuffle/critical-path summaries under one canonical plan DAG (`nodes`).

## File Format & Evolution Rules

- **Encoding**: UTF-8 newline-delimited JSON (`application/x-ndjson`), one JSON object per line.
- **Discriminator**: Every record carries `"t"` (`"header"`, `"tick"`, `"mem"`, `"lanes"`, or `"summary"`).
- **Versioning**: Line 1 must be a `"header"` record with `"format": "goose-profile-v1"` and `"schema_version": 1`.
- **Forward compatibility**: Readers must ignore unknown `"t"` record kinds and unknown fields. Writers in `1.x` only add optional fields and never change the unit or type of existing fields.
- **Units & 64-bit safety**: All numeric units are explicit in field names (`_ms`, `_ns`, `_us`, `_bytes`). 64-bit identifiers (`query.id`, `local_operator_ids`) serialize as strings.

## Record Kinds

1. **`header` (required, line 1)**
   - `format`: `"goose-profile-v1"`, `schema_version`: `1`.
   - `capabilities`: subset of `["dag", "flow", "timeline", "memory", "shuffle", "critical_path", "plans"]` telling viewers which panels apply.
   - `redacted`: `true` when SQL text, query plans, and operator arguments were stripped (`--no-sql` / `?redacted=true`).
   - `query`: `{ id, hash, sql?, routing_mode?, started_at_ms?, engine_version?, build_commit?, sample_ms?, workers? }`.
   - `nodes`: flat canonical operator DAG array (`{ id: "op_0", parent_id?, children, kind, label, table?, pipeline?, stage_id?, local_operator_ids }`).
   - `plans`: optional `{ logical?, optimized?, physical?, rbo_trace? }` (omitted when `redacted: true`).
2. **`tick` (0..N, optional)**
   - Periodic per-worker dataflow and resource sample: `{ t_ms, worker, ops: [[node_id, rows_in, rows_out, bytes_in, bytes_out], ...], mem_bytes, disk_bytes, s3_bytes_read, prefetch_bytes?, cpu_busy, threads? }`.
3. **`mem` (0..N, optional)**
   - Periodic process RSS and allocator telemetry: `{ t_ms, worker?, rss_bytes?, allocated_bytes?, active_bytes?, resident_bytes?, retained_bytes?, mapped_bytes?, top_ops? }`.
4. **`lanes` (0..N, optional)**
   - Swimlane chart datasets (thread/driver timelines, sampled CPU/heap flamecharts): `{ title, unit, extent, window_us?, lanes }`.
5. **`summary` (optional terminal line)**
   - Final execution outcome and metrics: `{ status, wall_ms, error?, query_timing_ns?, operators: { "<node_id>": MetricsDto }, shuffle?, stage_memory?, memory_summary?, groups?, driver_intervals?, dropped_intervals?, window_us? }`.

## Size Control & Deterministic Compaction

Every `goose-profile-v1` export enforces a configurable byte budget (default **`16 MiB`**, configurable via `--max-bytes <SIZE>` in CLI or `?max_bytes=<bytes>` on HTTP up to `64 MiB`). If the raw document exceeds the budget, the writer compacts deterministically in stages while always preserving the canonical DAG and terminal summary totals:

1. **Swimlane coarsening**: Progressively merges adjacent timeline bars (2× per pass) before dropping raw lanes.
2. **Time-series decimation**: Uniformly downsamples `tick` and `mem` records while preserving each worker's first and last tick and the peak-RSS memory sample.
3. **Verbose detail trimming**: Trims optional `groups`, `driver_intervals`, `rbo_trace`, `plans`, and raw `shuffle.edges` (preserving `critical_path` and `stages`).
4. **Explicit accounting**: Records `summary.compaction` (`budget_bytes`, `original_bytes`, `final_bytes`, `dropped_ticks`, `dropped_mem_samples`, `dropped_lane_bars`, `trimmed_sections`) so viewers never misread compacted captures as lossless.

## Exporting Profiles

- **HTTP API**: `GET /api/v1/jobs/{id}/profile` (optional `?redacted=true` and `?max_bytes=2097152`) downloads a `goose-profile-v1` `.gprof.jsonl` file for any visible job.
- **CLI capture**: `goose perf --out ./capture "SELECT ..."` writes `capture/profile.gprof.jsonl` alongside `profile.html`, `trace.json`, and `profile.json`.
- **CLI export**: Convert between capture directories, `.gprof.jsonl`, and self-contained `.html`:

```sh
goose perf export ./capture --out query.gprof.jsonl
goose perf export ./capture --out query-compact.gprof.jsonl --max-bytes 2MiB
goose perf export ./capture --out query-redacted.gprof.jsonl --no-sql
goose perf export query.gprof.jsonl --out report.html
```

- **REPL**: `.perf export query.gprof.jsonl` or `.perf export --no-sql query.gprof.jsonl` writes a live `goose-profile-v1` file after each query.
