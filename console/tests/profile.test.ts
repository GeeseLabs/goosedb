// Copyright 2026 GooseDB Developers
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

import assert from "node:assert/strict";
import test from "node:test";
import {
  diffProfiles,
  fromJobRecord,
  parseProfileText,
  serializeToProfileV1Ndjson,
} from "../src/lib/profile.ts";
import type { JobRecord } from "../src/types.ts";

test("parses goose-profile-v1 NDJSON with ticks, lanes, summary, and ignores unknown future records", () => {
  const ndjson = [
    JSON.stringify({
      t: "header",
      format: "goose-profile-v1",
      schema_version: 1,
      capabilities: ["dag", "flow"],
      redacted: false,
      query: { id: "job_v1", hash: "0123456789abcdef", sql: "SELECT 1", sample_ms: 20, workers: ["w0"] },
      nodes: [
        { id: "op_0", kind: "HashAgg", label: "HashAgg (k)", children: ["op_1"] },
        { id: "op_1", parent_id: "op_0", kind: "ParquetScan", label: "ParquetScan (orders)", table: "orders", children: [] },
      ],
    }),
    JSON.stringify({
      t: "tick",
      t_ms: 20,
      worker: "w0",
      ops: [["op_1", 1000, 1000, 10000, 8000], ["op_0", 1000, 10, 8000, 640]],
      mem_bytes: 2_000_000,
      disk_bytes: 0,
      s3_bytes_read: 10000,
      cpu_busy: 0.8,
      threads: [{ id: "goose-worker-0", cpu_busy: 0.9, op: "op_1" }],
    }),
    JSON.stringify({
      t: "tick",
      t_ms: 40,
      worker: "w0",
      ops: [["op_1", 2000, 2000, 20000, 16000], ["op_0", 2000, 20, 16000, 1280]],
      mem_bytes: 3_000_000,
      disk_bytes: 4096,
      s3_bytes_read: 20000,
      cpu_busy: 0.6,
      threads: [{ id: "goose-worker-0", cpu_busy: 0.6, op: "op_0" }],
    }),
    JSON.stringify({ t: "future_record_v2", extra: true }),
    JSON.stringify({
      t: "summary",
      status: "succeeded",
      wall_ms: 42.5,
      operators: {
        op_0: {
          wall_time_ms: 12.5, rows_in: 2000, rows_out: 20, batches_in: 2, batches_out: 1,
          morsels_processed: 2, bytes_scanned: 0, pruned_row_groups: 0, pruned_files: 0,
        },
        op_1: {
          wall_time_ms: 30.0, rows_in: 2000, rows_out: 2000, batches_in: 2, batches_out: 2,
          morsels_processed: 2, bytes_scanned: 20000, pruned_row_groups: 1, pruned_files: 0,
        },
      },
    }),
  ].join("\n");

  const parsed = parseProfileText(ndjson, "sample.gprof.jsonl");
  assert.equal(parsed.sourceFormat, "goose-profile-v1");
  assert.equal(parsed.header.query.id, "job_v1");
  assert.equal(parsed.header.nodes.length, 2);
  assert.ok(parsed.flow);
  assert.equal(parsed.flow.frames.length, 2);
  assert.equal(parsed.flow.peakMemBytes, 3_000_000);
  assert.equal(parsed.flow.frames[1].operators.op_1.rowsOutPerSec, 50_000);
  assert.equal(parsed.profileTree?.operator, "HashAgg (k)");
  assert.equal(parsed.profileTree?.children[0]?.metrics.bytes_scanned, 20000);

  // Redacted export strips SQL and operator arguments.
  const redactedNdjson = serializeToProfileV1Ndjson(parsed, true);
  assert.ok(!redactedNdjson.includes("SELECT 1"));
  assert.ok(!redactedNdjson.includes("HashAgg (k)"));
  const reparsed = parseProfileText(redactedNdjson);
  assert.equal(reparsed.header.redacted, true);
  assert.equal(reparsed.header.nodes[0].label, "HashAgg");
});

test("parses legacy goose-flow-v0 JSONL traces into unified FlowTimeline", () => {
  const flowV0 = [
    JSON.stringify({
      format: "goose-flow-v0",
      synthetic: false,
      query_hash: "deadbeef00000001",
      sample_ms: 20,
      workers: ["w0"],
      plan: [
        { id: "op_0", kind: "Projection", pipeline: 0, children: ["op_1"] },
        { id: "op_1", kind: "ParquetScan", table: "lineitem", pipeline: 0, children: [] },
      ],
    }),
    JSON.stringify({ t_ms: 20, worker: "w0", op: "op_1", kind: "ParquetScan", rows_in: 500, rows_out: 500, bytes_in: 4000, bytes_out: 4000 }),
    JSON.stringify({ t_ms: 20, worker: "w0", op: null, mem_bytes: 1_000_000, disk_bytes: 0, s3_bytes_read: 4000, cpu_busy: 0.5, threads: [{ id: "goose-worker-0", cpu_busy: 0.5, op: "op_1" }] }),
    JSON.stringify({ t_ms: 40, worker: "w0", op: "op_1", kind: "ParquetScan", rows_in: 1000, rows_out: 1000, bytes_in: 8000, bytes_out: 8000 }),
    JSON.stringify({ t_ms: 40, worker: "w0", op: null, mem_bytes: 1_500_000, disk_bytes: 0, s3_bytes_read: 8000, cpu_busy: 0.7, threads: [{ id: "goose-worker-0", cpu_busy: 0.7, op: "op_1" }] }),
  ].join("\n");

  const parsed = parseProfileText(flowV0, "q09.jsonl");
  assert.equal(parsed.sourceFormat, "goose-flow-v0");
  assert.ok(parsed.flow);
  assert.equal(parsed.flow.frames.length, 2);
  assert.equal(parsed.flow.finalByOp.op_1.rowsOut, 1000);
  assert.equal(parsed.header.nodes[1].label, "ParquetScan (lineitem)");
});

test("parses legacy OfflineReport JSON and computes profile diffs accurately", () => {
  const baseJob = {
    job_id: "job_base",
    sql: "SELECT COUNT(*) FROM t",
    state: "SUCCEEDED",
    routing_mode: "LocalScaleUp",
    submitted_at_ms: 1000,
    wall_ms: 100,
    total_rows: 1,
    bytes_scanned: 10000,
    pruned_row_groups: 0,
    pruned_files: 0,
    schema: [],
    rbo_trace: [],
    profile: {
      operator: "HashAgg",
      metrics: {
        wall_time_ms: 100, rows_in: 1000, rows_out: 1, batches_in: 1, batches_out: 1,
        morsels_processed: 1, bytes_scanned: 10000, pruned_row_groups: 0, pruned_files: 0,
      },
      children: [],
    },
  } as unknown as JobRecord;

  const candJob = {
    ...baseJob,
    job_id: "job_cand",
    wall_ms: 50,
    profile: {
      ...baseJob.profile!,
      metrics: { ...baseJob.profile!.metrics, wall_time_ms: 50 },
    },
  } as unknown as JobRecord;

  const base = fromJobRecord(baseJob);
  const cand = fromJobRecord(candJob);
  const diff = diffProfiles(base, cand);
  assert.equal(diff.deltaWallMs, -50);
  assert.equal(diff.speedup, 2);
  assert.equal(diff.operators[0].deltaWallMs, -50);

  const legacyOffline = parseProfileText(
    JSON.stringify({
      query_id: "legacy_1",
      sql: "SELECT 1",
      wall_ms: 5,
      profile: baseJob.profile,
      charts: [],
      groups: [],
      driver_intervals: [],
      window_us: 0,
      dropped_intervals: 0,
    }),
  );
  assert.equal(legacyOffline.sourceFormat, "legacy-offline-report");
  assert.equal(legacyOffline.profileTree?.operator, "HashAgg");
});
