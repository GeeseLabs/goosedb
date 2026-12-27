import assert from "node:assert/strict";
import test from "node:test";
import { canReloadCluster, formatErrorGuidance, getConsoleCapabilities } from "../src/lib/posture.ts";
import { summarizeExecutionTelemetry } from "../src/lib/telemetry.ts";
import type { JobRecord, SandboxPosture } from "../src/types.ts";

const sandbox: SandboxPosture = {
  local_path_confinement: false,
  auth_required: false,
  read_only: false,
  memory_limit_bytes: null,
  default_max_scan_bytes: null,
  default_timeout_ms: null,
  scratch_enabled: false,
  job_store_tier: "memory",
  object_cache_enabled: false,
  max_input_rows: 1000,
  max_input_bytes: 4096,
};
const writable = {
  canMutate: true,
  canDrainWorkers: true,
  jobStoreTierLabel: "memory",
};

test("missing cluster access leaves actions available without assuming a store tier", () => {
  assert.deepEqual(getConsoleCapabilities(null), { ...writable, jobStoreTierLabel: "unknown" });
});

test("writable servers expose the reported tier independently of scratch", () => {
  assert.deepEqual(getConsoleCapabilities(sandbox), writable);
  for (const tier of ["scratch", "object-store", "future"]) {
    assert.deepEqual(getConsoleCapabilities({ ...sandbox, job_store_tier: tier }), {
      ...writable,
      jobStoreTierLabel: tier,
    });
  }
});

test("read-only mode blocks writes and worker drain", () => {
  assert.deepEqual(getConsoleCapabilities({ ...sandbox, read_only: true }), {
    canMutate: false,
    canDrainWorkers: false,
    jobStoreTierLabel: "memory",
  });
});

test("timeout guidance includes a configured server ceiling", () => {
  const hint = "Query exceeded its execution deadline. Narrow the scan/filters or raise Limits → Timeout (ms).";
  assert.equal(formatErrorGuidance("timeout", null), hint);
  assert.equal(
    formatErrorGuidance("timeout", { ...sandbox, default_timeout_ms: 5000 }),
    `${hint} Server ceiling: 5000 ms.`,
  );
});

test("memory guidance recommends storage only for the memory tier", () => {
  assert.equal(
    formatErrorGuidance("memory_limit_exceeded", sandbox),
    "Result or query exceeded the in-memory limit. Add LIMIT / aggregate in SQL, or configure --scratch-dir / --state-uri on the server.",
  );
  const hint = "Query exceeded its memory budget. Add LIMIT, reduce high-cardinality grouping, or raise the memory limit.";
  for (const tier of ["scratch", "object-store"]) {
    assert.equal(formatErrorGuidance("memory_limit_exceeded", { ...sandbox, job_store_tier: tier }), hint);
  }
  assert.equal(formatErrorGuidance("memory_limit_exceeded"), hint);
});

test("access guidance distinguishes server read-only mode from other restrictions", () => {
  assert.equal(
    formatErrorGuidance("access_denied", { ...sandbox, read_only: true }),
    "Blocked by server read-only mode. Only read-only SELECT/EXPLAIN queries are permitted.",
  );
  assert.equal(
    formatErrorGuidance("access_denied", sandbox),
    "Insufficient scope, read-only mount, or role restriction for this operation.",
  );
});

test("quota guidance suggests waiting for a slot", () => {
  assert.equal(
    formatErrorGuidance("quota_exceeded"),
    "Concurrent query quota reached. Wait for an active query to finish and retry.",
  );
});

test("cluster reload remains available in read-only mode for cluster:admin", () => {
  assert.equal(canReloadCluster(sandbox, false), true);
  assert.equal(canReloadCluster(null, false), true);
  assert.equal(canReloadCluster({ ...sandbox, read_only: true }, false), true);
  assert.equal(canReloadCluster(sandbox, true), false);
  assert.equal(canReloadCluster({ ...sandbox, read_only: true }, true), false);
});

test("other or absent codes add no guidance", () => {
  for (const code of ["invalid_sql", "unknown", null, undefined]) {
    assert.equal(formatErrorGuidance(code, sandbox), null);
  }
});

test("summarizeExecutionTelemetry flags spilled runs cleanly", () => {
  assert.equal(summarizeExecutionTelemetry(null, sandbox), null);
  const job = {
    job_id: "job_1",
    sql: "SELECT 1",
    state: "SUCCEEDED",
    routing_mode: "LocalScaleUp",
    wall_ms: 42,
    total_rows: 10,
    bytes_scanned: 1024,
    pruned_row_groups: 0,
    pruned_files: 0,
    schema: [],
    coordinator_id: "c1",
    progress: {
      current_stage: 1,
      total_stages: 1,
      splits_done: 1,
      splits_total: 1,
      rows_scanned: 10,
      bytes_scanned: 1024,
      estimated_scan_bytes: 1024,
      spilled_bytes: 512,
      active_workers: 0,
    },
  } as JobRecord;
  const summary = summarizeExecutionTelemetry(job, { ...sandbox, memory_limit_bytes: 65536 });
  assert.deepEqual(summary, {
    wallMs: 42,
    rowsOut: 10,
    rowsScanned: 10,
    bytesScanned: 1024,
    memoryLimitBytes: 65536,
    spilledBytes: 512,
    resultSpilled: false,
    isSpilled: true,
    routingLabel: "LocalScaleUp",
    activeWorkers: 0,
  });
});
