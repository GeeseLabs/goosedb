import assert from "node:assert/strict";
import test from "node:test";
import { formatJobOrigin, jobHistory, parseGooseFlowModelHint } from "../src/lib/jobHistory.ts";
import type { WriteOrigin } from "../src/types.ts";

const jobs: Array<{
  job_id: string;
  sql: string;
  state: string;
  write_origin?: WriteOrigin;
  idempotency_key?: string | null;
}> = [
  { job_id: "job_A01", sql: "select id from orders", state: "Succeeded", write_origin: "adhoc" },
  {
    job_id: "job_B02",
    sql: "insert into curated.daily_sales select * from raw.orders",
    state: "Failed",
    write_origin: { managed: "gooseflow" },
    idempotency_key: "gf:curated.daily_sales:2026-04-01",
  },
  {
    job_id: "job_C03",
    sql: "delete from curated.daily_sales where id = 1",
    state: "Succeeded",
    write_origin: "override",
  },
];

test("keep selection only while visible in history", () => {
  assert.equal(jobHistory(jobs, "ALL", "SELECT", "job_B02").activeJob, jobs[1]);
  assert.equal(jobHistory(jobs, "FAILED", "", "job_A01").activeJob, jobs[1]);
  assert.equal(jobHistory(jobs, "ALL", "  job_a01 ", "job_B02").activeJob, jobs[0]);
});

test("no matching job leaves no inspector or actions", () => {
  assert.deepEqual(jobHistory(jobs, "FAILED", "orders", "job_B02"), { filtered: [jobs[1]], activeJob: jobs[1] });
  assert.deepEqual(jobHistory(jobs, "FAILED", "products", "job_B02"), { filtered: [], activeJob: null });
});

test("formatJobOrigin and parseGooseFlowModelHint classify adhoc, managed gooseflow, and override jobs", () => {
  assert.deepEqual(formatJobOrigin({ write_origin: undefined, idempotency_key: null }), {
    kind: "adhoc",
    label: "adhoc",
    tone: "",
    modelHint: null,
  });
  assert.deepEqual(formatJobOrigin(jobs[1]), {
    kind: "managed",
    label: "gooseflow",
    tone: "accent",
    modelHint: "curated.daily_sales",
  });
  assert.deepEqual(
    formatJobOrigin({ write_origin: { managed: "postberg" }, idempotency_key: "pb:123" }),
    {
      kind: "managed",
      label: "postberg",
      tone: "info",
      modelHint: null,
    },
  );
  assert.deepEqual(formatJobOrigin(jobs[2]), {
    kind: "override",
    label: "override",
    tone: "warn",
    modelHint: null,
  });
  assert.equal(parseGooseFlowModelHint("gf:orders:wave-9"), "orders");
  assert.equal(parseGooseFlowModelHint("gf:  "), null);
  assert.equal(parseGooseFlowModelHint("upl-abc123"), null);
});

test("jobHistory search matches write_origin owner and GooseFlow model hints", () => {
  assert.deepEqual(
    jobHistory(jobs, "ALL", "gooseflow", null).filtered.map((j) => j.job_id),
    ["job_B02"],
  );
  assert.deepEqual(
    jobHistory(jobs, "ALL", "curated.daily_sales", null).filtered.map((j) => j.job_id),
    ["job_B02", "job_C03"],
  );
  assert.deepEqual(
    jobHistory(jobs, "ALL", "override", null).filtered.map((j) => j.job_id),
    ["job_C03"],
  );
});
