import assert from "node:assert/strict";
import test from "node:test";
import { pollUntilTerminal, RunGate } from "../src/lib/runGate.ts";
import type { JobRecord } from "../src/types.ts";

const record = (job_id: string, state: string) => ({ job_id, state }) as JobRecord;

// A poll whose responses the test releases one at a time, in any order. It ignores
// aborts, like a response that was already in flight when the run was superseded.
function scriptedPoll() {
  const pending: { jobId: string; signal: AbortSignal; resolve: (job: JobRecord) => void }[] = [];
  const poll = (jobId: string, signal: AbortSignal) =>
    new Promise<JobRecord>((resolve) => pending.push({ jobId, signal, resolve }));
  return { pending, poll };
}

const settle = () => new Promise((resolve) => setImmediate(resolve));

test("a run follows its job through polling to a terminal state", async () => {
  const gate = new RunGate();
  const ticket = gate.begin();
  const { pending, poll } = scriptedPoll();
  const updates: string[] = [];
  const done = pollUntilTerminal(record("job_1", "QUEUED"), poll, ticket, (job) => updates.push(job.state));
  await settle();
  pending[0].resolve(record("job_1", "RUNNING"));
  await settle();
  pending[1].resolve(record("job_1", "SUCCEEDED"));
  assert.deepEqual(await done, record("job_1", "SUCCEEDED"));
  assert.deepEqual(updates, ["RUNNING", "SUCCEEDED"]);
  assert.deepEqual(pending.map((p) => p.jobId), ["job_1", "job_1"]);
  assert.ok(ticket.isCurrent() && ticket.isLatest());
});

test("a terminal job needs no polling", async () => {
  const ticket = new RunGate().begin();
  for (const state of ["SUCCEEDED", "failed", "Cancelled"]) {
    const result = await pollUntilTerminal(record("job_2", state), () => assert.fail("polled"), ticket, () => assert.fail("updated"));
    assert.equal(result?.state, state);
  }
});

test("a superseded run never overwrites the newer run's results", async () => {
  const gate = new RunGate();
  const { pending, poll } = scriptedPoll();
  const shown: string[] = [];
  const show = (job: JobRecord) => shown.push(`${job.job_id}:${job.state}`);

  const ticketA = gate.begin();
  const runA = pollUntilTerminal(record("job_1", "RUNNING"), poll, ticketA, show);
  await settle();
  const ticketB = gate.begin();
  assert.ok(ticketA.signal.aborted, "starting B aborts A's in-flight poll");
  assert.ok(!ticketA.isCurrent() && !ticketA.isLatest());
  const runB = pollUntilTerminal(record("job_2", "RUNNING"), poll, ticketB, show);
  await settle();

  // A's response arrives late, after B started: it must be dropped.
  pending[0].resolve(record("job_1", "SUCCEEDED"));
  assert.equal(await runA, null);
  pending[1].resolve(record("job_2", "SUCCEEDED"));
  assert.deepEqual(await runB, record("job_2", "SUCCEEDED"));
  assert.deepEqual(shown, ["job_2:SUCCEEDED"]);
});

test("a response that resolves before the abort is still dropped once superseded", async () => {
  const gate = new RunGate();
  const ticketA = gate.begin();
  let release!: (job: JobRecord) => void;
  const shown: JobRecord[] = [];
  const runA = pollUntilTerminal(
    record("job_1", "RUNNING"),
    () => new Promise<JobRecord>((resolve) => (release = resolve)),
    ticketA,
    (job) => shown.push(job),
  );
  await settle();
  release(record("job_1", "SUCCEEDED"));
  gate.begin();
  assert.equal(await runA, null);
  assert.deepEqual(shown, []);
});

test("invalidation and cancel snapshots order work against later runs", () => {
  const gate = new RunGate();
  const ticketA = gate.begin();
  const cancelOfA = gate.snapshot();
  assert.ok(cancelOfA());
  const ticketB = gate.begin();
  assert.ok(!cancelOfA(), "a cancel issued for A must not touch run B");
  assert.ok(ticketB.isCurrent());

  const cancelOfB = gate.snapshot();
  gate.invalidate();
  assert.ok(ticketB.signal.aborted && !ticketB.isLatest() && !cancelOfB());
  gate.invalidate();
  assert.ok(!ticketA.isCurrent());
});

test("a poll error propagates to the current run only", async () => {
  const gate = new RunGate();
  const ticket = gate.begin();
  const failure = new Error("HTTP 503");
  await assert.rejects(
    pollUntilTerminal(record("job_3", "RUNNING"), () => Promise.reject(failure), ticket, () => assert.fail("updated")),
    failure,
  );
  assert.ok(ticket.isCurrent(), "the caller decides how to show the failure");
});

test("cancel targets the running tab and requires confirmed cancellation", async () => {
  const gate = new RunGate();
  const ticket = gate.begin();
  gate.track("background", record("one", "RUNNING"));
  for (const state of ["RUNNING", "SUCCEEDED", "FAILED"]) {
    assert.equal(await gate.cancel(async id => record(id, state)), null);
    assert.ok(ticket.isCurrent());
  }
  const late = gate.cancel(async id => record(id, "CANCELLED"));
  gate.track("background", record("two", "RUNNING"));
  assert.equal(await late, null);
  const result = await gate.cancel(async id => record(id, "CANCELLED"));
  assert.deepEqual(result, { tabId: "background", job: record("two", "CANCELLED") });
  assert.ok(ticket.signal.aborted);
});
