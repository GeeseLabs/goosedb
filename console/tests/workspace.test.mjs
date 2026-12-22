import assert from "node:assert/strict";
import test, { after } from "node:test";
import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { createServer } from "vite";
import { analyzeNotebook } from "../src/lib/notebook.ts";

const vite = await createServer({
  configFile: false,
  esbuild: { jsx: "automatic" },
  server: { middlewareMode: true, ws: false, watch: null },
  optimizeDeps: { noDiscovery: true },
});
after(() => vite.close());

test("snapshot time includes UTC seconds and a compact age", async () => {
  const { formatSnapshotTime } = await vite.ssrLoadModule("/src/components/TableSummaryPanel.tsx");
  const time = Date.parse("2026-01-02T03:04:05.678Z");
  for (const [minutes, age] of [
    [-1, "just now"], [0, "just now"], [3, "3m ago"], [60, "1h ago"], [1440, "1d ago"], [7200, "5d ago"],
  ]) {
    assert.equal(formatSnapshotTime(time, time + minutes * 60_000), `2026-01-02 03:04:05 UTC · ${age}`);
  }
  assert.equal(formatSnapshotTime(NaN), "—");
});

test("Quick Connect uses pygoose and only reads a token when required", async () => {
  const { pythonConnectSnippet } = await vite.ssrLoadModule("/src/pages/ClusterPage.tsx");
  const origin = "http://localhost:8080";
  const query = `df = con.sql("CALL sample_query('tpch', 6)").to_polars()`;
  assert.equal(pythonConnectSnippet(origin, false), `import pygoose
con = pygoose.connect("${origin}")
${query}`);
  assert.equal(pythonConnectSnippet(origin, true), `import pygoose, os
con = pygoose.connect("${origin}", token=os.environ["GOOSE_TOKEN"])
${query}`);
});

test("the initial workspace renders expanded navigation", async () => {
  const { App } = await vite.ssrLoadModule("/src/App.tsx");
  assert.match(renderToStaticMarkup(createElement(App)), /aria-label="Collapse navigation" aria-expanded="true"/);
});

test("the stale label joins upstream changes in English", async () => {
  const { staleLabel } = await vite.ssrLoadModule("/src/components/NotebookCells.tsx");
  const cells = [
    { id: "a", sql: "SELECT 1" },
    { id: "b", sql: "SELECT 2" },
    { id: "c", sql: "SELECT * FROM cell_1, cell_2" },
  ];
  const states = {
    b: { executedSql: "SELECT 0", job: { state: "SUCCEEDED" } },
    c: { executedSql: cells[2].sql },
  };
  const analysis = analyzeNotebook(cells, states, new Set());
  assert.equal(
    staleLabel(analysis[2].upstreamStaleReasons),
    "Stale: cell_1 has no successful run; cell_2 changed or is stale",
  );

  states.a = { executedSql: cells[0].sql, job: { state: "SUCCEEDED", job_id: "42" } };
  states.b.executedSql = cells[1].sql;
  states.c.usedUpstreamJobs = { a: "41" };
  const updated = analyzeNotebook(cells, states, new Set());
  assert.equal(
    staleLabel(updated[2].upstreamStaleReasons),
    "Stale: cell_1 has new results (#42); New dependency on cell_2",
  );
});

test("cluster capacity counts only healthy workers and preserves registration IDs", async () => {
  const { ClusterPage } = await vite.ssrLoadModule("/src/pages/ClusterPage.tsx");
  const workers = ["Healthy", "READY", "Healthy"].map((state, i) => ({
    worker_id: "w" + i, state, slot_capacity: 4, active_tasks: i,
    generation: "18446744073709551615", instance_id: "9007199254740993",
  }));
  const render = (coordinatorStatus) => renderToStaticMarkup(createElement(ClusterPage, {
    cluster: { workers }, coordinatorStatus, workerHistory: [], timeRange: "5m",
  }));
  assert.match(render("Ready"), /<strong>3 \/ 12<\/strong>/);
  workers[2].state = "Offline";
  const html = render("Draining");
  assert.match(html, /pill warn">Draining/);
  assert.match(html, /<strong>2 \/ 3<\/strong><span>1 offline/);
  assert.match(html, /<strong>1 \/ 8<\/strong>/);
  assert.match(html, /gen=18446744073709551615 · inst=9007199254740993/);
  workers[1].state = "Draining";
  workers[0].state = "Joining";
  const offline = render("Unreachable");
  assert.match(offline, /pill err">Unreachable/);
  assert.match(offline, /<strong>0 \/ 0<\/strong>/);
});

test("profile categories ignore annotations and operator sums differ from elapsed time", async () => {
  const { ProfileDag } = await vite.ssrLoadModule("/src/components/ProfileDag.tsx");
  const metrics = { wall_time_ms: 250, bytes_scanned: 1024, pruned_files: 0, pruned_row_groups: 0 };
  const profile = {
    operator: "HashAggExec (Partial) [disjoint key ranges=8]",
    metrics: { ...metrics, wall_time_ms: 3000 },
    children: [{ operator: "MorselScanExec", metrics, children: [] }],
  };
  const render = () => renderToStaticMarkup(createElement(ProfileDag, {
    profile, job: { wall_ms: 689, bytes_scanned: 1024 },
  }));
  const html = render();
  assert.match(html, />AGG</);
  assert.doesNotMatch(html, />JOIN</);
  assert.match(html, /Elapsed 689.0 ms/);
  assert.match(html, /Operator time \(sum\) 3.25 s/);
  assert.match(html, /Job scan 1.00 KiB/);
  assert.match(html, /Operator scan \(sum\) 2.00 KiB/);
  for (const op of [
    "HashJoinExec (Inner, build scan filtered=1)",
    "HashJoinExec: inner",
    "NestedLoopJoinExec (Left)",
    "AsofJoinExec (Left)",
    "CrossJoinExec",
  ]) {
    profile.operator = op;
    assert.match(render(), />JOIN</);
  }
});

test("failed jobs show exact attempt IDs and errors without a completed profile", async () => {
  const { JobsPage } = await vite.ssrLoadModule("/src/pages/JobsPage.tsx");
  const { ProfileDag } = await vite.ssrLoadModule("/src/components/ProfileDag.tsx");
  const attempts = [
    { attempt: "9007199254740993", stage: 1, shard: 0, width: 2, worker: "w1", committed: false, error: "Lost connection" },
    { attempt: 42, stage: 1, shard: 0, width: 2, worker: "w2", replay: true, committed: true },
  ];
  const job = {
    job_id: "j1", sql: "SELECT 1", state: "FAILED", profile: null,
    progress: { distributed_execution_id: "18446744073709551615", fragment_attempts: attempts },
  };
  const html = renderToStaticMarkup(createElement(JobsPage, { jobs: [job], totalCount: 1 }));
  assert.match(html, /exec_id=18446744073709551615/);
  assert.match(html, /<details open=""/);
  assert.match(html, /#9007199254740993/);
  for (const record of [job, { ...job, progress: { fragment_attempts: [], attempts } }, { ...job, progress: null, attempts }]) {
    const profile = renderToStaticMarkup(createElement(ProfileDag, { job: record }));
    assert.match(profile, /#9007199254740993/);
    assert.match(profile, />Distributed</);
    assert.match(profile, />Failed</);
    assert.match(profile, /Lost connection/);
    assert.match(profile, /#42 · Replay/);
    assert.doesNotMatch(profile, /No execution profile/);
  }
});
