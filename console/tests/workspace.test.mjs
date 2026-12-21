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
