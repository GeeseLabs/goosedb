import assert from "node:assert/strict";
import test from "node:test";
import {
  NotebookRuns,
  notebookFailure,
  analyzeNotebook,
  buildCellInputs,
  collectWorkspaceTableNames,
  defaultCellState,
  executionPlanForCell,
  executionPlanForStaleCells,
  parseNotebookSql,
  serializeNotebookSql,
} from "../src/lib/notebook.ts";

function succeededState(jobId, sql, usedUpstreamJobs = {}) {
  return {
    ...defaultCellState(),
    executedSql: sql,
    ranAtMs: Date.now(),
    usedUpstreamJobs,
    job: {
      job_id: jobId,
      sql,
      state: "SUCCEEDED",
      routing_mode: "LocalScaleUp",
      wall_ms: 5,
      total_rows: 10,
      bytes_scanned: 100,
      pruned_row_groups: 0,
      pruned_files: 0,
      schema: [{ name: "day", data_type: "Date32", nullable: false }],
      coordinator_id: "c1",
    },
  };
}

test("rejects cell name conflicting with existing catalog or workspace table", () => {
  const catalog = {
    tables: [
      {
        name: "orders",
        kind: "parquet",
        location: "/tmp/orders.parquet",
        paths: [],
        partition_by: [],
        namespace: "main",
        snapshot_id: null,
        estimated_rows: 100,
        estimated_bytes: 1000,
        schema_fields: [],
      },
    ],
    catalogs: {},
  };
  const wsPlan = {
    database: "demo.tpch",
    mounts: [{ name: "demo", kind: "sample", uri: "tpch", auth: "none", tables: ["demo.tpch.customer"], deferred_fields: [] }],
    secrets: [],
  };
  const existing = collectWorkspaceTableNames(catalog, wsPlan);

  const cells = [
    { id: "c1", kind: "sql", name: "orders", sql: "SELECT 1" },
    { id: "c2", kind: "sql", name: "customer", sql: "SELECT 2" },
    { id: "c3", kind: "sql", name: "orders_by_day", sql: "SELECT 3" },
  ];
  const analyses = analyzeNotebook(cells, {}, existing);
  assert.match(analyses[0].nameError ?? "", /conflicts with an existing table/);
  assert.match(analyses[1].nameError ?? "", /conflicts with an existing table/);
  assert.equal(analyses[2].nameError, null);
});

test("tracks top-down DAG, blocks forward refs, and cascades stale state", () => {
  const cells = [
    { id: "c1", kind: "sql", name: "daily_orders", sql: "SELECT d, SUM(v) AS total FROM raw GROUP BY 1" },
    { id: "c2", kind: "sql", name: "anomalies", sql: "SELECT * FROM daily_orders WHERE total > 100" },
    { id: "c3", kind: "sql", sql: "SELECT * FROM anomalies JOIN dim ON anomalies.d = dim.d" },
    { id: "c4", kind: "sql", sql: "SELECT * FROM cell_5" },
    { id: "c5", kind: "sql", sql: "SELECT 1" },
  ];

  // Initial clean run of cells 1..3
  const states = {
    c1: succeededState("job_101", cells[0].sql, {}),
    c2: succeededState("job_102", cells[1].sql, { c1: "job_101" }),
    c3: succeededState("job_103", cells[2].sql, { c2: "job_102" }),
  };

  let analyses = analyzeNotebook(cells, states, new Set());
  assert.equal(analyses[0].stale, false);
  assert.equal(analyses[1].stale, false);
  assert.equal(analyses[2].stale, false);
  assert.deepEqual(analyses[3].forwardRefs, ["cell_5"]);

  // Build inputs for cell 2 -> reuses job 101 via `daily_orders`
  const built = buildCellInputs(1, cells, analyses, states);
  assert.deepEqual(built.inputs, { daily_orders: "job_101" });
  assert.deepEqual(built.missingUpstream, []);

  // Edit cell 1 -> cells 1, 2, 3 all become stale transitively!
  const editedCells = cells.map((c, idx) =>
    idx === 0 ? { ...c, sql: "SELECT d, SUM(v) AS total FROM raw WHERE v > 0 GROUP BY 1" } : c,
  );
  analyses = analyzeNotebook(editedCells, states, new Set());
  assert.equal(analyses[0].stale, true);
  assert.equal(analyses[1].stale, true);
  assert.equal(analyses[2].stale, true);
  assert.deepEqual(executionPlanForStaleCells(editedCells, analyses, states), [0, 1, 2]);
  assert.deepEqual(executionPlanForCell(2, analyses, states, true), [0, 1, 2]);
});

test("serializes and parses .goose.sql losslessly without runtime metadata diff noise", () => {
  const original = {
    title: "Daily Anomaly Analysis",
    workspace: '[catalogs.demo]\ntype = "sample"\ndataset = "tpch"\nsf = 0.01',
    cells: [
      { id: "t:cell-0", kind: "sql", name: "daily_orders", sql: "SELECT o_orderdate, COUNT(*) AS cnt FROM demo.tpch.orders GROUP BY 1" },
      { id: "t:cell-1", kind: "sql", name: "anomalies", sql: "SELECT * FROM daily_orders WHERE cnt > 5" },
      { id: "t:cell-2", kind: "markdown", sql: "## Conclusion\n- Found anomaly days via `anomalies`." },
    ],
  };

  const text = serializeNotebookSql(original);
  assert.ok(!text.includes("source_versions"));
  assert.ok(!text.includes("job_id"));
  assert.match(text, /^-- goose:notebook v1\n/);

  const parsed = parseNotebookSql(text, "t2");
  assert.equal(parsed.title, original.title);
  assert.equal(parsed.workspace, original.workspace);
  assert.equal(parsed.cells.length, 3);
  assert.equal(parsed.cells[0].name, "daily_orders");
  assert.equal(parsed.cells[0].sql, original.cells[0].sql);
  assert.equal(parsed.cells[1].name, "anomalies");
  assert.equal(parsed.cells[2].kind, "markdown");
  assert.equal(parsed.cells[2].sql, original.cells[2].sql);
});

test("catalog changes invalidate upstream handles", () => {
  const cells = [{ id: "a", sql: "SELECT 1" }, { id: "b", sql: "SELECT * FROM cell_1" }];
  const states = { a: { ...succeededState("old", cells[0].sql), executionContext: "A" } };
  const analysis = analyzeNotebook(cells, states, new Set(), "B");
  assert.deepEqual(executionPlanForCell(1, analysis, states, true), [0, 1]);
  assert.deepEqual(buildCellInputs(1, cells, analysis, states).missingUpstream, ["cell_1"]);
});

test("replacing or closing a notebook aborts only its generation", () => {
  const runs = new NotebookRuns();
  const first = runs.generation("a"), other = runs.generation("b");
  const poll = AbortSignal.any([first, new AbortController().signal]);
  runs.invalidate("a");
  assert.ok(first.aborted && poll.aborted);
  assert.ok(!other.aborted && !runs.generation("a").aborted);
});

test("only success can advance Run All", () => {
  assert.equal(notebookFailure({ state: "SUCCEEDED" }), null);
  assert.equal(notebookFailure({ state: "Cancelled" }).code, "CANCELLED");
  assert.ok(notebookFailure({ state: "FAILED" }));
});

test("multiline SQL protects notebook delimiters", () => {
  const sql = "SELECT 'a''b\n-- %% cell\nc', $$\n-- %% markdown\n$$ /*\n-- %% cell: fake\n*/";
  const cells = [{ sql }, { sql: "SELECT 2" }];
  const text = serializeNotebookSql({ title: "", workspace: "", cells });
  assert.deepEqual(parseNotebookSql(text, "tab").cells.map(c => c.sql), [sql, "SELECT 2"]);
});
