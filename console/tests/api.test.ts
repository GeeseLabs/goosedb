import assert from "node:assert/strict";
import test, { type TestContext } from "node:test";
import {
  api,
  ApiError,
  clearResultQueryCache,
  errorFromResponse,
  pollConsole,
  registerUnauthorizedHandler,
} from "../src/api.ts";

function respond(t: TestContext, status: number, body: string, contentType = "application/json") {
  const original = globalThis.fetch;
  const calls: { url: string; init?: RequestInit }[] = [];
  globalThis.fetch = (async (url: string, init?: RequestInit) => {
    calls.push({ url, init });
    return new Response(body, { status, headers: { "Content-Type": contentType } });
  }) as typeof fetch;
  t.after(() => {
    globalThis.fetch = original;
  });
  return calls;
}

test("JSON error details become typed ApiErrors", async (t) => {
  respond(
    t,
    400,
    JSON.stringify({
      error: {
        code: "invalid_sql",
        message: "Unknown column <b>",
        retryable: false,
        sql_location: { primary: { start: 7, end: 10 } },
      },
    }),
  );
  const error = await api.submitJob({ sql: "SELECT <b>" }).then(
    () => assert.fail("accepted"),
    (e: unknown) => e,
  );
  assert.ok(error instanceof ApiError);
  assert.equal(error.status, 400);
  assert.equal(error.code, "invalid_sql");
  assert.equal(error.message, "Unknown column <b>");
  assert.deepEqual(error.location, { primary: { start: 7, end: 10 } });
});

test("non-JSON error pages are reported briefly", () => {
  const page = `<html>${"x".repeat(5000)}</html>`;
  const error = errorFromResponse(502, page);
  assert.equal(error.status, 502);
  assert.equal(error.code, undefined);
  assert.ok(error.message.length <= 301 && error.message.startsWith("<html>"));
  assert.equal(errorFromResponse(503, "").message, "HTTP 503");
  assert.equal(errorFromResponse(500, "  \n").message, "HTTP 500");
  assert.equal(errorFromResponse(500, '{"error":').message, '{"error":');
  assert.equal(errorFromResponse(500, "[1]").message, "[1]");
  assert.equal(errorFromResponse(404, JSON.stringify({ error: 7 })).message, '{"error":7}');
});

test("a 2xx response that is not JSON is an error, not a null record", async (t) => {
  respond(t, 200, "<!doctype html><title>Console</title>", "text/html");
  await assert.rejects(api.pollJob("job_5"), (e: unknown) => e instanceof ApiError && /Expected a JSON response/.test(e.message));
});

test("successful JSON responses and empty bodies pass through", async (t) => {
  const calls = respond(t, 200, JSON.stringify({ job_id: "job_5", state: "RUNNING", note: "<script>alert(1)</script>" }));
  const job = await api.pollJob("job_5", 250);
  assert.equal(job.state, "RUNNING");
  assert.equal((job as unknown as { note: string }).note, "<script>alert(1)</script>");
  assert.equal(calls[0].url, "/api/v1/jobs/job_5?wait_ms=250");
  t.mock.method(globalThis, "fetch", async () => new Response(null, { status: 204 }));
  assert.equal(await api.cancelJob("job_5"), null);
});

test("list cursors pass through unchanged", async (t) => {
  const calls = respond(t, 200, "{}");
  await api.jobs(2, undefined, "job_01-A");
  assert.equal(calls[0].url, "/api/v1/jobs?limit=2&cursor=job_01-A");
});

test("polling replaces stale readiness, preserves freshness on failure and recovers", async (t) => {
  const ok = () => Response.json({ status: "ok" });
  let health = ok;
  let ready = ok;
  t.mock.method(globalThis, "fetch", async (url: string) => {
    if (url === "/healthz") return health();
    if (url === "/readyz") return ready();
    return new Response(null, { status: 403 });
  });
  const check = async (status: string, hasPayload: boolean) => {
    const result = await pollConsole(new AbortController().signal);
    assert.equal(result.status, status);
    assert.equal(result.hasPayload, hasPayload);
  };
  await check("Ready", true);
  ready = () => new Response(null, { status: 503 });
  await check("Draining", true);
  health = () => new Response(null, { status: 503 });
  await check("Not ready", false);
  ready = ok;
  health = () => Response.json({ status: "ok", draining: true });
  await check("Draining", true);
  health = ready = () => { throw new TypeError("Network unavailable"); };
  await check("Unreachable", false);
  health = ok;
  await check("Unreachable", true);
  ready = ok;
  await check("Ready", true);
});

test("401 triggers the unauthorized handler without masking status as Unreachable", async (t) => {
  let unauthorizedCount = 0;
  registerUnauthorizedHandler(() => {
    unauthorizedCount += 1;
  });
  t.after(() => registerUnauthorizedHandler(() => {}));

  t.mock.method(globalThis, "fetch", async (url: string) => {
    if (url === "/healthz" || url === "/readyz") return Response.json({ status: "ok", draining: false });
    return new Response(JSON.stringify({ error: "Unauthorized" }), { status: 401 });
  });
  const res = await pollConsole(new AbortController().signal);
  assert.equal(res.status, "Ready");
  assert.ok(unauthorizedCount > 0);
});

test("legacy numeric IDs retain their exact digits alongside string IDs", async (t) => {
  respond(t, 200, `{"progress":{"distributed_execution_id":18446744073709551615,
    "fragment_attempts":[{"attempt":9007199254740993},{"attempt":"9007199254740992"},{"attempt":7}]}}`);
  const { progress } = await api.pollJob("j1");
  assert.equal(progress?.distributed_execution_id, "18446744073709551615");
  assert.deepEqual(progress?.fragment_attempts?.map((a) => a.attempt), ["9007199254740993", "9007199254740992", 7]);
});

test("worker inspection and drain target the observed registration", async (t) => {
  const calls = respond(t, 200, "{}");
  const generation = "18446744073709551615";
  await api.workerSlots("worker+1", 0);
  await api.drainWorker({ worker_id: "worker+1", generation });
  assert.equal(calls[0].url, "/api/v1/workers/worker%2B1?after=0");
  assert.equal(calls[1].url, "/api/v1/workers/worker%2B1");
  assert.equal(calls[1].init?.method, "PATCH");
  assert.equal(calls[1].init?.body, JSON.stringify({ state: "draining", generation }));
  await api.drainWorker({ worker_id: "legacy", generation: 7 });
  assert.equal(calls[2].init?.body, JSON.stringify({ state: "draining", generation: "7" }));
  assert.throws(() => api.drainWorker({ worker_id: "legacy", generation: 2 ** 53 }));
});

test("SQL-backed column statistics use v1 jobs and cache per filter signature", async (t) => {
  clearResultQueryCache();
  t.after(() => clearResultQueryCache());
  const calls: { url: string; init?: RequestInit }[] = [];
  const summarizeSchema = [
    { name: "column_name", data_type: "VARCHAR", nullable: false },
    { name: "column_type", data_type: "VARCHAR", nullable: false },
    { name: "min", data_type: "VARCHAR", nullable: true },
    { name: "max", data_type: "VARCHAR", nullable: true },
    { name: "approx_unique", data_type: "BIGINT", nullable: false },
    { name: "avg", data_type: "DOUBLE", nullable: true },
    { name: "std", data_type: "DOUBLE", nullable: true },
    { name: "q25", data_type: "DOUBLE", nullable: true },
    { name: "q50", data_type: "DOUBLE", nullable: true },
    { name: "q75", data_type: "DOUBLE", nullable: true },
    { name: "count", data_type: "BIGINT", nullable: false },
    { name: "null_percentage", data_type: "DOUBLE", nullable: true },
  ];
  let statsJobSeq = 0;
  t.mock.method(globalThis, "fetch", async (url: string, init?: RequestInit) => {
    calls.push({ url, init });
    if (url === "/api/v1/jobs") {
      statsJobSeq += 1;
      return Response.json({
        job_id: `job_stats_${statsJobSeq}`,
        state: "SUCCEEDED",
        total_rows: 1,
        schema: summarizeSchema,
      });
    }
    if (url.startsWith("/api/v1/jobs/job_stats_")) {
      return Response.json({
        chunk_index: 0,
        chunk_count: 1,
        row_count: 1,
        rows: [["id", "BIGINT", "1", "10", 10, 5.5, 3.0, 3, 5.5, 8, 10, 0]],
      });
    }
    return Response.json({});
  });

  const schema = [{ name: "id", data_type: "BIGINT", nullable: true }];
  const filters = [{ column_index: 0, op: "is_null" as const }];
  const s1 = await api.jobColumnStats("job_1", schema);
  const s2 = await api.jobColumnStats("job_1", schema, undefined, filters);
  // Cached call hits memory without issuing extra requests.
  const s1Cached = await api.jobColumnStats("job_1", schema);

  assert.equal(calls[0].url, "/api/v1/jobs");
  assert.deepEqual(JSON.parse(String(calls[0].init?.body)), {
    sql: "SUMMARIZE _result",
    inputs: { _result: "job_1" },
    wait_ms: 5000,
    ephemeral: true,
  });
  assert.equal(calls[1].url, "/api/v1/jobs/job_stats_1/results?offset=0&limit=500");
  assert.equal(calls[2].url, "/api/v1/jobs");
  assert.deepEqual(JSON.parse(String(calls[2].init?.body)), {
    sql: 'FROM _result WHERE "id" IS NULL SUMMARIZE',
    inputs: { _result: "job_1" },
    wait_ms: 5000,
    ephemeral: true,
  });
  assert.equal(calls[3].url, "/api/v1/jobs/job_stats_2/results?offset=0&limit=500");
  assert.equal(calls.length, 4);
  assert.equal(s1.total_rows, 10);
  assert.equal(s1.columns[0].avg, 5.5);
  assert.equal(s2.total_rows, 10);
  assert.deepEqual(s1Cached, s1);
});

test("catalog discovery, columns, properties, dry-run, and Iceberg metadata use ephemeral POST /api/v1/query", async (t) => {
  const calls: { url: string; method: string; body?: Record<string, unknown> }[] = [];
  t.mock.method(globalThis, "fetch", async (url: string, init?: RequestInit) => {
    const method = init?.method ?? "GET";
    const body = init?.body ? (JSON.parse(String(init.body)) as Record<string, unknown>) : undefined;
    calls.push({ url, method, body });

    if (url === "/api/v1/query" && method === "POST") {
      const sql = String(body?.sql ?? "");
      if (body?.dry_run) {
        return Response.json({
          dry_run: true,
          schema: [{ name: "id", type: "BIGINT" }],
          read_only: true,
          estimated_scan_bytes: 2048,
          estimated_rows: 42,
          plan_summary: "ParquetScan",
        });
      }
      if (sql.includes("FROM system.catalogs")) {
        return Response.json({
          job_id: "job_cat_1",
          state: "SUCCEEDED",
          columns: ["entry_kind", "catalog_name", "schema_name", "relation_name", "rel_type", "format", "read_only"],
          types: ["VARCHAR", "VARCHAR", "VARCHAR", "VARCHAR", "VARCHAR", "VARCHAR", "BOOLEAN"],
          stats: { elapsed_ms: 1.2, rows_scanned: 0, bytes_scanned: 0, total_rows: 3 },
          rows: [
            ["catalog", "lake", "", "", "iceberg", "iceberg", false],
            ["schema", "lake", "sales", "", "SCHEMA", "", false],
          ],
          truncated: true,
        });
      }
      if (sql.includes("FROM system.columns")) {
        return Response.json({
          job_id: "job_cols_1",
          state: "SUCCEEDED",
          columns: ["column_name", "data_type", "is_nullable"],
          types: ["VARCHAR", "VARCHAR", "VARCHAR"],
          rows: [
            ["id", "BIGINT", "NO"],
            ["note", "VARCHAR", "YES"],
          ],
          truncated: false,
        });
      }
      if (sql.includes("FROM system.table_properties")) {
        return Response.json({
          job_id: "job_props_1",
          state: "SUCCEEDED",
          columns: ["key", "value"],
          types: ["VARCHAR", "VARCHAR"],
          rows: [["write.format.default", "parquet"]],
          truncated: false,
        });
      }
      if (sql.includes("FROM iceberg_snapshots(")) {
        // Exercise 202 short-poll continuation for `/api/v1/query`.
        return Response.json({ job_id: "job_snaps_202", state: "RUNNING" }, { status: 202 });
      }
      if (sql.includes("FROM iceberg_files(")) {
        return Response.json({
          job_id: "job_files_1",
          state: "SUCCEEDED",
          columns: ["data_files", "small_files", "delete_files", "data_bytes", "data_records"],
          types: ["BIGINT", "BIGINT", "BIGINT", "BIGINT", "BIGINT"],
          rows: [[3, 2, 1, 6291456, 1500]],
          truncated: false,
        });
      }
    }
    if (url === "/api/v1/jobs/job_cat_1/results?offset=2&limit=1") {
      return Response.json({
        chunk_index: 0,
        chunk_count: 1,
        row_count: 1,
        rows: [["table", "lake", "sales", "events", "BASE TABLE", "iceberg", false]],
      });
    }
    if (url === "/api/v1/jobs/job_snaps_202?wait_ms=500") {
      return Response.json({
        job_id: "job_snaps_202",
        state: "SUCCEEDED",
        total_rows: 1,
        schema: [
          { name: "committed_at", data_type: "TIMESTAMP", nullable: false },
          { name: "snapshot_id", data_type: "BIGINT", nullable: false },
          { name: "parent_id", data_type: "BIGINT", nullable: true },
          { name: "operation", data_type: "VARCHAR", nullable: true },
          { name: "manifest_list", data_type: "VARCHAR", nullable: false },
          { name: "summary", data_type: "VARIANT", nullable: false },
        ],
      });
    }
    if (url === "/api/v1/jobs/job_snaps_202/results?offset=0&limit=1") {
      return Response.json({
        chunk_index: 0,
        chunk_count: 1,
        row_count: 1,
        rows: [
          [
            "2026-04-12 08:15:30.000000",
            "9007199254740993",
            null,
            "append",
            "s3://lake/snap-1.avro",
            { "added-records": "1500" },
          ],
        ],
      });
    }
    return new Response("unexpected route: " + url, { status: 404 });
  });

  const cat = await api.catalog();
  assert.equal(cat.catalogs.length, 1);
  assert.equal(cat.catalogs[0].catalog_name, "lake");
  assert.equal(cat.tables.length, 1);
  assert.equal(cat.tables[0].name, "lake.sales.events");
  assert.equal(cat.tables[0].format, "iceberg");

  const cols = await api.tableColumns("lake", "sales", "events");
  assert.deepEqual(cols, [
    { name: "id", data_type: "BIGINT", nullable: false },
    { name: "note", data_type: "VARCHAR", nullable: true },
  ]);

  const props = await api.tableProperties("lake", "sales", "events");
  assert.deepEqual(props, [{ key: "write.format.default", value: "parquet" }]);

  const dry = await api.dryRunQuery("SELECT * FROM lake.sales.events;");
  assert.equal(dry.estimated_scan_bytes, 2048);
  assert.equal(dry.estimated_rows, 42);

  const storage = await api.icebergStorageSummary("lake.sales.events");
  assert.equal(storage.dataFiles, 3);
  assert.equal(storage.smallFiles, 2);
  assert.equal(storage.deleteFiles, 1);
  assert.equal(storage.compactionRecommended, true);
  assert.equal(storage.snapshots.length, 1);
  assert.equal(storage.snapshots[0].snapshotId, "9007199254740993");
  assert.equal(storage.snapshots[0].summary["added-records"], "1500");

  // Every SQL query call (except dry_run) must set `ephemeral: true`, and only `/api/v1/query` + `/api/v1/jobs/*` are called.
  for (const call of calls) {
    assert.match(call.url, /^\/api\/v1\/(?:query$|jobs\/)/);
    if (call.url === "/api/v1/query" && !call.body?.dry_run) {
      assert.equal(call.body?.ephemeral, true);
    }
  }
});

test("jobResultView and exportJobResults materialize views via POST /api/v1/jobs and read via GET /results", async (t) => {
  clearResultQueryCache();
  t.after(() => clearResultQueryCache());
  const calls: { url: string; method: string; body?: string; accept?: string | null }[] = [];
  let viewJobSeq = 0;
  let expireOnce = true;

  t.mock.method(globalThis, "fetch", async (url: string, init?: RequestInit) => {
    const method = init?.method ?? "GET";
    const headers = new Headers(init?.headers);
    calls.push({ url, method, body: init?.body ? String(init.body) : undefined, accept: headers.get("Accept") });
    if (url === "/api/v1/jobs" && method === "POST") {
      viewJobSeq += 1;
      return Response.json({
        job_id: `job_view_${viewJobSeq}`,
        state: "SUCCEEDED",
        total_rows: 20,
        schema: [{ name: "id", data_type: "BIGINT", nullable: false }],
      });
    }
    if (url === "/api/v1/jobs/job_view_1/results?offset=10&limit=10" && expireOnce) {
      expireOnce = false;
      return Response.json({ error: { code: "expired", message: "Results expired" } }, { status: 410 });
    }
    if (url.includes("/results?offset=")) {
      return Response.json({ chunk_index: 0, chunk_count: 1, row_count: 2, rows: [[20], [19]] });
    }
    if (url.endsWith("/results") && method === "GET") {
      return new Response("id\n20\n19\n", { status: 200, headers: { "Content-Type": "text/csv" } });
    }
    return Response.json({}, { status: 404 });
  });

  const schema = [{ name: "id", data_type: "BIGINT", nullable: false }];
  const view = {
    sort: { column_index: 0, direction: "desc" as const },
    filters: [{ column_index: 0, op: "gte" as const, value: "10" }],
  };

  // First page materializes view job 1 via POST /api/v1/jobs with inputs._result, then GETs results.
  const page1 = await api.jobResultView("job_src", schema, 0, 10, view);
  assert.equal(page1.total_rows, 20);
  assert.deepEqual(page1.rows, [[20], [19]]);
  assert.equal(calls[0].url, "/api/v1/jobs");
  assert.deepEqual(JSON.parse(calls[0].body!), {
    sql: 'FROM _result WHERE "id" >= $p0 ORDER BY "id" DESC NULLS LAST',
    inputs: { _result: "job_src" },
    wait_ms: 5000,
    ephemeral: true,
    params: { p0: { type: "INT64", value: "10" } },
  });
  assert.equal(calls[1].method, "GET");
  assert.equal(calls[1].url, "/api/v1/jobs/job_view_1/results?offset=0&limit=10");

  // Second page reuses cache, hits 410 once, re-materializes job_view_2, and succeeds.
  const page2 = await api.jobResultView("job_src", schema, 10, 10, view);
  assert.equal(page2.total_rows, 20);
  assert.equal(calls[2].url, "/api/v1/jobs/job_view_1/results?offset=10&limit=10");
  assert.equal(calls[3].url, "/api/v1/jobs");
  assert.equal(calls[4].url, "/api/v1/jobs/job_view_2/results?offset=10&limit=10");

  // Export uses cached job_view_2 over GET /results with Accept: text/csv (never POST /results).
  const blob = await api.exportJobResults("job_src", "csv", view, schema);
  assert.equal(await blob.text(), "id\n20\n19\n");
  assert.equal(calls[5].method, "GET");
  assert.equal(calls[5].url, "/api/v1/jobs/job_view_2/results");
  assert.equal(calls[5].accept, "text/csv");

  // Unfiltered export reads directly from the source job over GET /results.
  const rawBlob = await api.exportJobResults("job_src", "csv");
  assert.equal(await rawBlob.text(), "id\n20\n19\n");
  assert.equal(calls[6].method, "GET");
  assert.equal(calls[6].url, "/api/v1/jobs/job_src/results");

  // Ensure POST /results and POST /column-stats are NEVER called.
  assert.equal(
    calls.some((c) => c.method === "POST" && (c.url.includes("/results") || c.url.includes("/column-stats"))),
    false,
  );
});

test("jobResultView preserves Safari offline TypeError while wrapping query-builder errors as ApiError(400)", async (t) => {
  clearResultQueryCache();
  t.after(() => clearResultQueryCache());
  const schema = [{ name: "id", data_type: "BIGINT", nullable: false }];

  // Safari/WebKit offline failure throws TypeError("Load failed"); must stay non-ApiError so ResultGrid falls back.
  t.mock.method(globalThis, "fetch", async () => {
    throw new TypeError("Load failed");
  });
  await assert.rejects(
    api.jobResultView("job_offline", schema, 0, 10, {
      sort: { column_index: 0, direction: "asc" },
    }),
    (err: unknown) => err instanceof TypeError && !(err instanceof ApiError) && err.message === "Load failed",
  );

  // Query-builder validation errors (invalid column / missing value) convert cleanly to ApiError(400).
  await assert.rejects(
    api.jobResultView("job_offline", schema, 0, 10, {
      filters: [{ column_index: 99, op: "is_null" }],
    }),
    (err: unknown) => err instanceof ApiError && err.status === 400 && err.code === "invalid_request",
  );
});

test("cluster reload posts empty JSON object to /api/v1/cluster/reload", async (t) => {
  const calls = respond(t, 200, JSON.stringify({ reloaded: true, mounts: 3, static_tokens: 1, cluster_tokens: 1 }));
  const summary = await api.reloadCluster();
  assert.equal(summary.reloaded, true);
  assert.equal(summary.mounts, 3);
  assert.equal(calls[0].url, "/api/v1/cluster/reload");
  assert.equal(calls[0].init?.method, "POST");
  assert.equal(new Headers(calls[0].init?.headers).get("Content-Type"), "application/json");
  assert.equal(calls[0].init?.body, "{}");
});

test("submitJob sends per-job resource limits under nested limits object", async (t) => {
  const calls = respond(t, 200, JSON.stringify({ job_id: "job_9", state: "QUEUED" }));
  await api.submitJob({
    sql: "SELECT 1",
    wait_ms: 0,
    limits: { timeout_ms: 5000, memory_limit: 536870912, max_scan_bytes: 1073741824 },
  });
  assert.equal(calls[0].url, "/api/v1/jobs");
  const sent = JSON.parse(String(calls[0].init?.body));
  assert.deepEqual(sent.limits, {
    timeout_ms: 5000,
    memory_limit: 536870912,
    max_scan_bytes: 1073741824,
  });
  assert.equal("timeout_ms" in sent, false);
  assert.equal("memory_limit" in sent, false);
  assert.equal("max_scan_bytes" in sent, false);
});
