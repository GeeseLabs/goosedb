import assert from "node:assert/strict";
import test, { type TestContext } from "node:test";
import { api, ApiError, errorFromResponse, pollConsole, registerUnauthorizedHandler } from "../src/api.ts";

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

test("list cursors and notebook tags pass through unchanged", async (t) => {
  const calls = respond(t, 200, "{}");
  await api.jobs(2, undefined, "job_01-A");
  assert.equal(calls[0].url, "/api/v1/jobs?limit=2&cursor=job_01-A");
  const tag = '"blake3:1234"';
  await api.saveNotebook("a.goose.sql", "SELECT 1", undefined, tag);
  await api.deleteNotebook("a.goose.sql", undefined, tag);
  for (const call of calls.slice(1)) {
    assert.equal(new Headers(call.init?.headers).get("If-Match"), tag);
  }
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

test("table inspection, workspace validation and column statistics use v1 resources", async (t) => {
  const calls = respond(t, 200, "{}");
  await api.tableMaintenance("sales orders");
  await api.validateWorkspace("");
  const filters = [{ column_index: 0, op: "is_null" as const }];
  await api.jobColumnStats("job_1");
  await api.jobColumnStats("job_1", undefined, filters);
  assert.equal(calls[0].url, "/api/v1/tables/sales%20orders");
  assert.equal(calls[1].url, "/api/v1/workspaces/validate");
  for (const { init } of calls.slice(1)) {
    assert.equal(init?.method, "POST");
    assert.equal(new Headers(init?.headers).get("Content-Type"), "application/json");
  }
  for (const { url } of calls.slice(2)) assert.equal(url, "/api/v1/jobs/job_1/column-stats");
  assert.equal(calls[2].init?.body, "{}");
  assert.equal(calls[3].init?.body, JSON.stringify({ filters }));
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

test("server workspace GET and PUT (dry-run and formal save) use /api/v1/workspace with expected_etag", async (t) => {
  const calls = respond(
    t,
    200,
    JSON.stringify({
      editable: true,
      path_basename: "Goosefile.toml",
      content: "[defaults]\n",
      etag: "abc123",
      has_auth_section: false,
      read_only: false,
      valid: true,
      saved: false,
      dry_run: true,
      changes: [],
      diff: "",
      reloaded: false,
      mounts: 0,
      static_tokens: 0,
      cluster_tokens: 0,
    }),
  );
  const doc = await api.getWorkspace();
  assert.equal(doc.etag, "abc123");
  await api.putWorkspace("[defaults]\n", "abc123", { dryRun: true });
  await api.putWorkspace("[defaults]\n", "abc123");
  assert.equal(calls[0].url, "/api/v1/workspace");
  assert.equal(calls[1].url, "/api/v1/workspace?dry_run=true");
  assert.equal(calls[1].init?.method, "PUT");
  assert.deepEqual(JSON.parse(String(calls[1].init?.body)), {
    content: "[defaults]\n",
    expected_etag: "abc123",
  });
  assert.equal(calls[2].url, "/api/v1/workspace");
  assert.equal(calls[2].init?.method, "PUT");
});
