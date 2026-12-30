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
import crypto from "node:crypto";
import http from "node:http";
import {getEventListeners, once} from "node:events";
import {setImmediate as tick} from "node:timers/promises";
import test, {type TestContext} from "node:test";
import {connect, JobHandle, GooseHttpError, GooseJobError, type Client, type WriteOrigin} from "./goose.ts";

type Handler = (req: http.IncomingMessage, res: http.ServerResponse) => void | Promise<void>;

async function serve(t: TestContext, handler: Handler): Promise<Client> {
  const server = http.createServer((req, res) => { void handler(req, res); });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  t.after(() => { server.closeAllConnections(); server.close(); });
  return connect({endpoint: "http://127.0.0.1:" + (server.address() as {port: number}).port});
}

const record = (schema: {name: string; data_type: string}[], state = "SUCCEEDED") =>
  JSON.stringify({job_id: "job_5", state, progress: {}, schema});

// A succeeded job whose NDJSON body is produced by `write`.
function job(schema: {name: string; data_type: string}[], write: (res: http.ServerResponse, req: http.IncomingMessage) => unknown): Handler {
  return async (req, res) => {
    if (req.url!.endsWith("/results")) {
      res.setHeader("Content-Type", "application/x-ndjson; charset=utf-8");
      await write(res, req);
      return;
    }
    res.end(record(schema));
  };
}

test("a replacement serves durable status and rows while mutations stay pinned", async t => {
  let polls = 0, results = 0;
  const client = await serve(t, (req, res) => {
    const pin = req.headers["x-goose-coordinator-id"];
    if (req.method === "POST" && !pin) {
      res.setHeader("X-Goose-Coordinator-Id", "coord-A");
      res.end(record([], "RUNNING"));
      return;
    }
    assert.equal(pin, "coord-A");
    res.setHeader("X-Goose-Coordinator-Id", "coord-B");
    if (req.url!.endsWith("/results")) {
      if (++results === 1) {
        res.writeHead(409).end();
        return;
      }
      res.setHeader("Content-Type", "application/x-ndjson");
      res.end('{"n":"ok"}\n');
    } else if (req.method === "GET" && ++polls === 1) {
      res.writeHead(409).end();
    } else if (polls === 2) {
      res.end(record([]).replace("job_5", "other"));
    } else {
      res.end(record([]));
    }
  });
  const handle = await client.submit("select");
  await assert.rejects(handle.progress(), /coordinator changed/);
  await assert.rejects(handle.progress(), /Unexpected job ID/);
  await assert.rejects(handle.result().next(), /coordinator changed/);
  const rows = [];
  for await (const row of handle.result()) rows.push(row);
  assert.deepEqual(rows, [{n: "ok"}]);
  await assert.rejects(handle.cancel(), /coordinator changed/);
});

test("decodes NULL, non-finite floats, 64-bit integers and exact decimals", async t => {
  const schema = [{name: "i", data_type: "INT64"}, {name: "u", data_type: "UINT64"}, {name: "f", data_type: "FLOAT64"},
    {name: "g", data_type: "FLOAT32"}, {name: "d", data_type: "DECIMAL(38,10)"}, {name: "s", data_type: "UTF8"},
    {name: "ts", data_type: "TIMESTAMP"}, {name: "n", data_type: "INT32"}];
  const client = await serve(t, job(schema, res => res.end([
    '{"i":-9223372036854775808,"u":"18446744073709551615","f":"NaN","g":"-Infinity","d":"-0.0000000001","s":"<b>&\'\\"","ts":"2024-02-29 23:59:59.999999","n":-1}',
    '{"i":null,"u":null,"f":null,"g":"Infinity","d":null,"s":null,"ts":null,"n":null}',
    '{"i":"9007199254740993","u":0,"f":1.5e300,"g":-0.0,"d":"12345678901234567890.1234567890","s":"NaN","ts":"1970-01-01 00:00:00","n":2147483647}',
    "",
  ].join("\n"))));
  const [first, nulls, last] = await client.query("select");
  assert.deepEqual(first, {i: -9223372036854775808n, u: 18446744073709551615n, f: NaN, g: -Infinity, d: "-0.0000000001",
    s: "<b>&'\"", ts: "2024-02-29T23:59:59.999999Z", n: -1});
  assert.deepEqual(nulls, {i: null, u: null, f: null, g: Infinity, d: null, s: null, ts: null, n: null});
  // Only float columns reinterpret the non-finite spellings; text stays text.
  assert.deepEqual(last, {i: 9007199254740993n, u: 0n, f: 1.5e300, g: -0, d: "12345678901234567890.1234567890",
    s: "NaN", ts: "1970-01-01T00:00:00Z", n: 2147483647});
});

test("rejects integer results that are not plain decimal integers", async t => {
  for (const value of ['""', '" 1"', '"0x10"', '"1e3"', '1.5', "true"]) {
    const client = await serve(t, job([{name: "i", data_type: "INT64"}], res => res.end(`{"i":${value}}\n`)));
    await assert.rejects(client.query("select"), /Invalid (integer|numeric) result|Cannot convert/, value);
  }
});

test("reassembles rows and multi-byte UTF-8 split across arbitrary chunks", async t => {
  const text = "ü€𝄞🪿中文\u0000 ";
  const rows = Array.from({length: 40}, (_, i) => ({id: i, s: text.repeat(i % 3), d: String(i) + ".5"}));
  const payload = Buffer.from(rows.map(r => JSON.stringify({id: r.id, s: r.s, d: r.d})).join("\r\n") + "\r\n");
  const client = await serve(t, job([{name: "id", data_type: "INT64"}, {name: "s", data_type: "UTF8"},
    {name: "d", data_type: "DECIMAL(9,1)"}], async res => {
    // Single bytes and odd strides cut every code point and every line at some offset.
    for (let i = 0, stride = 1; i < payload.length; i += stride, stride = stride % 7 + 1) {
      res.write(payload.subarray(i, i + stride));
      await tick();
    }
    res.end();
  }));
  assert.deepEqual(await client.query("select"), rows.map(r => ({id: BigInt(r.id), s: r.s, d: r.d})));
});

test("returns no rows for an empty stream and streams a large result", async t => {
  const empty = await serve(t, job([{name: "n", data_type: "INT64"}], res => res.end()));
  assert.deepEqual(await empty.query("select"), []);
  const count = 100_000;
  const large = await serve(t, job([{name: "n", data_type: "INT64"}], async res => {
    for (let i = 0; i < count; i += 1000) {
      let chunk = "";
      for (let j = i; j < i + 1000; j++) chunk += `{"n":${j * 2 ** 21}}\n`;
      if (!res.write(chunk)) await once(res, "drain");
    }
    res.end();
  }));
  let seen = 0;
  for await (const row of (await large.submit("select")).result()) {
    assert.equal(row.n, BigInt(seen) * 2n ** 21n);
    seen++;
  }
  assert.equal(seen, count);
});

test("rejects malformed, truncated and mislabelled result bodies", async t => {
  const schema = [{name: "n", data_type: "INT32"}];
  for (const body of ['{"n":1}\n{"n":', '{"n":1}\nnot json\n', "[1]\n", "null\n", "7\n"]) {
    const client = await serve(t, job(schema, res => res.end(body)));
    await assert.rejects(client.query("select"), (e: unknown) => e instanceof SyntaxError || /Invalid NDJSON row/.test(String(e)), body);
  }
  const invalidUtf8 = await serve(t, job(schema, res => res.end(Buffer.from([0x7b, 0x22, 0xff, 0x22, 0x3a, 0x31, 0x7d, 0x0a]))));
  await assert.rejects(invalidUtf8.query("select"), TypeError);
  const json = await serve(t, async (req, res) => {
    if (req.url!.endsWith("/results")) { res.setHeader("Content-Type", "application/json"); res.end("[]"); return; }
    res.end(record(schema));
  });
  await assert.rejects(json.query("select"), /Expected an NDJSON result stream/);
});

test("reports HTTP failures as GooseHttpError and never follows redirects", async t => {
  const cases: [number, string, string | undefined, string | undefined, boolean, RegExp][] = [
    [400, JSON.stringify({error: {code: "invalid_sql", message: "bad <sql>", retryable: false}}), "invalid_sql", "bad <sql>", false, /^Goose HTTP 400 \[invalid_sql\]: bad <sql>$/],
    [400, JSON.stringify({error: {code: "invalid_request", message: "Invalid JSON", retryable: false}}), "invalid_request", "Invalid JSON", false, /^Goose HTTP 400 \[invalid_request\]: Invalid JSON$/],
    [503, JSON.stringify({error: {code: "transport", message: "Coordinator is draining", retryable: true}}), "transport", "Coordinator is draining", true, /^Goose HTTP 503 \[transport\]: Coordinator is draining$/],
    [404, JSON.stringify({error: {code: "not_found", message: "Unknown job", retryable: false}}), "not_found", "Unknown job", false, /^Goose HTTP 404 \[not_found\]: Unknown job$/],
    [401, JSON.stringify({error: "missing token"}), undefined, "missing token", false, /^Goose HTTP 401: missing token$/],
    [502, "<html>bad gateway</html>", undefined, undefined, true, /^Goose HTTP 502$/],
    [503, '{"error":', undefined, undefined, true, /^Goose HTTP 503$/],
    [500, JSON.stringify({error: "x".repeat(70 * 1024)}), undefined, undefined, false, /^Goose HTTP 500$/],
  ];
  for (const [status, body, code, detail, retryable, message] of cases) {
    const client = await serve(t, (_req, res) => { res.writeHead(status).end(body); });
    const error = await client.submit("select").then(() => assert.fail("accepted"), (e: unknown) => e);
    assert.ok(error instanceof GooseHttpError, String(error));
    assert.equal(error.status, status);
    assert.equal(error.code, code);
    assert.equal(error.detail, detail);
    assert.equal(error.retryable, retryable);
    assert.match(error.message, message);
  }
  const redirect = await serve(t, (_req, res) => { res.writeHead(307, {Location: "http://example.invalid/"}).end(); });
  await assert.rejects(redirect.submit("select"), TypeError);
});

test("rejects malformed job records instead of polling forever", async t => {
  for (const body of ["", "{", "null", "[]", "{}", '{"job_id":"a/b","state":"RUNNING"}', '{"job_id":1,"state":"RUNNING"}', '{"job_id":1,"state":7}']) {
    const client = await serve(t, (_req, res) => { res.end(body); });
    await assert.rejects(client.submit("select"), /Invalid job record/, body);
  }
  let polls = 0;
  const client = await serve(t, (req, res) => {
    if (req.method === "POST") { res.end(record([], "RUNNING")); return; }
    polls++;
    res.end('{"job_id":"job_5"}');
  });
  const handle = await client.submit("select");
  await assert.rejects(handle.wait(), /Invalid job record/);
  assert.equal(polls, 1);
});

test("bigint parameters must fit the coordinator's integer range", async t => {
  const bodies: string[] = [];
  const client = await serve(t, async (req, res) => {
    let body = "";
    for await (const chunk of req) body += chunk;
    bodies.push(body);
    res.end(record([]));
  });
  const min = -(1n << 63n), max = (1n << 64n) - 1n;
  await client.submit("select $min, $max", {params: {min, max}});
  assert.ok(bodies[0].includes(`"min":${min},"max":${max}`));
  const unsafe = 2 ** 60;
  for (const value of [min - 1n, max + 1n, unsafe, {type: "BIGINT", value: unsafe},
    {type: "int64", value: 1.5}, {type: "UINT64", value: unsafe}])
    await assert.rejects(client.submit("select $v", {params: {v: value}}), RangeError);
  assert.equal(bodies.length, 1);
});

test("an aborted preflight never resubmits a write", async t => {
  const ac = new AbortController();
  const fetch = t.mock.method(globalThis, "fetch", async () => {
    ac.abort();
    return Response.json({error: {code: "stream_unsupported", message: "preflight"}}, {status: 400});
  });
  const client = connect({endpoint: "http://localhost"});
  await assert.rejects(client.queryStream("ddl", {signal: ac.signal}).next(), {name: "AbortError"});
  await tick();
  assert.equal(fetch.mock.callCount(), 1);
});

test("binary rows decode without reviver context and early live return cancels once", async t => {
  const schema = [{name: "b", data_type: "BINARY"}, {name: "v", data_type: "VARBINARY"}, {name: "n", data_type: "BIGINT"}];
  let deletes = 0;
  const client = await serve(t, (req, res) => {
    if (req.url!.includes("/results")) {
      res.writeHead(200, {"Content-Type": "application/x-ndjson"});
      res.end('{"b":"00Ff","v":"","n":2}\n{"b":null,"v":null,"n":null}\n');
      return;
    }
    if (req.method === "DELETE") deletes++;
    res.end(record(schema, req.method === "POST" ? "RUNNING" : "SUCCEEDED"));
  });
  const parse = JSON.parse;
  t.mock.method(JSON, "parse", (text: string, revive?: (key: string, value: unknown) => unknown) =>
    parse(text, revive && ((key, value) => revive(key, value))));
  const first = {b: Uint8Array.of(0, 255), v: new Uint8Array(), n: 2n};
  assert.deepEqual(await client.query("select"), [first, {b: null, v: null, n: null}]);
  const ac = new AbortController();
  for await (const row of client.queryStream("select", {signal: ac.signal})) {
    assert.deepEqual(row, first);
    break;
  }
  assert.equal(getEventListeners(ac.signal, "abort").length, 0);
  assert.equal(deletes, 1);
});

test("an abort during submission returns at once and cancels the acknowledged job", async t => {
  let release!: () => void;
  const released = new Promise<void>(resolve => { release = resolve; });
  let deleted!: (path: string) => void;
  const deletion = new Promise<string>(resolve => { deleted = resolve; });
  const client = await serve(t, async (req, res) => {
    if (req.method === "POST") { await released; res.end(record([], "RUNNING")); return; }
    if (req.method === "DELETE") deleted(req.url!);
    res.end(record([], "CANCELLED"));
  });
  const ac = new AbortController();
  const submitted = client.submit("select", {signal: ac.signal});
  setTimeout(() => ac.abort(), 20);
  const started = Date.now();
  await assert.rejects(submitted, {name: "AbortError"});
  assert.ok(Date.now() - started < 5000);
  assert.equal(getEventListeners(ac.signal, "abort").length, 0);
  release();
  assert.equal(await deletion, "/api/v1/jobs/job_5");
});

test("abort takes precedence over buffered rows and end of stream", async t => {
  for (const body of ["{}\n{}\n", "{}\n{}", "{}\n", "{}"]) {
    const client = await serve(t, job([], res => res.end(body)));
    const ac = new AbortController();
    const rows = (await client.submit("select")).result(ac.signal);
    assert.equal((await rows.next()).done, false);
    ac.abort();
    await assert.rejects(rows.next(), {name: "AbortError"});
  }
});

test("an abort mid-stream closes the result and cancels the job", async t => {
  let closed!: () => void;
  const connectionClosed = new Promise<void>(resolve => { closed = resolve; });
  let deletes = 0;
  const client = await serve(t, async (req, res) => {
    if (req.url!.endsWith("/results")) {
      res.setHeader("Content-Type", "application/x-ndjson");
      res.on("close", closed);
      res.write('{"n":1}\n');
      return;
    }
    if (req.method === "DELETE") deletes++;
    res.end(record([{name: "n", data_type: "INT64"}]));
  });
  const ac = new AbortController();
  const rows: unknown[] = [];
  await assert.rejects((async () => {
    const job = await client.submit("select", {signal: ac.signal});
    for await (const row of job.result()) {
      rows.push(row);
      ac.abort();
    }
  })(), {name: "AbortError"});
  assert.deepEqual(rows, [{n: 1n}]);
  await connectionClosed;
  assert.equal(deletes, 1);
  assert.equal(getEventListeners(ac.signal, "abort").length, 0);
});

test("breaking out of a result closes the stream without cancelling the job", async t => {
  let closed!: () => void;
  const connectionClosed = new Promise<void>(resolve => { closed = resolve; });
  let deletes = 0;
  const client = await serve(t, async (req, res) => {
    if (req.url!.endsWith("/results")) {
      res.setHeader("Content-Type", "application/x-ndjson");
      res.on("close", closed);
      for (let i = 0; !res.destroyed; i++) {
        if (!res.write(`{"n":${i}}\n`)) await Promise.race([once(res, "drain"), once(res, "close")]);
      }
      return;
    }
    if (req.method === "DELETE") deletes++;
    res.end(record([{name: "n", data_type: "INT64"}], req.method === "POST" ? "RUNNING" : "SUCCEEDED"));
  });
  const ac = new AbortController();
  const handle = await client.submit("select", {signal: ac.signal});
  const onAbort = (handle as unknown as {onAbort: () => void}).onAbort;
  assert.ok(getEventListeners(ac.signal, "abort").includes(onAbort));
  for await (const row of handle.result()) {
    assert.equal(row.n, 0n);
    break;
  }
  await connectionClosed;
  assert.equal(deletes, 0);
  // A long-lived signal keeps no reference to the finished job.
  assert.ok(!getEventListeners(ac.signal, "abort").includes(onAbort));
});

test("TIMESTAMPTZ preserves UTC instants and explicit offsets", async t => {
  const client = await serve(t, job([{name: "ts", data_type: "TIMESTAMPTZ"}], res =>
    res.end('{"ts":"2024-01-01 00:00:00.123456"}\n{"ts":"2024-01-01T08:00:00.123456+08:00"}')));
  const [utc, offset] = await client.query("select");
  assert.equal(utc.ts, "2024-01-01T00:00:00.123456Z");
  assert.equal(Date.parse(utc.ts as string), Date.parse(offset.ts as string));
});

test("a failed job reports its error and an already-aborted signal submits nothing", async t => {
  let submits = 0;
  const client = await serve(t, (_req, res) => {
    submits++;
    res.end(JSON.stringify({job_id: "job_3", state: "FAILED", error_code: "division_by_zero", error: "division by zero", progress: {}, schema: []}));
  });
  const handle = await client.submit("select 1/0");
  for (const attempt of [() => handle.wait(), () => handle.result().next()]) {
    await assert.rejects(attempt(), (err: unknown) => {
      assert.ok(err instanceof GooseJobError);
      assert.equal(err.message, "division by zero");
      assert.equal(err.code, "division_by_zero");
      assert.equal(err.jobId, handle.jobId);
      return true;
    });
  }
  const ac = new AbortController();
  ac.abort();
  await assert.rejects(client.submit("select", {signal: ac.signal}), {name: "AbortError"});
  assert.equal(submits, 1);
});

test("truncated NDJSON fails only at natural EOF", async t => {
  const client = await serve(t, (req, res) => {
    if (req.url!.endsWith("/results")) {
      res.setHeader("Content-Type", "application/x-ndjson");
      res.end("{}\n\n{}");
    } else res.end(JSON.stringify({job_id: "one", state: "SUCCEEDED", total_rows: 3}));
  });
  const handle = await client.submit("select");
  for await (const row of handle.result()) { assert.deepEqual(row, {}); break; }
  await assert.rejects(client.query("select"), /received 2 of 3/);
});

test("resuming after a failed poll restores job cancellation", async () => {
  const ac = new AbortController();
  let polls = 0, deletes = 0;
  const handle = new JobHandle(async method => {
    if (method === "DELETE") deletes++;
    if (method === "GET" && ++polls === 1) throw new Error("offline");
    return new Response(record([], deletes ? "CANCELLED" : "RUNNING"));
  }, JSON.parse(record([], "RUNNING")), ac.signal);
  await assert.rejects(handle.wait(), /offline/);
  assert.equal(getEventListeners(ac.signal, "abort").length, 0);
  await handle.progress();
  ac.abort();
  assert.equal(deletes, 1);
});

test("encodes Uint8Array and Date as typed params and rejects invalid Date", async t => {
  let received: Record<string, unknown> = {};
  const client = await serve(t, async (req, res) => {
    let body = "";
    for await (const chunk of req) body += chunk;
    received = JSON.parse(body).params;
    res.end(record([]));
  });
  const ts = new Date("2026-03-15T12:30:00.123Z");
  await client.submit("SELECT $b, $ts, $d", {
    params: {
      b: new Uint8Array([0xde, 0xad, 0xbe, 0xef]),
      ts,
      d: {type: "DATE", value: "2026-03-15"},
    },
  });
  assert.deepEqual(received, {
    b: {type: "BINARY", value: "deadbeef"},
    ts: {type: "TIMESTAMPTZ", value: "2026-03-15T12:30:00.123Z"},
    d: {type: "DATE", value: "2026-03-15"},
  });
  await assert.rejects(client.submit("SELECT $d", {params: {d: new Date("invalid")}}), RangeError);
});

test("propagates hint, suggestions, and nextAction on HTTP and Job errors", async t => {
  const client = await serve(t, async (req, res) => {
    let body = "";
    for await (const chunk of req) body += chunk;
    const {sql} = JSON.parse(body) as {sql: string};
    if (sql === "http_err") {
      res.writeHead(400).end(JSON.stringify({
        error: {
          code: "invalid_sql",
          message: "Column 'foo' not found",
          hint: "Did you mean 'bar'?",
          suggestions: ["bar", "baz"],
          next_action: "check_schema",
          retryable: false,
        },
      }));
      return;
    }
    res.end(JSON.stringify({
      job_id: "job_err",
      state: "FAILED",
      error_code: "invalid_sql",
      error: "Column 'foo' not found",
      error_envelope: {
        code: "invalid_sql",
        message: "Column 'foo' not found",
        hint: "Did you mean 'bar'?",
        suggestions: ["bar"],
        next_action: "check_schema",
      },
      progress: {},
      schema: [],
    }));
  });
  await assert.rejects(client.submit("http_err"), (err: unknown) => {
    assert.ok(err instanceof GooseHttpError);
    assert.equal(err.hint, "Did you mean 'bar'?");
    assert.deepEqual(err.suggestions, ["bar", "baz"]);
    assert.equal(err.nextAction, "check_schema");
    return true;
  });
  await assert.rejects(client.query("job_err"), (err: unknown) => {
    assert.ok(err instanceof GooseJobError);
    assert.equal(err.hint, "Did you mean 'bar'?");
    assert.deepEqual(err.suggestions, ["bar"]);
    assert.equal(err.nextAction, "check_schema");
    return true;
  });
});

test("streams live NDJSON via resultMode='stream' without waiting for completion and falls back on DDL", async t => {
  let resultAttempts = 0;
  let statusPolls = 0;
  const client = await serve(t, async (req, res) => {
    if (req.method === "POST") {
      let body = "";
      for await (const chunk of req) body += chunk;
      const parsed = JSON.parse(body) as {sql: string; result_mode?: string};
      if (parsed.sql === "ddl" && parsed.result_mode === "stream") {
        res.writeHead(400).end(JSON.stringify({
          error: {code: "stream_unsupported", message: "wording is not part of the contract", retryable: false},
        }));
        return;
      }
      if (parsed.sql === "ddl") {
        res.end(JSON.stringify({job_id: "job_ddl", state: "SUCCEEDED", progress: {}, schema: []}));
        return;
      }
      assert.equal(parsed.result_mode, "stream");
      res.end(record([], "RUNNING"));
      return;
    }
    if (req.url === "/api/v1/jobs/job_ddl/results") {
      res.writeHead(200, {"Content-Type": "application/x-ndjson"});
      res.end();
      return;
    }
    if (req.url!.startsWith("/api/v1/jobs/job_5/results")) {
      if (++resultAttempts === 1) {
        res.writeHead(202, {"Content-Type": "application/json"});
        res.end(record([{name: "n", data_type: "INT64"}], "RUNNING"));
        return;
      }
      res.writeHead(200, {"Content-Type": "application/x-ndjson"});
      res.end('{"n":10}\n{"n":20}\n');
      return;
    }
    statusPolls++;
    res.end(record([]));
  });
  const rows: unknown[] = [];
  for await (const row of client.queryStream("SELECT n")) rows.push(row);
  assert.deepEqual(rows, [{n: 10n}, {n: 20n}]);
  assert.equal(statusPolls, 0);

  // Non-read-only statement falls back automatically.
  const ddlRows: unknown[] = [];
  for await (const row of client.queryStream("ddl")) ddlRows.push(row);
  assert.deepEqual(ddlRows, []);
});

test("stream fallback accepts legacy preflight errors but never retries unrelated invalid_sql", async t => {
  // Rolling-upgrade compatibility with older coordinators returning legacy preflight wording.
  let legacyPosts = 0;
  const legacyClient = await serve(t, (req, res) => {
    if (req.method === "POST") {
      legacyPosts++;
      if (legacyPosts === 1) {
        res.writeHead(400).end(JSON.stringify({
          error: {code: "invalid_sql", message: "stream result_mode requires a single read-only statement", retryable: false},
        }));
        return;
      }
      res.end(JSON.stringify({job_id: "job_legacy", state: "SUCCEEDED", progress: {}, schema: []}));
      return;
    }
    res.writeHead(200, {"Content-Type": "application/x-ndjson"}).end("");
  });
  const legacyRows: unknown[] = [];
  for await (const row of legacyClient.queryStream("ddl")) legacyRows.push(row);
  assert.deepEqual(legacyRows, []);
  assert.equal(legacyPosts, 2);

  // Unrelated invalid_sql errors must never fall back.
  let posts = 0;
  const client = await serve(t, (_req, res) => {
    posts++;
    res.writeHead(400).end(JSON.stringify({
      error: {code: "invalid_sql", message: "syntax error near SELECT", retryable: false},
    }));
  });
  await assert.rejects(client.queryStream("ddl").next(), {code: "invalid_sql"});
  assert.equal(posts, 1);
});

test("a wide schema framed as the first NDJSON line decodes exactly", async t => {
  const columns = 2000;
  const types = ["BIGINT", "UINT64", "DECIMAL(38,2)", "TIMESTAMP"];
  const values = ["9007199254740993", "18446744073709551615", '"123456789012345678901234567890123456.78"', '"2026-03-15 12:30:00.123456"'];
  const decoded = [9007199254740993n, 18446744073709551615n, "123456789012345678901234567890123456.78", "2026-03-15T12:30:00.123456Z"];
  const schema = Array.from({length: columns}, (_, i) => ({name: `metric_column_with_a_long_name_${i}`, data_type: types[i % 4]!}));
  const frame = JSON.stringify({__goose_schema__: schema});
  assert.ok(frame.length > 64 * 1024);
  const row = "{" + schema.map((f, i) => `"${f.name}":${values[i % 4]}`).join(",") + "}";
  const expected = Object.fromEntries(schema.map((f, i) => [f.name, decoded[i % 4]]));
  let body = "";
  let state = "RUNNING";
  let totalRows: number | undefined;
  const client = await serve(t, (req, res) => {
    if (req.url!.includes("/results")) {
      assert.equal(req.headers["x-goose-schema-framing"], "first-line");
      res.writeHead(200, {"Content-Type": "application/x-ndjson", "X-Goose-Schema-Framing": "First-Line"});
      res.end(body);
      return;
    }
    res.end(JSON.stringify({job_id: "job_5", state, progress: {}, schema: [], total_rows: totalRows, error_code: "overflow", error: "too big"}));
  });
  for (const [text, rows] of [
    [`${frame}\n${row}\n${row}\n`, [expected, expected]],
    [`\n${frame}\n${row}`, [expected]],
    [`${frame}\n`, []],
    [frame, []],
  ] as const) {
    for (state of ["RUNNING", "SUCCEEDED"]) {
      body = text;
      totalRows = state === "SUCCEEDED" ? rows.length : undefined;
      const job = await client.submit("SELECT *", {resultMode: state === "RUNNING" ? "stream" : undefined});
      const got: unknown[] = [];
      for await (const value of job.result()) got.push(value);
      assert.deepEqual(got, rows);
      assert.deepEqual(job.record.schema, schema);
    }
  }
  // The schema line is not a row when checking for truncation.
  body = `${frame}\n${row}\n`;
  totalRows = 2;
  await assert.rejects(client.query("SELECT *"), /received 1 of 2 rows/);
  totalRows = undefined;
  for (const [text, message] of [["", /missing schema frame/], [`${row}\n`, /Invalid NDJSON schema frame/], ["{\n", /Invalid NDJSON schema frame/], ["null\n", /Invalid NDJSON schema frame/]] as const) {
    body = text;
    await assert.rejects(client.query("SELECT *"), message);
  }
  // A job that fails before its schema line reports the job error.
  body = "";
  state = "RUNNING";
  const failing = await client.submit("SELECT *", {resultMode: "stream"});
  state = "FAILED";
  await assert.rejects(failing.result().next(), {name: "GooseJobError", code: "overflow"});
});

test("live NDJSON 0-202 fast path decodes X-Goose-Schema and detaches abort listener at EOF", async t => {
  let deletes = 0;
  const client = await serve(t, (req, res) => {
    if (req.method === "POST") {
      res.end(record([], "RUNNING"));
      return;
    }
    if (req.url!.startsWith("/api/v1/jobs/job_5/results")) {
      res.writeHead(200, {
        "Content-Type": "application/x-ndjson",
        "X-Goose-Schema": JSON.stringify([
          {name: "n", data_type: "BIGINT"},
          {name: "d", data_type: "DECIMAL(28,8)"},
          {name: "ts", data_type: "TIMESTAMP"},
        ]),
      });
      res.end('{"n":9007199254740993,"d":"12345678901234567890.12345678","ts":"2026-03-15 12:30:00.123456"}\n');
      return;
    }
    if (req.method === "DELETE") {
      deletes++;
      res.end(record([], "CANCELLED"));
    }
  });
  const ac = new AbortController();
  const rows: unknown[] = [];
  for await (const row of client.queryStream("SELECT 1", {signal: ac.signal})) rows.push(row);
  assert.deepEqual(rows, [{
    n: 9007199254740993n,
    d: "12345678901234567890.12345678",
    ts: "2026-03-15T12:30:00.123456Z",
  }]);
  assert.equal(getEventListeners(ac.signal, "abort").length, 0);
  ac.abort();
  await tick();
  assert.equal(deletes, 0);
});

const sha256Hex = (data: string | Uint8Array) => crypto.createHash("sha256").update(data).digest("hex");

test("upload computes X-Content-SHA256, normalizes ndjson, enforces 422 and receipt verification", async t => {
  const seen: {url: string; header: string | undefined; body: Buffer}[] = [];
  let responseMode: "match" | "uppercase" | "wrong-receipt" | "reject-422" = "match";
  const client = await serve(t, async (req, res) => {
    const chunks: Buffer[] = [];
    for await (const chunk of req) chunks.push(Buffer.from(chunk));
    const body = Buffer.concat(chunks);
    const actual = sha256Hex(body);
    const header = typeof req.headers["x-content-sha256"] === "string" ? req.headers["x-content-sha256"] : undefined;
    seen.push({url: req.url!, header, body});
    if (responseMode === "reject-422" || (header && header !== actual)) {
      res.writeHead(422, {"Content-Type": "application/json"});
      res.end(JSON.stringify({
        error: {code: "invalid_request", message: `X-Content-SHA256 mismatch: expected ${header}, got ${actual}`, retryable: false},
      }));
      return;
    }
    const receiptSha = responseMode === "wrong-receipt"
      ? "0".repeat(64)
      : responseMode === "uppercase" ? actual.toUpperCase() : actual;
    res.setHeader("X-Goose-Coordinator-Id", "coord-u");
    res.writeHead(201, {"Content-Type": "application/json"});
    res.end(JSON.stringify({
      upload_id: "upl_hash1",
      coordinator_id: "coord-u",
      format: new URL("http://x" + req.url!).searchParams.get("format"),
      bytes: body.length,
      sha256: receiptSha,
      expires_at_ms: 1_800_000_000_000,
    }));
  });

  // In-memory inputs: subarray Uint8Array (non-zero byteOffset), ArrayBuffer, string, Blob.
  const padded = new TextEncoder().encode("XX{\"a\":1}\nYY");
  const sub = padded.subarray(2, padded.length - 2);
  const expected = sha256Hex('{"a":1}\n');
  const ab = sub.slice().buffer;
  const h1 = await client.upload(sub, "ndjson");
  assert.equal(h1.sha256, expected);
  assert.equal(h1.format, "jsonl");
  assert.equal(seen[0]!.url, "/api/v1/uploads?format=jsonl");
  assert.equal(seen[0]!.header, expected);

  responseMode = "uppercase";
  const h2 = await client.upload(ab, "jsonl");
  assert.equal(h2.sha256, expected);
  responseMode = "match";

  const h3 = await client.upload('{"a":1}\n', "jsonl");
  assert.equal(h3.sha256, expected);

  const h4 = await client.upload(new Blob(['{"a":1}\n']), {format: "jsonl"});
  assert.equal(h4.sha256, expected);

  // AsyncIterable stream with caller-supplied uppercase SHA-256 and without SHA-256.
  async function* streamChunks() {
    yield new TextEncoder().encode('{"a":');
    yield new TextEncoder().encode("1}\n");
  }
  const h5 = await client.upload(streamChunks(), "jsonl", {sha256: expected.toUpperCase()});
  assert.equal(h5.sha256, expected);
  assert.equal(seen[4]!.header, expected);

  const h6 = await client.upload(streamChunks(), "jsonl");
  assert.equal(h6.sha256, expected);
  assert.equal(seen[5]!.header, undefined);

  // Client rejects malformed sha256 before making a network request.
  const before = seen.length;
  await assert.rejects(client.upload("x", "csv", {sha256: "not-a-digest"}), RangeError);
  assert.equal(seen.length, before);

  // 422 SHA-256 mismatch rejection from server.
  responseMode = "reject-422";
  await assert.rejects(client.upload("id\n1\n", "csv", {sha256: "f".repeat(64)}), (err: unknown) => {
    assert.ok(err instanceof GooseHttpError);
    assert.equal(err.status, 422);
    assert.equal(err.code, "invalid_request");
    assert.equal(err.retryable, false);
    return true;
  });

  // Server returns 201 with mismatched sha256 receipt -> rejected client-side.
  responseMode = "wrong-receipt";
  await assert.rejects(client.upload("id\n1\n", "csv"), /Upload SHA-256 verification failed/);
});

test("withUpload enforces terminal-state-only cleanup matrix and deterministic retries", async t => {
  type Scenario = "succeeded" | "empty-result" | "failed" | "cancelled" | "http-400" | "http-429" | "http-503" | "drop-then-retry" | "abort-poll";
  const cases: {name: Scenario; expectDeletes: number; expectErr?: RegExp}[] = [
    {name: "succeeded", expectDeletes: 1},
    {name: "empty-result", expectDeletes: 1},
    {name: "failed", expectDeletes: 1, expectErr: /division by zero/},
    {name: "cancelled", expectDeletes: 1, expectErr: /cancelled/i},
    {name: "http-400", expectDeletes: 1, expectErr: /Goose HTTP 400/},
    {name: "http-429", expectDeletes: 0, expectErr: /Goose HTTP 429/},
    {name: "http-503", expectDeletes: 0, expectErr: /Goose HTTP 503/},
    {name: "drop-then-retry", expectDeletes: 1},
    {name: "abort-poll", expectDeletes: 0, expectErr: /poll-timeout/},
  ];

  for (const tc of cases) {
    let deletes = 0;
    let polls = 0;
    const keys: string[] = [];
    let pollEntered!: () => void;
    const pollHolding = new Promise<void>(resolve => { pollEntered = resolve; });
    const client = await serve(t, async (req, res) => {
      res.setHeader("X-Goose-Coordinator-Id", "coord-1");
      if (req.method === "POST" && req.url!.startsWith("/api/v1/uploads")) {
        const chunks: Buffer[] = [];
        for await (const c of req) chunks.push(Buffer.from(c));
        const body = Buffer.concat(chunks);
        res.writeHead(201, {"Content-Type": "application/json"});
        res.end(JSON.stringify({
          upload_id: "upl_case1",
          coordinator_id: "coord-1",
          format: "csv",
          bytes: body.length,
          sha256: sha256Hex(body),
          expires_at_ms: 1_800_000_000_000,
        }));
        return;
      }
      if (req.method === "DELETE" && req.url === "/api/v1/uploads/upl_case1") {
        deletes++;
        // Verify cleanup errors never mask a completed query result.
        if (tc.name === "empty-result") {
          res.writeHead(500).end(JSON.stringify({error: "cleanup boom"}));
          return;
        }
        res.writeHead(204).end();
        return;
      }
      if (req.method === "POST" && req.url === "/api/v1/jobs") {
        const chunks: Buffer[] = [];
        for await (const c of req) chunks.push(Buffer.from(c));
        const body = JSON.parse(Buffer.concat(chunks).toString()) as {idempotency_key: string; inputs: Record<string, string>};
        keys.push(body.idempotency_key);
        assert.equal(body.inputs.raw, "upload:upl_case1");
        assert.equal(req.headers["x-goose-coordinator-id"], "coord-1");
        if (tc.name === "http-400") {
          res.writeHead(400).end(JSON.stringify({error: {code: "invalid_sql", message: "bad sql", retryable: false}}));
          return;
        }
        if (tc.name === "http-429") {
          res.writeHead(429).end(JSON.stringify({error: {code: "quota_exceeded", message: "busy", retryable: true}}));
          return;
        }
        if (tc.name === "http-503") {
          res.writeHead(503).end(JSON.stringify({error: {code: "transport", message: "draining", retryable: true}}));
          return;
        }
        const initial = tc.name === "succeeded" || tc.name === "empty-result" ? "SUCCEEDED" : "RUNNING";
        res.end(JSON.stringify({
          job_id: "job_u1",
          state: initial,
          progress: {},
          schema: [
            {name: "big", data_type: "INT64"},
            {name: "f", data_type: "FLOAT64"},
            {name: "g", data_type: "FLOAT64"},
          ],
        }));
        return;
      }
      if (req.method === "GET" && req.url!.startsWith("/api/v1/jobs/job_u1/results")) {
        res.setHeader("Content-Type", "application/x-ndjson");
        if (tc.name === "empty-result") {
          res.end();
          return;
        }
        res.end('{"big":9007199254740993,"f":"NaN","g":"-Infinity"}\n{"big":-9223372036854775808,"f":"Infinity","g":-0.0}\n');
        return;
      }
      if (req.method === "GET" && req.url!.startsWith("/api/v1/jobs/job_u1")) {
        polls++;
        if (tc.name === "failed") {
          res.end(JSON.stringify({job_id: "job_u1", state: "FAILED", error_code: "division_by_zero", error: "division by zero", progress: {}, schema: []}));
          return;
        }
        if (tc.name === "cancelled") {
          res.end(JSON.stringify({job_id: "job_u1", state: "CANCELLED", error_code: "cancelled", error: "Job cancelled", progress: {}, schema: []}));
          return;
        }
        if (tc.name === "drop-then-retry" && polls === 1) {
          req.socket.destroy();
          return;
        }
        if (tc.name === "abort-poll") {
          pollEntered();
          return;
        }
        res.end(JSON.stringify({
          job_id: "job_u1",
          state: "SUCCEEDED",
          progress: {},
          schema: [
            {name: "big", data_type: "INT64"},
            {name: "f", data_type: "FLOAT64"},
            {name: "g", data_type: "FLOAT64"},
          ],
        }));
        return;
      }
      if (req.method === "DELETE" && req.url === "/api/v1/jobs/job_u1") {
        res.end(JSON.stringify({job_id: "job_u1", state: "CANCELLED", progress: {}, schema: []}));
      }
    });

    if (tc.name === "succeeded") {
      const rows = await client.withUpload("id\n1\n", "csv", "raw", "SELECT * FROM raw");
      assert.deepEqual(rows, [
        {big: 9007199254740993n, f: NaN, g: -Infinity},
        {big: -9223372036854775808n, f: Infinity, g: -0},
      ]);
      assert.deepEqual(keys, ["upl-upl_case1"]);
    } else if (tc.name === "empty-result") {
      const rows = await client.withUpload("id\n1\n", "csv", "raw", "SELECT * FROM raw WHERE 1=0");
      assert.deepEqual(rows, []);
    } else if (tc.name === "drop-then-retry") {
      const handle = await client.upload("id\n1\n", "csv");
      await assert.rejects(client.withUpload(handle, "raw", "SELECT * FROM raw"), /fetch failed/);
      assert.equal(deletes, 0, "mid-poll network drop must preserve staged upload");
      // Deterministic retry with the same handle reuses upl-upl_case1 and releases after SUCCEEDED.
      const rows = await client.withUpload(handle, "raw", "SELECT * FROM raw");
      assert.equal(rows.length, 2);
      assert.deepEqual(keys, ["upl-upl_case1", "upl-upl_case1"]);
    } else if (tc.name === "abort-poll") {
      const handle = await client.upload("id\n1\n", "csv");
      const ac = new AbortController();
      const pending = client.withUpload(handle, "raw", "SELECT * FROM raw", {signal: ac.signal});
      await pollHolding;
      ac.abort(new Error("poll-timeout"));
      await assert.rejects(pending, tc.expectErr!);
    } else {
      await assert.rejects(client.withUpload("id\n1\n", "csv", "raw", "SELECT * FROM raw"), tc.expectErr!);
    }
    assert.equal(deletes, tc.expectDeletes, `scenario ${tc.name} DELETE count`);
  }
});

test("serializes writeOrigin, ephemeral, exposes JobRecord metadata, and runs dry-run validate", async t => {
  const seenJobs: Record<string, unknown>[] = [];
  const seenQueries: Record<string, unknown>[] = [];
  const origins: WriteOrigin[] = ["adhoc", {managed: "gooseflow"}, "override"];
  const client = await serve(t, async (req, res) => {
    const chunks: Buffer[] = [];
    for await (const c of req) chunks.push(Buffer.from(c));
    const body = chunks.length ? JSON.parse(Buffer.concat(chunks).toString()) as Record<string, unknown> : {};
    if (req.url === "/api/v1/query") {
      seenQueries.push(body);
      if (body.sql === "bad-preview") {
        res.end(JSON.stringify({dry_run: false}));
        return;
      }
      if (body.sql === "empty-ddl") {
        res.end(JSON.stringify({
          dry_run: true,
          schema: [],
          read_only: false,
          estimated_scan_bytes: null,
          estimated_rows: null,
          plan_summary: "DDL",
          default_stage_execution_mode: "auto",
        }));
        return;
      }
      res.end(JSON.stringify({
        dry_run: true,
        schema: [{name: "n", type: "BIGINT"}],
        read_only: true,
        estimated_scan_bytes: 1024,
        estimated_rows: 10,
        plan_summary: "Projection(n)",
        default_stage_execution_mode: "interactive",
      }));
      return;
    }
    if (req.method === "POST" && req.url === "/api/v1/jobs") {
      seenJobs.push(body);
      res.end(JSON.stringify({
        job_id: "job_meta",
        state: "SUCCEEDED",
        write_origin: body.write_origin ?? "adhoc",
        ephemeral: body.ephemeral ?? false,
        progress: {},
        schema: [],
      }));
      return;
    }
    res.setHeader("Content-Type", "application/x-ndjson");
    res.end();
  });

  for (const origin of origins) {
    const job = await client.submit("SELECT 1", {writeOrigin: origin, ephemeral: origin === "adhoc"});
    assert.deepEqual(job.writeOrigin, origin);
    assert.equal(job.ephemeral, origin === "adhoc");
    assert.deepEqual(job.record.write_origin, origin);
  }
  assert.deepEqual(seenJobs.map(b => b.write_origin), ["adhoc", {managed: "gooseflow"}, "override"]);
  assert.equal(seenJobs[0]!.ephemeral, true);
  assert.equal("ephemeral" in seenJobs[1]!, false);

  const preview = await client.validate("SELECT 1 AS n", {
    writeOrigin: {managed: "gooseflow"},
    ephemeral: true,
    limits: {timeoutMs: 2500},
  });
  assert.equal(preview.dry_run, true);
  assert.equal(preview.read_only, true);
  assert.deepEqual(preview.schema, [{name: "n", type: "BIGINT"}]);
  assert.equal(preview.estimated_scan_bytes, 1024);
  assert.equal(preview.estimated_rows, 10);
  assert.equal(preview.default_stage_execution_mode, "interactive");
  assert.equal(seenQueries[0]!.dry_run, true);
  assert.deepEqual(seenQueries[0]!.write_origin, {managed: "gooseflow"});
  assert.equal(seenQueries[0]!.ephemeral, true);

  const ddlPreview = await client.validate("empty-ddl", {writeOrigin: "override"});
  assert.deepEqual(ddlPreview.schema, []);
  assert.equal(ddlPreview.read_only, false);
  assert.equal(ddlPreview.estimated_scan_bytes, null);

  await assert.rejects(client.validate("bad-preview"), /Invalid dry-run response/);
  await assert.rejects(client.submit("SELECT 1", {dryRun: true}), RangeError);
  await assert.rejects(client.submit("SELECT 1", {writeOrigin: {managed: "   "}}), RangeError);
});
