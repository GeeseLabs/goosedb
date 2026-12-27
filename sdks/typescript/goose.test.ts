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
import http from "node:http";
import {getEventListeners, once} from "node:events";
import test from "node:test";
import {connect} from "./goose.ts";

test("negotiates typed NDJSON, preserves affinity and cancels a submitted job", async t => {
  let cancelled = false;
  const server = http.createServer(async (req, res) => {
    res.setHeader("X-Goose-Coordinator-Id", "coord-a");
    assert.equal(req.headers.authorization, "Bearer fixture");
    if (req.url!.endsWith("/results")) {
      assert.equal(req.headers.accept, "application/x-ndjson");
      assert.equal(req.headers["x-goose-coordinator-id"], "coord-a");
      res.setHeader("Content-Type", "application/x-ndjson");
      res.end('{"v":9223372036854775807,"v_2":"2","d":1.2300,"json":{"v":9,"a":[9007199254740993]}}\n');
      return;
    }
    let running = false;
    if (req.method === "POST") {
      const chunks = [];
      for await (const part of req) chunks.push(part);
      const body = JSON.parse(Buffer.concat(chunks).toString());
      assert.match(body.idempotency_key, /^[a-f0-9-]{36}$/);
      if (body.sql === "invalid") {
        res.writeHead(400).end(JSON.stringify({error: {code: "invalid_sql", message: "unknown mode", retryable: false}}));
        return;
      }
      if (body.sql === "busy") {
        res.writeHead(429).end(JSON.stringify({error: {code: "quota_exceeded", message: "try later", retryable: true}}));
        return;
      }
      if (body.sql === "wait") {
        assert.equal(body.stage_execution_mode, "batch");
        assert.deepEqual(body.limits, {timeout_ms: 5000, memory_limit: 1048576, max_scan_bytes: 2097152, max_inflight_reads: 4});
      }
      running = body.sql === "running" || body.sql === "wait";
    } else if (req.method === "GET") {
      assert.equal(req.url, "/api/v1/jobs/job_7?wait_ms=5000");
    } else if (req.method === "DELETE") {
      cancelled = true;
    }
    res.end(JSON.stringify({state: cancelled ? "CANCELLED" : running ? "RUNNING" : "SUCCEEDED",
      job_id: "job_7", progress: {}, schema: [
        {name:"v",data_type:"INT64"}, {name:"v",data_type:"UINT64"}, {name:"d",data_type:"DECIMAL(9,4)"}
      ]}));
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  t.after(() => {server.closeAllConnections(); server.close();});
  const endpoint = "http://127.0.0.1:" + (server.address() as {port:number}).port;
  const client = connect({endpoint, token:"fixture"});
  assert.equal("sql" in client, false);
  assert.equal("request" in client, false);
  assert.deepEqual(await client.query("select"), [{v:9223372036854775807n, v_2:2n, d:"1.2300", json:{v:9,a:[9007199254740993n]}}]);
  await assert.rejects(client.submit("select", {params:{v:[NaN]}}), /Non-finite/);
  await assert.rejects(client.submit("select", {params:{v:Infinity}}), /Non-finite/);
  assert.equal((await (await client.submit("wait", {
    stageExecutionMode: "batch",
    limits: {timeoutMs: 5000, memoryLimit: 1048576, maxScanBytes: 2097152, maxInflightReads: 4},
  })).wait()).state, "SUCCEEDED");
  await assert.rejects(client.submit("invalid"), (err: unknown) => {
    assert.ok(err instanceof Error && /400.*invalid_sql.*unknown mode/.test(err.message));
    assert.equal((err as {retryable?: boolean}).retryable, false);
    return true;
  });
  await assert.rejects(client.submit("busy"), (err: unknown) => {
    assert.ok(err instanceof Error && /429.*quota_exceeded.*try later/.test(err.message));
    assert.equal((err as {retryable?: boolean}).retryable, true);
    return true;
  });
  const ac = new AbortController();
  const job = await client.submit("running", {signal:ac.signal});
  ac.abort();
  await job.cancel();
  assert.equal(job.state, "CANCELLED");
  assert.ok(cancelled);
});

test("streams typed results from an authenticated Goose coordinator", async t => {
  const {spawn} = await import("node:child_process");
  const {createInterface} = await import("node:readline");
  const {existsSync} = await import("node:fs");
  const {fileURLToPath} = await import("node:url");
  const binary = new URL("../../target/debug/" + (process.platform === "win32" ? "goose.exe" : "goose"), import.meta.url);
  if (!existsSync(binary)) { t.skip("build the goose CLI for the live test"); return; }
  const fixture = fileURLToPath(new URL("../../scripts/sdk-test-server.py", import.meta.url));
  const server = spawn("python3", [fixture], {stdio: ["pipe", "pipe", "inherit"]});
  const exited = once(server, "close");
  t.after(async () => {server.stdin.end(); await exited;});
  const lines = createInterface({input:server.stdout});
  const {value:endpoint} = await lines[Symbol.asyncIterator]().next();
  assert.ok(endpoint);
  const client = connect({endpoint, token:"sdk-test-fixture"});
  const csv = "id\n1\n2\n";
  const handle = await client.upload(csv, "csv");
  assert.match(handle.sha256, /^[0-9a-f]{64}$/);
  assert.deepEqual(
    await client.withUpload(handle, "raw", "SELECT count(*) AS n FROM raw"),
    [{n: 2n}],
  );
  // Confirmed SUCCEEDED releases the staged upload automatically.
  await assert.rejects(client.query("SELECT * FROM raw", {inputs: {raw: "upload:" + handle.upload_id}}), /404/);
  const preview = await client.validate("SELECT CAST($v AS BIGINT) AS n", {
    params: {v: 9007199254740993n},
    writeOrigin: "adhoc",
    ephemeral: true,
  });
  assert.equal(preview.dry_run, true);
  assert.equal(preview.read_only, true);
  assert.equal(preview.schema[0]?.name, "n");
  const job = await client.submit("SELECT CAST($v AS BIGINT) AS n, CAST('12.340' AS DECIMAL(9,3)) AS d",
    {params:{v:9007199254740993n}, writeOrigin: "adhoc", ephemeral: true});
  await job.wait();
  assert.equal(job.writeOrigin, "adhoc");
  assert.equal(job.ephemeral, true);
  assert.ok(await job.progress());
  const rows = [];
  for await (const row of job.result()) rows.push(row);
  assert.deepEqual(rows, [{n:9007199254740993n,d:"12.340"}]);
  // Live typed parameters (Uint8Array -> BINARY, Date -> TIMESTAMPTZ) and live NDJSON stream.
  const [typed] = await client.query(
    "SELECT CAST(OCTET_LENGTH($b) AS BIGINT) AS blen, $ts IS NOT NULL AS has_ts",
    {params: {b: new Uint8Array([0xde, 0xad, 0xbe, 0xef]), ts: new Date("2026-03-15T12:00:00Z")}},
  );
  assert.deepEqual(typed, {blen: 4n, has_ts: true});
  const streamed = [];
  for await (const row of client.queryStream(
    "SELECT CAST(9007199254740993 AS BIGINT) AS n, CAST('12345678901234567890.12345678' AS DECIMAL(28,8)) AS d, TIMESTAMP '2026-03-15 12:30:00.123456' AS ts",
  )) streamed.push(row);
  assert.deepEqual(streamed, [{
    n: 9007199254740993n,
    d: "12345678901234567890.12345678",
    ts: "2026-03-15T12:30:00.123456Z",
  }]);
  const ac = new AbortController();
  const longJob = await client.submit("SELECT SUM(a.l_orderkey + b.l_orderkey) FROM sample.tpch.lineitem a CROSS JOIN sample.tpch.lineitem b", {signal:ac.signal});
  ac.abort();
  await longJob.cancel();
  // DELETE acknowledges the request while an active worker may still be draining.
  const deadline = AbortSignal.timeout(5000);
  while (longJob.state === "RUNNING" || longJob.state === "QUEUED") {
    await longJob.progress(deadline);
    if ((longJob.state as string) !== "CANCELLED") await new Promise(resolve => setTimeout(resolve, 10));
  }
  assert.equal(longJob.state,"CANCELLED");
});

test("a failed wait releases the caller's abort listener", async t => {
  const server = http.createServer((req, res) => {
    if (req.method === "POST") {
      res.end(JSON.stringify({state: "RUNNING", job_id: "job_9", progress: {}, schema: []}));
      return;
    }
    // Drop the connection mid-poll so fetch rejects with a network error.
    req.socket.destroy();
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  t.after(() => {server.closeAllConnections(); server.close();});
  const endpoint = "http://127.0.0.1:" + (server.address() as {port:number}).port;
  const ac = new AbortController();
  const job = await connect({endpoint}).submit("running", {signal: ac.signal});
  // fetch registers its own listener per request; only the job handle's is under test here.
  const onAbort = (job as unknown as {onAbort: () => void}).onAbort;
  assert.ok(getEventListeners(ac.signal, "abort").includes(onAbort));
  await assert.rejects(job.wait(), /fetch failed/);
  assert.equal(job.state, "RUNNING");
  assert.ok(!getEventListeners(ac.signal, "abort").includes(onAbort));
});

test("JobHandle.wait(signal) aborts an in-flight poll immediately", async t => {
  let pollStarted!: () => void;
  const polling = new Promise<void>(resolve => { pollStarted = resolve; });
  const server = http.createServer((req, res) => {
    if (req.method === "POST") {
      res.end(JSON.stringify({state: "RUNNING", job_id: "job_10", progress: {}, schema: []}));
      return;
    }
    // Hold the long-poll open until the caller aborts wait(signal).
    pollStarted();
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  t.after(() => { server.closeAllConnections(); server.close(); });
  const endpoint = "http://127.0.0.1:" + (server.address() as {port: number}).port;
  const job = await connect({endpoint}).submit("running");
  const waitAc = new AbortController();
  const waiting = job.wait(waitAc.signal);
  await polling;
  waitAc.abort(new Error("caller-wait-aborted"));
  await assert.rejects(waiting, /caller-wait-aborted/);
});

test("upload rejects null or malformed handle payloads", async t => {
  const payloads = [
    "null",
    "{}",
    "not-json",
    JSON.stringify({upload_id: 123, coordinator_id: "c1", sha256: "a".repeat(64)}),
    JSON.stringify({upload_id: "upl_1", coordinator_id: "c1"}),
    JSON.stringify({upload_id: "upl_1", coordinator_id: "c1", sha256: "not-hex"}),
  ];
  let idx = 0;
  const server = http.createServer((_req, res) => {
    res.writeHead(201, {"Content-Type": "application/json"});
    res.end(payloads[idx++]);
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  t.after(() => { server.closeAllConnections(); server.close(); });
  const endpoint = "http://127.0.0.1:" + (server.address() as {port: number}).port;
  const client = connect({endpoint});
  for (let i = 0; i < payloads.length; i++) {
    await assert.rejects(client.upload(new TextEncoder().encode("id\n1\n"), {format: "csv"}), /Invalid upload handle/);
  }
});
