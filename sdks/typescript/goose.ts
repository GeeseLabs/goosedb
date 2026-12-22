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

// JSON.rawJSON serializes BigInt parameters exactly; TypeScript's standard library does not declare it yet.
declare global {
  interface JSON { rawJSON(text: string): unknown }
}

// Cap diagnostic JSON before buffering a full error response.
const maxErrorBodyBytes = 64 * 1024;

export type Row = Record<string, unknown>;
export type Workspace = Record<string, unknown>;
export type ConnectOptions = { endpoint: string; token?: string; workspace?: Workspace; headers?: HeadersInit };
export type QueryLimits = {
  timeoutMs?: number;
  memoryLimit?: number;
  maxScanBytes?: number;
  maxInflightReads?: number;
};
export type UploadFormat = "parquet" | "csv" | "tsv" | "json" | "jsonl" | "ndjson" | "goose" | "arrow";
export type UploadHandle = {
  upload_id: string; coordinator_id: string; format: UploadFormat; bytes: number; expires_at_ms: number;
};
export type QueryOptions = {
  inputs?: Record<string, string>;
  params?: Record<string, unknown>;
  signal?: AbortSignal;
  idempotencyKey?: string;
  stageExecutionMode?: "auto" | "interactive" | "batch";
  limits?: QueryLimits;
};
type Field = { name: string; data_type: string };
type JobRecord = { job_id: string; state: string; progress: Row; schema: Field[]; total_rows?: number;
  coordinator_id?: string; error?: string; error_code?: string };
type RequestOpts = { body?: BodyInit | AsyncIterable<Uint8Array>; upload?: boolean; signal?: AbortSignal; coordinator?: string; accept?: string };
type Requester = (method: string, path: string, opts?: RequestOpts) => Promise<Response>;

const terminal = new Set(["SUCCEEDED", "CANCELLED", "FAILED"]);
const jobIdText = /^[A-Za-z0-9_-]{1,64}$/;
const integerText = /^-?\d+$/;
// The coordinator encodes non-finite floats as these strings to keep them distinct from SQL NULL.
const nonFinite = /^(?:NaN|-?Infinity)$/;

/** A non-2xx coordinator response. `code` and `detail` are absent when the body is not a JSON error. */
export class GooseHttpError extends Error {
  readonly status: number;
  readonly code?: string;
  readonly detail?: string;
  readonly retryable: boolean;
  constructor(status: number, detail?: string, code?: string, retryable = false) {
    super("Goose HTTP " + status + (detail === undefined ? "" : (code === undefined ? "" : " [" + code + "]") + ": " + detail));
    this.name = "GooseHttpError";
    this.status = status;
    this.code = code;
    this.detail = detail;
    this.retryable = retryable;
  }
}

/** A job reached a terminal state without producing a result. */
export class GooseJobError extends Error {
  readonly jobId: string;
  readonly code?: string;
  readonly state: string;

  constructor(record: JobRecord) {
    super(record.error || record.state);
    this.name = "GooseJobError";
    this.jobId = record.job_id;
    this.code = record.error_code;
    this.state = record.state;
  }
}

function jobRecord(value: unknown): JobRecord {
  const record = value as JobRecord | null;
  if (!record || typeof record !== "object" || typeof record.state !== "string" ||
      typeof record.job_id !== "string" || !jobIdText.test(record.job_id))
    throw new Error("Invalid job record");
  return record;
}

async function readJobRecord(response: Response): Promise<JobRecord> {
  let value: unknown;
  try { value = await response.json(); } catch { throw new Error("Invalid job record"); }
  return jobRecord(value);
}

// Duplicate SQL column names use the same suffixes as the coordinator's NDJSON writer.
function fieldTypes(schema: Field[]) {
  const reserved = new Set(schema.map(f => f.name));
  const result = new Map<string, string>();
  const suffix = new Map<string, number>();
  for (const field of schema) {
    let key = field.name;
    if (result.has(key)) {
      let n = suffix.get(key) ?? 2;
      do { key = field.name + "_" + n++; } while (reserved.has(key) || result.has(key));
      suffix.set(field.name, n);
    }
    result.set(key, field.data_type);
  }
  return result;
}

class Numeric {
  text: string;
  constructor(text: string) { this.text = text; }
}

function ordinary(value: unknown): unknown {
  if (value instanceof Numeric) {
    const number = Number(value.text);
    return !Number.isSafeInteger(number) && /^-?\d+$/.test(value.text) ? BigInt(value.text) : number;
  }
  if (Array.isArray(value)) return value.map(ordinary);
  if (value !== null && typeof value === "object") {
    return Object.fromEntries(Object.entries(value).map(([k, v]) => [k, ordinary(v)]));
  }
  return value;
}

function decodeRow(line: string, types: Map<string, string>): Row {
  // The parse context supplies the original token, including digits outside Number's range.
  const obj = JSON.parse(line, (_k: string, value: unknown, ctx?: {source?: string}) =>
    typeof value === "number" ? new Numeric(ctx!.source!) : value);
  // A bare number line arrives as a Numeric wrapper, which is an object but not a row.
  if (!obj || typeof obj !== "object" || Array.isArray(obj) || obj instanceof Numeric) throw new Error("Invalid NDJSON row");
  return Object.fromEntries(Object.entries(obj).map(([k, v]) => {
    const type = types.get(k);
    if (v !== null && (type === "BIGINT" || type === "INT64" || type === "UINT64" || type?.startsWith("DECIMAL("))) {
      const exact = v instanceof Numeric ? v.text : v;
      if (typeof exact !== "string") throw new Error("Invalid numeric result");
      if (type.startsWith("DECIMAL(")) return [k, exact];
      // BigInt also accepts "", whitespace and hexadecimal text; only plain integers are results.
      if (!integerText.test(exact)) throw new Error("Invalid integer result");
      return [k, BigInt(exact)];
    }
    if ((type === "DOUBLE" || type === "REAL" || type === "FLOAT64" || type === "FLOAT32") && typeof v === "string" && nonFinite.test(v)) return [k, Number(v)];
    if ((type === "TIMESTAMP" || type === "TIMESTAMPTZ") && typeof v === "string") {
      // Both wire types denote UTC instants. Keep all six fractional digits.
      const stamp = v.replace(" ", "T");
      return [k, /(?:Z|[+-]\d\d:\d\d)$/.test(stamp) ? stamp : stamp + "Z"];
    }
    return [k, ordinary(v)];
  }));
}

async function httpError(response: Response): Promise<Error> {
  const defaultRetryable = response.status === 429 || response.status === 502 || response.status === 503 || response.status === 504;
  const fallback = new GooseHttpError(response.status, undefined, undefined, defaultRetryable);
  const reader = response.body?.getReader();
  if (!reader) return fallback;
  try {
    const decoder = new TextDecoder();
    let text = "";
    let size = 0;
    for (;;) {
      const {done, value} = await reader.read();
      if (done) break;
      size += value.length;
      if (size > maxErrorBodyBytes) return fallback;
      text += decoder.decode(value, {stream: true});
    }
    const detail = JSON.parse(text + decoder.decode());
    if (detail?.error && typeof detail.error === "object" && typeof detail.error.message === "string") {
      const retryable = typeof detail.error.retryable === "boolean" ? detail.error.retryable : defaultRetryable;
      return new GooseHttpError(response.status, detail.error.message, typeof detail.error.code === "string" ? detail.error.code : undefined, retryable);
    }
    if (typeof detail?.error === "string")
      return new GooseHttpError(response.status, detail.error, typeof detail.error_code === "string" ? detail.error_code : undefined, defaultRetryable);
  } catch { /* Non-JSON error responses retain their HTTP status. */ }
  finally { await reader.cancel().catch(() => {}); reader.releaseLock(); }
  return fallback;
}

function encodeLimits(limits?: QueryLimits): Record<string, number> | undefined {
  if (!limits) return undefined;
  const out: Record<string, number> = {};
  if (limits.timeoutMs !== undefined) out.timeout_ms = limits.timeoutMs;
  if (limits.memoryLimit !== undefined) out.memory_limit = limits.memoryLimit;
  if (limits.maxScanBytes !== undefined) out.max_scan_bytes = limits.maxScanBytes;
  if (limits.maxInflightReads !== undefined) out.max_inflight_reads = limits.maxInflightReads;
  return Object.keys(out).length > 0 ? out : undefined;
}

export class Client {
  private base: string;
  private headers: Headers;
  private workspace?: Workspace;
  private coordinator?: string;

  constructor(options: ConnectOptions) {
    const url = new URL(options.endpoint);
    if (!["http:", "https:"].includes(url.protocol) || url.username || url.password || url.search || url.hash)
      throw new Error("Expected an HTTP(S) coordinator endpoint");
    this.base = url.href.replace(/\/$/, "") + "/api/v1/jobs";
    this.headers = new Headers(options.headers);
    if (options.token) this.headers.set("Authorization", "Bearer " + options.token);
    this.workspace = options.workspace;
  }

  async #request(method: string, path: string, opts: RequestOpts = {}): Promise<Response> {
    const headers = new Headers(this.headers);
    headers.set("Accept", opts.accept ?? "application/json");
    if (opts.body !== undefined) headers.set("Content-Type", opts.upload ? "application/octet-stream" : "application/json");
    const affinity = opts.coordinator ?? this.coordinator;
    if (affinity) headers.set("X-Goose-Coordinator-Id", affinity);
    const base = opts.upload ? this.base.slice(0, -"/jobs".length) : this.base;
    const init: RequestInit & {duplex?: "half"} = {method, headers, body: opts.body as BodyInit,
      signal: opts.signal, redirect: "error"};
    if (opts.upload && opts.body) init.duplex = "half";
    const res = await fetch(base + path, init);
    const id = res.headers.get("X-Goose-Coordinator-Id");
    // Only successful status and result reads can cross a coordinator restart.
    const jobRead = method === "GET" && res.status === 200 && /^\/[A-Za-z0-9_-]{1,64}(?:\/results)?(?:\?.*)?$/.test(path);
    if (id && opts.coordinator && id !== opts.coordinator && !jobRead) {
      await res.body?.cancel();
      throw new Error("Job coordinator changed");
    }
    if (!res.ok) throw await httpError(res);
    if (id) this.coordinator = id;
    return res;
  }

  async upload(body: BodyInit | AsyncIterable<Uint8Array>, opts: {format: UploadFormat; signal?: AbortSignal}): Promise<UploadHandle> {
    const response = await this.#request("POST", "/uploads?format=" + encodeURIComponent(opts.format),
      {body, signal: opts.signal, upload: true, coordinator: this.coordinator});
    let raw: unknown;
    try { raw = await response.json(); } catch { throw new Error("Invalid upload handle"); }
    const handle = raw as UploadHandle | null;
    if (!handle || typeof handle !== "object" || typeof handle.upload_id !== "string" ||
        !/^upl_[A-Za-z0-9_-]+$/.test(handle.upload_id) || typeof handle.coordinator_id !== "string" || !handle.coordinator_id)
      throw new Error("Invalid upload handle");
    return handle;
  }

  async deleteUpload(id: string, signal?: AbortSignal): Promise<void> {
    if (!/^upl_[A-Za-z0-9_-]+$/.test(id)) throw new Error("Invalid upload ID");
    await this.#request("DELETE", "/uploads/" + id, {upload: true, coordinator: this.coordinator, signal});
  }

  /** Aborting the submission signal also requests cancellation of the remote job. */
  async submit(sql: string, opts: QueryOptions = {}): Promise<JobHandle> {
    opts.signal?.throwIfAborted();
    const body = JSON.stringify({
      sql,
      params: opts.params,
      inputs: opts.inputs,
      workspace: this.workspace,
      wait_ms: 0,
      stage_execution_mode: opts.stageExecutionMode,
      limits: encodeLimits(opts.limits),
      idempotency_key: opts.idempotencyKey ?? crypto.randomUUID(),
    }, (_k, v) => {
      if (typeof v === "number" && !Number.isFinite(v)) throw new RangeError("Non-finite numeric parameter");
      if (typeof v !== "bigint") return v;
      if (v < -(1n << 63n) || v >= (1n << 64n))
        throw new RangeError("BigInt parameter must fit a signed or unsigned 64-bit integer");
      return JSON.rawJSON(v.toString());
    });
    // The acknowledgement outlives the caller's signal so that an abort during submission can
    // still learn the job ID and cancel the remote job. The caller does not wait for it.
    const signal = opts.signal;
    const requester: Requester = (method, path, reqOpts) => this.#request(method, path, reqOpts);
    const ack = this.#request("POST", "", {body, signal: AbortSignal.timeout(30000)}).then(async response =>
      new JobHandle(requester, await readJobRecord(response), signal, response.headers.get("X-Goose-Coordinator-Id")));
    if (!signal) return ack;
    let onAbort = () => {};
    const aborted = new Promise<never>((_, reject) => {
      onAbort = () => reject(signal.reason);
      signal.addEventListener("abort", onAbort, {once: true});
    });
    let job: JobHandle;
    try {
      job = await Promise.race([ack, aborted]);
    } catch (error) {
      if (signal.aborted) void ack.then(late => terminal.has(late.state) ? undefined : late.cancel()).catch(() => {});
      throw error;
    } finally {
      signal.removeEventListener("abort", onAbort);
    }
    if (signal.aborted) {
      await job.cancel().catch(() => {});
      signal.throwIfAborted();
    }
    return job;
  }

  async query(sql: string, opts: QueryOptions = {}): Promise<Row[]> {
    const job = await this.submit(sql, opts);
    const rows: Row[] = [];
    for await (const row of job.result()) rows.push(row);
    return rows;
  }
}

export class JobHandle {
  readonly jobId: string;
  private requester: Requester;
  private record: JobRecord;
  private coordinator?: string;
  private signal?: AbortSignal;
  private cancellation?: Promise<void>;
  private onAbort = () => { void this.cancel().catch(() => {}); };

  constructor(requester: Requester, record: JobRecord, signal?: AbortSignal, affinity?: string | null) {
    this.requester = requester;
    this.record = record;
    if (typeof record.job_id !== "string" || !jobIdText.test(record.job_id)) throw new Error("Invalid job ID");
    this.jobId = record.job_id;
    this.coordinator = record.coordinator_id || affinity || undefined;
    this.signal = signal;
    this.attach();
  }

  private attach() {
    if (!terminal.has(this.state) && !this.signal?.aborted) {
      this.signal?.addEventListener("abort", this.onAbort, {once: true});
    }
  }

  get state(): string { return this.record.state; }

  private update(record: JobRecord) {
    if (record.job_id !== this.jobId) throw new Error("Unexpected job ID");
    if (terminal.has(this.state)) return;
    this.record = record;
    if (terminal.has(record.state)) this.detach();
  }

  // A caller's signal may outlive many jobs; drop the listener once this handle stops tracking the job.
  private detach() { this.signal?.removeEventListener("abort", this.onAbort); }

  private combineSignals(signal?: AbortSignal): AbortSignal | undefined {
    if (this.signal && signal) return AbortSignal.any([this.signal, signal]);
    return signal ?? this.signal;
  }

  private async refresh(signal?: AbortSignal, query = ""): Promise<Row> {
    this.attach();
    try {
      const response = await this.requester("GET", "/" + this.jobId + query, {coordinator: this.coordinator, signal});
      this.update(await readJobRecord(response));
      return this.record.progress;
    } catch (error) {
      if (!signal?.aborted || this.signal?.aborted) this.detach();
      throw error;
    }
  }

  progress(signal?: AbortSignal): Promise<Row> { return this.refresh(signal); }

  /** Aborting this wait alone stops polling. The job can still be awaited or cancelled. */
  async wait(signal?: AbortSignal): Promise<this> {
    const effective = this.combineSignals(signal);
    while (!terminal.has(this.state)) {
      effective?.throwIfAborted();
      await this.refresh(effective, "?wait_ms=5000");
    }
    effective?.throwIfAborted();
    if (this.state === "FAILED") throw new GooseJobError(this.record);
    return this;
  }

  async *result(signal?: AbortSignal): AsyncGenerator<Row> {
    const effective = this.combineSignals(signal);
    await this.wait(signal);
    if (this.state !== "SUCCEEDED") throw new GooseJobError(this.record);
    const response = await this.requester("GET", "/" + this.jobId + "/results", {
      coordinator: this.coordinator, signal: effective, accept: "application/x-ndjson"});
    if (!response.body || response.headers.get("content-type")?.split(";")[0] !== "application/x-ndjson") {
      await response.body?.cancel();
      throw new Error("Expected an NDJSON result stream");
    }
    const types = fieldTypes(this.record.schema ?? []);
    const reader = response.body.pipeThrough(new TextDecoderStream("utf-8", {fatal: true})).getReader();
    let received = 0;
    let pending = "";
    try {
      for (;;) {
        const {done, value} = await reader.read();
        if (done) break;
        const lines = (pending + value).split("\n");
        pending = lines.pop()!;
        for (const line of lines) {
          effective?.throwIfAborted();
          if (line.trim()) {
            received++;
            yield decodeRow(line, types);
          }
        }
        if (pending.length > 64 << 20) throw new Error("NDJSON row is too large");
      }
      effective?.throwIfAborted();
      if (pending.trim()) {
        received++;
        yield decodeRow(pending, types);
        effective?.throwIfAborted();
      }
      const expected = this.record.total_rows;
      if (expected != null && received < expected) {
        throw new Error("Truncated NDJSON result: received " + received + " of " + expected + " rows");
      }
    } finally {
      await reader.cancel().catch(() => {});
      reader.releaseLock();
      if (this.signal?.aborted) await this.cancel().catch(() => {});
    }
  }

  cancel(): Promise<void> {
    this.cancellation ??= this.requester("DELETE", "/" + this.jobId, {coordinator: this.coordinator,
      signal: AbortSignal.timeout(5000)}).then(async response => this.update(await readJobRecord(response)))
      .catch(error => { this.cancellation = undefined; throw error; });
    return this.cancellation;
  }
}

export function connect(options: ConnectOptions): Client { return new Client(options); }
