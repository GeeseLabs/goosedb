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
export type WriteOrigin = "adhoc" | "override" | { managed: string };
export type UploadFormat = "parquet" | "csv" | "tsv" | "json" | "jsonl" | "ndjson" | "goose" | "arrow";
export type UploadBody = BodyInit | AsyncIterable<Uint8Array>;
export type UploadOptions = { signal?: AbortSignal; sha256?: string };
export type UploadHandle = {
  upload_id: string;
  coordinator_id: string;
  format: UploadFormat;
  bytes: number;
  sha256: string;
  expires_at_ms: number;
};
export type TypedParam = { type: string; value: unknown };
export type ResultMode = "auto" | "stream" | "spill_parquet";
export type QueryOptions = {
  inputs?: Record<string, string>;
  params?: Record<string, unknown>;
  signal?: AbortSignal;
  idempotencyKey?: string;
  stageExecutionMode?: "auto" | "interactive" | "batch";
  resultMode?: ResultMode;
  limits?: QueryLimits;
  writeOrigin?: WriteOrigin;
  ephemeral?: boolean;
  dryRun?: boolean;
};
export type Field = { name: string; data_type: string };
export type DryRunField = { name: string; type: string };
export type DryRunResult = {
  dry_run: true;
  schema: DryRunField[];
  read_only: boolean;
  estimated_scan_bytes: number | null;
  estimated_rows: number | null;
  plan_summary: string;
  default_stage_execution_mode?: string;
};
export type ErrorEnvelope = {
  code?: string;
  category?: string;
  message?: string;
  hint?: string;
  suggestions?: string[];
  next_action?: string;
  retryable?: boolean;
};
export type JobRecord = {
  job_id: string;
  state: string;
  progress: Row;
  schema: Field[];
  total_rows?: number;
  coordinator_id?: string;
  write_origin?: WriteOrigin;
  ephemeral?: boolean;
  error?: string;
  error_code?: string;
  error_envelope?: ErrorEnvelope;
};
type RequestOpts = {
  body?: UploadBody;
  apiRoot?: boolean;
  upload?: boolean;
  contentType?: string;
  headers?: Record<string, string>;
  signal?: AbortSignal;
  coordinator?: string;
  accept?: string;
};
type Requester = (method: string, path: string, opts?: RequestOpts) => Promise<Response>;

const terminal = new Set(["SUCCEEDED", "CANCELLED", "FAILED"]);
const jobIdText = /^[A-Za-z0-9_-]{1,64}$/;
const uploadIdText = /^upl_[A-Za-z0-9_-]+$/;
const sha256HexText = /^[0-9a-fA-F]{64}$/;
const integerText = /^-?\d+$/;
// The coordinator encodes non-finite floats as these strings to keep them distinct from SQL NULL.
const nonFinite = /^(?:NaN|-?Infinity)$/;

/** A non-2xx coordinator response. `code` and `detail` are absent when the body is not a JSON error. */
export class GooseHttpError extends Error {
  readonly status: number;
  readonly code?: string;
  readonly detail?: string;
  readonly hint?: string;
  readonly suggestions: readonly string[];
  readonly nextAction?: string;
  readonly retryable: boolean;
  constructor(
    status: number,
    detail?: string,
    code?: string,
    retryable = false,
    extras?: { hint?: string; suggestions?: readonly string[]; nextAction?: string },
  ) {
    super("Goose HTTP " + status + (detail === undefined ? "" : (code === undefined ? "" : " [" + code + "]") + ": " + detail));
    this.name = "GooseHttpError";
    this.status = status;
    this.code = code;
    this.detail = detail;
    this.hint = extras?.hint;
    this.suggestions = extras?.suggestions ? [...extras.suggestions] : [];
    this.nextAction = extras?.nextAction;
    this.retryable = retryable;
  }
}

/** A job reached a terminal state without producing a result. */
export class GooseJobError extends Error {
  readonly jobId: string;
  readonly code?: string;
  readonly state: string;
  readonly hint?: string;
  readonly suggestions: readonly string[];
  readonly nextAction?: string;

  constructor(record: JobRecord) {
    const env = record.error_envelope;
    super(record.error || env?.message || record.state);
    this.name = "GooseJobError";
    this.jobId = record.job_id;
    this.code = record.error_code ?? env?.code;
    this.state = record.state;
    this.hint = typeof env?.hint === "string" ? env.hint : undefined;
    this.suggestions = Array.isArray(env?.suggestions)
      ? env.suggestions.filter((s): s is string => typeof s === "string")
      : [];
    this.nextAction = typeof env?.next_action === "string" ? env.next_action : undefined;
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
    typeof value === "number" ? new Numeric(ctx?.source ?? (Object.is(value, -0) ? "-0" : String(value))) : value);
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
    if (v !== null && (type === "BINARY" || type === "VARBINARY")) {
      if (typeof v !== "string" || v.length % 2 || /[^0-9a-f]/i.test(v)) throw new Error("Invalid binary result");
      const bytes = new Uint8Array(v.length / 2);
      for (let i = 0; i < bytes.length; i++) bytes[i] = parseInt(v.slice(2 * i, 2 * i + 2), 16);
      return [k, bytes];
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

// A schema too large for a response header arrives as the first NDJSON line instead.
function schemaFrame(line: string): Field[] {
  let fields: unknown;
  try { fields = JSON.parse(line)?.__goose_schema__; } catch { /* Rejected below. */ }
  if (!Array.isArray(fields)) throw new Error("Invalid NDJSON schema frame");
  return fields as Field[];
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
      const suggestions = Array.isArray(detail.error.suggestions)
        ? detail.error.suggestions.filter((s: unknown): s is string => typeof s === "string")
        : [];
      return new GooseHttpError(
        response.status,
        detail.error.message,
        typeof detail.error.code === "string" ? detail.error.code : undefined,
        retryable,
        {
          hint: typeof detail.error.hint === "string" ? detail.error.hint : undefined,
          suggestions,
          nextAction: typeof detail.error.next_action === "string" ? detail.error.next_action : undefined,
        },
      );
    }
    if (typeof detail?.error === "string") {
      const suggestions = Array.isArray(detail.suggestions)
        ? detail.suggestions.filter((s: unknown): s is string => typeof s === "string")
        : [];
      return new GooseHttpError(
        response.status,
        detail.error,
        typeof detail.error_code === "string" ? detail.error_code : undefined,
        defaultRetryable,
        {
          hint: typeof detail.hint === "string" ? detail.hint : undefined,
          suggestions,
          nextAction: typeof detail.next_action === "string" ? detail.next_action : undefined,
        },
      );
    }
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

function bytesToHex(bytes: Uint8Array): string {
  let out = "";
  for (let i = 0; i < bytes.length; i++) {
    out += bytes[i]!.toString(16).padStart(2, "0");
  }
  return out;
}

function encodeParams(params?: Record<string, unknown>): Record<string, unknown> | undefined {
  if (!params) return undefined;
  const out: Record<string, unknown> = {};
  for (const [name, value] of Object.entries(params)) {
    if (value instanceof Uint8Array) {
      out[name] = {type: "BINARY", value: bytesToHex(value)};
    } else if (value instanceof Date) {
      if (Number.isNaN(value.getTime())) throw new RangeError("Invalid Date parameter");
      out[name] = {type: "TIMESTAMPTZ", value: value.toISOString()};
    } else {
      const typed = value as TypedParam | null;
      const integer = typeof typed?.type === "string" && /^(BIGINT|INT64|UINT64)$/i.test(typed.type.trim());
      const number = integer ? typed.value : value;
      if (typeof number === "number" && (integer || Number.isInteger(number)) && !Number.isSafeInteger(number))
        throw new RangeError("Use bigint or a decimal string for integer parameter $" + name);
      out[name] = value;
    }
  }
  return out;
}

function normalizeUploadFormat(format: UploadFormat): Exclude<UploadFormat, "ndjson"> {
  return format === "ndjson" ? "jsonl" : format;
}

function normalizeSha256(digest: string): string {
  const trimmed = digest.trim();
  if (!sha256HexText.test(trimmed)) {
    throw new RangeError("X-Content-SHA256 must be a 64-character hex SHA-256 digest");
  }
  return trimmed.toLowerCase();
}

function normalizeWriteOrigin(origin?: WriteOrigin): WriteOrigin | undefined {
  if (origin === undefined) return undefined;
  if (origin === "adhoc" || origin === "override") return origin;
  if (typeof origin === "object" && origin !== null && typeof origin.managed === "string" && origin.managed.trim().length > 0) {
    return {managed: origin.managed};
  }
  throw new RangeError("Invalid writeOrigin: expected 'adhoc', 'override', or { managed: non-empty string }");
}

function toBufferSource(view: ArrayBufferView): Uint8Array<ArrayBuffer> {
  if (view.buffer instanceof ArrayBuffer) {
    return new Uint8Array(view.buffer, view.byteOffset, view.byteLength);
  }
  const copy = new Uint8Array(view.byteLength);
  copy.set(new Uint8Array(view.buffer, view.byteOffset, view.byteLength));
  return copy;
}

async function prepareUploadBody(
  body: UploadBody,
  explicitSha256?: string,
): Promise<{ body: UploadBody; expectedSha256?: string }> {
  const supplied = explicitSha256 !== undefined ? normalizeSha256(explicitSha256) : undefined;
  let bytes: Uint8Array<ArrayBuffer> | undefined;
  if (typeof body === "string") {
    bytes = toBufferSource(new TextEncoder().encode(body));
  } else if (body instanceof ArrayBuffer) {
    bytes = new Uint8Array(body);
  } else if (ArrayBuffer.isView(body)) {
    bytes = toBufferSource(body);
  } else if (typeof Blob !== "undefined" && body instanceof Blob) {
    bytes = new Uint8Array(await body.arrayBuffer());
  } else if (body instanceof URLSearchParams) {
    bytes = toBufferSource(new TextEncoder().encode(body.toString()));
  }
  if (bytes !== undefined) {
    if (supplied !== undefined) return {body: bytes, expectedSha256: supplied};
    const digest = new Uint8Array(await crypto.subtle.digest("SHA-256", bytes));
    return {body: bytes, expectedSha256: bytesToHex(digest)};
  }
  return {body, expectedSha256: supplied};
}

function serializePayload(obj: Record<string, unknown>): string {
  return JSON.stringify(obj, (_k, v) => {
    if (typeof v === "number" && !Number.isFinite(v)) throw new RangeError("Non-finite numeric parameter");
    if (typeof v !== "bigint") return v;
    if (v < -(1n << 63n) || v >= (1n << 64n))
      throw new RangeError("BigInt parameter must fit a signed or unsigned 64-bit integer");
    return JSON.rawJSON(v.toString());
  });
}

function isDefinitePreCreationRejection(error: unknown): boolean {
  return error instanceof GooseHttpError &&
    error.status >= 400 &&
    error.status < 500 &&
    error.status !== 408 &&
    !error.retryable;
}

// The coordinator rejects an unstreamable statement before creating a job.
// Retains the exact legacy preflight messages for rolling upgrades against older coordinators.
function isStreamPreflightRejection(error: unknown): boolean {
  if (!(error instanceof GooseHttpError)) return false;
  if (error.code === "stream_unsupported") return true;
  if (error.status !== 400) return false;
  if (error.code !== "invalid_sql" && error.code !== "invalid_request") return false;
  return error.detail === "Invalid result_mode" ||
    error.detail === "stream result_mode requires a single read-only statement" ||
    error.detail === "stream_arrow requires a single read-only statement";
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
    if (opts.body !== undefined) {
      headers.set("Content-Type", opts.contentType ?? (opts.upload ? "application/octet-stream" : "application/json"));
    }
    if (opts.headers) {
      for (const [k, v] of Object.entries(opts.headers)) headers.set(k, v);
    }
    const affinity = opts.coordinator ?? this.coordinator;
    if (affinity) headers.set("X-Goose-Coordinator-Id", affinity);
    const useApiRoot = opts.apiRoot || opts.upload;
    const base = useApiRoot ? this.base.slice(0, -"/jobs".length) : this.base;
    const init: RequestInit & {duplex?: "half"} = {method, headers, body: opts.body as BodyInit,
      signal: opts.signal, redirect: "error"};
    if (opts.upload && opts.body !== undefined) init.duplex = "half";
    const res = await fetch(base + path, init);
    const id = res.headers.get("X-Goose-Coordinator-Id");
    // Only successful status and result reads can cross a coordinator restart.
    const jobRead = !useApiRoot && method === "GET" && (res.status === 200 || res.status === 202) &&
      /^\/[A-Za-z0-9_-]{1,64}(?:\/results)?(?:\?.*)?$/.test(path);
    if (id && opts.coordinator && id !== opts.coordinator && !jobRead) {
      await res.body?.cancel();
      throw new Error("Job coordinator changed");
    }
    if (!res.ok) throw await httpError(res);
    if (id) this.coordinator = id;
    return res;
  }

  /**
   * Stages raw data on the coordinator (`POST /api/v1/uploads`).
   * Automatically computes and attaches `X-Content-SHA256` via WebCrypto for in-memory buffers
   * (`Uint8Array`, `ArrayBuffer`, `string`, `Blob`) unless an explicit `sha256` option is given,
   * and verifies the coordinator's `201 Created` `handle.sha256` receipt matches.
   */
  async upload(body: UploadBody, format: UploadFormat, opts?: UploadOptions): Promise<UploadHandle>;
  async upload(body: UploadBody, opts: {format: UploadFormat; signal?: AbortSignal; sha256?: string}): Promise<UploadHandle>;
  async upload(
    body: UploadBody,
    formatOrOpts: UploadFormat | {format: UploadFormat; signal?: AbortSignal; sha256?: string},
    maybeOpts?: UploadOptions,
  ): Promise<UploadHandle> {
    const format = typeof formatOrOpts === "string" ? formatOrOpts : formatOrOpts.format;
    const signal = typeof formatOrOpts === "string" ? maybeOpts?.signal : formatOrOpts.signal;
    const explicitSha256 = typeof formatOrOpts === "string" ? maybeOpts?.sha256 : formatOrOpts.sha256;
    signal?.throwIfAborted();
    const wireFormat = normalizeUploadFormat(format);
    const prepared = await prepareUploadBody(body, explicitSha256);
    signal?.throwIfAborted();
    const headers = prepared.expectedSha256 ? {"X-Content-SHA256": prepared.expectedSha256} : undefined;
    const response = await this.#request("POST", "/uploads?format=" + encodeURIComponent(wireFormat), {
      body: prepared.body,
      signal,
      upload: true,
      headers,
      coordinator: this.coordinator,
    });
    let raw: unknown;
    try { raw = await response.json(); } catch { throw new Error("Invalid upload handle"); }
    const handle = raw as UploadHandle | null;
    if (!handle || typeof handle !== "object" || typeof handle.upload_id !== "string" ||
        !uploadIdText.test(handle.upload_id) || typeof handle.coordinator_id !== "string" ||
        !handle.coordinator_id || typeof handle.sha256 !== "string" || !sha256HexText.test(handle.sha256)) {
      throw new Error("Invalid upload handle");
    }
    const serverSha256 = handle.sha256.toLowerCase();
    if (prepared.expectedSha256 !== undefined && serverSha256 !== prepared.expectedSha256) {
      throw new Error(`Upload SHA-256 verification failed: expected ${prepared.expectedSha256}, got ${serverSha256}`);
    }
    return {...handle, sha256: serverSha256};
  }

  async deleteUpload(id: string, signal?: AbortSignal): Promise<void> {
    if (!uploadIdText.test(id)) throw new Error("Invalid upload ID");
    await this.#request("DELETE", "/uploads/" + id, {upload: true, coordinator: this.coordinator, signal});
  }

  async #deleteUploadQuietly(id: string, coordinator?: string): Promise<void> {
    try {
      await this.#request("DELETE", "/uploads/" + id, {
        upload: true,
        coordinator: coordinator ?? this.coordinator,
        signal: AbortSignal.timeout(5000),
      });
    } catch {
      // Best-effort cleanup after terminal state; never mask the primary query outcome.
    }
  }

  #buildPayload(sql: string, opts: QueryOptions, dryRun: boolean): Record<string, unknown> {
    const payload: Record<string, unknown> = {
      sql,
      params: encodeParams(opts.params),
      inputs: opts.inputs,
      workspace: this.workspace,
      stage_execution_mode: opts.stageExecutionMode,
      limits: encodeLimits(opts.limits),
      write_origin: normalizeWriteOrigin(opts.writeOrigin),
    };
    if (opts.ephemeral) payload.ephemeral = true;
    if (dryRun) {
      payload.dry_run = true;
    } else {
      payload.wait_ms = 0;
      payload.result_mode = opts.resultMode;
      payload.idempotency_key = opts.idempotencyKey ?? crypto.randomUUID();
    }
    return payload;
  }

  /** Validates and plans `sql` via `POST /api/v1/query` (`dry_run: true`) without executing it. */
  async validate(sql: string, opts: QueryOptions = {}): Promise<DryRunResult> {
    opts.signal?.throwIfAborted();
    const body = serializePayload(this.#buildPayload(sql, opts, true));
    const hasInputs = opts.inputs !== undefined && Object.keys(opts.inputs).length > 0;
    const response = await this.#request("POST", "/query", {
      apiRoot: true,
      contentType: "application/json",
      body,
      signal: opts.signal,
      coordinator: hasInputs ? this.coordinator : undefined,
    });
    let raw: unknown;
    try { raw = await response.json(); } catch { throw new Error("Invalid dry-run response"); }
    const result = raw as DryRunResult | null;
    if (!result || typeof result !== "object" || result.dry_run !== true || !Array.isArray(result.schema)) {
      throw new Error("Invalid dry-run response");
    }
    return result;
  }

  async #submit(sql: string, opts: QueryOptions = {}, pinnedCoordinator?: string): Promise<JobHandle> {
    opts.signal?.throwIfAborted();
    if (opts.dryRun) throw new RangeError("Use client.validate(sql, opts) for dryRun queries");
    const payload = this.#buildPayload(sql, opts, false);
    const body = serializePayload(payload);
    // The acknowledgement outlives the caller's signal so that an abort during submission can
    // still learn the job ID and cancel the remote job. The caller does not wait for it.
    const signal = opts.signal;
    const hasInputs = opts.inputs !== undefined && Object.keys(opts.inputs).length > 0;
    const submitCoordinator = pinnedCoordinator ?? (hasInputs ? this.coordinator : undefined);
    const requester: Requester = (method, path, reqOpts) => this.#request(method, path, reqOpts);
    const submitRequest = async (): Promise<JobHandle> => {
      let streaming = opts.resultMode === "stream";
      let response: Response;
      try {
        response = await this.#request("POST", "", {
          body,
          coordinator: submitCoordinator,
          signal: AbortSignal.timeout(30000),
        });
      } catch (error) {
        if (!streaming || !isStreamPreflightRejection(error)) throw error;
        signal?.throwIfAborted();
        streaming = false;
        delete payload.result_mode;
        response = await this.#request("POST", "", {
          body: serializePayload(payload),
          coordinator: submitCoordinator,
          signal: AbortSignal.timeout(30000),
        });
      }
      return new JobHandle(requester, await readJobRecord(response), signal, response.headers.get("X-Goose-Coordinator-Id"), streaming);
    };
    const ack = submitRequest();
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

  /** Aborting the submission signal also requests cancellation of the remote job. */
  submit(sql: string, opts: QueryOptions = {}): Promise<JobHandle> {
    return this.#submit(sql, opts);
  }

  async query(sql: string, opts: QueryOptions = {}): Promise<Row[]> {
    const job = await this.submit(sql, opts);
    const rows: Row[] = [];
    for await (const row of job.result()) rows.push(row);
    return rows;
  }

  /** Submits with resultMode="stream" and yields rows live as NDJSON arrives. */
  async *queryStream(sql: string, opts: QueryOptions = {}): AsyncGenerator<Row> {
    const job = await this.submit(sql, {...opts, resultMode: "stream"});
    yield* job.result(opts.signal);
  }

  /**
   * Executes a query against a staged upload (staging `body` first if raw data is passed),
   * attaches a deterministic `idempotencyKey` (`upl-${handle.upload_id}` unless overridden),
   * and deletes the staged upload ONLY after a confirmed terminal job state
   * (`SUCCEEDED`, `FAILED`, `CANCELLED`) or a definite non-retryable `4xx` pre-creation error.
   * Network drops, `5xx`, `408`/`429`, and `AbortSignal` aborts preserve the staged upload for retry.
   */
  async withUpload(
    handle: UploadHandle,
    alias: string,
    sql: string,
    opts?: QueryOptions,
  ): Promise<Row[]>;
  async withUpload(
    body: UploadBody,
    format: UploadFormat,
    alias: string,
    sql: string,
    opts?: QueryOptions & {sha256?: string},
  ): Promise<Row[]>;
  async withUpload(
    handleOrBody: UploadHandle | UploadBody,
    formatOrAlias: UploadFormat | string,
    aliasOrSql: string,
    sqlOrOpts?: string | QueryOptions,
    maybeOpts?: QueryOptions & {sha256?: string},
  ): Promise<Row[]> {
    let handle: UploadHandle;
    let alias: string;
    let sql: string;
    let opts: QueryOptions;
    if (typeof sqlOrOpts === "string") {
      const {sha256, ...queryOpts} = maybeOpts ?? {};
      handle = await this.upload(handleOrBody as UploadBody, formatOrAlias as UploadFormat, {
        signal: queryOpts.signal,
        sha256,
      });
      alias = aliasOrSql;
      sql = sqlOrOpts;
      opts = queryOpts;
    } else {
      handle = handleOrBody as UploadHandle;
      if (!handle || typeof handle !== "object" || typeof handle.upload_id !== "string" ||
          !uploadIdText.test(handle.upload_id) || typeof handle.coordinator_id !== "string" || !handle.coordinator_id) {
        throw new Error("Invalid upload handle");
      }
      alias = formatOrAlias;
      sql = aliasOrSql;
      opts = sqlOrOpts ?? {};
    }
    if (!alias.trim()) throw new RangeError("Upload alias must not be empty");
    const queryOpts: QueryOptions = {
      ...opts,
      inputs: {...opts.inputs, [alias]: "upload:" + handle.upload_id},
      idempotencyKey: opts.idempotencyKey ?? "upl-" + handle.upload_id,
    };
    let job: JobHandle;
    try {
      job = await this.#submit(sql, queryOpts, handle.coordinator_id);
    } catch (error) {
      if (!opts.signal?.aborted && isDefinitePreCreationRejection(error)) {
        await this.#deleteUploadQuietly(handle.upload_id, handle.coordinator_id);
      }
      throw error;
    }
    let confirmedTerminal = terminal.has(job.state);
    try {
      const rows: Row[] = [];
      for await (const row of job.result()) rows.push(row);
      if (terminal.has(job.state) || opts.resultMode === "stream") {
        confirmedTerminal = true;
      }
      return rows;
    } catch (error) {
      if (!opts.signal?.aborted && error instanceof GooseJobError && terminal.has(error.state)) {
        confirmedTerminal = true;
      }
      throw error;
    } finally {
      if (confirmedTerminal && !opts.signal?.aborted) {
        await this.#deleteUploadQuietly(handle.upload_id, handle.coordinator_id);
      }
    }
  }
}

export class JobHandle {
  readonly jobId: string;
  private requester: Requester;
  #record: JobRecord;
  private coordinator?: string;
  private signal?: AbortSignal;
  private streaming: boolean;
  private cancellation?: Promise<void>;
  private onAbort = () => { void this.cancel().catch(() => {}); };

  constructor(requester: Requester, record: JobRecord, signal?: AbortSignal, affinity?: string | null, streaming = false) {
    this.requester = requester;
    this.#record = record;
    if (typeof record.job_id !== "string" || !jobIdText.test(record.job_id)) throw new Error("Invalid job ID");
    this.jobId = record.job_id;
    this.coordinator = record.coordinator_id || affinity || undefined;
    this.signal = signal;
    this.streaming = streaming;
    this.attach();
  }

  private attach() {
    if (!terminal.has(this.state) && !this.signal?.aborted) {
      this.signal?.addEventListener("abort", this.onAbort, {once: true});
    }
  }

  get state(): string { return this.#record.state; }
  get writeOrigin(): WriteOrigin | undefined { return this.#record.write_origin; }
  get ephemeral(): boolean { return this.#record.ephemeral === true; }
  get record(): Readonly<JobRecord> { return this.#record; }

  private update(record: JobRecord) {
    if (record.job_id !== this.jobId) throw new Error("Unexpected job ID");
    if (terminal.has(this.state)) return;
    this.#record = record;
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
      return this.#record.progress;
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
    if (this.state === "FAILED") throw new GooseJobError(this.#record);
    return this;
  }

  private async openResultStream(signal?: AbortSignal): Promise<Response> {
    if (!this.streaming) {
      await this.wait(signal);
      if (this.state !== "SUCCEEDED") throw new GooseJobError(this.#record);
      return this.requester("GET", "/" + this.jobId + "/results", {
        coordinator: this.coordinator,
        signal: this.combineSignals(signal),
        accept: "application/x-ndjson",
        headers: {"X-Goose-Schema-Framing": "first-line"},
      });
    }
    const effective = this.combineSignals(signal);
    for (;;) {
      effective?.throwIfAborted();
      if (this.state === "FAILED" || this.state === "CANCELLED") throw new GooseJobError(this.#record);
      const response = await this.requester("GET", "/" + this.jobId + "/results?wait_ms=5000", {
        coordinator: this.coordinator,
        signal: effective,
        accept: "application/x-ndjson",
        headers: {"X-Goose-Schema-Framing": "first-line"},
      });
      if (response.status !== 202) return response;
      this.update(await readJobRecord(response));
    }
  }

  async *result(signal?: AbortSignal): AsyncGenerator<Row> {
    let complete = false;
    try {
      yield* this.readRows(signal);
      complete = true;
    } finally {
      if (this.streaming) this.detach();
      if (this.signal?.aborted || (this.streaming && !complete && !terminal.has(this.state))) {
        await this.cancel().catch(() => {});
      }
    }
  }

  private async *readRows(signal?: AbortSignal): AsyncGenerator<Row> {
    const effective = this.combineSignals(signal);
    const response = await this.openResultStream(signal);
    if (!response.body || response.headers.get("content-type")?.split(";")[0] !== "application/x-ndjson") {
      await response.body?.cancel();
      throw new Error("Expected an NDJSON result stream");
    }
    let schema = this.#record.schema ?? [];
    if (schema.length === 0) {
      const rawSchema = response.headers.get("x-goose-schema");
      if (rawSchema) {
        try {
          const parsed = JSON.parse(rawSchema);
          if (Array.isArray(parsed) && parsed.length > 0) {
            schema = parsed as Field[];
            this.#record.schema = schema;
          }
        } catch { /* Fall back to untyped decoding if header is malformed. */ }
      }
    }
    let types = fieldTypes(schema);
    let framed = response.headers.get("x-goose-schema-framing")?.toLowerCase() === "first-line";
    let received = 0;
    const decode = (line: string): Row | undefined => {
      if (framed) {
        framed = false;
        schema = schemaFrame(line);
        this.#record.schema = schema;
        types = fieldTypes(schema);
        return undefined;
      }
      received++;
      return decodeRow(line, types);
    };
    const reader = response.body.pipeThrough(new TextDecoderStream("utf-8", {fatal: true})).getReader();
    let pending = "";
    try {
      for (;;) {
        const {done, value} = await reader.read();
        if (done) break;
        const lines = (pending + value).split("\n");
        pending = lines.pop()!;
        for (const line of lines) {
          effective?.throwIfAborted();
          const row = line.trim() ? decode(line) : undefined;
          if (row) yield row;
        }
        if (pending.length > 64 << 20) throw new Error("NDJSON row is too large");
      }
      effective?.throwIfAborted();
      const last = pending.trim() ? decode(pending) : undefined;
      if (last) {
        yield last;
        effective?.throwIfAborted();
      }
      if (framed) throw new Error("Truncated NDJSON result: missing schema frame");
      const expected = this.#record.total_rows;
      if (expected != null && received < expected) {
        throw new Error("Truncated NDJSON result: received " + received + " of " + expected + " rows");
      }
    } catch (error) {
      if (this.streaming && !effective?.aborted) {
        try {
          await this.refresh(AbortSignal.timeout(2000));
        } catch { /* Preserve original stream error if status check fails. */ }
        if (this.state === "FAILED" || this.state === "CANCELLED") {
          throw new GooseJobError(this.#record);
        }
      }
      throw error;
    } finally {
      await reader.cancel().catch(() => {});
      reader.releaseLock();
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
