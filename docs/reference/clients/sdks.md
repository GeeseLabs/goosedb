---
title: Go & TypeScript SDKs
description: API reference for GooseDB's zero-dependency Go (sdks/go) and TypeScript (sdks/typescript) HTTP clients — connection options, typed parameters, lossless NDJSON decoding, dry-run validation, two-phase verified uploads, and job cancellation.
---

# Go & TypeScript SDKs

GooseDB ships two zero-dependency HTTP clients in-repository for connecting to `goose serve` coordinators over `/api/v1/query`, `/api/v1/jobs`, and `/api/v1/uploads`:

- **Go SDK (`sdks/go/goose.go`)**: Module `github.com/GeeseLabs/GooseDB/sdks/go` (`Go 1.22+`, standard library only).
- **TypeScript SDK (`sdks/typescript/goose.ts`)**: Single-file ESM module (`Node.js 24+`, native `fetch`, WebCrypto `crypto.subtle`, and `JSON.rawJSON`, zero npm runtime dependencies).

Both SDKs belong to **Tier 2 (Provisional)** in `v1.0` (see [v1.0 Stability Policy](../stability.md)). For end-to-end recipes and `curl` equivalents, see the [TypeScript, Go & `curl` Guide](../../guide/embed/sdks.md).

---

## Go SDK (`github.com/GeeseLabs/GooseDB/sdks/go`)

```go
import goose "github.com/GeeseLabs/GooseDB/sdks/go"
```

### Connecting (`Connect` & `Option`)

```go
func Connect(endpoint string, options ...Option) (*Client, error)
```

`endpoint` must be an `http://` or `https://` coordinator base URL without userinfo, query string, or fragment. Redirects are disabled (`http.ErrUseLastResponse`), and the client automatically tracks and sends `X-Goose-Coordinator-Id` affinity headers.

| `Option` | Signature | Description |
| --- | --- | --- |
| `WithToken` | `WithToken(token string) Option` | Sets `Authorization: Bearer <token>`. |
| `WithWorkspace` | `WithWorkspace(spec any) Option` | Attaches a per-request workspace string or JSON-serializable map/struct (`workspace:override`). |
| `WithHeaders` | `WithHeaders(h http.Header) Option` | Merges custom canonicalized HTTP headers into every request. |
| `WithHTTPClient` | `WithHTTPClient(h *http.Client) Option` | Supplies a custom `*http.Client` (for TLS configs, transports, and socket timeouts). |

### Executing Queries, Jobs & Uploads (`*Client`)

| Method | Signature | Description |
| --- | --- | --- |
| `Query` | `(c *Client) Query(ctx context.Context, sql string, opts ...QueryOption) (*Rows, error)` | Submits a materialized job (`POST /api/v1/jobs`), waits for `SUCCEEDED`, and opens a typed `*Rows` NDJSON cursor. |
| `QueryStream` | `(c *Client) QueryStream(ctx context.Context, sql string, opts ...QueryOption) (*Rows, error)` | Submits with `result_mode = "stream"` to stream live NDJSON rows before full materialization (falls back automatically if the server rejects streaming for multi-statement or DDL/DML scripts). |
| `Submit` | `(c *Client) Submit(ctx context.Context, sql string, opts ...QueryOption) (*Job, error)` | Submits an asynchronous job (auto-generating a UUID v4 `idempotency_key` when unset) and returns `*Job`. Cancelling `ctx` cancels the remote job automatically, even if `ctx` ends while `Submit` is still awaiting acknowledgement. |
| `DryRun` | `(c *Client) DryRun(ctx context.Context, sql string, opts ...QueryOption) (*DryRunResult, error)` | Calls `POST /api/v1/query` with `dry_run: true` to validate permissions, schema, and estimates without executing SQL. |
| `Upload` | `(c *Client) Upload(ctx context.Context, body io.Reader, format UploadFormat, opts ...UploadOption) (*UploadHandle, error)` | Stages raw bytes via `POST /api/v1/uploads?format=...` (`Parquet`, `Arrow`, `CSV`, `TSV`, `JSON`, `JSONL`, `NDJSON`, `Goose`). Automatically hashes seekable readers (`io.ReadSeeker`, `*bytes.Buffer`) for `X-Content-SHA256` (or takes `WithUploadSHA256(hex)`) and verifies `UploadHandle.SHA256`. |
| `DeleteUpload` | `(c *Client) DeleteUpload(ctx context.Context, id string) error` | Calls `DELETE /api/v1/uploads/{id}` (`upl_...`). |
| `RunWithUpload` | `(c *Client) RunWithUpload(ctx context.Context, handle *UploadHandle, alias, sql string, opts ...QueryOption) ([]map[string]any, error)` | Binds `inputs[alias] = "upload:" + handle.UploadID` and default idempotency key `"upl-" + handle.UploadID`, collects all rows, and deletes the staged upload **only** after a confirmed terminal job state (`SUCCEEDED`, `FAILED`, `CANCELLED`) or definite non-retryable `4xx` pre-creation rejection. |

### `QueryOption`, `WriteOrigin` & `Limits`

| Option / Helper | Signature | Wire Mapping |
| --- | --- | --- |
| `WithParams` | `WithParams(params map[string]any) QueryOption` | Encodes `bool`, `string`, `int*`/`uint*` (`int64`/`uint64`), `[]byte` (`BINARY` hex), `float32`/`float64` (`FLOAT32`/`DOUBLE`, incl. `NaN`/`±Inf`), `time.Time` (UTC microsecond `TIMESTAMPTZ`), `json.Number`, `TypedParam{Type, Value}`, and pointers. Unsupported Go types return an error. |
| `WithInputs` | `WithInputs(inputs map[string]string) QueryOption` | Binds SQL table aliases to `<job_id>` or `"upload:<upload_id>"`. |
| `WithIdempotencyKey` | `WithIdempotencyKey(key string) QueryOption` | Overrides the default UUID v4 `idempotency_key`. |
| `WithStageExecutionMode` | `WithStageExecutionMode(mode string) QueryOption` | `"auto"`, `"interactive"`, or `"batch"`. |
| `WithResultMode` | `WithResultMode(mode string) QueryOption` | `"auto"`, `"stream"`, or `"spill_parquet"`. |
| `WithLimits` | `WithLimits(limits Limits) QueryOption` | `Limits{TimeoutMs, MemoryLimit, MaxScanBytes, MaxInflightReads}`. |
| `WithWriteOrigin` | `WithWriteOrigin(origin WriteOrigin) QueryOption` | `AdhocOrigin()` (`"adhoc"`), `ManagedOrigin(owner)` (`{"managed": owner}`), or `OverrideOrigin()` (`"override"`). |
| `WithEphemeral` | `WithEphemeral(ephemeral bool) QueryOption` | Sets `ephemeral: true` for read-only helper queries. |

### `*Job`, `*Rows` & Error Types

- **`*Job`**: `ID() string`, `State() string`, `WriteOrigin() WriteOrigin`, `Ephemeral() bool`, `Record() Record` (alias `JobRecord`), `Progress(ctx) (map[string]any, error)`, `Wait(ctx) error`, `Rows(ctx) (*Rows, error)`, `Cancel(ctx) error`.
- **`*Rows`**: `Next() bool`, `Row() map[string]any`, `Err() error`, `Close() error` (verifies `received == TotalRows` against truncated streams).
- **Errors**: Non-2xx HTTP responses return `*goose.Error` (`StatusCode`, `Code`, `Message`, `Hint`, `Suggestions`, `NextAction`, `Retryable`). Failed or cancelled jobs return `*goose.JobError` (`JobID`, `State`, `Code`, `Message`, `Hint`, `Suggestions`, `NextAction`). Inspect both with `errors.As`.

---

## TypeScript SDK (`sdks/typescript/goose.ts`)

```ts
import { connect, Client, JobHandle, GooseHttpError, GooseJobError } from "./sdks/typescript/goose.ts";
```

### Connecting (`connect` & `ConnectOptions`)

```ts
function connect(options: ConnectOptions): Client
type ConnectOptions = {
  endpoint: string;
  token?: string;
  workspace?: Record<string, unknown>;
  headers?: HeadersInit;
};
```

### `Client` Methods

| Method | Signature | Description |
| --- | --- | --- |
| `query` | `query(sql: string, opts?: QueryOptions): Promise<Row[]>` | Submits a job, consumes the NDJSON stream, and resolves to an array of typed `Row` objects. |
| `queryStream` | `queryStream(sql: string, opts?: QueryOptions): AsyncGenerator<Row>` | Submits with `resultMode: "stream"` and yields `Row` objects incrementally as NDJSON lines arrive. |
| `submit` | `submit(sql: string, opts?: QueryOptions): Promise<JobHandle>` | Submits a job (defaulting `idempotencyKey` to `crypto.randomUUID()`) and returns `JobHandle`. Aborting `opts.signal` cancels the remote job even if triggered mid-flight during submission. |
| `validate` | `validate(sql: string, opts?: QueryOptions): Promise<DryRunResult>` | Calls `POST /api/v1/query` with `dry_run: true` and returns `{ dry_run: true, schema, read_only, estimated_scan_bytes, estimated_rows, plan_summary }`. |
| `upload` | `upload(body: UploadBody, format: UploadFormat, opts?: UploadOptions): Promise<UploadHandle>` | Stages `Uint8Array`, `ArrayBuffer`, `string`, `Blob`, or `AsyncIterable<Uint8Array>` (`parquet`, `csv`, `tsv`, `json`, `jsonl`, `ndjson`, `goose`, `arrow`). Computes WebCrypto `X-Content-SHA256` automatically for in-memory buffers (or uses `opts.sha256`) and verifies `handle.sha256`. |
| `deleteUpload` | `deleteUpload(id: string, signal?: AbortSignal): Promise<void>` | Calls `DELETE /api/v1/uploads/{id}`. |
| `withUpload` | `withUpload(handleOrBody, formatOrAlias, aliasOrSql, sqlOrOpts?, maybeOpts?): Promise<Row[]>` | Stages data if needed, binds `inputs[alias] = "upload:" + handle.upload_id` and `idempotencyKey = "upl-" + handle.upload_id`, runs the query, and deletes the upload **only** after a confirmed terminal state or non-retryable `4xx` pre-creation error (preserving it on `AbortSignal` aborts, `5xx`, or `408`/`429`). |

### `QueryOptions`, `JobHandle` & Errors

```ts
type QueryOptions = {
  inputs?: Record<string, string>;
  params?: Record<string, unknown>;
  signal?: AbortSignal;
  idempotencyKey?: string;
  stageExecutionMode?: "auto" | "interactive" | "batch";
  resultMode?: "auto" | "stream" | "spill_parquet";
  limits?: { timeoutMs?: number; memoryLimit?: number; maxScanBytes?: number; maxInflightReads?: number };
  writeOrigin?: "adhoc" | "override" | { managed: string };
  ephemeral?: boolean;
};
```

- **Parameter serialization**: `bigint` values within signed/unsigned 64-bit bounds serialize losslessly via `JSON.rawJSON` (`RangeError` outside 64-bit bounds or on raw non-finite JS `number`s — pass `{ type: "DOUBLE", value: "NaN" }` as a `TypedParam` for non-finite floats). `Uint8Array` encodes as `{ type: "BINARY", value: "<hex>" }` and `Date` as `{ type: "TIMESTAMPTZ", value: date.toISOString() }`.
- **`JobHandle`**: `.jobId`, `.state`, `.writeOrigin`, `.ephemeral`, `.record`, `progress(signal?)`, `wait(signal?)`, `result(signal?)`, `cancel()`. Passing a signal to `submit(sql, { signal })` cancels the remote job on abort; passing a separate signal only to `wait(signal)` stops local polling while leaving the remote job running.
- **Errors**: `GooseHttpError` (`status`, `code`, `detail`, `hint`, `suggestions`, `nextAction`, `retryable`) and `GooseJobError` (`jobId`, `state`, `code`, `hint`, `suggestions`, `nextAction`).

---

## Lossless NDJSON Type Mapping

Both SDKs inspect `JobRecord.schema` (falling back to the `X-Goose-Schema` response header on live streams) and deduplicate repeated SQL column names with `_2`, `_3`, ... suffixes matching the coordinator:

| GooseDB SQL Type | Go (`map[string]any`) | TypeScript (`Row`) | Precision Contract |
| --- | --- | --- | --- |
| `BIGINT` (`INT64`) / `UBIGINT` (`UINT64`) | `int64` / `uint64` | `bigint` | Exact 64-bit integer precision (never truncated to IEEE 754 `float64`). |
| `DECIMAL(p, s)` | `string` | `string` | Exact base-10 text representation. |
| `REAL` (`FLOAT32`) / `DOUBLE` (`FLOAT64`) | `json.Number` | `number` | Preserves `"NaN"`, `"Infinity"`, and `"-Infinity"` (`Number` in TS, `json.Number` in Go). |
| `TINYINT`..`INT` / `UTINYINT`..`UINTEGER` | `json.Number` | `number` | Exact within 32-bit bounds. |
| `BOOLEAN` | `bool` | `boolean` | SQL `NULL` maps to `nil` (Go) / `null` (TS). |
| `VARCHAR` / `DATE` | `string` | `string` | UTF-8 text / `YYYY-MM-DD`. |
| `TIMESTAMP` / `TIMESTAMPTZ` | `string` | `string` | Normalized ISO-8601 UTC string (`YYYY-MM-DDTHH:MM:SS.ffffffZ`). |
| `BINARY` | `string` | `string` | Lowercase hexadecimal string. |
| `VARIANT` | `map[string]any` / `[]any` / `json.Number` / scalar | `object` / `unknown[]` / `number \| bigint` / scalar | TypeScript promotes nested `Variant` integers outside `Number.isSafeInteger` to `bigint`; Go preserves `json.Number`. |
