# goose TypeScript SDK

Zero-dependency TypeScript client (`Node.js 24+`) for remote goose coordinators using native `fetch` and `JSON.rawJSON`.

Set `GOOSE_CONNECT` and optional `GOOSE_TOKEN` alongside `goose.ts`:

```ts
import { connect } from "./goose.ts";

const db = connect({
  endpoint: process.env.GOOSE_CONNECT ?? "http://127.0.0.1:8080",
  token: process.env.GOOSE_TOKEN,
});

const rows = await db.query(
  "SELECT r_name FROM sample.tpch.region WHERE r_regionkey = $key",
  { params: { key: 1 } },
);
for (const row of rows) {
  console.log(row.r_name);
}
```

- **Typed decoding**: `BIGINT`/`UINT64` decode to `bigint`; `DECIMAL(...)` preserves exact strings; `bigint` parameters serialize losslessly.
- **Errors**: a non-2xx response throws `GooseHttpError` (`status`, `code`, `detail`, `retryable`). Float columns decode `NaN` and `±Infinity` to numbers.
- **Hardened two-phase uploads**: `upload(data, format, options?)` automatically attaches `X-Content-SHA256` via WebCrypto for in-memory buffers (`Uint8Array`, `ArrayBuffer`, `string`, `Blob`) or accepts a caller-supplied `sha256` for streams, normalizes `"ndjson"` to `"jsonl"`, and verifies the `201 Created` `handle.sha256` receipt. `withUpload(...)` binds `idempotencyKey` (`upl-${handle.upload_id}`) and deletes the staged upload only after a confirmed terminal job state (`SUCCEEDED`, `FAILED`, `CANCELLED`) or definite non-retryable `4xx` pre-creation error.
- **Jobs, write origin & dry-run**: `query()` collects rows; `queryStream()` consumes live NDJSON; `validate(sql, opts?)` runs `dry_run: true` via `POST /api/v1/query`; `submit()` returns a `JobHandle` (`jobId`, `state`, `writeOrigin`, `ephemeral`, `record`, `progress(signal?)`, `wait(signal?)`, `result(signal?)`, `cancel()`) supporting `writeOrigin` (`"adhoc" | "override" | { managed: string }`), `ephemeral`, UUID idempotency, per-job `limits`, coordinator pinning, and `AbortSignal` cancellation.

Pass a signal to `submit(sql, {signal})` to request remote cancellation on abort. A separate signal passed only to `wait(signal)` stops that poll and leaves the job running. You can wait again or call `cancel()`. Failed jobs throw `GooseJobError` with `code` and `jobId`.

```sh
node --test
```

Build `cargo build --bin goose` at the repository root to enable the live coordinator test. See the [HTTP SDK Guide](../../docs/guide/embed/sdks.md).
