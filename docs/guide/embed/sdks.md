---
title: HTTP, TypeScript & Go Clients
description: Connect to GooseDB HTTP coordinators with curl, Node.js/TypeScript, and Go using zero third-party dependencies, verified two-phase uploads, idempotency keys, write-origin governance, and synchronous /api/v1/query.
---

# HTTP (`curl`), TypeScript & Go Clients

Query any `goose serve` coordinator over HTTP/1.1 with `curl` or with the zero-dependency TypeScript (`sdks/typescript`) and Go (`sdks/go`) clients. Both SDKs target the stateless `/api/v1` control plane with typed NDJSON decoding, SHA-256 verified two-phase uploads, deterministic idempotency keys, and write-origin governance.

> [!NOTE]
> **SDK distribution status**: The TypeScript and Go clients are shipped in-repository as source modules (`sdks/typescript/package.json` is marked `"private": true`). Import the TypeScript module from a checkout or fetch the Go module with `go get` or a local `replace` directive.

## Raw HTTP (`curl`)

Use `POST /api/v1/query` for synchronous queries and zero-execution dry-runs (`dry_run: true`). By default, `/api/v1/query` waits up to the effective query timeout and returns `200` with inline JSON rows up to 1 MiB. Supply an explicit `wait_ms` for short-poll `202` handoff, or use `POST /api/v1/jobs` for detached async jobs and live NDJSON streaming.

```sh
# 1. Synchronous query with typed parameters, idempotency_key, and write_origin
curl -fsS http://127.0.0.1:8080/api/v1/query \
  -H 'Content-Type: application/json' \
  -H "Authorization: Bearer $GOOSE_TOKEN" \
  -d '{
    "sql": "SELECT r_name FROM sample.tpch.region WHERE r_regionkey = $key",
    "params": {"key": 1},
    "idempotency_key": "region-lookup-1",
    "write_origin": "adhoc"
  }'

# 2. Zero-execution dry-run validation via POST /api/v1/query
curl -fsS http://127.0.0.1:8080/api/v1/query \
  -H 'Content-Type: application/json' \
  -H "Authorization: Bearer $GOOSE_TOKEN" \
  -d '{"sql": "SELECT r_name FROM sample.tpch.region", "dry_run": true, "write_origin": {"managed": "gooseflow"}}'

# 3. Hardened two-phase upload with X-Content-SHA256 verification and terminal-only cleanup
digest=$(sha256sum data.csv | awk '{print $1}')
upload=$(curl -fsS -X POST 'http://127.0.0.1:8080/api/v1/uploads?format=csv' \
  -H "Authorization: Bearer $GOOSE_TOKEN" \
  -H 'Content-Type: application/octet-stream' \
  -H "X-Content-SHA256: $digest" \
  --data-binary @data.csv)
upload_id=$(printf '%s' "$upload" | jq -r '.upload_id')
coord_id=$(printf '%s' "$upload" | jq -r '.coordinator_id')
server_sha=$(printf '%s' "$upload" | jq -r '.sha256')
test "$server_sha" = "$digest"

curl -fsS http://127.0.0.1:8080/api/v1/query \
  -H 'Content-Type: application/json' \
  -H "Authorization: Bearer $GOOSE_TOKEN" \
  -H "X-Goose-Coordinator-Id: $coord_id" \
  -d "{\"sql\":\"SELECT count(*) AS n FROM raw\",\"inputs\":{\"raw\":\"upload:$upload_id\"},\"idempotency_key\":\"upl-$upload_id\"}"

# Delete the staged upload only after a confirmed terminal state or definite 4xx rejection
curl -fsS -X DELETE "http://127.0.0.1:8080/api/v1/uploads/$upload_id" \
  -H "Authorization: Bearer $GOOSE_TOKEN" \
  -H "X-Goose-Coordinator-Id: $coord_id"

# 4. Async job with live NDJSON stream (omit Authorization on unauthenticated loopback)
job_id=$(curl -fsS http://127.0.0.1:8080/api/v1/jobs \
  -H 'Content-Type: application/json' \
  -d '{"sql":"SELECT r_name FROM sample.tpch.region ORDER BY 1","result_mode":"stream"}' | jq -r '.job_id')
curl -fsS -H 'Accept: application/x-ndjson' "http://127.0.0.1:8080/api/v1/jobs/$job_id/results?wait_ms=15000"
```

## TypeScript (Node.js 24+, local source import)

The TypeScript client uses native `fetch`, WebCrypto `crypto.subtle`, and `JSON.rawJSON` with zero runtime dependencies.

```ts
import {connect} from "./sdks/typescript/goose.ts";

const db = connect({
  endpoint: "https://goose.example.com",
  token: process.env.GOOSE_TOKEN,
  workspace: {defaults: {catalog: "sample.tpch"}},
});

// Dry-run validation via POST /api/v1/query (dry_run: true)
const plan = await db.validate("SELECT r_name FROM region WHERE r_regionkey = $key", {
  params: {key: 1},
  writeOrigin: {managed: "gooseflow"},
});
console.log(plan.read_only, plan.schema);

// Parameterized query with explicit idempotencyKey and writeOrigin
const rows = await db.query("SELECT r_name FROM region WHERE r_regionkey = $key", {
  params: {key: 1},
  idempotencyKey: "region-lookup-1",
  writeOrigin: "adhoc",
  ephemeral: true,
});
for (const row of rows) {
  console.log(row.r_name);
}

// Two-phase upload: auto-hashes X-Content-SHA256, verifies receipt, cleans up only on terminal state
const handle = await db.upload("id\n1\n2\n", "csv");
const counts = await db.withUpload(handle, "raw", "SELECT count(*) AS n FROM raw", {
  writeOrigin: "adhoc",
});
console.log(counts);
```

- **Uploads & terminal-only cleanup**: `upload(data, format, options?)` automatically computes `X-Content-SHA256` for in-memory buffers (`Uint8Array`, `ArrayBuffer`, `string`, `Blob`) or accepts an explicit `sha256` option for `AsyncIterable` streams. It normalizes `"ndjson"` to `"jsonl"` and verifies the coordinator's `201 Created` `handle.sha256` receipt. `withUpload(...)` binds a deterministic `idempotencyKey` (`upl-${handle.upload_id}`) and calls `DELETE /api/v1/uploads/{id}` only after a confirmed terminal state (`SUCCEEDED`, `FAILED`, `CANCELLED`) or a definite non-retryable `4xx` pre-creation error; network drops, `5xx`, `408`/`429`, and `AbortSignal` timeouts preserve the staged upload for deterministic retry.
- **Jobs, write origin & cancellation**: Use `query()` to collect rows, `queryStream()` for live NDJSON streams, `validate()` for `POST /api/v1/query` dry-runs, or `submit()` for a `JobHandle` (`jobId`, `state`, `writeOrigin`, `ephemeral`, `record`, `progress(signal?)`, `wait(signal?)`, `result(signal?)`, `cancel()`). Pass `writeOrigin` (`"adhoc" | "override" | { managed: string }`), `ephemeral`, `idempotencyKey`, and `limits` on `QueryOptions`. Aborting the signal in `submit(sql, {signal})` requests remote cancellation; a separate signal passed to `wait(signal)` stops only that wait.
- **Types & diagnostics**: HTTP failures throw `GooseHttpError` and failed jobs throw `GooseJobError`. Both expose `code`, `hint`, `suggestions`, and `nextAction` when returned by the coordinator. `BIGINT` and `UINT64` decode to `bigint`, decimals keep exact text, and nested `Variant` integers outside safe JavaScript integer bounds promote to `bigint`. `Uint8Array` and `Date` parameters encode as typed `BINARY` and `TIMESTAMPTZ` values; raw numeric parameters must be finite.

## Go (Go 1.22+)

The Go client uses only the standard library (`net/http`, `crypto/sha256`, `encoding/json`) with zero external module dependencies. Fetch the module directly from GitHub or point Go at a local checkout:

```sh
go get github.com/GeeseLabs/GooseDB/sdks/go@main
# Or for a local checkout:
# go mod edit -replace github.com/GeeseLabs/GooseDB/sdks/go=/path/to/GooseDB/sdks/go
```

```go
package main

import (
	"context"
	"fmt"
	"os"
	"strings"

	goose "github.com/GeeseLabs/GooseDB/sdks/go"
)

func run(ctx context.Context) error {
	db, err := goose.Connect("https://goose.example.com", goose.WithToken(os.Getenv("GOOSE_TOKEN")))
	if err != nil {
		return err
	}

	// Dry-run validation via POST /api/v1/query (dry_run: true)
	preview, err := db.DryRun(ctx,
		"SELECT r_name FROM sample.tpch.region WHERE r_regionkey = $key",
		goose.WithParams(map[string]any{"key": 1}),
		goose.WithWriteOrigin(goose.ManagedOrigin("gooseflow")),
	)
	if err != nil {
		return err
	}
	fmt.Println("read_only:", preview.ReadOnly, "columns:", len(preview.Schema))

	// Two-phase upload with automatic X-Content-SHA256 verification and terminal-only cleanup
	handle, err := db.Upload(ctx, strings.NewReader("id\n1\n2\n"), goose.CSV)
	if err != nil {
		return err
	}
	counts, err := db.RunWithUpload(ctx, handle, "raw", "SELECT count(*) AS n FROM raw",
		goose.WithWriteOrigin(goose.AdhocOrigin()),
	)
	if err != nil {
		return err
	}
	fmt.Println("uploaded rows:", counts[0]["n"])

	rows, err := db.Query(ctx,
		"SELECT r_name FROM sample.tpch.region WHERE r_regionkey = $key",
		goose.WithParams(map[string]any{"key": 1}),
		goose.WithIdempotencyKey("region-lookup-1"),
		goose.WithEphemeral(true),
	)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		fmt.Println(rows.Row()["r_name"])
	}
	return rows.Err()
}
```

- **Uploads & terminal-only cleanup**: `Upload(ctx, reader, format, opts...)` automatically computes `X-Content-SHA256` for seekable readers (`*bytes.Reader`, `*strings.Reader`, `*os.File`, `io.ReadSeeker`) and `*bytes.Buffer`, accepts `WithUploadSHA256(hex)` for arbitrary streams, normalizes `NDJSON` to `jsonl`, and verifies `UploadHandle.SHA256`. `RunWithUpload(ctx, handle, alias, sql, opts...)` attaches `upl-<upload_id>` as the default idempotency key and releases the upload only after a confirmed terminal job state (`SUCCEEDED`, `FAILED`, `CANCELLED`) or definite non-retryable `4xx` pre-creation error; unknown transport errors and context deadlines preserve the upload for retry.
- **Jobs, write origin & dry-run**: `Submit` returns a `*Job` (`ID`, `State`, `WriteOrigin`, `Ephemeral`, `Record`, `Progress`, `Wait`, `Rows`, `Cancel`), `DryRun` plans queries via `POST /api/v1/query`, and `QueryStream` consumes live NDJSON streams. Configure writer authority with `WithWriteOrigin` (`AdhocOrigin()`, `ManagedOrigin(owner)`, `OverrideOrigin()`) and helper isolation with `WithEphemeral(true)`. Cancelling `ctx` cancels the remote job, and `WithHTTPClient` customizes TLS and timeouts.
- **Types & diagnostics**: 64-bit integers map to `int64`/`uint64` and decimals return exact strings. `[]byte`, `float32`/`float64` (including `NaN` and `Inf`), and `time.Time` parameters encode as typed objects (`BINARY`, `FLOAT32`/`DOUBLE`, `TIMESTAMPTZ`), while unsupported Go types return an error. Pass `json.Number("12345678901234567890.1234")` with `CAST($amount AS DECIMAL(24,4))` for exact decimal parameters. Use `errors.As` with `*goose.Error` or `*goose.JobError` to inspect `Code`, `Hint`, `Suggestions`, and `NextAction`.

Both clients return timestamp strings with a `T` separator and preserve microseconds. GooseDB stores both `TIMESTAMP` and `TIMESTAMPTZ` in UTC, and both clients append `Z` when the coordinator omits the offset.

## Execution mode and progress

A query inherits its workspace execution mode (`"auto"`, `"interactive"`, or `"batch"`). Override it for a single submission with `{stageExecutionMode: "interactive"}` in TypeScript or `goose.WithStageExecutionMode("batch")` in Go.

Waiting uses the coordinator's bounded long poll, while explicit progress calls return the latest snapshot immediately. For exact function and type signatures, see [Go & TypeScript SDKs Reference](../../reference/clients/sdks.md); for remote Python sessions and `Job` timing properties, see [Python (`pygoose`)](./python.md).
