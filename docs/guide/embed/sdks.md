---
title: TypeScript & Go Clients
description: Connect to GooseDB HTTP coordinators from Node.js/TypeScript and Go with zero third-party dependencies, typed parameters, coordinator affinity, and remote cancellation.
---

# TypeScript & Go Clients

Zero-dependency HTTP clients (`sdks/typescript`, `sdks/go`) submit SQL to `/api/v1/jobs`, stream NDJSON rows, preserve coordinator affinity, and cancel on abort.

> [!NOTE]
> **Distribution status**: Both clients are currently shipped in-repository as source modules (`sdks/typescript/package.json` is marked `"private": true` and `sdks/go/go.mod` is not published as a standalone release tag yet). Import the TypeScript module directly from a local checkout or link the Go module via `go mod edit -replace`.

## TypeScript (Node.js 24+, local source import)

```ts
import {connect} from "./sdks/typescript/goose.ts";

const db = connect({
  endpoint: "https://goose.example.com",
  token: process.env.GOOSE_TOKEN,
  workspace: {defaults: {catalog: "sample.tpch"}},
});
const rows = await db.query("SELECT r_name FROM region WHERE r_regionkey = $key", {params: {key: 1}});
for (const row of rows) {
  console.log(row.r_name);
}
```

Use `query()` to collect rows, `queryStream()` (or `submit(sql, {resultMode: "stream"})`) to stream live NDJSON rows before full materialization, or `submit()` for a `JobHandle` (`jobId`, `state`, `progress(signal?)`, `wait(signal?)`, `result(signal?)`, `cancel()`). Pass `limits` to cap job resources. Aborting the signal in `submit(sql, {signal})` requests remote cancellation. A separate signal passed to `wait(signal)` stops only that wait.

HTTP failures throw `GooseHttpError` and failed jobs throw `GooseJobError`; both expose `code`, `hint`, `suggestions`, and `nextAction` when returned by the coordinator (`GooseJobError` also includes `jobId`). `BIGINT`/`UINT64` decode to `bigint` and decimals keep exact text. Nested `Variant` integers outside the safe JavaScript integer range decode to `bigint`. `Uint8Array` and `Date` parameters encode as typed `BINARY` and `TIMESTAMPTZ` objects (explicit `{type, value}` `TypedParam` objects are also supported); raw JavaScript numeric parameters must be finite.

## Go (Go 1.22+, local `replace` module)

Point Go at a local checkout of `sdks/go` with `go mod edit -replace github.com/GeeseLabs/GooseDB/sdks/go=/path/to/GooseDB/sdks/go && go get github.com/GeeseLabs/GooseDB/sdks/go`:

```go
import (
    "context"
    "fmt"
    "os"
    goose "github.com/GeeseLabs/GooseDB/sdks/go"
)
func regions(ctx context.Context) error {
    db, err := goose.Connect("https://goose.example.com", goose.WithToken(os.Getenv("GOOSE_TOKEN")))
    if err != nil { return err }
    rows, err := db.Query(ctx, "SELECT r_name FROM sample.tpch.region WHERE r_regionkey = $key", goose.WithParams(map[string]any{"key": 1}))
    if err != nil { return err }
    defer rows.Close()
    for rows.Next() { fmt.Println(rows.Row()["r_name"]) }
    return rows.Err()
}
```

`Submit` returns a `*Job` (`ID`, `State`, `Progress`, `Wait`, `Rows`, `Cancel`), and `QueryStream` (or `WithResultMode("stream")`) consumes live NDJSON streams without waiting for full materialization first. Cancelling `ctx` cancels the remote job, `WithHTTPClient` customizes TLS and timeouts, 64-bit integers map to `int64`/`uint64`, and decimals return strings.

`[]byte`, `float32`/`float64` (including `NaN`/`Inf`), and `time.Time` parameters encode as typed parameter objects (`BINARY`, `FLOAT`/`DOUBLE`, `TIMESTAMPTZ`) so their SQL types are preserved; unsupported Go parameter types return an explicit error. For exact decimal parameters, pass `json.Number("12345678901234567890.1234")` and use `CAST($amount AS DECIMAL(24,4))` in SQL. Use `errors.As` with `*goose.Error` or `*goose.JobError` to inspect `Code`, `Hint`, `Suggestions`, and `NextAction`.

Both clients return timestamp strings with a `T` separator and preserve microseconds. GooseDB stores both `TIMESTAMP` and `TIMESTAMPTZ` in UTC. The clients append `Z` when the coordinator omits the offset.

## Execution mode and progress

A query inherits its workspace execution mode (`"auto"`, `"interactive"`, or `"batch"`). Override it for a single submission with `{stageExecutionMode: "interactive"}` in TypeScript or `goose.WithStageExecutionMode("batch")` in Go.

Waiting uses the coordinator's bounded long poll, while explicit progress calls return the latest snapshot immediately. For remote Python sessions and `Job` timing properties, see [Python (`pygoose`)](./python.md).
