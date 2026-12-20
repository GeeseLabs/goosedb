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

Use `query()` to collect rows or `submit()` for a `JobHandle` (`jobId`, `state`, `progress(signal?)`, `wait(signal?)`, `result(signal?)`, `cancel()`). Pass `AbortSignal` to cancel remotely and `limits` to cap job resources; `GooseHttpError` exposes `status`, `code`, `detail`, and `retryable`. `BIGINT`/`UINT64` decode to `bigint` and decimals keep exact text. Nested `Variant` integers outside the safe JavaScript integer range decode to `bigint`. Parameters must contain finite numbers.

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

`Submit` returns a `*Job` (`ID`, `State`, `Progress`, `Wait`, `Rows`, `Cancel`). Cancelling `ctx` cancels the remote job, `WithHTTPClient` customizes TLS and timeouts, 64-bit integers map to `int64`/`uint64`, and decimals return strings.

## Execution mode and progress

A query inherits its workspace execution mode (`"auto"`, `"interactive"`, or `"batch"`). Override it for a single submission with `{stageExecutionMode: "interactive"}` in TypeScript or `goose.WithStageExecutionMode("batch")` in Go.

Waiting uses the coordinator's bounded long poll, while explicit progress calls return the latest snapshot immediately. For remote Python sessions and `Job` timing properties, see [Python (`pygoose`)](./python.md).
