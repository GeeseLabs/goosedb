# goose Go SDK

Zero-dependency Go client (`github.com/GeeseLabs/GooseDB/sdks/go`, Go `1.22+`) for remote goose HTTP coordinators using only the standard library.

Set `GOOSE_CONNECT` and optional `GOOSE_TOKEN`; see [local module setup](../../docs/guide/embed/sdks.md):

```go
package main

import (
    "context"
    "fmt"
    "log"
    "os"

    "github.com/GeeseLabs/GooseDB/sdks/go"
)
func main() {
    db, err := goose.Connect(os.Getenv("GOOSE_CONNECT"), goose.WithToken(os.Getenv("GOOSE_TOKEN")))
    if err != nil { log.Fatal(err) }
    rows, err := db.Query(context.Background(), "SELECT r_name FROM sample.tpch.region WHERE r_regionkey = $key",
        goose.WithParams(map[string]any{"key": 1}))
    if err != nil { log.Fatal(err) }
    defer rows.Close()
    for rows.Next() { fmt.Println(rows.Row()["r_name"]) }
    if err := rows.Err(); err != nil { log.Fatal(err) }
}
```

- **Typed decoding**: `BIGINT`/`UINT64` decode to `int64`/`uint64`, `DECIMAL(...)` returns exact `string`, and other numbers preserve `json.Number`.
- **Errors**: a non-2xx response returns `*goose.Error` (`StatusCode`, `Code`, `Message`, `Retryable`); use `errors.As` to inspect it. `REAL`/`DOUBLE` values, including `NaN` and `±Infinity`, decode to `json.Number`.
- **Jobs & cancellation**: `Submit` returns a `*Job` (`ID`, `State`, `Progress`, `Wait`, `Rows`, `Cancel`); `WithHTTPClient`/`WithWorkspace`/`WithHeaders`/`WithLimits` configure transport, per-job resource caps, UUID v4 `idempotency_key`, `X-Goose-Coordinator-Id` pinning, and `ctx` cancellation. A `ctx` that ends during `Submit` returns at once; the job is cancelled once the coordinator acknowledges it.

Run `go test ./...` (`cargo build --bin goose` at repo root enables live coordinator integration tests).
