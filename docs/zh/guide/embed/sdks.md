---
title: HTTP、TypeScript 与 Go 客户端
description: 使用零第三方依赖的 curl、TypeScript 与 Go 客户端连接 GooseDB 无状态 HTTP 控制面，支持 SHA-256 校验两阶段上传、幂等键、write_origin 写入来源治理与同步 /api/v1/query。
---

# HTTP（`curl`）、TypeScript 与 Go 客户端

通过原始 `curl` 或零第三方运行时依赖的 TypeScript（`sdks/typescript`）与 Go（`sdks/go`）客户端，可直接访问任意 `goose serve` Coordinator 的无状态 `/api/v1` 控制面。两个 SDK 均支持参数化 SQL、类型保真 NDJSON 流式解码、带 `X-Content-SHA256` 校验的两阶段上传、确定性幂等键与 `write_origin` 写入来源治理。

> [!NOTE]
> **当前分发形态**：TypeScript 与 Go 客户端作为源码模块随仓库分发（`sdks/typescript/package.json` 标记为 `"private": true`）。你也可以不引入任何 SDK，直接使用下方原始 `curl` 访问 HTTP API。

## 原始 HTTP / `curl`（零依赖）

使用 `POST /api/v1/query` 执行同步查询或零执行规划校验（`dry_run: true`）。省略 `wait_ms` 时，`/api/v1/query` 默认等待至有效查询超时并返回 `200` 及 1 MiB 以内的内联 JSON 行；指定较短 `wait_ms` 可触发 `202` 异步轮询交接，而 `POST /api/v1/jobs` 面向独立异步作业与实时 NDJSON 流式拉取。

```sh
# 1. 同步查询：携带参数绑定、idempotency_key 与 write_origin
curl -fsS http://127.0.0.1:8080/api/v1/query \
  -H "Authorization: Bearer $GOOSE_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "sql": "SELECT r_name FROM sample.tpch.region WHERE r_regionkey = $key",
    "params": {"key": 1},
    "idempotency_key": "region-lookup-1",
    "write_origin": "adhoc"
  }'

# 2. 零执行干跑校验（POST /api/v1/query + dry_run: true）
curl -fsS http://127.0.0.1:8080/api/v1/query \
  -H "Authorization: Bearer $GOOSE_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"sql": "SELECT r_name FROM sample.tpch.region", "dry_run": true, "write_origin": {"managed": "gooseflow"}}'

# 3. 两阶段上传：附加 X-Content-SHA256 校验，仅在终态后释放暂存文件
digest=$(sha256sum data.csv | awk '{print $1}')
upload=$(curl -fsS -X POST 'http://127.0.0.1:8080/api/v1/uploads?format=csv' \
  -H "Authorization: Bearer $GOOSE_TOKEN" \
  -H "Content-Type: application/octet-stream" \
  -H "X-Content-SHA256: $digest" \
  --data-binary @data.csv)
upload_id=$(printf '%s' "$upload" | jq -r '.upload_id')
coord_id=$(printf '%s' "$upload" | jq -r '.coordinator_id')
server_sha=$(printf '%s' "$upload" | jq -r '.sha256')
test "$server_sha" = "$digest"

curl -fsS http://127.0.0.1:8080/api/v1/query \
  -H "Authorization: Bearer $GOOSE_TOKEN" \
  -H "Content-Type: application/json" \
  -H "X-Goose-Coordinator-Id: $coord_id" \
  -d "{\"sql\":\"SELECT count(*) AS n FROM raw\",\"inputs\":{\"raw\":\"upload:$upload_id\"},\"idempotency_key\":\"upl-$upload_id\"}"

# 仅在作业确认进入终态或明确的 4xx 预创建拒绝后删除暂存上传
curl -fsS -X DELETE "http://127.0.0.1:8080/api/v1/uploads/$upload_id" \
  -H "Authorization: Bearer $GOOSE_TOKEN" \
  -H "X-Goose-Coordinator-Id: $coord_id"

# 4. 异步作业 + 实时 NDJSON 流式拉取（Schema 置于 X-Goose-Schema 响应头）
job_id=$(curl -fsS http://127.0.0.1:8080/api/v1/jobs \
  -H "Authorization: Bearer $GOOSE_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"sql": "SELECT r_regionkey, r_name FROM sample.tpch.region ORDER BY 1", "result_mode": "stream"}' | jq -r '.job_id')
curl -fsS -H "Authorization: Bearer $GOOSE_TOKEN" -H 'Accept: application/x-ndjson' \
  "http://127.0.0.1:8080/api/v1/jobs/$job_id/results?wait_ms=15000"
```

## TypeScript 客户端（`sdks/typescript`，Node.js 24+）

TypeScript 客户端基于 `Node.js 24+` 原生 `fetch`、WebCrypto `crypto.subtle` 与 `JSON.rawJSON` 实现，无任何外部 npm 运行时依赖。

```ts
import { connect, GooseHttpError } from "./sdks/typescript/goose.ts";

const db = connect({
  endpoint: process.env.GOOSE_CONNECT ?? "http://127.0.0.1:8080",
  token: process.env.GOOSE_TOKEN ?? "goose-dev-token",
  workspace: { defaults: { catalog: "sample.tpch" } },
});

const controller = new AbortController();

try {
  // 通过 POST /api/v1/query 执行干跑校验与计划预览
  const plan = await db.validate(
    "SELECT r_regionkey, r_name FROM region WHERE r_regionkey >= $min_key ORDER BY 1",
    { params: { min_key: 1n }, writeOrigin: { managed: "gooseflow" } },
  );
  console.log("read_only:", plan.read_only, "schema:", plan.schema);

  // 两阶段上传：自动计算 X-Content-SHA256、校验回执并在终态后安全清理
  const handle = await db.upload("id\n1\n2\n", "csv");
  const counts = await db.withUpload(handle, "raw", "SELECT count(*) AS n FROM raw", {
    writeOrigin: "adhoc",
  });
  console.log("uploaded count:", counts);

  const job = await db.submit(
    "SELECT r_regionkey, r_name FROM region WHERE r_regionkey >= $min_key ORDER BY 1",
    {
      params: { min_key: 1n }, // bigint 参数通过 JSON.rawJSON 无损序列化
      signal: controller.signal,
      idempotencyKey: "region-scan-1",
      writeOrigin: "adhoc",
      ephemeral: true,
      stageExecutionMode: "interactive",
      limits: { timeoutMs: 15_000 },
    },
  );
  for await (const row of job.result(controller.signal)) {
    console.log(row.r_regionkey, row.r_name);
  }
} catch (err) {
  if (err instanceof GooseHttpError) {
    console.error(`HTTP ${err.status} [${err.code ?? "unknown"}] retryable=${err.retryable}: ${err.detail}`);
  }
}
```

- **加固两阶段上传与终态清理**：`db.upload(data, format, options?)` 对内存缓冲（`Uint8Array`、`ArrayBuffer`、`string`、`Blob`）自动通过 WebCrypto 计算 `X-Content-SHA256`，对 `AsyncIterable` 流支持调用方传入 `sha256` 摘要，并将 `"ndjson"` 规范化为 `"jsonl"` 且校验 `201 Created` 响应中的 `handle.sha256`。`db.withUpload(...)` 自动绑定确定性幂等键 `upl-${handle.upload_id}`，仅在作业确认达到终态（`SUCCEEDED`、`FAILED`、`CANCELLED`）或收到明确的不可重试 `4xx` 预创建拒绝时调用 `DELETE /api/v1/uploads/{id}`；遇到网络抖动、`5xx`、`408`/`429` 或 `AbortSignal` 超时将保留暂存上传以确保重试完全确定。
- **异步作业、写入来源与干跑校验**：`db.validate(sql, opts?)` 调用 `POST /api/v1/query`（`dry_run: true`）；`db.submit(sql, options)` 返回 `JobHandle`，暴露 `jobId`、`state`、`writeOrigin`、`ephemeral`、`record`、`progress(signal?)`、`wait(signal?)`、`result(signal?)` 与 `cancel()`；`db.queryStream(...)` 或 `{ resultMode: "stream" }` 支持实时消费 NDJSON 流。`QueryOptions` 支持 `writeOrigin`（`"adhoc" | "override" | { managed: string }`）、`ephemeral` 与 `idempotencyKey`。`Uint8Array` 与 `Date` 参数自动编码为 `BINARY` / `TIMESTAMPTZ` 带类型参数对象，且 `GooseHttpError` / `GooseJobError` 均透传 `hint`、`suggestions` 与 `nextAction`。
- **中断即取消**：传入 `AbortSignal` 后，一旦触发 `abort()`（包括在 `submit()` 尚未收到响应期间触发），客户端会立即拒绝 Promise 并在拿到作业 ID 后自动向 Coordinator 发送远端取消请求。

## Go 客户端（`github.com/GeeseLabs/GooseDB/sdks/go`，Go 1.22+）

Go 客户端要求 **`Go 1.22+`**，仅依赖 Go 标准库（`net/http`、`crypto/sha256`、`encoding/json` 等），无任何外部模块依赖，可直接从仓库拉取：

```sh
go get github.com/GeeseLabs/GooseDB/sdks/go@main
```

使用 `goose.Connect` 建立客户端，并通过 `context.Context` 控制超时与远端作业取消：

```go
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	goose "github.com/GeeseLabs/GooseDB/sdks/go"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	db, err := goose.Connect(
		"http://127.0.0.1:8080",
		goose.WithToken(os.Getenv("GOOSE_TOKEN")),
		goose.WithWorkspace(map[string]any{"defaults": map[string]any{"catalog": "sample.tpch"}}),
	)
	if err != nil {
		log.Fatal(err)
	}

	// 干跑校验（POST /api/v1/query + dry_run: true）
	preview, err := db.DryRun(
		ctx,
		"SELECT r_regionkey, r_name FROM region WHERE r_regionkey = $key",
		goose.WithParams(map[string]any{"key": 1}),
		goose.WithWriteOrigin(goose.ManagedOrigin("gooseflow")),
	)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("dry_run read_only=%v columns=%d\n", preview.ReadOnly, len(preview.Schema))

	// 两阶段上传：自动计算 X-Content-SHA256、校验回执并仅在终态后释放上传
	handle, err := db.Upload(ctx, strings.NewReader("id\n1\n2\n"), goose.CSV)
	if err != nil {
		log.Fatal(err)
	}
	counts, err := db.RunWithUpload(
		ctx,
		handle,
		"raw",
		"SELECT count(*) AS n FROM raw",
		goose.WithWriteOrigin(goose.AdhocOrigin()),
	)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("uploaded count=%v\n", counts[0]["n"])

	rows, err := db.Query(
		ctx,
		"SELECT r_regionkey, r_name FROM region WHERE r_regionkey = $key",
		goose.WithParams(map[string]any{"key": 1}),
		goose.WithIdempotencyKey("region-lookup-1"),
		goose.WithEphemeral(true),
		goose.WithStageExecutionMode("interactive"),
	)
	if err != nil {
		var apiErr *goose.Error
		if errors.As(err, &apiErr) {
			log.Fatalf("HTTP %d [%s]: %s", apiErr.StatusCode, apiErr.Code, apiErr.Message)
		}
		log.Fatal(err)
	}
	defer rows.Close()

	for rows.Next() {
		row := rows.Row()
		fmt.Printf("key=%T(%v) name=%v\n", row["r_regionkey"], row["r_regionkey"], row["r_name"])
	}
	if err := rows.Err(); err != nil {
		log.Fatal(err)
	}
}
```

- **加固两阶段上传与终态清理**：`db.Upload(ctx, reader, format, opts...)` 对可寻址读取器（`*bytes.Reader`、`*strings.Reader`、`*os.File`、`io.ReadSeeker`）与 `*bytes.Buffer` 自动计算 `X-Content-SHA256`，对任意流支持 `goose.WithUploadSHA256(hex)`，将 `goose.NDJSON` 规范化为 `jsonl` 并校验 `UploadHandle.SHA256`。`db.RunWithUpload(ctx, handle, alias, sql, opts...)` 默认绑定 `upl-<upload_id>` 幂等键，仅在确认终态（`SUCCEEDED`、`FAILED`、`CANCELLED`）或明确的不可重试 `4xx` 预创建拒绝后调用 `DeleteUpload`；传输错误与上下文超时会保留暂存上传以支持确定性重试。
- **异步作业、写入来源、干跑与类型安全参数**：`db.Submit(ctx, sql, ...)` 返回 `*goose.Job`（支持 `ID()`、`State()`、`WriteOrigin()`、`Ephemeral()`、`Record()`、`Progress(ctx)`、`Wait(ctx)`、`Rows(ctx)` 与 `Cancel(ctx)`）；`db.DryRun(ctx, sql, ...)` 通过 `POST /api/v1/query` 校验与规划查询；`db.QueryStream(ctx, sql, ...)` 或 `goose.WithResultMode("stream")` 支持实时消费 NDJSON 流。通过 `goose.WithWriteOrigin(...)`（`AdhocOrigin()`、`ManagedOrigin(owner)`、`OverrideOrigin()`）声明写入来源，通过 `goose.WithEphemeral(true)` 隔离临时辅助作业。`[]byte`、`float32`/`float64`、`time.Time` 自动编码为带类型参数对象（不支持的 Go 类型直接返回错误），且 `*goose.Error` / `*goose.JobError` 均透传 `Hint`、`Suggestions` 与 `NextAction`。可通过 `goose.WithHTTPClient(...)` 自定义 TLS 证书池与连接池参数，通过 `goose.WithHeaders(...)` 注入额外请求头。
- **上下文联动取消**：当传入 `Submit`、`Wait` 或 `Rows` 的 `ctx` 超时或取消时，客户端会自动使用独立清理超时向 Coordinator 发送 `DELETE /api/v1/jobs/<id>` 取消远端计算。

## SQL 类型映射规则

为避免 IEEE-754 双精度浮点数截断 64 位整数或高精度十进制数，两个客户端均结合响应 Schema 对 NDJSON 字段做无损类型还原（重名输出列会自动按 `_2`、`_3` 后缀去重）：

| GooseDB SQL 类型 | TypeScript 解码类型 | Go 解码类型（`map[string]any`） | 精度与边界说明 |
| --- | --- | --- | --- |
| `INT64` / `UINT64` | `bigint` | `int64` / `uint64` | 完整保留 64 位整数精度，绝不经由 `float64` 截断 |
| `DECIMAL(p, s)` | `string` | `string` | 原样保留十进制精确字面量文本 |
| `FLOAT32` / `FLOAT64` | `number` | `json.Number` | 非有限值 `NaN`、`Infinity`、`-Infinity` 在 TS 中还原为 `number`，在 Go 中保留为 `json.Number` |
| `INT8..INT32` / `UINT8..UINT32` | `number` | `json.Number` | 标准有界整数范围 |
| `BOOLEAN` | `boolean` | `bool` | SQL `NULL` 在两种语言中均映射为 `null` / `nil` |
| `UTF8` / `DATE` / `TIMESTAMP` | `string` | `string` | ISO-8601 或标准文本编码 |
| `VARIANT` | 对象 / 数组 / 原始值 | `map[string]any` / `[]any` / 原始值 | TS 中嵌套整数一旦超出 `Number.isSafeInteger` 范围会自动提升为 `bigint`；Go 中嵌套数字保留为 `json.Number` |

注意：向查询传递参数时，TypeScript 参数对象中的数值必须是有限数（不支持将 `NaN` 或 `Infinity` 作为 JSON 参数发送，可在 SQL 中使用显式类型转换表达）。

## 执行模式覆盖与长轮询机制

每条查询默认继承工作区配置的 `stage_execution_mode`。针对单次提交，可在 TypeScript 中传入 `{ stageExecutionMode: "interactive" | "batch" | "auto" }`，或在 Go 中传入 `goose.WithStageExecutionMode("batch")` 临时覆盖：

- **`interactive`**：低延迟流水线式 MPP 执行，适合交互探索与短查询。
- **`batch`**：按 Stage 物化中间结果，支持自适应查询执行（AQE）重规划与单分片故障重放。

调用 `wait()` / `Wait(ctx)` 时，客户端利用 Coordinator 的有界长轮询（`?wait_ms=...`）避免高频空转请求；显式调用 `progress()` / `Progress(ctx)` 则立即返回当前最新执行快照。完整的客户端方法签名请参阅 [Go 与 TypeScript SDK 参考 (EN)](/reference/clients/sdks)，`/api/v1/jobs` 报文规范请参阅 [HTTP API 与控制台参考 (EN)](/reference/api/protocols-and-console) 与 [Coordinator 与 Worker 集群](../cluster/coordinator-and-workers.md)。
