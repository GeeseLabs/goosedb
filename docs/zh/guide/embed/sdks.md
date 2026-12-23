---
title: TypeScript 与 Go 客户端
description: 使用零第三方依赖的 TypeScript 与 Go 远程 HTTP 客户端连接 GooseDB Coordinator 集群、流式读取 NDJSON 结果并保持精确 SQL 类型映射。
---

# TypeScript 与 Go 客户端

GooseDB 在源码仓库中提供零第三方运行时依赖的 TypeScript（`sdks/typescript`）与 Go（`sdks/go`）远程 HTTP 客户端。两者均面向 Coordinator 的 `/api/v1/jobs` 接口构建，支持参数化 SQL、流式 NDJSON 行解码、自动 UUID 幂等键、Coordinator 会话亲和性（`X-Goose-Coordinator-Id`）以及中断信号联动远端取消。

> [!NOTE]
> **当前分发形态**：在 `v1.0` 正式包发布前，TypeScript 与 Go 客户端作为源码模块随仓库分发（`sdks/typescript/package.json` 标记为 `"private": true`）。你也可以不引入任何 SDK，直接使用下方原始 `curl` 访问 HTTP API。

## 原始 HTTP / `curl`（零依赖）

任何支持 HTTP/1.1 的语言或脚本都可以直接调用同步 `/api/v1/query` 或异步 `/api/v1/jobs`：

```sh
# 1. 同步查询，返回内联 JSON 结果集
curl -fsS http://127.0.0.1:8080/api/v1/query \
  -H "Authorization: Bearer $GOOSE_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"sql": "SELECT r_name FROM sample.tpch.region WHERE r_regionkey = $key", "params": {"key": 1}}'

# 2. 异步作业 + 实时 NDJSON 流式拉取（Schema 置于 X-Goose-Schema 响应头）
job_id=$(curl -fsS http://127.0.0.1:8080/api/v1/jobs \
  -H "Authorization: Bearer $GOOSE_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"sql": "SELECT r_regionkey, r_name FROM sample.tpch.region ORDER BY 1", "result_mode": "stream"}' | jq -r '.job_id')
curl -fsS -H "Authorization: Bearer $GOOSE_TOKEN" -H 'Accept: application/x-ndjson' \
  "http://127.0.0.1:8080/api/v1/jobs/$job_id/results?wait_ms=15000"
```

## TypeScript 客户端（`sdks/typescript`，Node.js 24+）

TypeScript 客户端基于 `Node.js 24+` 原生 `fetch` 与 `JSON.rawJSON` 实现，无任何外部 npm 运行时依赖。使用 `db.query(...)` 一次性收集结果数组，或通过 `db.submit(...)` 获取异步 `JobHandle` 并流式遍历 `job.result()`：

```ts
import { connect, GooseHttpError } from "./sdks/typescript/goose.ts";

const db = connect({
  endpoint: process.env.GOOSE_CONNECT ?? "http://127.0.0.1:8080",
  token: process.env.GOOSE_TOKEN ?? "goose-dev-token",
  workspace: { defaults: { catalog: "sample.tpch" } },
});

const controller = new AbortController();

try {
  const job = await db.submit(
    "SELECT r_regionkey, r_name FROM region WHERE r_regionkey >= $min_key ORDER BY 1",
    {
      params: { min_key: 1n }, // bigint 参数通过 JSON.rawJSON 无损序列化
      signal: controller.signal,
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

- **异步作业与实时流式读取**：`db.submit(sql, options)` 返回 `JobHandle`，提供 `jobId`、`state`、`progress(signal?)`、`wait(signal?)`、`result(signal?)` 与 `cancel()`；`db.queryStream(...)` 或 `{ resultMode: "stream" }` 支持在作业执行过程中实时消费 NDJSON 流。`Uint8Array` 与 `Date` 参数自动编码为 `BINARY` / `TIMESTAMPTZ` 带类型参数对象，且 `GooseHttpError` / `GooseJobError` 均透传 `hint`、`suggestions` 与 `nextAction`。
- **中断即取消**：传入 `AbortSignal` 后，一旦触发 `abort()`（包括在 `submit()` 尚未收到响应期间触发），客户端会立即拒绝 Promise 并在拿到作业 ID 后自动向 Coordinator 发送远端取消请求。

## Go 客户端（`github.com/GeeseLabs/GooseDB/sdks/go`，Go 1.22+）

Go 客户端要求 **`Go 1.22+`**，仅依赖 Go 标准库（`net/http`、`encoding/json` 等），可直接从仓库拉取：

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

	rows, err := db.Query(
		ctx,
		"SELECT r_regionkey, r_name FROM region WHERE r_regionkey = $key",
		goose.WithParams(map[string]any{"key": 1}),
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

- **异步作业、实时流式读取与类型安全参数**：`db.Submit(ctx, sql, ...)` 返回 `*goose.Job`（支持 `ID()`、`State()`、`Progress(ctx)`、`Wait(ctx)`、`Rows(ctx)` 与 `Cancel(ctx)`）；`db.QueryStream(ctx, sql, ...)` 或 `goose.WithResultMode("stream")` 支持实时消费 NDJSON 流。`[]byte`、`float32`/`float64`、`time.Time` 自动编码为带类型参数对象（不支持的 Go 类型直接返回错误），且 `*goose.Error` / `*goose.JobError` 均透传 `Hint`、`Suggestions` 与 `NextAction`。可通过 `goose.WithHTTPClient(...)` 自定义 TLS 证书池与连接池参数，通过 `goose.WithHeaders(...)` 注入额外请求头。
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

调用 `wait()` / `Wait(ctx)` 时，客户端利用 Coordinator 的有界长轮询（`?wait_ms=...`）避免高频空转请求；显式调用 `progress()` / `Progress(ctx)` 则立即返回当前最新执行快照。完整的 `/api/v1/jobs` 报文规范请参阅 [HTTP API 与控制台参考 (EN)](../../../reference/api/protocols-and-console.md) 与 [Coordinator 与 Worker 集群](../cluster/coordinator-and-workers.md)。
