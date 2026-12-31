---
title: 幂等写入、外部调度与弹性成本控制
description: 基于 SHA-256 两阶段上传、持久化 idempotency_key、expected_version 乐观 CAS、单请求单 DML 原子性、扫描预算护栏与 --idle-exit 缩容构建防重试抖动的 Airflow、Dagster 与 K8s CronJob 流水线。
source: /guide/recipes/idempotent-pipelines
---

# 幂等写入、外部调度与弹性成本控制

Apache Airflow、Dagster 与 Kubernetes CronJob 等外部编排器在遇到瞬时 HTTP `503`、Pod 抢占驱逐或客户端连接超时后会自动重跑任务。缺乏端到端幂等与资源边界时，任务重试会导致重复追加数据、多语句脚本中断留下半成品脏状态、漏写分区过滤的大查询打爆对象存储账单，而空闲集群则会全天候空耗算力成本。

GooseDB 通过组合 SHA-256 校验两阶段上传、落盘至表快照的 `idempotency_key` 重放、`expected_version` 乐观比较交换（CAS）前置条件、单请求单 DML 原子性、`max_scan` 硬性配额以及基于 `--state-uri` 租约围栏的 `--idle-exit` 自动缩容至零，从协议层根除重复写入与空转开销（[术语表 (EN)](/reference/glossary)）。

## 架构拓扑

外部调度任务通过带哈希校验的上传句柄（经由 `--input` 或官方 SDK 上传方法）暂存批次文件，提交携带确定性幂等键与 CAS 版本断言的单 DML [作业（Job）](/reference/glossary)，并在空闲超时达到 `--idle-exit` 后让计算节点自动优雅退出。

<ArchDiagram id="recipe-idempotent-pipelines" />

| 生产故障或成本风险 | GooseDB 原语 | 可验证契约保证 |
| --- | --- | --- |
| **上传字节损坏或重试时暂存过早清理** | `POST /api/v1/uploads`（`X-Content-SHA256`）+ 终态 `DELETE` | 摘要不匹配直接返回 `422` 并丢弃脏数据；遇到 `5xx` 或超时保留 `upl_...` 供重试复用。 |
| **提交成功后响应丢失导致重复写入** | `--idempotency-key` / `JobRequest.idempotency_key` → `goose.idempotency_key` | 自动重放在途与 `SUCCEEDED` 作业，并在 Coordinator 重启后从 Iceberg 快照摘要识别已提交批次。 |
| **上游版本漂移与后台压实冲突** | `INSERT INTO ... WITH ('expected_version' = '...')` | 并发逻辑写入立即触发 `409 cas_conflict`；纯物理 `OPTIMIZE` 合并提交则自动无感快进。 |
| **多条写语句执行一半中断** | 单请求单 DML 原子门禁（`400 invalid_sql`） | 单次 HTTP 请求允许任意条只读查询或至多一条 DDL/DML 变更语句。 |
| **漏加过滤扫穿全桶或空闲集群空转** | `[limits]`（`max_scan`、`timeout`）+ `--idle-exit` 与 `--state-uri` | 超预算扫描以 `quota_exceeded` 确定性中止，`lease.json` 隔离旧实例，空闲节点缩容至 `$0`。 |

## 1. 用两阶段 SHA-256 校验上传（`--input` 与 SDK）推送批次数据

外部调度节点无需持有底层 S3 桶的直接写密钥，即可通过 CLI `--input`、Go / TypeScript SDK 上传辅助方法或原生 `POST /api/v1/uploads` 安全推送本地提取文件。

### CLI：`--input` 自动暂存

在 `goose` 上通过 `--input` 绑定本地 CSV、Parquet、JSONL 或 `.goose` 文件（指定 `-C` 时客户端自动走 `/api/v1/uploads` 附 SHA-256 校验暂存），再用单条幂等 `INSERT INTO` 写入远端表：

```sh
# 暂存本地 CSV 并过滤追加写入远端 Iceberg 表
goose -C prod \
  --input batch=./settlements_2026_12_28.csv \
  --write-origin managed:gooseflow \
  --idempotency-key settlements-csv-2026-12-28 \
  -c "INSERT INTO lake.billing.settlements BY NAME SELECT * FROM batch WHERE amount_cents > 0"

# 或暂存本地 Parquet 批次并附带确定性幂等键写入
goose -C prod \
  --input batch=./settlements_2026_12_28.parquet \
  --write-origin managed:gooseflow \
  --idempotency-key settlements-2026-12-28 \
  -c "INSERT INTO lake.billing.settlements BY NAME SELECT * FROM batch"
```

### Go 与 TypeScript SDK：`RunWithUpload` 与 `withUpload`

两款零依赖官方 SDK 均会自动计算 `X-Content-SHA256`、核对服务端 `201 Created` 返回的 `sha256` 回执、自动附带 `X-Goose-Coordinator-Id` 与默认幂等键 `upl-<upload_id>`，且**仅在确认作业进入终态**（`SUCCEEDED`、`FAILED`、`CANCELLED`）或收到明确不可重试的创建前 `4xx` 拒绝时才调用 `DELETE /api/v1/uploads/{id}`：

```go
package pipeline

import (
	"context"
	"os"

	goose "github.com/GeeseLabs/GooseDB/sdks/go"
)

func IngestSettlements(ctx context.Context, endpoint, token, parquetPath string) error {
	db, err := goose.Connect(endpoint, goose.WithToken(token))
	if err != nil {
		return err
	}
	f, err := os.Open(parquetPath)
	if err != nil {
		return err
	}
	defer f.Close()

	// 自动对可寻址 *os.File 计算 X-Content-SHA256 并校验服务端回执
	handle, err := db.Upload(ctx, f, goose.Parquet)
	if err != nil {
		return err
	}

	// 遇到 5xx / 网络闪断 / context 超时保留上传句柄供重试；仅在确认终态后释放
	_, err = db.RunWithUpload(
		ctx,
		handle,
		"staged_batch",
		`INSERT INTO lake.billing.settlements BY NAME
		 WITH ('commit.dag_run' = 'billing-2026-12-28')
		 SELECT * FROM staged_batch`,
		goose.WithWriteOrigin(goose.ManagedOrigin("gooseflow")),
		goose.WithIdempotencyKey("billing-settlements-2026-12-28"),
	)
	return err
}
```

```ts
import { readFile } from "node:fs/promises";
import { connect } from "./sdks/typescript/goose.ts";

const db = connect({
  endpoint: process.env.GOOSE_CONNECT!,
  token: process.env.GOOSE_TOKEN,
});

const payload = await readFile("./settlements_2026_12_28.parquet");
const handle = await db.upload(payload, "parquet");

await db.withUpload(
  handle,
  "staged_batch",
  `INSERT INTO lake.billing.settlements BY NAME
   WITH ('commit.dag_run' = 'billing-2026-12-28')
   SELECT * FROM staged_batch`,
  {
    writeOrigin: { managed: "gooseflow" },
    idempotencyKey: "billing-settlements-2026-12-28",
  },
);
```

### 原生 HTTP（`curl`）三阶段上传协议

在自定义 Airflow 或 Dagster HTTP Operator 中手写上传循环时，切勿在无条件 `finally` 分支中删除上传句柄——遇到 `5xx`、`408`、`429` 或连接断开时必须保留 `upl_...`，以便下一次重试直接幂等挂载：

```sh
file="./settlements_2026_12_28.parquet"
digest=$(sha256sum "$file" | awk '{print $1}')

# 1. 流式上传字节并附带 SHA-256 校验（字节损坏直接返回 422）
receipt=$(curl -fsS -X POST "$GOOSE_CONNECT/api/v1/uploads?format=parquet" \
  -H "Authorization: Bearer $GOOSE_TOKEN" \
  -H 'Content-Type: application/octet-stream' \
  -H "X-Content-SHA256: $digest" \
  --data-binary @"$file")

upl_id=$(printf '%s' "$receipt" | jq -r '.upload_id')
coord_id=$(printf '%s' "$receipt" | jq -r '.coordinator_id')

# 2. 绑定 X-Goose-Coordinator-Id 与确定性 idempotency_key 提交单 DML 作业
job=$(curl -fsS -X POST "$GOOSE_CONNECT/api/v1/jobs" \
  -H "Authorization: Bearer $GOOSE_TOKEN" \
  -H "X-Goose-Coordinator-Id: $coord_id" \
  -H 'Content-Type: application/json' \
  -d "{
    \"sql\": \"INSERT INTO lake.billing.settlements BY NAME SELECT * FROM staged\",
    \"inputs\": {\"staged\": \"upload:$upl_id\"},
    \"write_origin\": {\"managed\": \"gooseflow\"},
    \"idempotency_key\": \"settlements-2026-12-28\",
    \"wait_ms\": 10000
  }")

state=$(printf '%s' "$job" | jq -r '.state')

# 3. 仅在确认作业到达终态后才释放暂存句柄
if [ "$state" = "SUCCEEDED" ] || [ "$state" = "FAILED" ] || [ "$state" = "CANCELLED" ]; then
  curl -fsS -X DELETE "$GOOSE_CONNECT/api/v1/uploads/$upl_id" \
    -H "Authorization: Bearer $GOOSE_TOKEN" \
    -H "X-Goose-Coordinator-Id: $coord_id"
fi
```

## 2. 用持久化 `idempotency_key` 实现跨重启零重复提交

调度任务的 `idempotency_key` 应由 DAG 名称、目标表与逻辑时间窗口确定性拼接（例如 `airflow-settlements-2026-12-28T04`），而非在每次重试时重新生成随机 UUID。

GooseDB 按 `(tenant_id, owner_subject, idempotency_key)` 隔离作用域，并对完整请求载荷（SQL、参数、工作区摘要、`write_origin`、`inputs`、`limits` 与执行模式）做一致性校验：

- **在途与成功作业重放**：携带相同幂等键与载荷重试时，直接复用正在运行的作业或返回已完成的 `SUCCEEDED` `JobRecord`，绝不二次执行写入。
- **防篡改冲突拦截**：复用活跃或已成功的幂等键却传入不同的 SQL 或参数时，立即返回 HTTP `409`（`reason: "idempotency_mismatch"`）。
- **失败或取消的作业**仅在确认没有语句已提交时释放幂等键。如果后续语句失败，请先检查作业的 `committed` 标记。使用相同幂等键和载荷重试会返回已记录的失败结果。
- **快照重放**使用租户、调用者、作业幂等键及语句位置共同生成的 `goose.idempotency_key`。重试时请保持脚本和身份一致。从存储原始作业键的版本升级前，请先核实尚未确认的写入。

通过标准 SQL 即可审计每次提交落盘的幂等键与调度批次标记：

```sql
SELECT
  snapshot_id,
  committed_at,
  operation,
  summary['goose.idempotency_key']::VARCHAR AS idempotency_key,
  summary['dag_run']::VARCHAR AS dag_run
FROM iceberg_snapshots('lake.billing.settlements')
ORDER BY committed_at DESC
LIMIT 10;
```

## 3. 用 `expected_version` 乐观 CAS 与单 DML 约束保障状态演进

当增量作业基于某个已知目标表版本计算增量批次时，在 `INSERT` 语句中通过 `WITH ('expected_version' = '...')`（或 `'expected_snapshot_id'`；首次写入空表时传 `'0'`）显式断言前置版本：

```sql
-- 向新建空表执行首次受控提交 ('expected_version' = '0')
INSERT INTO lake.billing.daily_rollup BY NAME
WITH (
  'expected_version' = '0',
  'commit.pipeline' = 'billing_rollup',
  'commit.window_date' = '2026-12-28'
)
SELECT
  CAST(settled_at AS DATE) AS settlement_date,
  currency,
  COUNT(*) AS tx_count,
  SUM(amount_cents) AS total_cents
FROM lake.billing.settlements
WHERE settled_at >= TIMESTAMPTZ '2026-12-28T00:00:00Z'
  AND settled_at <  TIMESTAMPTZ '2026-12-29T00:00:00Z'
GROUP BY ALL;
```

- **穿透后台纯物理 `OPTIMIZE` 快进**：若其他写入方在预期版本之后追加了业务行或变更了 Schema/分区规范，提交会立即以 `409 cas_conflict` 安全失败；反之，若期间仅发生了后台 `OPTIMIZE TABLE` 纯物理 `replace` 合并（Schema 与分区布局未变），GooseDB 会自动快进 `expected_version` 校验，确保 7×24 后台压实绝不打断定时 ETL！
- **单请求单 DML 原子边界**：发往 `/api/v1/query` 或 `/api/v1/jobs` 的多语句脚本允许包含多条只读查询，但**至多允许包含一条** DDL/DML 写语句（同请求出现两条及以上写语句直接返回 `400 invalid_sql`）。请将多表更新拆分为拥有独立 `idempotency_key` 的有向 DAG 节点，保证每一步均可独立原子重试。

## 4. 用 `[limits]`（`max_scan` 与 `timeout`）封顶失控查询成本

在 [`Goosefile.toml`](../../reference/workspace-dsl.md)、[`goose.toml`](/reference/configuration) 与单作业 `limits` 三层叠加扫描字节上限与执行超时。引擎始终取最严格交集：`effective_limit = min(server_default, principal_quota, workspace_limit, request_limit)`。

```toml
# Goosefile.toml
version = 1

[defaults]
catalog = "lake"

[limits]
timeout = "5m"
max_scan = "50GiB"

[auth.lake_s3]
type = "aws_chain"
region = "us-east-1"
scope = "s3://company-lake/"
internal = true

[catalogs.lake]
type = "cas"
uri = "s3://company-lake/warehouse"
auth = "lake_s3"
read_only = false
limits = { timeout = "5m", max_scan = "50GiB" }
```

一旦某条动态拼接的流水线 SQL 漏掉了分区 `WHERE` 条件导致扫描量触及 `max_scan`，执行器会立即以错误码 `quota_exceeded` 终止扫描。对于动态模板生成的 SQL，可在 CI 或调度前置检查中调用 `dry_run: true` 预检 `estimated_scan_bytes`：

```sh
curl -fsS "$GOOSE_CONNECT/api/v1/query" \
  -H "Authorization: Bearer $GOOSE_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{
    "sql": "SELECT currency, SUM(amount_cents) FROM lake.billing.settlements WHERE settled_at >= $start GROUP BY 1",
    "params": {"start": {"type": "TIMESTAMPTZ", "value": "2026-12-28T00:00:00Z"}},
    "limits": {"max_scan_bytes": 5368709120, "timeout_ms": 60000},
    "dry_run": true
  }'
```

## 5. 用 `--idle-exit` 与 `--state-uri` 实现零成本弹性缩容与单主租约围栏

小时级或天级批处理流水线无需维持常驻集群。在 `goose.toml` 中为 `goose serve`（及 `goose worker`）配置 `--idle-exit 300s`、`--state-uri`、`--job-store-tier object-store` 与显式 `--shuffle-uri`：

```toml
# /etc/goose/elastic-goose.toml
[client]
format = "json"

[connection.prod]
endpoint = "https://etl-flock.internal"
token_file = "/run/secrets/gooseflow.token"

[execution]
threads = 16
scratch_dir = "/mnt/nvme/goose-scratch"
timeout = "10m"
max_scan = "100GiB"
stage_execution_mode = "batch"

[server]
http = "0.0.0.0:8080"
workspace = "/etc/goose/Goosefile.toml"
shuffle_mode = "object-store"
shuffle_uri = "s3://company-lake/goose-shuffle"
state_uri = "s3://company-lake/goose-state"
job_store_tier = "object-store"
drain_timeout = "30s"
idle_exit = "300s"

[auth]
cluster_token_file = "/run/secrets/cluster.token"
default_deny = true

[[auth.tokens]]
subject = "dagster-runner"
tenant = "etl"
sha256 = "3d7757915a6a2406265c6608531f935def8d2c861652f2bee8a350f6f4dfe3a5"
roles = ["managed-writer:gooseflow"]
scopes = ["query:read", "query:write", "query:maintain"]

[auth.catalogs.lake]
allow_roles = ["managed-writer:gooseflow"]
maintain_roles = ["managed-writer:gooseflow"]
write_roles = ["managed-writer:gooseflow"]
```

```sh
# 启动按需批处理 Coordinator：连续 5 分钟无活跃作业后自动优雅退出
goose serve --config /etc/goose/elastic-goose.toml --idle-exit 300s
```

- **单 Coordinator 纪元租约围栏（`--state-uri`）**：每次 Coordinator 启动时都会通过对象存储条件写抢占 `s3://company-lake/goose-state/lease.json` 的下一递增纪元（Kubernetes 部署请固定 `replicas: 1` 与 `strategy: type: Recreate`）。失去租约的旧实例会立即停止写入并退出；旧纪元遗留的未完成作业在首次查询时确定性收敛为 `FAILED`（`transport`），彻底消除脑裂双写。
- **缩容后跨重启读取作业结果**：开启 `job_store_tier = "object-store"` 后，已完成的 `JobRecord` 与物化 Parquet 结果持久保存在 `--state-uri` 下。即使计算节点已因 `--idle-exit 300s` 缩容至零，下次拉起的新实例仍可凭稳定的 `X-Goose-State-Id` 查询历史作业状态与分页结果。

## 相关指南与参考

- [TS、Go 与 `curl` 客户端](../embed/sdks.md) — SDK 完整错误类型（`GooseHttpError`、`GooseJobError`）与流式消费示例。
- [集群运维手册](../cluster/operations-runbook.md) — Kubernetes `Recreate` 单 Coordinator 升级、`SIGTERM` 优雅排空与 Worker 扩缩容。
- [HTTP API 与 Web 控制台参考 (EN)](/reference/api/protocols-and-console) · [DDL、DML 与 OPTIMIZE 参考 (EN)](/reference/sql/dml-and-ddl)
