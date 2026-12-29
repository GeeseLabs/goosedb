---
title: BI、Notebook、AI Agent 接入与 7×24 免停机维护
description: 通过 PGWire 接入 BI 看板、用 pygoose 零拷贝 Arrow PyCapsule 驱动 Python Notebook、用 goose mcp 约束 AI Agent，并基于 goose.* 水位线与 query:maintain 7×24 在线合并高频表。
source: /guide/recipes/bi-agents-and-maintenance
---

# BI、Notebook、AI Agent 接入与 7×24 免停机维护

生产湖仓往往同时承载三类交互式流量：通过 PostgreSQL 协议刷新图表的 BI 看板、在 Python Notebook 中探索特征的数据科学家，以及自动探查表结构并生成诊断查询的 AI Agent。与此同时，上游持续写入的 CDC 与微批流会不断累积小 Parquet 文件与 Puffin 删除向量，若不及时在线压实便会拖慢读取延迟。

GooseDB 在同一无状态运行时内同时暴露 `--pg-port` PGWire、零拷贝 `pygoose` Arrow `PyCapsule` 数据流与受限 `goose mcp` / `--agent` 接入面，并配合 `goose.*` 快照物理健康水位线与最小权限 `query:maintain` `OPTIMIZE TABLE` 作业，无需设置停机维护窗口即可保持全天候低延迟响应（[术语表 (EN)](/reference/glossary)）。

## 架构拓扑

BI 工具、交互式 Notebook 与受限 AI Agent 共享同一套 Binder、RBAC 策略与加权公平队列（WFQ）调度器直接查询最新快照；后台 `query:maintain` 维护任务则将删除向量与碎片小文件异步折叠为全新的原子替换快照。

<ArchDiagram id="recipe-bi-agents-maintenance" />

| 接入面或维护闭环 | 核心原语 | 生产契约保证 |
| --- | --- | --- |
| **BI 看板与 SQL IDE** | `goose serve --pg-port 5432` + `pg_catalog.*` 与 `information_schema.*` | Metabase、Apache Superset、DBeaver 与 `psql` 直接读取 `pg_catalog.*`（`pg_namespace`、`pg_class`、`pg_attribute`、`pg_type`）与标准 ANSI `information_schema.*` 视图，零原始视图 SQL 泄露。 |
| **Python 交互式 Notebook** | `pygoose.connect()` + Arrow `PyCapsule`（`__arrow_c_stream__`） | 在 Marimo 与 Jupyter 中零拷贝导出至 Polars / PyArrow，本地进程内与远端 HTTP Arrow IPC 代码一致。 |
| **受限 AI Agent** | `goose mcp --max-scan-bytes 64MiB` + `goose --agent` | 默认只读的 8 工具 MCP 服务与带类型表头输出，严格按 `system.*` 发现元数据并硬性封顶扫描字节。 |
| **表物理健康度巡检** | `iceberg_snapshots('...')`（`goose.*` + `total-*`） | 每次提交自动维护 `goose.*` 快速水位线，并在外部引擎写入的表上平滑回退至标准 `total-*` 统计。 |
| **7×24 在线合并与 GC 协同** | `query:maintain` + `OPTIMIZE TABLE ... WITH (DATA, MANIFESTS)` | 无需授予 `query:write` 即可在线合并小文件与 Puffin DV，并与 Postberg 在线 GC 保持清晰保留窗口。 |

## 1. 通过 PGWire（`--pg-port`）接入 BI 看板与数据库客户端

在 [`goose.toml`](/reference/configuration) 中设置 `[server].pg_port`（或在 `goose serve` 上传入 `--pg-port 5432`），即可在 HTTP `/api/v1` 端口旁同时开启 PostgreSQL v3 线协议监听，直接对接 Metabase、Apache Superset、DBeaver、DataGrip 或 `psql`。

```sh
goose serve \
  --config /etc/goose/goose.toml \
  -w /etc/goose/Goosefile.toml \
  --http 0.0.0.0:8080 \
  --pg-port 5432
```

```sh
# 使用 psql 直连，或在 Metabase / Superset 数据源中填入相同主机、端口与令牌密码
PGPASSWORD="$(cat /run/secrets/bi-analyst.token)" \
psql "host=127.0.0.1 port=5432 user=analyst dbname=curated" \
  -c "SELECT table_schema, table_name, table_type FROM information_schema.tables WHERE table_catalog = 'curated' ORDER BY 1, 2"
```

- **PostgreSQL 与 ANSI 标准元数据发现**：BI 驱动通过 `pg_catalog.*`（`pg_namespace`、`pg_class`、`pg_attribute`、`pg_type`）以及 `information_schema.schemata`、`information_schema.tables`、`information_schema.views` 与 `information_schema.columns` 加载目录树。这组只读兼容视图与 `system.*` 共用同一套 Binder 注册表，严格遵守调用方 `[auth.catalogs.*]` 角色权限，不计入外部存储 `ScanByteBudget` 账单，且绝不暴露持久化视图的底层 SQL 定义。
- **多图表跨查询快照对齐**：在 CDC 持续入湖期间，若管理层大盘要求多个图表严格对齐同一时间点，先从 `iceberg_snapshots('curated.default.regional_revenue')` 读取一次最新 `snapshot_id`，再在各图表查询中使用 `FROM curated.default.regional_revenue AT (VERSION => 48291042)` 即可。

## 2. 在 Marimo 与 Jupyter 中使用 `pygoose` 零拷贝对接 Polars

在 Marimo 或 Jupyter Notebook 中，`pygoose.connect()` 用完全统一的接口打开本地嵌入式 C11 [会话（Session）](/reference/glossary)或远端 HTTP Coordinator 会话。`QueryResult` 与惰性 `Relation` 均实现了 Arrow C Stream `PyCapsule` 协议（`__arrow_c_stream__`）与 `.to_polars()`，无需构造中间 Python 对象即可将列式批次直接移交给 Polars 与 PyArrow。

```python
import os
import polars as pl
import pygoose

# 连接远端服务 Flock（本地嵌入式分析可直接传 ":memory:" 与 workspace="./Goosefile.toml"）
with pygoose.connect(
    os.environ.get("GOOSE_CONNECT", "http://127.0.0.1:8080"),
    token=os.environ.get("GOOSE_TOKEN"),
    read_only=True,
    timeout=30,
) as db:
    # Jupyter / Marimo 中的非破坏性预览会缓存已检视批次，不影响后续完整转出 Arrow 流
    result = db.sql(
        """
        SELECT
          region,
          tier,
          channel,
          paid_orders,
          revenue_cents / 100.0 AS revenue_usd
        FROM curated.default.regional_revenue
        WHERE paid_orders >= $min_orders
        ORDER BY revenue_usd DESC
        """,
        params={"min_orders": 5},
    )
    result.show(max_rows=10)

    # 通过 Arrow PyCapsule 零拷贝导入 Polars DataFrame
    df = result.to_polars()
    print(df.group_by("region").agg(pl.col("revenue_usd").sum()))
```

在本地嵌入式 Notebook 会话（`pygoose.connect(read_only=True, memory_limit_bytes=2 * 1024**3)`）中联合分析本地文件与内存特征表时，调用 `db.register("weights", polars_df)` 即可通过 Arrow C Stream 零序列化反向注册 Polars 或 PyArrow 表；执行期间按下 `Ctrl-C` 会自动取消本地或远端在途作业。

## 3. 用 `goose mcp`、`--agent` 与 `system.*` 安全约束 AI Agent

为大模型数据与编码 Agent 开放湖仓访问时，应赋予其完整的表结构发现能力，同时对扫描字节量、输出行数与写权限施加硬性上限。

### MCP 宿主接入（`goose mcp`）

使用 `--max-scan-bytes 64MiB` 注册默认只读的 `goose mcp`（Model Context Protocol `2025-03-26`），确保每次工具调用受 64 MiB 扫描上限、默认 100 行返回上限（`--max-rows`）与 32 KiB 响应载荷上限（`--max-output-bytes`）保护：

```json
{
  "mcpServers": {
    "goosedb": {
      "command": "goose",
      "args": [
        "mcp",
        "--connect",
        "http://127.0.0.1:8080",
        "--token-file",
        "/run/secrets/agent-reader.token",
        "--max-scan-bytes",
        "64MiB",
        "--max-rows",
        "100"
      ]
    }
  }
}
```

MCP 服务内置 8 个有界工具：`workspace_status`、`list_catalogs`、`list_tables`、`describe_table`、`summarize_table`、`sample_table`、`explain_query` 与 `query`。

### 命令行与 HTTP Agent（`goose --agent` 与 `system.*`）

直接调用 CLI 或 HTTP `/api/v1/query` 的自动化 Agent 应统一通过 `system.*` 视图探索元数据（HTTP 请求附带 `"ephemeral": true` 可避免探查语句刷屏 `GET /api/v1/jobs` 作业列表），并在 CLI 上启用 `--agent`：

```sh
# 输出紧凑带类型 Markdown 表头 (| col:TYPE |，默认封顶 50 行)，并在 stderr 输出耗时成本摘要与结构化 JSON 错误
goose -C prod --agent "
SELECT catalog_name, schema_name, table_name, table_type, format
FROM system.tables
WHERE catalog_name = 'curated'
ORDER BY schema_name, table_name
"

# 组合 --agent --format jsonl：stdout 流式输出类型安全 JSONL，stderr 保留结构化诊断
goose -C prod --agent --format jsonl "
SELECT column_name, data_type, is_nullable
FROM system.columns
WHERE catalog_name = 'curated'
  AND schema_name = 'default'
  AND table_name = 'regional_revenue'
ORDER BY ordinal_position
"
```

若在本地 `pygoose` 或 Rust 进程内直接执行不可信的模型生成 SQL，请在执行前单向锁死会话沙箱（`sandbox_lock = true` 后不可重置或放宽）：

```sql
SET sandbox_read_only = true;
SET sandbox_deny_local = true;
SET sandbox_max_scan_bytes = '64MiB';
SET sandbox_timeout_ms = '10s';
SET sandbox_lock = true;

SELECT name, value, locked FROM system.settings WHERE name LIKE 'sandbox_%' ORDER BY name;
```

## 4. 用 `iceberg_snapshots` 与 `iceberg_files` 巡检物理健康水位线

GooseDB 与 Postberg 的每次 Iceberg 提交都会在快照 `summary`（`Variant`）中同步更新四项物理压实水位线以及标准 Apache Iceberg `total-*` 统计字段。直接使用标准 SQL 查询 `iceberg_snapshots('...')` 与 `iceberg_files('...')`，无需外部元数据巡检进程即可量化小文件碎片与删除向量比例：

```sql
-- 同时查看 goose.* 快速路径水位线与标准 Iceberg total-* 快照摘要指标
SELECT
  snapshot_id,
  committed_at,
  operation,
  CAST(summary['goose.small_data_files'] AS BIGINT) AS small_data_files,
  CAST(summary['goose.puffin_dv_files'] AS BIGINT) AS puffin_dv_files,
  CAST(summary['goose.delete_row_ratio'] AS DOUBLE) AS delete_row_ratio,
  CAST(summary['goose.unclustered_bytes'] AS BIGINT) AS unclustered_bytes,
  CAST(summary['total-data-files'] AS BIGINT) AS total_data_files,
  CAST(summary['total-delete-files'] AS BIGINT) AS total_delete_files,
  CAST(summary['total-records'] AS BIGINT) AS total_records
FROM iceberg_snapshots('curated.default.clean_orders')
ORDER BY committed_at DESC
LIMIT 5;

-- 按文件角色统计当前快照下的活跃数据文件 (content = 0) 与位置/Puffin 删除文件 (content = 1)
SELECT
  content,
  file_format,
  COUNT(*) AS file_count,
  SUM(record_count) AS records,
  SUM(file_size_in_bytes) AS total_bytes
FROM iceberg_files('curated.default.clean_orders')
GROUP BY content, file_format
ORDER BY content;
```

- **标准统计优先 + `goose.*` 快速水位线双模触发**：`gooseflow optimize` 默认基于标准 Iceberg `total-data-files`、`total-delete-files`、`total-files-size` 与 `total-records` 快照统计判定维护需求（确保由外部兼容引擎写入的存量 Iceberg 表同样能被自动治理）；当快照存在 `goose.small_data_files`（`< 64 MiB`）、`goose.puffin_dv_files`、`goose.delete_row_ratio` 与 `goose.unclustered_bytes` 时，则直接走零清单扫描的快速水位线精确判定。

## 5. 最小权限 `query:maintain` 在线压实与 Postberg GC 窗口协同

在 `goose.toml` 中为专职压实主体授予 `scopes = ["query:read", "query:maintain"]` 与 `roles = ["compactor", "managed-writer:gooseflow"]`（并在 `[auth.catalogs.curated]` 上配置 `maintain_roles = ["compactor"]`）。`query:maintain` 作用域仅放行针对受管表的语句级 `OPTIMIZE TABLE`，从根源上杜绝维护任务执行任意 `INSERT`、`UPDATE`、`DELETE` 或 `DROP`。

```sh
# 先以 DRY_RUN 预览待合并文件数与字节变化，零存储变更
GOOSE_TOKEN="$(cat /run/secrets/compactor.token)" \
goose -C writer-flock --write-origin managed:gooseflow "
OPTIMIZE TABLE curated.default.clean_orders
WITH (DATA, MANIFESTS, TARGET_FILE_SIZE '128MiB', DRY_RUN)
"

# 在线合并小数据文件、重写碎片清单并物理折叠 Puffin 删除向量
GOOSE_TOKEN="$(cat /run/secrets/compactor.token)" \
goose -C writer-flock \
  --write-origin managed:gooseflow \
  --idempotency-key compact-clean-orders-20261228-04 \
  "OPTIMIZE TABLE curated.default.clean_orders WITH (DATA, MANIFESTS, TARGET_FILE_SIZE '128MiB', SORT_BY (customer_id, updated_at))"

# 或由 gooseflow 按水位线阈值自动巡检并压实 models.sql 中的全部目标表
GOOSE_TOKEN="$(cat /run/secrets/compactor.token)" \
gooseflow optimize /etc/gooseflow/models.sql \
  -w /etc/goose/Goosefile.toml \
  --profile prod \
  --state-uri s3://company-lake/curated/_gooseflow/control \
  --tenant maintenance \
  --token-env GOOSE_TOKEN
```

### 7×24 零停机保留窗口与 Postberg 在线 GC 协同

`OPTIMIZE TABLE` 通过发布原子 `replace` 快照完成重写，正在运行的 BI、Notebook 与 Agent 查询继续无锁读取旧快照下的不可变文件，而并发携带 `INSERT ... WITH ('expected_version' = ...)` 的增量写入也会自动快进纯物理 `replace` 提交：

1. **加工层受管表（GooseDB 负责生命周期）**：高频压实仅运行 `WITH (DATA, MANIFESTS)`；低频清理快照与孤儿文件时显式附带 `EXPIRE_SNAPSHOTS` 与 `REMOVE_ORPHANS`，并将 `OLDER_THAN` 设为最长只读查询超时的 `2×` 以上（例如 `OLDER_THAN '24h', RETAIN_LAST 10`；非管理员执行 `REMOVE_ORPHANS` 强制要求至少 `24h` 最小安全保底）。
2. **原始 CDC 表（Postberg 负责生命周期）**：对于配置了 `retention_owner = "postberg"` 的 `raw` 目录表，Postberg 的租约感知在线 GC 已在后台自动过期历史快照并清理孤儿文件。保持 `raw` 在 GooseDB 侧为 `read_only = true`，由单一生命周期归属方负责 `raw/` 下的物理文件回收，彻底避免双端并发删除竞态。

```sql
-- 在 curated 表上按 24 小时安全窗口定期执行全量压实、快照过期与孤儿清理
OPTIMIZE TABLE curated.default.clean_orders WITH (
  DATA,
  MANIFESTS,
  TARGET_FILE_SIZE '128MiB',
  EXPIRE_SNAPSHOTS,
  REMOVE_ORPHANS,
  RETAIN_LAST 10,
  OLDER_THAN '24h'
);
```

## 相关指南与参考

- [Python (`pygoose`) 指南](../embed/python.md) · [应用与 AI Agent 开发日常手册](../roles/app-and-agent.md) · [数据分析师与 BI 日常手册](../roles/analyst.md)
- [实时 CDC 入湖与增量物化服务](./cdc-to-serving.md) — Postberg 在线 GC 与 GooseFlow 增量刷新闭环。
- [CLI (`goose`) 参考 (EN)](/reference/cli) · [DDL、DML 与 OPTIMIZE 参考 (EN)](/reference/sql/dml-and-ddl) · [内置函数参考 (`iceberg_*`) (EN)](/reference/sql/functions#iceberg-integration-table-functions)
