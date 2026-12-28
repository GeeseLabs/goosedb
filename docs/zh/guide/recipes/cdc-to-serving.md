---
title: 实时 CDC 入湖与增量物化服务
description: 用 Postberg 将 PostgreSQL WAL 实时写入零目录服务 Apache Iceberg v3，配合单进程 GooseFlow 增量刷新快照锚定的 Flow Table 与视图，并通过 GooseDB 提供低延迟 SQL 服务。
source: /guide/recipes/cdc-to-serving
---

# 实时 CDC 入湖与增量物化服务

实时运营分析通常要求在开放对象存储上以亚分钟级延迟查询 PostgreSQL 预写日志（WAL）变更，同时避免额外维护外部元数据数据库或拆分流批两套计算集群。将 Postberg、一份共享的 [`Goosefile.toml`](../../reference/workspace-dsl.md)、单个 GooseFlow 守护进程与 `goose serve` 直接组合，即可完全依托对象存储条件写完成 CDC 入湖、增量 SQL 物化与低延迟查询服务。

所有表指针、Flow Table 水位线与持久化视图统一存放在仓库内置的 `_catalog/` 目录层级下（[术语表 (EN)](/reference/glossary)）。本地文件目录开发与云上 S3 生产环境复用完全相同的 SQL 模型与工作区配置。

## 架构拓扑

Postberg 负责原始 CDC 逻辑复制与后台在线垃圾回收。GooseFlow 负责在 GooseDB 上调度快照锚定的增量 SQL 作业，并在质量门禁通过后原子发布服务层视图。

<ArchDiagram id="recipe-cdc-to-serving" />

| 组件 | 职责边界 | 存储与目录角色 |
| --- | --- | --- |
| **`postberg run`** | 将 PostgreSQL 逻辑复制流以 500 ms Parquet 微批与 Iceberg v3 Puffin 删除向量写入 `raw` 表，并在后台运行感知租约的在线 GC。 | 维护 `raw/_catalog/` 指针与 `goose.*` 物理健康水位线。 |
| **`Goosefile.toml`** | 声明 `raw`（`read_only = true`）与 `curated`（`read_only = false`）两个零运维 `cas` Catalog，并通过 `[profiles.prod]` 覆盖至 S3。 | 作为只读配置同时挂载给 Postberg、GooseFlow 与 GooseDB。 |
| **`gooseflow up --watch`** | 编排纯标准 SQL `CREATE FLOW TABLE` 与 `CREATE OR REPLACE VIEW` 刷新波次，以 `AT (VERSION => ...)` 锚定上游快照并校验质量门禁。 | 将暂停与重算状态外置在 `--state-uri`，零表元数据空转提交。 |
| **`goose serve`** | 执行受管增量转换作业，并通过 HTTP 与 PGWire 提供亚秒级分析查询。 | 执行 `goose.toml` 中的细粒度令牌鉴权与 `goose.managed_by` 写入围栏。 |

## 1. 声明单份共享的零目录工作区

创建一份同时挂载给 Postberg、GooseFlow 与 GooseDB 的 `Goosefile.toml`。设置 `type = "cas"` 后，引擎在本地开发时通过锁文件与原子重命名维护 `_catalog/` 表与视图指针，在 `--profile prod` 下则切换为 S3 条件写（`If-None-Match` / `If-Match`）。

在共享工作区中将 `[catalogs.raw]` 设为 `read_only = true`，即可保证 GooseDB 上的即席查询与下游转换作业只能读取已提交的 CDC 快照，绝不会误改原始复制目标表。

```toml
# /etc/goose/Goosefile.toml
version = 1

[defaults]
catalog = "curated"

[limits]
timeout = "60s"
max_scan = "10GiB"

[auth.lake_s3]
type = "aws_chain"
region = "us-east-1"
scope = "s3://company-lake/"
internal = true

[catalogs.raw]
type = "cas"
uri = "/warehouse/raw"
read_only = true
description = "由 Postberg 写入维护的 PostgreSQL CDC 原始 Iceberg v3 表"

[catalogs.curated]
type = "cas"
uri = "/warehouse/curated"
read_only = false
description = "增量 Flow Table 与持久化服务层视图"

[profiles.prod.catalogs.raw]
type = "cas"
uri = "s3://company-lake/raw"
auth = "lake_s3"
read_only = true

[profiles.prod.catalogs.curated]
type = "cas"
uri = "s3://company-lake/curated"
auth = "lake_s3"
read_only = false
```

在启动服务前，离线校验本地与生产两套 Profile 合并后的有效配置：

```sh
goose workspace check /etc/goose/Goosefile.toml --show
goose workspace check /etc/goose/Goosefile.toml --profile prod --show --format json
```

## 2. 用 Postberg 将 PostgreSQL WAL 流式写入 Iceberg v3

在 PostgreSQL 上开启逻辑复制（`wal_level = logical`），并为源端业务表创建逻辑发布（Publication）。原生 `UUID` 与 `JSONB` 列无需在源库建立打平触发器。

```sql
-- 在 PostgreSQL (wal_level = logical) 上一次性初始化
CREATE TABLE IF NOT EXISTS public.customers (
  customer_id BIGINT PRIMARY KEY,
  account_uuid UUID NOT NULL,
  region TEXT NOT NULL,
  tier TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS public.orders (
  order_id BIGINT PRIMARY KEY,
  order_uuid UUID NOT NULL,
  customer_id BIGINT NOT NULL REFERENCES public.customers (customer_id),
  status TEXT NOT NULL,
  amount_cents BIGINT NOT NULL,
  payload JSONB NOT NULL,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE PUBLICATION postberg_pub FOR TABLE public.customers, public.orders;
```

配置 Postberg 直接读取共享的 `Goosefile.toml`，以 `500 ms` 间隔（`flush_interval_ms = 500`）将已提交 WAL 事务刷入 `raw` Catalog：

- **Iceberg v3 Puffin 删除向量**：源库行级 `UPDATE` 与 `DELETE` 直接写出紧凑的 `deletion-vector-v1` Puffin 位图，同时完整保留 `_row_id` 与 `_last_updated_sequence_number` 行血缘。
- **原生类型无损映射**：PostgreSQL `uuid` 映射为 Iceberg `uuid`（在 GooseDB SQL 中直接按 `VARCHAR` 读取），`jsonb` 映射为二进制 `Variant` 列，支持 `payload['channel']::VARCHAR` 子路径投影与扫描裁剪。
- **感知租约的在线 GC**：在 `[destination.retention]` 下，Postberg 自动跟踪活跃写入租约（`retention_owner = "postberg"`），在后台安全清理过期 CDC 快照与孤儿文件，无需暂停复制链路。

```toml
# /etc/postberg/postberg.toml
[source]
host = "postgres.internal"
port = 5432
database = "shop"
user = "postberg_repl"
sslmode = "require"
namespace = "public"
publication = "postberg_pub"
slot = "postberg_lakehouse"
tables = ["customers", "orders"]

[destination]
workspace = "/etc/goose/Goosefile.toml"
catalog = "raw"
namespace = "public"

[destination.retention]
retention_owner = "postberg"
exclusion = "inception_exclusion"
list_delete_granted = true

[scratch]
directory = "/var/lib/postberg"
spool_dir = "/var/lib/postberg/spool"
flush_interval_ms = 500
flush_max_events = 1000
metrics_addr = "0.0.0.0:9109"
```

携带一致的 `GOOSE_PROFILE` 启动守护进程，并探活在线 GC 指标：

```sh
GOOSE_PROFILE=prod postberg run --config /etc/postberg/postberg.toml
```

```sh
curl -fsS http://127.0.0.1:9109/readyz
curl -fsS http://127.0.0.1:9109/metrics | grep -E 'postberg_gc_(runs|errors)_total'
```

## 3. 配置多主体最小权限并启动 `goose serve`

使用五段式 `goose.toml` 配置服务端鉴权：为 `gooseflow` 分配持有 `managed-writer:gooseflow` 角色的独立非管理员主体，同时将业务查询客户端限制在默认的 `tenant = "default"` 只读作用域内。

```toml
# /etc/goose/goose.toml
[client]
format = "table"
timing = true

[connection.prod]
endpoint = "http://127.0.0.1:8080"
token_file = "/run/secrets/serving-reader.token"

[execution]
threads = 8
scratch_dir = "/mnt/nvme/goose-scratch"
timeout = "60s"
stage_execution_mode = "auto"

[server]
http = "0.0.0.0:8080"
pg_port = 5432
workspace = "/etc/goose/Goosefile.toml"
shuffle_mode = "auto"
shuffle_uri = "s3://company-lake/goose-shuffle"
state_uri = "s3://company-lake/goose-state"
job_store_tier = "object-store"
drain_timeout = "30s"

[auth]
cluster_token_file = "/run/secrets/cluster.token"
default_deny = true

[[auth.tokens]]
subject = "gooseflow"
tenant = "gooseflow"
sha256 = "3d7757915a6a2406265c6608531f935def8d2c861652f2bee8a350f6f4dfe3a5"
roles = ["managed-writer:gooseflow"]
scopes = ["query:read", "query:write", "query:maintain"]

[[auth.tokens]]
subject = "serving-reader"
tenant = "default"
sha256 = "89faa1f874a3f8065fe3707ac93f8afc9416662febd5b160230ed63ae48c4459"
roles = ["serving"]
scopes = ["query:read"]

[auth.catalogs.raw]
allow_roles = ["managed-writer:gooseflow", "serving"]

[auth.catalogs.curated]
allow_roles = ["managed-writer:gooseflow", "serving"]
maintain_roles = ["managed-writer:gooseflow"]
write_roles = ["managed-writer:gooseflow"]
```

启动 Coordinator（需要水平扩展大扫描时可按需挂载无状态 `goose worker`）：

```sh
GOOSE_PROFILE=prod goose serve --config /etc/goose/goose.toml
```

## 4. 用单进程 `gooseflow` 增量物化 Flow Table 与下游视图

在单个纯标准 SQL 文件（`models.sql`）中同时声明增量 Flow Table 与下游持久化视图。每个 `CREATE FLOW TABLE` 与 `CREATE OR REPLACE VIEW` 主体均使用标准 `SELECT ... FROM ...` 语法。

```sql
-- /etc/gooseflow/models.sql
CREATE FLOW TABLE curated.default.clean_orders
  FRESHNESS = '5 seconds'
  CHECK (amount_cents >= 0)
AS
SELECT
  order_id,
  order_uuid,
  customer_id,
  payload['channel']::VARCHAR AS channel,
  amount_cents,
  updated_at
FROM raw.public.orders
WHERE status = 'paid';

CREATE FLOW TABLE curated.default.regional_revenue
  FRESHNESS = '5 seconds'
  ASSERT (paid_orders > 0)
AS
SELECT
  c.region,
  c.tier,
  o.channel,
  COUNT(*) AS paid_orders,
  SUM(o.amount_cents) AS revenue_cents
FROM curated.default.clean_orders AS o
JOIN raw.public.customers AS c
  ON o.customer_id = c.customer_id
GROUP BY c.region, c.tier, o.channel;

CREATE OR REPLACE VIEW curated.default.regional_revenue_view AS
SELECT
  region,
  tier,
  channel,
  paid_orders,
  ROUND(revenue_cents / 100.0, 2) AS revenue_usd
FROM curated.default.regional_revenue;
```

在每个刷新周期内，单个 `gooseflow` 守护进程会自动编排四项核心原语：

1. **一致性快照锚定（`AT (VERSION => ...)`）**：在波次开始时解析 `raw.public.orders` 与 `raw.public.customers` 的最新已提交快照 ID，在本次刷新 SQL 中显式固定 `AT (VERSION => <snapshot_id>)`（以及 `iceberg_diff(...)` 增量变更集），彻底消除多表关联期间上游继续提交导致的撕裂读。
2. **行级与聚合质量门禁（`CHECK` / `ASSERT`）**：在推进 `curated` 表指针前校验行级不变量（`CHECK (amount_cents >= 0)`）与聚合不变量（`ASSERT (paid_orders > 0)`）；一旦门禁失败立即中止下游发布，已上线快照保持完好。
3. **受管乐观 CAS 提交**：所有作业自动携带 `write_origin = {"managed": "gooseflow"}` 与 `WITH ('expected_version' = '...', 'commit.gooseflow.refresh_mode' = 'incremental')`，为目标表打上并维护 `goose.managed_by = "gooseflow"` 写入围栏。
4. **同波次视图发布**：所有上游 Flow Table 提交完成后，在同一守护进程内直接发布 `SECURITY INVOKER` 持久化视图（`regional_revenue_view`）。

将外部控制状态指向 `<warehouse>/_gooseflow/control`，并在 `:9108` 暴露健康探针与 Prometheus 指标启动单守护进程：

```sh
export GOOSE_CONNECT="http://127.0.0.1:8080"
export GOOSE_TOKEN="$(cat /run/secrets/gooseflow.token)"

gooseflow up /etc/gooseflow/models.sql \
  --watch \
  -w /etc/goose/Goosefile.toml \
  --profile prod \
  --state-uri s3://company-lake/curated/_gooseflow/control \
  --tenant gooseflow \
  --token-env GOOSE_TOKEN \
  --poll-interval-ms 5000 \
  --metrics-addr 0.0.0.0:9108
```

### 零表元数据空转的 `pause`、`resume` 与 `recompute`

通过 `--state-uri s3://company-lake/curated/_gooseflow/control` 外置控制租约后，`pause`、`resume` 与全量重算 `recompute` 指令直接落盘在控制前缀下，不会向业务 Iceberg 表写入任何空转元数据快照：

```sh
# 查看模型 DAG 刷新状态与上游水位线
gooseflow status /etc/gooseflow/models.sql \
  -w /etc/goose/Goosefile.toml --profile prod \
  --state-uri s3://company-lake/curated/_gooseflow/control

# 上游大表结构变更期间暂停单个模型、标记重算并恢复自动调度
gooseflow pause curated.default.regional_revenue \
  -w /etc/goose/Goosefile.toml --profile prod \
  --state-uri s3://company-lake/curated/_gooseflow/control

gooseflow recompute curated.default.regional_revenue \
  -w /etc/goose/Goosefile.toml --profile prod \
  --state-uri s3://company-lake/curated/_gooseflow/control

gooseflow resume curated.default.regional_revenue \
  -w /etc/goose/Goosefile.toml --profile prod \
  --state-uri s3://company-lake/curated/_gooseflow/control

# 检查守护进程就绪状态与模型刷新延迟指标
curl -fsS http://127.0.0.1:9108/readyz
curl -fsS http://127.0.0.1:9108/metrics | grep gooseflow_model_refresh
```

## 5. 低延迟 SQL 服务与 `system.*` 元数据核验

业务端可通过命名连接（`goose -C prod`）、HTTP `/api/v1/query` 或 PGWire（`--pg-port 5432`）直接读取服务层视图：

```sh
goose -C prod --perf "
SELECT region, tier, channel, paid_orders, revenue_usd
FROM curated.default.regional_revenue_view
ORDER BY revenue_usd DESC
"
```

所有目录读写姿态、表存储格式、归属围栏与快照水位线均通过标准 SQL `system.*` 视图与 `iceberg_snapshots(...)` 表函数自省：

```sql
-- 1. 核验各 Catalog 类型与只读姿态
SELECT catalog_name, catalog_type, read_only
FROM system.catalogs
ORDER BY catalog_name;

-- 2. 查看物化 Flow Table 与持久化视图清单
SELECT catalog_name, schema_name, table_name, table_type, format, read_only
FROM system.tables
WHERE catalog_name IN ('raw', 'curated')
ORDER BY catalog_name, table_name;

-- 3. 确认 curated 表与视图已写入 goose.managed_by 归属围栏
SELECT table_name, key, value
FROM system.table_properties
WHERE catalog_name = 'curated'
  AND key = 'goose.managed_by'
ORDER BY table_name;

-- 4. 检查刷新模式、上游快照水位线与物理健康指标
SELECT
  snapshot_id,
  committed_at,
  operation,
  summary['gooseflow.refresh_mode']::VARCHAR AS refresh_mode,
  summary['goose.small_data_files']::VARCHAR AS small_files,
  summary['goose.puffin_dv_files']::VARCHAR AS puffin_dvs
FROM iceberg_snapshots('curated.default.clean_orders')
ORDER BY committed_at DESC
LIMIT 5;
```

> [!TIP]
> 仓库 `deploy/zero-catalog-lakehouse/` 目录内置了串联 PostgreSQL 16、RustFS S3、Postberg、GooseFlow 与 GooseDB 的一键可运行 Docker Compose 演练环境。

## 相关指南与参考

- [多租户权限治理、行列脱敏与跨集群共享](./governance-and-sharing.md) — 受管表归属围栏、`SECURITY INVOKER` 脱敏视图与读写 Flock 隔离。
- [BI、Notebook、AI Agent 接入与 7×24 免停机维护](./bi-agents-and-maintenance.md) — 基于 `goose.*` 水位线在线合并高频 CDC 与 Flow Table。
- [`Goosefile.toml` 参考](../../reference/workspace-dsl.md) · [`goose.toml` 与环境变量 (EN)](/reference/configuration) · [系统视图与会话配置 (EN)](/reference/sql/system-views)
