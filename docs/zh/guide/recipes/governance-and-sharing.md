---
title: 多租户权限治理、行列脱敏与跨集群共享
description: 基于五段式 goose.toml 最小权限 RBAC、SECURITY INVOKER 持久化视图、goose.managed_by 写入围栏与读写分离 Flock 实现多租户湖仓治理。
source: /guide/recipes/governance-and-sharing
---

# 多租户权限治理、行列脱敏与跨集群共享

多团队共享的分析型湖仓必须同时解决三件事：防止即席 SQL 误写或误删核心生产表、在不暴露过滤谓词的前提下对不同业务团队做行列级敏感数据（PII）脱敏、避免重型 ETL Shuffle 抢占交互式 BI 看板的内存与缓存。GooseDB 通过组合 `goose.managed_by` 归属围栏、`SECURITY INVOKER` 持久化视图、`[profiles.<team>]` 工作区配置、五段式 `goose.toml` RBAC 以及基于 S3 零拷贝共享的读写分离 [Flock](/reference/glossary) 原生落地这三道防线。

整套方案无需外挂鉴权网关，也无需复制多份脱敏 Parquet 物理副本。权限与视图重写在 Binder 与存储边界内完成，算力与故障域隔离则由独立 Flock 物理保障。

## 架构拓扑

受管流水线在专用写入 Flock 上更新并压实底表；各业务租户连接至 `--read-only` 只读分析 Flock，在角色级 Catalog 策略与扫描配额下查询脱敏后的 `SECURITY INVOKER` 视图。

<ArchDiagram id="recipe-governance-sharing" />

| 治理层级 | 核心原语 | 强制边界与行为 |
| --- | --- | --- |
| **受管表写入围栏** | `goose.managed_by` + `--write-origin managed:<owner>` | 对即席或跨归属方的 `INSERT`、`UPDATE`、`DELETE`、`DROP` 与 `CREATE OR REPLACE` 直接返回 HTTP `403`。 |
| **行列级 PII 脱敏** | 持久化 `SECURITY INVOKER` `CREATE VIEW` | 实时过滤租户行并哈希/剔除敏感列；在 `system.views` 与 `SHOW VIEWS` 中隐藏原始视图 SQL。 |
| **团队工作区约束** | `[profiles.<team>]`（`read_only = true`、`[limits]`） | 限制单条查询 `timeout` 与 `max_scan`，并按 URI 前缀锁定存储凭据作用域。 |
| **多主体与目录 RBAC** | `goose.toml` `[[auth.tokens]]` 与 `[auth.catalogs.*]` | 精细校验 `query:read`、`query:maintain`、`query:write`、`managed-writer:<owner>` 及租户 WFQ 配额。 |
| **算力与缓存隔离** | 写入 Flock + `--read-only` 只读 Flock | 物理隔离 `MemoryPool` 内存、`--scratch-dir` 落盘与 L1/L2 缓存，零拷贝共享 S3 快照。 |

## 1. 用 `goose.managed_by` 拦截即席误写受管表

由自动化流水线产出的核心表，即使面对持有 Catalog 级 `query:write` 权限的研发人员，也不应允许在交互式终端中被手工插入或删除。当作业携带 `--write-origin managed:gooseflow`（或 HTTP `"write_origin": {"managed": "gooseflow"}`）提交时，GooseDB 会强制校验调用方是否持有 `managed-writer:gooseflow` 角色，并在建表或建视图时自动写入 `goose.managed_by = "gooseflow"` 属性。

```sh
# 以受管流水线身份创建包含原始敏感字段的核心底表
goose -C writer-flock --token-file /run/secrets/gooseflow.token --write-origin managed:gooseflow "
CREATE TABLE IF NOT EXISTS curated.core.customers (
  customer_id BIGINT NOT NULL,
  tenant_region VARCHAR NOT NULL,
  email VARCHAR NOT NULL,
  tax_id VARCHAR NOT NULL,
  tier VARCHAR NOT NULL,
  lifetime_cents BIGINT NOT NULL
) USING iceberg
PARTITION BY (tenant_region)
WITH (FORMAT_VERSION = 3, COMPRESSION = 'zstd(3)')
"
```

打上归属标签后，`goose.managed_by` 会在后续 `CREATE OR REPLACE TABLE`、增量 `INSERT` 与 `OPTIMIZE TABLE` 提交中自动继承保留：

- **拦截即席篡改**：任何使用默认 `write_origin = "adhoc"`（或其他 `managed:<other>` 归属方）提交的 `INSERT`、`UPDATE`、`DELETE`、`ALTER` 或 `DROP` 请求均被立即拒绝并返回 HTTP `403`。
- **防抢注保护**：普通 `adhoc` 调用方无法通过 `WITH (...)` 或 `ALTER TABLE ... SET PROPERTIES (...)` 手工伪造 `goose.managed_by`。
- **可审计应急破窗**：故障恢复期间，仅允许经过认证的 `cluster:admin` 主体显式携带 `--write-origin override` 执行修正，且 `JobRecord.write_origin` 会在作业历史中留存 `"override"` 审计记录。

通过 `system.table_properties` 一键巡检全库受管表的归属围栏状态：

```sql
SELECT catalog_name, schema_name, table_name, key, value
FROM system.table_properties
WHERE key = 'goose.managed_by'
ORDER BY catalog_name, schema_name, table_name;
```

## 2. 用 `SECURITY INVOKER` 持久化视图实现行列脱敏

在面向业务团队的 `shared` Catalog 中发布持久化脱敏视图，让分析师直接查询安全投影，而无需授予原始敏感底表的访问权。`cas`（`iceberg`）与 `iceberg_rest` Catalog 中的持久化视图遵循 Apache Iceberg View Spec v1 存储元数据，并以 `SECURITY INVOKER` 语义实时绑定执行。

```sh
goose -C writer-flock --token-file /run/secrets/gooseflow.token --write-origin managed:gooseflow "
CREATE OR REPLACE VIEW shared.finance.eu_customers_masked AS
SELECT
  customer_id,
  tenant_region,
  CONCAT('***@', SPLIT_PART(email, '@', 2)) AS email_domain,
  SHA256(tax_id) AS tax_id_sha256,
  tier,
  ROUND(lifetime_cents / 100.0, 2) AS lifetime_usd
FROM curated.core.customers
WHERE tenant_region = 'eu-central'
"
```

持久化脱敏视图提供两项安全保障：

1. **零视图定义泄露**：三类视图自省接口均只返回元数据名称，绝不向客户端或 BI 驱动暴露原始视图 SQL 文本、哈希逻辑或行过滤条件（其中 `SHOW VIEWS` 返回 `(view_name, schema_name)`，`system.views` 返回 `(catalog_name, schema_name, view_name)`，`information_schema.views` 返回 `(table_catalog, table_schema, table_name, table_type)`）。
2. **动态类型绑定与防篡改**：每次查询均按 Iceberg 字段 ID 实时绑定上游表最新列类型；使用 `--write-origin managed:gooseflow` 创建的视图同样受 `goose.managed_by` 保护，防止即席会话覆盖脱敏逻辑。

```sql
-- 分析师可正常枚举可用视图列表，但无法读取底层 SQL 定义
SELECT catalog_name, schema_name, view_name
FROM system.views
WHERE catalog_name = 'shared'
ORDER BY schema_name, view_name;
```

## 3. 用 `[profiles.<team>]` 限定团队只读姿态与扫描上限

在 [`Goosefile.toml`](../../reference/workspace-dsl.md) 中通过 `[profiles.<team>]` 为不同业务团队或运行环境打包只读默认项、前缀受限存储凭据与单查询 `timeout` / `max_scan` 硬性护栏。

```toml
# /etc/goose/Goosefile.toml
version = 1

[defaults]
catalog = "shared"
read_only = true

[limits]
timeout = "60s"
max_scan = "10GiB"

[auth.s3_writer]
type = "aws_chain"
region = "us-east-1"
scope = "s3://company-lake/"
internal = true

[auth.s3_reader]
type = "aws_chain"
region = "us-east-1"
scope = "s3://company-lake/"
internal = true

[catalogs.curated]
type = "cas"
uri = "s3://company-lake/curated"
auth = "s3_reader"
read_only = true

[catalogs.shared]
type = "cas"
uri = "s3://company-lake/shared"
auth = "s3_reader"
read_only = true

[profiles.etl]
defaults = { catalog = "curated", read_only = false }
limits = { timeout = "30m", max_scan = "500GiB" }

[profiles.etl.catalogs.curated]
type = "cas"
uri = "s3://company-lake/curated"
auth = "s3_writer"
read_only = false

[profiles.etl.catalogs.shared]
type = "cas"
uri = "s3://company-lake/shared"
auth = "s3_writer"
read_only = false

[profiles.finance]
defaults = { catalog = "shared.finance", read_only = true }
limits = { timeout = "45s", max_scan = "20GiB" }

[profiles.support]
defaults = { catalog = "shared.support", read_only = true }
limits = { timeout = "15s", max_scan = "2GiB" }
```

在 `[auth.s3_writer]` 与 `[auth.s3_reader]` 上开启 `internal = true` 后，IAM 角色凭据仅对服务端显式声明的 Catalog 及 Coordinator `--state-uri` / `--shuffle-uri` 生效，彻底封堵用户通过 `SELECT * FROM 's3://company-lake/...'` 原始路径绕过视图脱敏的越权读取。

上线前可离线审查并比对任意团队 Profile 的合并脱敏结果：

```sh
goose workspace check /etc/goose/Goosefile.toml --profile finance --show --format json
goose workspace check /etc/goose/Goosefile.toml --profile support --show
goose workspace diff /etc/goose/Goosefile.prev.toml /etc/goose/Goosefile.toml --profile support
```

## 4. 在五段式 `goose.toml` 中落地多主体 RBAC

服务端目录角色策略与静态令牌（或 OIDC JWT）映射统一配置在 [`goose.toml`](/reference/configuration) 的 `[auth]` 与 `[auth.catalogs.*]` 中。每个请求令牌解析为 `(subject, tenant, roles, scopes, quota)`（省略 `tenant` 时默认为 `"default"`，用于聚合 WFQ 公平调度权重与监控标签，不会跨 `subject` 共享作业可见性）。

```toml
# /etc/goose/goose.toml
[client]
format = "table"

[connection.reader]
endpoint = "https://bi-flock.internal"
token_file = "/run/secrets/finance-analyst.token"

[execution]
threads = 16
scratch_dir = "/mnt/nvme/goose-scratch"
timeout = "45s"
max_scan = "20GiB"
stage_execution_mode = "auto"

[server]
http = "0.0.0.0:8080"
pg_port = 5432
workspace = "/etc/goose/Goosefile.toml"
read_only = true
shuffle_mode = "direct-tcp"
drain_timeout = "30s"

[auth]
cluster_token_file = "/run/secrets/bi-cluster.token"
default_deny = true

[[auth.tokens]]
subject = "gooseflow-prod"
tenant = "gooseflow"
sha256 = "3d7757915a6a2406265c6608531f935def8d2c861652f2bee8a350f6f4dfe3a5"
roles = ["etl-writer", "managed-writer:gooseflow"]
scopes = ["query:read", "query:write", "query:maintain"]

[[auth.tokens]]
subject = "compactor-svc"
tenant = "maintenance"
sha256 = "6b86b273ff34fce19d6b804eff5a3f5747ada4eaa22f1d49c01e52ddb7875b4b"
roles = ["compactor", "managed-writer:gooseflow"]
scopes = ["query:read", "query:maintain"]

[[auth.tokens]]
subject = "finance-bi"
tenant = "finance"
sha256 = "d4735e3a265e16eee03f59718b9b5d03019c07d8b6c51f90da3a666eec13ab35"
roles = ["finance-analyst"]
scopes = ["query:read"]
quota = { max_memory = "4GiB", max_timeout = "45s", max_scan = "20GiB", max_concurrency = 4 }

[[auth.tokens]]
subject = "support-portal"
tenant = "default"
sha256 = "4e07408562bedb8b60ce05c1decfe3ad16b72230967de01f640b7e4729b49fce"
roles = ["support-agent"]
scopes = ["query:read"]
quota = { max_memory = "1GiB", max_timeout = "15s", max_scan = "2GiB", max_concurrency = 8 }

[auth.catalogs.curated]
allow_roles = ["etl-writer", "finance-analyst", "support-agent"]
maintain_roles = ["compactor", "etl-writer"]
write_roles = ["etl-writer"]

[auth.catalogs.shared]
allow_roles = ["finance-analyst", "support-agent", "etl-writer"]
write_roles = ["etl-writer"]
```

通过向 `POST /api/v1/query` 发送 `dry_run: true` 可在不扫描对象存储、不创建后台作业的前提下预校验角色权限与输出列类型；变更 `[auth.catalogs.*]` 或轮换令牌摘要后可在线原子热重载，无需中断在途查询：

```sh
# 以 finance-bi 身份零执行预检视图读取权限与输出 Schema
curl -fsS https://bi-flock.internal/api/v1/query \
  -H "Authorization: Bearer $(cat /run/secrets/finance-analyst.token)" \
  -H 'Content-Type: application/json' \
  -d '{
    "sql": "SELECT tier, COUNT(*) AS customers, SUM(lifetime_usd) AS total_usd FROM shared.finance.eu_customers_masked GROUP BY tier",
    "dry_run": true
  }'

# 在线原子热重载 Goosefile.toml 与 goose.toml 鉴权策略（需 cluster:admin）
goose workspace reload -C admin-bi
```

## 5. 用写入 Flock 与 `--read-only` 只读 Flock 物理隔离读写负载

为彻底避免全量回刷与后台压实冲击低延迟 BI 看板的内存池、Shuffle 带宽或本地 NVMe 块缓存，让两套独立 Flock 挂载同一份 S3 仓库（详见 [跨 Flock 共享数据](../share-across-flocks.md)）：

```sh
# 1. 写入 Flock：启用可写 Profile、批式 Shuffle/AQE 与显式 S3 Shuffle 前缀
GOOSE_PROFILE=etl goose serve \
  --config /etc/goose/writer-goose.toml \
  -w /etc/goose/Goosefile.toml \
  --shuffle-mode auto \
  --shuffle-uri s3://company-lake/etl-shuffle \
  --scratch-dir /mnt/nvme/goose-writer-scratch

# 2. 只读分析 Flock：进程级 --read-only 硬锁，专供 BI 与多租户分析师查询
GOOSE_PROFILE=finance goose serve \
  --config /etc/goose/goose.toml \
  -w /etc/goose/Goosefile.toml \
  --read-only \
  --scratch-dir /mnt/nvme/goose-reader-scratch
```

- **`--read-only` 纵深防御**：以 `--read-only`（`[server].read_only = true`）启动只读 Flock 后，即使高权限令牌被误发往该集群，HTTP 与 PGWire 入口也会无条件拦截一切写 SQL、`POST /api/v1/uploads` 与单请求 `workspace` 覆盖。
- **跨集群快照保留窗口**：由于只读 Flock 零锁直读不可变 S3 文件，在写入 Flock 上执行 `OPTIMIZE TABLE ... WITH (EXPIRE_SNAPSHOTS, OLDER_THAN '24h', RETAIN_LAST 10)` 时，务必将 `OLDER_THAN` 设为所有只读 Flock 最长查询超时的 `2×` 以上（例如只读超时 `45s` 时保留 `24h`）。

## 相关指南与参考

- [跨 Flock 共享数据](../share-across-flocks.md) — 跨 Flock 共享与隔离边界及快照保留窗口。
- [安全与多租户部署](../cluster/security-and-deployment.md) — OIDC/JWKS 验签、集群密钥无停机轮换与 SSRF 防护。
- [`Goosefile.toml` 参考](../../reference/workspace-dsl.md) · [`goose.toml` 与环境变量 (EN)](/reference/configuration) · [系统视图与会话配置 (EN)](/reference/sql/system-views)
