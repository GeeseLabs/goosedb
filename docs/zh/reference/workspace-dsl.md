---
title: Goosefile.toml
description: Goosefile.toml 工作区参考规范——声明式 Catalog（cas、iceberg_rest、directory、goose、sample、remote）、表、视图、作用域凭据、限额、Profile 覆盖与信任姿态。
source: /reference/workspace-dsl
---

# `Goosefile.toml`

`Goosefile.toml`（或无扩展名的 `Goosefile`）是 GooseDB 用于声明 Catalog、外部数据表、SQL 视图、作用域存储凭据、扫描/超时限额与多环境 Profile 覆盖的 TOML 工作区规范。HTTP 接口（`/api/v1/query`、`/api/v1/jobs`）与嵌入式 FFI/SDK 同时接受等价的内存 JSON 工作区对象（`{...}`）。

节点线程数、内存池上限、暂存目录、`stage_execution_mode`、`[server]` 及客户端鉴权令牌属于运行时配置，统一在 [`goose.toml`](/reference/configuration) 中声明，不放入 `Goosefile.toml`。

## 发现规则与信任姿态

| 信任姿态 | 触发条件 | 安全边界 |
| --- | --- | --- |
| **`TrustedHost`** | 显式传入 `-w Goosefile.toml`、`goose serve` 的 `[server].workspace` 或离线 `goose workspace check` | 允许 `read_only = false` 可写目录/表、`include` 引用、本地路径以及 `{ env = ... }` / `{ file = ... }` / `aws_chain` 宿主凭据源。 |
| **`UntrustedProject`** | 本地 `goose sql` 自动发现当前目录下的 `./Goosefile.toml` 或 `./Goosefile`（`--no-workspace` 可禁用） | 自动将所有 `read_only = false` 的目录与表降级为只读并输出告警，防止审阅前发生意外写入；确认后显式传入 `-w Goosefile.toml` 即可开启写入。 |
| **`RemoteUntrusted`** | HTTP `/api/v1/query` 或 `/api/v1/jobs` 请求体中的 `workspace`、远端 `s3://` `--workspace` 或 `read_only` 嵌入会话 | 拒绝 `include`、宿主环境变量/文件/`aws_chain` 凭据、本地文件路径、`internal = true` 运营密钥及内网/回环/云元数据 SSRF 地址。 |

## 完整示例

```toml
version = 1
include = ["base.toml"]

[defaults]
catalog = "lake"
read_only = false

[limits]
timeout = "30s"
max_scan = "2GiB"

[auth.lake_s3]
type = "aws_chain"
region = "us-east-1"
scope = "s3://company-lake/"

[catalogs.lake]
type = "cas"
uri = "./warehouse"
read_only = false
description = "零外部依赖 CAS 湖仓目录"

[catalogs.raw]
uri = "./events"

[tables.fx_rates]
uri = "./reference/fx_rates.csv"
format = { type = "csv", header = true }

[views.recent_events]
sql = '''
SELECT *
FROM raw.events
ORDER BY event_ts DESC
LIMIT 100
'''

[profiles.prod.limits]
timeout = "2m"
max_scan = "20GiB"

[profiles.prod.catalogs.lake]
type = "cas"
uri = "s3://company-lake/warehouse"
auth = "lake_s3"
read_only = false
```

## 顶层字段与 `[catalogs.<name>]`

所有分段均开启 `deny_unknown_fields` 严格校验：

- **`version`**：可选整数，显式声明时必须为 `1`。
- **`include`**：可选相对路径列表（按声明顺序合并被包含文件，随后合并当前文件，最后叠加 `--profile` 选中的 `[profiles.<name>]`；相对路径均以声明该字段的文件所在目录为基准）。
- **`[defaults]`**：仅接受 `catalog`（`"<catalog>"` 或 `"<catalog>.<schema>"`）与 `read_only`（`bool`）。
- **`[limits]`**：仅接受 `timeout`（如 `"30s"`、`"2m"`）与 `max_scan`（如 `"512MiB"`、`"10GiB"`）。

存储类 Catalog 默认 `read_only = true`，需写入时显式设 `read_only = false`：

| `type` | 关键字段 | 行为说明 |
| --- | --- | --- |
| `"cas"` *(别名 `"iceberg"`、`"iceberg_s3"`)* | `uri`，可选 `auth`、`read_only`、`limits`、`description` | 内置零运维对象存储与本地目录 CAS Catalog，在仓库根路径 `_catalog/` 下维护 `_catalog/catalog_meta.json`、命名空间、表指针与 Iceberg View v1 视图指针，支持 `iceberg`、`parquet`、`goose` 等多格式表并通过 S3 条件写（`If-None-Match` / `If-Match`）或本地锁文件 + 原子重命名提交。`type = "iceberg"` 作为兼容别名完全支持。 |
| `"iceberg_rest"` | `uri`，可选 `warehouse`、`prefix`、`auth`、`sigv4_region`、`sigv4_service`、`read_only`、`limits` | 标准 Apache Iceberg REST Catalog 客户端，支持临时下发存储凭据与 AWS SigV4 签名（`s3tables`、`glue`）。 |
| `"directory"` *(本地目录自动推断)* | `uri`，可选 `auth`、`read_only`、`limits` | 直接从本地目录或对象存储前缀发现 Parquet、Hive 分区目录、Iceberg 表目录、CSV/TSV、JSONL、Avro 与 `.goose` 文件。 |
| `.goose` 文件 *(或 `type = "goose"`)* | `uri = "./data.goose"`，可选 `read_only` | 单文件本地列存工作集容器（实验性；默认只读，不提供多进程并发写事务）。 |
| `"sample"` | `dataset`（`"tpch"` \| `"telemetry"` \| `"market"`），可选 `sf`、`seed` | 内置确定性零 I/O 示例与基准数据集生成器（始终只读）。 |
| `"remote"` | `endpoint`，可选 `auth`、`read_only` | 联邦远端 GooseDB Coordinator（`http(s)://...`）。 |

## 联邦远端目录、`job:<ref>` 表与 `[auth.<name>]`

- **联邦远端目录（`type = "remote"`）**：需显式传入 `-w FILE`，通过 `auth` 引用 `bearer` 或 `oauth2` 凭据。设 `read_only = false` 可在语句全部数据源与目标均属于同一远端 `endpoint` 时转发写入；混用本地文件与远端目录的语句会被拒绝（可用 `EXPLAIN PLACEMENT <sql>` 离线预览路由）。
- **缓存作业结果表（`uri = "job:<ref>"`）**：在 `[tables.<name>]` 中声明 `uri = "job:@nightly"`（支持 `job_...`、`<connection>:<job_id>`、`@last`、`@<tag>`），首次查询自动下载并缓存至本地只读 `.goose` 文件，后续会话直接离线读取。
- **作用域凭据（`[auth.<name>]`）**：支持 `s3`、`aws_chain`、`oidc_sts`、`gcs`、`azure`、`bearer`、`oauth2` 与 `passthrough`。密钥字段采用 `{ env = "..." }`、`{ file = "..." }` 或 `{ literal = "..." }`，通过 `scope` 按最长 URI 前缀匹配；服务端 `Goosefile.toml` 中的 `s3` / `aws_chain` 可设 `internal = true`，将凭据严格隔离给 `--state-uri`、`--shuffle-uri` 与服务端显式绑定的 `[catalogs.*]`。

## 校验、溯源与导出命令

```sh
goose workspace init
goose workspace check ./Goosefile.toml
goose workspace check ./Goosefile.toml --show --profile prod --format json
goose workspace check ./Goosefile.toml --online
goose workspace check --schema
goose workspace diff ./base.toml ./candidate.toml --profile prod
```

在本地交互式 REPL 中执行 `.workspace save [snapshot.toml]` 可将会话内的 `ATTACH`、`USE` 与 `CREATE VIEW` 导出为 TOML（拒绝覆盖已有文件或写出明文密钥）。
