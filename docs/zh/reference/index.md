---
title: 参考手册
description: GooseDB v1.0 权威技术参考手册——涵盖 SQL、CLI、Goosefile.toml、goose.toml 与环境变量、HTTP API、Python/Go/TypeScript/C11 客户端及存储格式。
source: /reference/index
---

# 参考手册

本目录提供 GooseDB `v1.0` 的精确语法、系统视图结构、命令行标志、TOML 配置、HTTP 报文规范、SDK 签名与版本稳定策略。按角色组织的日常任务教程请参阅 [使用指南](../guide/index.md)。

## 5 秒速查表

| 查找主题 | 直达参考页 | 最小示例 |
| --- | --- | --- |
| `SELECT`、`QUALIFY`、`ASOF JOIN`、`PIVOT`、时间旅行 | [SELECT 与查询 (EN)](/reference/sql/queries) | `SELECT region, COUNT(*) AS n FROM orders WHERE status = 'F' GROUP BY region;` |
| `CREATE TABLE`、`CLONE`、`INSERT`、`MERGE`、`COPY`、`OPTIMIZE` | [DDL、DML 与 OPTIMIZE (EN)](/reference/sql/dml-and-ddl) | `COPY (SELECT * FROM sales) TO './out.parquet' WITH (FORMAT PARQUET, COMPRESSION 'ZSTD(3)');` |
| `system.*`、`information_schema.*`、`SHOW`、`DESCRIBE`、`SET` | [系统视图与会话配置 (EN)](/reference/sql/system-views) | `SELECT catalog_name, schema_name, table_name, format FROM system.tables;` |
| 列存数据类型、`Decimal128`、`Variant`、`TRY_CAST` | [数据类型 (EN)](/reference/sql/data-types) | `SELECT TRY_CAST('42' AS BIGINT), PARSE_JSON('{"k":1}')['k']::INT;` |
| 变参公共类型拓宽、`DIV` 与 `/`、重载决议、`NOT IN` | [类型转换规则 (EN)](/reference/sql/type-rules) | `SELECT -7 DIV 2 AS int_quot, -7 / 2 AS float_quot;` |
| 标量、聚合、窗口、`read_<format>` 与 `iceberg_*` 表函数 | [内置函数 (EN)](/reference/sql/functions) | `SELECT * FROM iceberg_snapshots('lake.sales.orders');` |
| 根命令 `goose` SQL 过滤器、8 个子命令、MCP 与内联 REPL | [CLI (`goose`) (EN)](/reference/cli) | `goose -c "SUMMARIZE './orders.parquet'"` · `goose ui ./orders.parquet` |
| 声明式 Catalog（`cas`、`iceberg_rest`、`remote`）、`[auth.*]` | [`Goosefile.toml`](./workspace-dsl.md) | `goose workspace check ./Goosefile.toml --show --format json` |
| 5 段式 `goose.toml` 配置优先级与 `GOOSE_*` 环境变量 | [`goose.toml` 与环境变量 (EN)](/reference/configuration) | `GOOSE_MEMORY_LIMIT=4GiB goose --config ./goose.toml "SELECT 1"` |
| `/api/v1/query`、`/api/v1/jobs`、`/api/v1/uploads`、控制台 | [HTTP API 与 Web 控制台 (EN)](/reference/api/protocols-and-console) | `curl -fsS "$URL/api/v1/query" -H 'Content-Type: application/json' -d '{"sql":"SELECT 1"}'` |
| `pygoose` 会话、惰性 `Relation`、Arrow `PyCapsule`、`dbapi` | [Python (`pygoose`) (EN)](/reference/clients/python) | `pygoose.read("./orders.parquet").filter("amount > 0").to_pylist()` |
| 零依赖 Go（`sdks/go`）与 TypeScript（`sdks/typescript`）SDK | [Go 与 TypeScript SDK (EN)](/reference/clients/sdks) | `db.Query(ctx, "SELECT r_name FROM sample.tpch.region WHERE r_regionkey = $k", ...)` |
| 16 符号 C11 头文件（`goose.h`）与 Arrow C Stream 所有权 | [C11 ABI (`goose.h`) (EN)](/reference/clients/c-abi) | `goose_db_open` → `goose_session_query_arrow_stream` → `goose_session_last_error_json` |
| Parquet、Apache Iceberg v1–v3、CSV、TSV、JSONL 与 Avro | [Parquet、Iceberg、CSV 与 JSONL (EN)](/reference/formats/open-formats) | `SELECT * FROM read_iceberg('s3://bucket/warehouse/orders', snapshot_id => 42);` |
| 单文件列存容器 `.goose`（`v1.0`） | [原生 `.goose` 格式 (EN)](/reference/formats/goose-format) | `COPY (SELECT * FROM sales) TO './sales.goose' WITH (FORMAT GOOSE, OVERWRITE TRUE);` |
| 可流式 `.gprof.jsonl`（`goose-profile-v1`）执行剖析规范 | [Profile 格式 (`.gprof.jsonl`)](./profile-format.md) | `goose --perf-out query.gprof.jsonl -c "CALL sample_query('tpch', 6)"` |
| SemVer 分级、架构不变量与核心术语定义 | [v1.0 稳定策略](./stability.md) · [术语表 (EN)](/reference/glossary) | Tier-1 SQL、CLI、HTTP `/api/v1/*`、`Goosefile.toml`、`goose.toml`、C11 ABI、`pygoose` |

---

## SQL

| 页面 | 范围 |
| --- | --- |
| [SELECT 与查询 (EN)](/reference/sql/queries) | `WITH [RECURSIVE]`、`SELECT [DISTINCT \| DISTINCT ON]`、`* EXCLUDE/REPLACE/RENAME/ILIKE`、`COLUMNS('regex')`、`JOIN` / `LATERAL` / `ASOF JOIN`、`AT (VERSION \| TIMESTAMP \| BRANCH \| TAG => ...)`、`GROUP BY ALL` / `ROLLUP` / `CUBE` / `GROUPING SETS`、`WINDOW` 与 `QUALIFY`、`PIVOT` / `UNPIVOT`、`UNNEST`、`TABLESAMPLE` 与 `SUMMARIZE`。 |
| [DDL、DML 与 OPTIMIZE (EN)](/reference/sql/dml-and-ddl) | `CREATE [OR REPLACE] [TEMP] TABLE ... [USING <format>] [PARTITION BY (...)] [LOCATION '...'] [WITH (...)]`、零拷贝 `CLONE`、`REGISTER TABLE`、`CREATE/DROP SCHEMA`、`CREATE/DROP VIEW`、`ALTER TABLE`、`DROP TABLE [PURGE]`、`INSERT [OVERWRITE] ... [WITH (expected_version = ..., commit.<k> = ...)]`、行级 `UPDATE` / `DELETE` / `MERGE INTO`、`COPY ... TO/FROM` 与 `OPTIMIZE`。 |
| [系统视图与会话配置 (EN)](/reference/sql/system-views) | 只读 `system.{catalogs,schemas,tables,views,columns,table_properties,settings,functions}` 与 `information_schema.{schemata,tables,views,columns}`、`SHOW`、`DESCRIBE` 及 `SET` / `RESET` 单调沙箱配置。 |
| [数据类型 (EN)](/reference/sql/data-types) | 有符号/无符号定宽整数、IEEE 754 浮点数、`Decimal(1..=38, s)`、`Utf8`、`Binary`、UTC `Date32` 与 `TimestampMicros`、半结构化 `Variant`、溢出检查与 `TRY_*` 辅助函数。 |
| [类型转换规则 (EN)](/reference/sql/type-rules) | 顺序无关变参公共类型决议、`DIV` 与 `/`、函数重载选择、浮点数全序规则及三值逻辑 `NOT IN`。 |
| [内置函数 (EN)](/reference/sql/functions) | 数值、字符串/二进制/正则、UTC 时间与时序、条件/哈希/编码、数组/Map/`Variant`、聚合、窗口、`read_<format>` 与 `iceberg_{snapshots,history,files,manifests,partitions,diff}` 表函数。 |

```sql
SELECT
  o_orderpriority AS priority,
  DATE_TRUNC('month', o_orderdate) AS order_month,
  COUNT(*) AS orders,
  SUM(o_totalprice) AS revenue
FROM sample.tpch.orders
GROUP BY ALL
QUALIFY ROW_NUMBER() OVER (PARTITION BY priority ORDER BY revenue DESC) <= 3
ORDER BY priority, revenue DESC;
```

## CLI 与配置

| 页面 | 范围 |
| --- | --- |
| [CLI (`goose`) (EN)](/reference/cli) | 根命令 Unix SQL 过滤器与内联 REPL、8 个子命令（`completions`、`mcp`、`ui`、`serve`、`worker`、`flock`、`job`、`workspace`）、非 TTY 纯净 TSV、`-o` 写出、退出码与 10 个客户端点命令。 |
| [`Goosefile.toml`](./workspace-dsl.md) | 声明式 `[catalogs.<name>]`（`cas` / `iceberg`、`iceberg_rest`、`directory`、`goose`、`sample`、`remote`）、`[tables.<name>]`、`[views.<name>]`、`[auth.<name>]`、`[limits]`、`[profiles.<name>]`、`include`、`job:<ref>` 及信任姿态规则。 |
| [`goose.toml` 与环境变量 (EN)](/reference/configuration) | 4 层配置优先级、5 段式 `goose.toml` 完整键表（`[client]`、`[connection.<name>]`、`[execution]`、`[server]`、`[auth]`）、cgroup 内存自适应规则与公开 Tier-1 `GOOSE_*` 环境变量详表。 |

## API 与 SDK

| 页面 | 范围 |
| --- | --- |
| [HTTP API 与 Web 控制台 (EN)](/reference/api/protocols-and-console) | `/api/v1` 清单、`POST /api/v1/query`（`dry_run`、`ephemeral`）、`/api/v1/jobs*`（`/results`、`/profile`）、带 `X-Content-SHA256` 校验的 `/api/v1/uploads*`、`/api/v1/cluster*`、`/metrics` 与四页签 Web Console。 |
| [Python (`pygoose`) (EN)](/reference/clients/python) | 零依赖进程内嵌入、远程 HTTP 与 Flock `Session`（`.fork()`）、惰性 `Relation`（`.write()`）、`QueryResult` Arrow `PyCapsule` 零拷贝、`Job` 及 PEP 249 `pygoose.dbapi`。 |
| [Go 与 TypeScript SDK (EN)](/reference/clients/sdks) | 零依赖 Go（`github.com/GeeseLabs/GooseDB/sdks/go`）与 TypeScript（`sdks/typescript/goose.ts`）客户端签名、64 位整数与 `Decimal` 无损解码、两阶段上传、`write_origin` 与取消语义。 |
| [C11 ABI (`goose.h`) (EN)](/reference/clients/c-abi) | 16 个 `GOOSE_API` 导出函数、`struct_size` 前缀兼容协商、语句级本地 Arrow 表绑定、结构化错误 JSON 与 Arrow C Stream 所有权契约。 |

## 存储与格式

| 页面 | 范围 |
| --- | --- |
| [Parquet、Iceberg、CSV 与 JSONL (EN)](/reference/formats/open-formats) | Parquet、零运维 `cas`（`_catalog/`）与 REST Apache Iceberg v1–v3、`goose.managed_by` 写入围栏、压缩健康水位、CSV/TSV/JSONL/Avro 读写选项与对象存储 URI 方案。 |
| [原生 `.goose` 格式 (EN)](/reference/formats/goose-format) | `v1.0` 单文件列存容器（`GOOSEDB1`、`FooterEnvelope::V1`、`VarlenOffsets`）、SQL 类型映射、列级 `ENCODING` / `COMPRESSION` 与三级裁剪索引。 |
| [Profile 格式 (`.gprof.jsonl`)](./profile-format.md) | `goose-profile-v1` NDJSON 记录结构（`header`、`tick`、`mem`、`lanes`、`summary`）、4 阶段体积预算压缩与脱敏导出。 |

## 附录

| 页面 | 范围 |
| --- | --- |
| [v1.0 稳定策略](./stability.md) | 五大产品架构不变量、Tier 1 / Tier 2 / Tier 3 SemVer 兼容承诺、JSON/TOML 线协议规则、`bsize` 字节单位与 C11 `struct_size` 演进规则。 |
| [术语表 (EN)](/reference/glossary) | `Database`、`Flock`、`Session`、`Workspace`、`Catalog`、`Job`、`profile` / `node-size` / `perf` 等核心概念与引擎内部术语定义。 |
