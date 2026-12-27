---
title: 参考手册速查目录
description: 六大分类技术参考目录与可运行最小样例——涵盖稳定契约、SQL、CLI、Goosefile、HTTP API、goose-profile-v1、Python/C11 及文件格式。
source: /reference/index
---

# 参考手册速查目录

GooseDB 的权威技术规格手册，按 **6 大分类** 组织并附带可直接复制运行的最小样例，帮你 5 秒定位到具体的子句、参数、接口或格式约定。面向角色的日常流程请参阅 [使用指南](../guide/index.md)。

## 5 秒速查表

| 你想查… | 直达页面 | 一行最小样例 |
| --- | --- | --- |
| `SELECT`、`QUALIFY`、`ASOF JOIN`、`PIVOT`、时间旅行 | [查询语法 (EN)](/reference/sql/queries) | `FROM orders SELECT * EXCLUDE (raw) QUALIFY row_number() OVER (...) = 1;` |
| 标量、`Variant`、聚合与窗口内置函数 | [SQL 函数索引 (EN)](/reference/sql/functions) | `SELECT DATE_BIN(INTERVAL '5 minutes', ts), APPROX_COUNT_DISTINCT(uid) FROM events;` |
| 溢出检查、类型转换、`TRY_*`、`Decimal128`、`Variant` | [数据类型 (EN)](/reference/sql/data-types) · [类型规则 (EN)](/reference/sql/type-rules) | `SELECT TRY_CAST('42' AS BIGINT), PARSE_JSON('{"k":1}')['k']::INT;` |
| `CREATE TABLE`、`INSERT`、`COPY TO`、`OPTIMIZE`、`system.*` | [DDL / DML 与维护 (EN)](/reference/sql/dml-and-ddl) | `COPY (SELECT * FROM sales) TO './out.parquet' WITH (FORMAT PARQUET, COMPRESSION 'ZSTD(3)');` |
| `goose` 12 个子命令、参数、REPL 点命令、`goose.toml` | [CLI 参考 (EN)](/reference/cli) | `goose sql -f report.sql --format markdown` · `goose workspace reload` |
| 声明式 Catalog、`[auth.*]` 凭据、`[profiles.*]` | [Workspace DSL（Goosefile）](./workspace-dsl.md) | `goose workspace check ./Goosefile.toml --posture remote --format json` |
| HTTP `/api/v1/query`、`/api/v1/jobs`、`/metrics`、Web Console | [HTTP API 与控制台 (EN)](/reference/api/protocols-and-console) | `curl -sS "$URL/api/v1/query" -H 'Content-Type: application/json' -d '{"sql":"SELECT 1"}'` |
| 标准 `.gprof.jsonl` 剖析格式、4 阶段压缩与脱敏 | [Profile 格式（`goose-profile-v1`）](./profile-format.md) | `goose --perf-out query.gprof.jsonl "CALL sample_query('tpch', 6)"` |
| `pygoose` 会话、惰性 `Relation`、Arrow `PyCapsule`、远端 `Job` | [Python API (EN)](/reference/clients/python) | `pygoose.read("./orders.parquet").filter("amount > 0").to_pylist()` |
| 16 符号 C11 ABI（`goose.h`）与 Arrow C Stream | [C11 ABI (EN)](/reference/clients/c-abi) | `goose_db_open` → `goose_session_query_arrow_stream` → `goose_session_last_error_json` |
| Parquet、Iceberg v1–v3、CSV/JSONL 与原生 `.goose` | [开放格式 (EN)](/reference/formats/open-formats) · [`.goose` 格式 (EN)](/reference/formats/goose-format) | `SELECT * FROM read_iceberg('s3://bucket/warehouse/orders', snapshot_id = 42);` |
| SemVer 分级、`GOOSE_*` 环境变量白名单与术语 | [v1.0 稳定契约](./stability.md) · [术语表 (EN)](/reference/glossary) | Tier-1 `GOOSE_CONNECT`、`GOOSE_TOKEN`、`GOOSE_WORKSPACE`、`GOOSE_STATE_URI` |

---

## 01 · 稳定契约与术语

| 页面 | 涵盖内容 |
| --- | --- |
| [v1.0 稳定接口与环境变量白名单](./stability.md) | 五大产品架构不变量、Tier 1/2/3 SemVer 兼容承诺、`bsize` 单位规则、C11 `struct_size` 演进与公开 `GOOSE_*` 白名单。 |
| [术语表 (EN)](/reference/glossary) | Flock、Morsel、Stage、Exchange、GooseFrame、TrustPosture 等跨文档核心术语定义。 |

## 02 · SQL 语言

| 页面 | 涵盖内容 |
| --- | --- |
| [查询语法 (EN)](/reference/sql/queries) | `SELECT` 与 `FROM` 前置、`* EXCLUDE/REPLACE/RENAME/ILIKE`、`COLUMNS('regex')`、`ASOF JOIN`、Iceberg `AT (...)`、`GROUP BY ALL`、`QUALIFY`、`PIVOT` / `UNPIVOT`、CTE 与实验性可组合管道（`ScopeQL`）。 |
| [数据类型与表达式 (EN)](/reference/sql/data-types) | 完整类型矩阵、字面量、溢出检查、`TRY_*` 容错函数、位运算与 `Variant` 索引。 |
| [SQL 类型推导规则 (EN)](/reference/sql/type-rules) | 隐式拓宽、变参公共类型、`DIV` 与 `/` 规则、函数重载决议与 `NOT IN` 语义。 |
| [SQL 函数索引 (EN)](/reference/sql/functions) | 数值、字符串/二进制/正则、时间/时序、条件/哈希/编码、数组/Map/`Variant`、聚合、窗口、`read_<format>` 与 `iceberg_*` 表函数。 |
| [DDL、DML 与表维护 (EN)](/reference/sql/dml-and-ddl) | `CREATE TABLE ... USING <format>`、`CLONE`、`TEMP` 表、`INSERT [OVERWRITE]`、`COPY ... WITH (...)`、`REGISTER TABLE`、`OPTIMIZE TABLE`、`system.*` 视图与 `SHOW`/`SET`。 |

```sql
-- 典型分析查询：时间截断 + GROUP BY ALL + QUALIFY 组内 Top 3
FROM sample.tpch.orders
SELECT
  o_orderpriority AS priority,
  DATE_TRUNC('month', o_orderdate) AS month,
  COUNT(*) AS orders,
  SUM(o_totalprice) AS revenue
GROUP BY ALL
QUALIFY ROW_NUMBER() OVER (PARTITION BY priority ORDER BY revenue DESC) <= 3
ORDER BY priority, revenue DESC;
```

## 03 · CLI 与工作区配置

| 页面 | 涵盖内容 |
| --- | --- |
| [CLI 参考（`goose`）(EN)](/reference/cli) | 全部 12 个子命令（`mcp`、`inspect`、`diff`、`copy`、`completions`、`sql`、`ui`、`serve`、`worker`、`job`、`flock`、`workspace`）、参数、5 段式 `goose.toml` 优先级、6 种正交输出格式与 REPL 点命令。 |
| [Workspace DSL（`Goosefile`）](./workspace-dsl.md) | 声明式 `[catalogs.*]`、`[tables.*]`、`[views.*]`、`[auth.*]`、`[limits]`、`[profiles.*]`、`include`、`job:<ref>` 及信任姿态边界。 |

```sh
# 校验工作区、以 Markdown 输出查询结果，并热重载运行中的 Coordinator
goose workspace check ./Goosefile.toml --format json
goose sql -w ./Goosefile.toml "SELECT region, COUNT(*) FROM sales GROUP BY 1" --format markdown
goose workspace reload -C http://127.0.0.1:8080 --token "$GOOSE_ADMIN_TOKEN"
```

## 04 · 服务协议、监控指标与剖析格式

| 页面 | 涵盖内容 |
| --- | --- |
| [HTTP API、Prometheus 指标与控制台 (EN)](/reference/api/protocols-and-console) | `/api/v1/query`、`/api/v1/jobs`（控制面、流式 `/results`、`/profile`）、`/api/v1/uploads`、`/api/v1/cluster`、`/metrics` 与四工作区 Web Console（`SQL ⌘1`、`Jobs ⌘2`、`Cluster ⌘3`、`Profile ⌘4`）。 |
| [Profile 格式（`goose-profile-v1`）](./profile-format.md) | 标准 `.gprof.jsonl` NDJSON 剖析格式、4 阶段确定性体积压缩（默认 `16 MiB` / 上限 `64 MiB`）、SQL 脱敏与 CLI/HTTP 导出。 |

```sh
# HTTP dry_run 预览查询计划，并导出脱敏版 goose-profile-v1 剖析文件
curl -fsS -X POST http://127.0.0.1:8080/api/v1/query \
  -H 'Content-Type: application/json' \
  -d '{"sql":"SELECT COUNT(*) FROM sample.tpch.orders","dry_run":true}'

curl -fsS "http://127.0.0.1:8080/api/v1/jobs/$JOB_ID/profile?redacted=true&max_bytes=4194304" \
  -o query.gprof.jsonl
```

## 05 · 客户端 API 与 ABI

| 页面 | 涵盖内容 |
| --- | --- |
| [Python API（`pygoose`）(EN)](/reference/clients/python) | `connect`、`Session`（含 `.fork()`）、`read`、`table`、`sql`、惰性 `Relation`（含 `.write(...)`）、`Job`、`QueryResult`、`pygoose.dbapi`（PEP 249 `Cursor` 与异常）、`Flock` 算力路由与 Arrow `PyCapsule`。 |
| [C11 ABI（`goose.h`）(EN)](/reference/clients/c-abi) | 全部 16 个 `GOOSE_API` 导出符号、`struct_size` ABI 兼容规则、结构化错误 JSON 与 Arrow C Stream 所有权契约。 |

```python
import pygoose

with pygoose.connect() as db:
    rows = db.sql("SELECT r_regionkey, r_name FROM sample.tpch.region ORDER BY 1").fetchall()
```

## 06 · 存储与文件格式

| 页面 | 涵盖内容 |
| --- | --- |
| [开放表与文件格式 (EN)](/reference/formats/open-formats) | Parquet、Apache Iceberg（读 v1–v3，写 v2–v3）、CSV/TSV、JSONL/NDJSON、压缩算法与云对象存储 URI 方案。 |
| [原生 `.goose` 格式 (EN)](/reference/formats/goose-format) | 单文件列存容器、支持类型、按列 `ENCODING`/`COMPRESSION` 覆盖、多级裁剪与 `OPTIMIZE` 合并（二进制线协议见 [架构第 10 章 (EN)](/architecture/goose-format-spec)）。 |

```sql
-- 读取指定 Iceberg 快照并导出为 ZSTD 压缩 Parquet
COPY (
  SELECT * FROM read_iceberg('./warehouse/sales/orders', snapshot_id => 48291042)
) TO './orders_snapshot.parquet' WITH (FORMAT PARQUET, COMPRESSION 'ZSTD(3)');
```
