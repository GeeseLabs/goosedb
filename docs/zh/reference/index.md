---
title: 参考手册
description: GooseDB SQL 方言、Goosefile (Goosefile)、CLI 与客户端 API、文件格式、HTTP 协议、监控指标、Web Console 与术语表的技术规格索引。
source: /reference/index
---

# 参考手册

本节提供 GooseDB 的扁平技术规格查阅手册，涵盖声明式 `Goosefile` 工作区语法、SQL 类型与语义规则、命令行与语言客户端接口、开放表/文件格式及 Coordinator HTTP 协议。面向任务的上手流程请参阅 [用户指南](../guide/index.md)。

## 稳定契约与配置

| 页面 | 涵盖内容 |
| --- | --- |
| [v1.0 稳定接口与约定契约](./stability.md) | 五大产品不变量、Tier 1/2/3 兼容分层、`bsize` 单位规则、C11 前缀兼容与公开 `GOOSE_*` 环境变量白名单 |
| [Goosefile (`Goosefile`)](./workspace-dsl.md) | 声明式 Catalog 挂载、作用域凭据（S3 / 阿里云 OSS ECS RAM Role / GCS / Azure / OAuth2）、会话参数、`goose workspace` 子命令以及受信任宿主与远程作业安全策略 |

## SQL 语言与函数

| 页面 | 涵盖内容 |
| --- | --- |
| [SQL 数据类型与表达式 (EN)](../../reference/sql/data-types.md) | 类型矩阵、字面量、溢出检查、类型转换、`TRY`、位运算符与半结构化 `Variant` |
| [SQL 类型推导规则 (EN)](../../reference/sql/type-rules.md) | 隐式类型拓宽、变参公共类型、`DIV` 与 `/` 除法规则、函数重载决议及 `NOT IN` 三值逻辑语义 |
| [查询语法与子句 (EN)](../../reference/sql/queries.md) | `SELECT`、关联（Joins）、`PIVOT` / `UNPIVOT`、`UNNEST`、CTE、窗口帧与分组集合 |
| [SQL 函数索引 (EN)](../../reference/sql/functions.md) | 标量函数、聚合函数、窗口函数与表值函数的完整签名与说明 |
| [DML、DDL 与表维护 (EN)](../../reference/sql/dml-and-ddl.md) | `CREATE TABLE`、`INSERT [OVERWRITE]`、`COPY TO`、`REGISTER TABLE`、`OPTIMIZE` 与 `information_schema` 元数据自省 |

## CLI 与客户端 API

| 页面 | 涵盖内容 |
| --- | --- |
| [CLI 与配置参数 (EN)](../../reference/cli.md) | `goose` 各子命令参数、TOML 配置文件层级、环境变量与退出状态码 |
| [Python API (`pygoose`) (EN)](../../reference/clients/python.md) | 零依赖 `pygoose` 连接、并发会话、参数化查询与 Apache Arrow C Stream 零拷贝消费接口 |
| [C11 ABI 与头文件 (`goose.h`) (EN)](../../reference/clients/c-abi.md) | 稳定的 16 符号 C11 ABI 生命周期、内存所有权、流式结果集与错误码契约 |

## HTTP API、监控指标与 Web Console

| 页面 | 涵盖内容 |
| --- | --- |
| [HTTP 协议、Prometheus 指标与控制台 (EN)](../../reference/api/protocols-and-console.md) | `/api/v1/jobs` 控制面与 Arrow IPC 数据面、Notebook 存储接口、Prometheus `/metrics` 指标集及内置离线 Web Console |

## 存储与文件格式

| 页面 | 涵盖内容 |
| --- | --- |
| [开放表与文件格式 (EN)](../../reference/formats/open-formats.md) | Parquet、Apache Iceberg（v1–v3）、CSV/TSV、JSONL/NDJSON、对象存储 URI 方案与自定义格式插件 |
| [原生 `.goose` 列存格式 (EN)](../../reference/formats/goose-format.md) | 追加写容器布局、列编码与压缩算法、写入配置档（Profiles）与 `OPTIMIZE` 合并机制 |

## 术语表

| 页面 | 涵盖内容 |
| --- | --- |
| [术语表 (EN)](../../reference/glossary.md) | 指南、参考手册与系统架构文档中核心技术术语的简明定义 |
