---
title: 发布 GooseDB 0.1
date: 2026-12-07
author: [goosedb-team]
tags: [release, announcement, benchmarks]
summary: >-
  GooseDB 是使用 Rust 编写的开源分析型 SQL 引擎，可直接原地查询 Parquet、Iceberg、CSV、JSONL 与 .goose 文件，支持进程内嵌入、命令行与无状态集群。本文介绍 0.1 版本的能力、单机 SF100 跑分与当前边界。
translation: /blog/2026/introducing-goosedb-0-1
draft: true
outline: deep
---

# 发布 GooseDB 0.1

GooseDB 是使用 Rust 编写、采用 Apache-2.0 协议的开源分析型 SQL 引擎。它直接查询放在原地的 Parquet、Apache Iceberg（v1–v3）[VERIFY]、CSV/TSV、JSON Lines 和 `.goose` 工作集——无论文件位于本地磁盘还是 S3、GCS、Azure Blob Storage 或 HTTP(S) [VERIFY]——不要求先做导入流程，也不需要常驻外部元数据服务。

0.1 是首个公开版本。本文介绍 GooseDB 的三种运行形态、资源预算与落盘设计、单机 SF100 对比 DuckDB 2.0.1 的基准测试结果，以及当前版本的明确边界。

## 同一个引擎，三种运行方式

GooseDB 在所有运行形态下共用同一套 SQL 绑定器、优化器与向量化算子库：

- **命令行与 REPL（`goose`、`goose sql`）**：直接探索本地与对象存储文件，用 `.goose` 保存工作集，通过 `EXPLAIN ANALYZE` 与 `goose perf` 导出离线 HTML 性能剖析报告。
- **进程内嵌入（`pygoose`、Rust `goose-dataframe`、C11 `goose.h`）**：Python 包零第三方依赖（`dependencies = []`），结果通过 Apache Arrow C Stream 零拷贝流式传递给 PyArrow、Polars 或 pandas。
- **无状态集群（`goose serve` + `goose worker`）**：提供 HTTP `/api/v1/jobs` 网关、Prometheus `/metrics` 与单文件离线 Web Console。Worker 在查询之间不保留状态，通过直连 TCP 交换 shuffle 分区，空闲时可缩到零 [VERIFY]。

同一套 SQL 正确性测试集会在本进程和跨 TCP 分布式两种模式下分别执行，保证语义一致。

## 以资源预算作为执行契约

无论是嵌入应用进程，还是在多租户集群中共享资源，分析查询都不应该在内存增长时拖垮宿主机。

- **单查询内存上限与外部落盘**：每条查询都在独立的内存池内运行。哈希聚合、Grace 哈希连接、外部排序、窗口与集合算子在分配前先申请配额；配额被拒时向 `--scratch-dir` 写入 LZ4 压缩落盘块。未配置 `--scratch-dir` 时不触碰磁盘，内存超限会返回结构化错误 `MemoryLimitExceeded`，而不是触发内核 OOM。
- **扫描字节预算与截止时间**：支持通过 `max_scan_bytes` 限制解压缩后的逻辑扫描字节数，并按截止时间确定性取消查询。
- **声明式 `Goosefile` 工作区**：挂载目录、按作用域隔离的凭证和会话配置集中在 `Goosefile` 中管理，可用 `goose workspace check` / `plan` / `diff` 离线校验，避免把密钥写进 SQL。
- **内置示例目录**：内置只读 `sample` 目录（`tpch`、`telemetry`、`market`），无需准备文件即可直接运行 `goose "CALL tpch(6)"`。

## 单机 SF100 基准测试快照

我们在 **2026-12-07** 对 GooseDB（修订版 `bb209dd6`，`pygoose`）与 DuckDB `2.0.1` 运行了全部 **121 条 SF100 查询（22 条 TPC-H + 99 条 TPC-DS）**，输入为本地 Zstandard 压缩 Parquet 文件（单机绑定 16 个物理核心、96 GiB 内存上限、每条查询 3 组交替冷启动配对、`posix_fadvise` + `mincore == 0` 驱逐页缓存、0 字节落盘，全部 `363/363` 次运行逐行校验结果一致）：

| 指标 | GooseDB（`bb209dd6`） | DuckDB `2.0.1` |
| --- | ---: | ---: |
| 121 条查询总耗时 | **161.3 秒**（-19.8%） | 201.2 秒 |
| 更快的查询数 | **103 / 121**（TPC-H 20/22，TPC-DS 83/99） | 18 / 121 |
| 耗时比几何平均 | **0.77×** | 1.00× |
| 总 CPU 时间 | **1,696.2 秒**（-17.3%） | 2,051.1 秒 |
| 峰值内存几何平均 | **0.62×** | 1.00× |

GooseDB 并非每条都更快：共有 **18 条查询慢于 DuckDB 2.0.1**，其中 8 条慢了 10% 以上且差距超过 100 ms（`DS75`、`Q01`、`DS04`、`DS74`、`DS02`、`DS11`、`DS47`、`DS39`）。

查看 [SF100 基准测试](../../benchmarks/index.md) 浏览全部 121 条逐条交互图表，或通过 [复现指南](../../benchmarks/reproduce.md) 运行仓库中的 `scripts/bench/paired_cold.py`。

## 0.1 版本的当前边界

在生产环境依赖 GooseDB 0.1 前，请留意以下限制：

- **尚未进入 1.0**：`.goose` 文件格式与 worker 协议目前为第 1 版，1.0 前可能调整；协议变动时 coordinator 与 worker 需同步升级。
- **分析型而非事务库**：不支持行级 `UPDATE`、`DELETE`、`MERGE` 与多语句事务（`BEGIN`/`COMMIT`）。更新数据请使用 `INSERT OVERWRITE` 或 `CREATE OR REPLACE TABLE`。
- **部分 SQL 特性暂缺**：尚无 `CREATE VIEW`、`CREATE SCHEMA`、`ALTER TABLE`、`TRUNCATE`、递归 CTE 和 `TIME` 类型。时间戳统一存储 UTC 微秒，`DECIMAL` 最高 38 位精度。
- **聚焦主流格式与客户端**：支持 Parquet、Iceberg、CSV/TSV、JSONL 与 `.goose`；暂不支持 Delta Lake、ORC、Avro 表，也没有 PostgreSQL 线协议、JDBC 或 ODBC。
- **`.goose` 为只追加工作集**：覆盖写之后需运行 `OPTIMIZE` 合并并回收空间。
- **预编译平台覆盖**：预编译产物与 `pygoose` wheel 覆盖 Linux x86-64/arm64（`manylinux_2_28`，glibc ≥ 2.28）和 Apple Silicon macOS 14+。
- **集群状态与跑分范围**：Coordinator 作业历史保存在内存中（重启不持久化），当前公开基准测试仅覆盖单机场景。

## 立即体验

```sh
# Python（3.10+，零第三方 Python 依赖）
pip install pygoose
python3 -c 'import pygoose; pygoose.sql("CALL tpch(6)").show()'
```

或从源码构建命令行工具（Rust 1.98+）：

```sh
cargo build --locked --release -p goose-cli
./target/release/goose "CALL tpch(6)"
```

继续阅读 [快速上手](../../guide/quickstart.md)、[文档总览](../../guide/index.md)，或浏览英文 [Reference](../../../reference/index.md) 与 [Architecture](../../../architecture/index.md)。
