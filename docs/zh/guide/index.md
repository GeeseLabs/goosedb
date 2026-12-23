---
title: 使用指南
description: 从基础设施工程师视角的 6 条核心路径上手、嵌入、扩展、部署、跨集群共享并运维 GooseDB。
source: /guide/
---

# GooseDB 使用指南

GooseDB 是基于 Rust 编写的开源分析型 SQL 引擎（Apache-2.0）。你可以直接在应用进程内查询本地或对象存储上的 Parquet 与 Iceberg，也可以在云存储同区域部署无状态 Flock 集群——两者共用同一套 SQL 解析器、代价优化器与向量化执行引擎。

## 六大核心工程入口

| 序号 | 场景 | 推荐入口 | 核心收获 |
| --- | --- | --- | --- |
| **1** | **60 秒跑通查询** | [快速上手](./quickstart.md) · [安装与构建](./installation.md) · [内置示例数据集](./sample-datasets.md) | 安装 `goose` 或 `pygoose`，直查内置 TPC-H / TPC-DS / 金融示例数据并写出 Parquet 或 Iceberg。 |
| **2** | **嵌入引擎与接入客户端** | [Python (`pygoose`)](./embed/python.md) · [Rust 与 C11 ABI](./embed/c-abi-and-rust.md) · [TS / Go / `curl`](./embed/sdks.md) | 在 Python、Rust（`goosedb`）或 C11（`goose.h`）进程内零拷贝 Arrow 嵌入，或通过 Go / TypeScript / `curl` 调用 HTTP API。 |
| **3** | **在 S3 与 Iceberg 上运行 Flock** | [Parquet、Iceberg 与对象存储](./data-sources.md) · [从本地到集群](./local-to-cluster.md) · [Coordinator 与 Worker](./cluster/coordinator-and-workers.md) | 用 `Goosefile.toml` 与 AWS IAM Role（`aws_chain`）从单机平滑过渡到无状态多 Worker Flock。 |
| **4** | **生产部署** | [安全与多租户部署](./cluster/security-and-deployment.md) | Docker Compose（`deploy/compose.yaml`）、Kubernetes（`deploy/k8s/`）与 AWS ECS（`deploy/ecs/`）模板及 Bearer / OIDC 鉴权。 |
| **5** | **跨 Flock 共享数据** | [跨 Flock 共享数据](./share-across-flocks.md) | 多个独立 ETL 与 BI Flock 零拷贝共享同一 Iceberg 仓库，隔离内存/缓存，配合 `OPTIMIZE TABLE` 快照保留窗口安全维护。 |
| **6** | **运维与稳定性保障** | [集群运维手册](./cluster/operations-runbook.md) · [内存、缓存与落盘](./caching-and-spill.md) · [性能剖析](./profiling.md) · [v1.0 稳定契约](../reference/stability.md) | 80% 宿主机/cgroup 内存包络与自动落盘、`goose worker list/drain/undrain`、`/metrics`（`metrics:read`）、密钥轮换与 v1.0 接口契约。 |

## 参考手册、系统架构与基准测试

- **[参考手册（Reference）](../reference/index.md)** — [v1.0 稳定接口与约定](../reference/stability.md)、[Workspace DSL（Goosefile）](../reference/workspace-dsl.md)，以及英文完整版 [SQL 函数](/reference/sql/functions)、[CLI 参数](/reference/cli)、[C11 ABI](/reference/clients/c-abi) 与 [HTTP API](/reference/api/protocols-and-console)。
- **[系统架构（Architecture）](../architecture/index.md)** — 模块边界、查询优化、向量化执行、内存治理、分布式 Shuffle 与安全隔离。
- **[基准测试（Benchmarks）](../benchmarks/index.md)** — AWS Graviton4（`m8gd`）SF1000 与 SF100 四档公开矩阵、算子微基准与复现脚本。
