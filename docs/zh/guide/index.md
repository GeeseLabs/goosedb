---
title: 使用指南
description: 按角色组织的日常操作手册与六大核心工程路径——快速上手、嵌入、扩展、部署、跨 Flock 共享与生产运维 GooseDB。
source: /guide/
---

# GooseDB 使用指南

GooseDB 是基于 Rust 编写的开源分析型 SQL 引擎（Apache-2.0）。你可以直接在应用进程内查询本地或对象存储上的 Parquet 与 Iceberg，也可以在云存储同区域部署无状态 Flock 集群——两者共用同一套 SQL 解析器、代价优化器与向量化执行引擎。

## 按角色选择日常操作手册

第一次接触 GooseDB？先花 1 分钟跑通 [60 秒快速上手](./quickstart.md) 与 [安装与平台支持](./installation.md)，然后直接进入对应你日常工作的角色手册：

| 角色 | 日常操作手册 | 每天高频做的事 |
| --- | --- | --- |
| **数据分析师 / BI** | [数据分析师与 BI 日常手册](./roles/analyst.md) | 用 TUI REPL 与 Web Console（`SQL ⌘1`）探索 Parquet/Iceberg，导出报表，通过 PGWire 接入 BI 工具，并在 `Profile ⌘4` 中排查慢查询。 |
| **数据科学家 / ML** | [数据科学家与 ML 日常手册](./roles/data-scientist.md) | 用 `pygoose` 零拷贝对接 Arrow/Polars/pandas，控制本机落盘预算，数据超出笔记本内存时零改 SQL 切换到远端 Flock。 |
| **数据工程师 / 湖仓** | [数据工程师与湖仓日常手册](./roles/data-engineer.md) | 跑增量 Iceberg v3 写入、`OPTIMIZE TABLE` 合并、物化 `.goose` 热加速层、隔离读写 Flock，并用 Profile Diff 排查性能退化。 |
| **应用 / AI Agent 研发** | [应用与 AI Agent 开发日常手册](./roles/app-and-agent.md) | 嵌入 Rust/C11/Python、接入 `goose mcp` stdio 服务或调用无状态 HTTP Jobs API，配合 `--agent` JSON 与 `RemoteUntrusted` 沙箱隔离。 |
| **平台 / SRE 运维** | [平台工程师与集群运维日常手册](./roles/operator.md) | 巡检 `/metrics`、用 `--watch`/CLI/Console 无重启热重载 `Goosefile.toml`、优雅排空 Worker 升级、无停机密钥轮换与脱敏排障。 |

## 六大核心工程入口

| 序号 | 场景 | 深度专题 | 核心收获 |
| --- | --- | --- | --- |
| **1** | **60 秒跑通查询** | [快速上手](./quickstart.md) · [安装与构建](./installation.md) · [内置示例数据集](./sample-datasets.md) | 安装 `goose` 或 `pygoose`，直查内置 TPC-H / TPC-DS / 金融示例数据并写出 Parquet 或 Iceberg。 |
| **2** | **嵌入引擎与接入客户端** | [Python (`pygoose`)](./embed/python.md) · [Rust 与 C11 ABI](./embed/c-abi-and-rust.md) · [TS / Go / `curl`](./embed/sdks.md) | 在 Python、Rust（`goosedb`）或 C11（`goose.h`）进程内零拷贝 Arrow 嵌入，或通过 Go / TypeScript / `curl` 调用 HTTP API。 |
| **3** | **在 S3 与 Iceberg 上运行 Flock** | [Parquet、Iceberg 与对象存储](./data-sources.md) · [从本地到集群](./local-to-cluster.md) · [Coordinator 与 Worker](./cluster/coordinator-and-workers.md) | 用 `Goosefile.toml` 与 AWS IAM Role（`aws_chain`）从单机平滑过渡到无状态多 Worker Flock。 |
| **4** | **生产部署** | [安全与多租户部署](./cluster/security-and-deployment.md) | Docker Compose（`deploy/compose.yaml`）、Kubernetes（`deploy/k8s/`）与 AWS ECS（`deploy/ecs/`）模板及 Bearer / OIDC 鉴权。 |
| **5** | **跨 Flock 共享数据** | [跨 Flock 共享数据](./share-across-flocks.md) | 多个独立 ETL 与 BI Flock 零拷贝共享同一 Iceberg 仓库，隔离内存/缓存，配合 `OPTIMIZE TABLE` 快照保留窗口安全维护。 |
| **6** | **运维与稳定性保障** | [集群运维手册](./cluster/operations-runbook.md) · [内存、缓存与落盘](./caching-and-spill.md) · [性能剖析](./profiling.md) · [v1.0 稳定契约](../reference/stability.md) | 80% 宿主机/cgroup 内存包络与自动落盘、Worker 优雅排空、`/metrics` 指标、密钥轮换与 v1.0 接口契约。 |

## 湖仓方案与组合实践

围绕真实生产场景的端到端架构配方，展示如何将 GooseDB 的无状态原语直接组合为完整湖仓链路：

| 方案指南 | 核心组合原语 | 解决的问题 |
| --- | --- | --- |
| [实时 CDC 入湖与增量物化服务](./recipes/cdc-to-serving.md) | `postberg run` · 共享 `Goosefile.toml` (`type = "cas"`) · `gooseflow up --watch` · `goose serve` | 将 PostgreSQL WAL 逻辑复制以 500 ms Parquet 微批与 Iceberg v3 Puffin 删除向量直接写入对象存储，单进程增量刷新 Flow Table 与视图，无需外部元数据数据库。 |
| [多租户权限治理、行列脱敏与跨集群共享](./recipes/governance-and-sharing.md) | `SECURITY INVOKER` 视图 · `goose.managed_by` · `[profiles.*]` · `goose.toml` `[auth]` · `--read-only` 只读 Flock | 落地最小权限 RBAC、隐藏视图定义的同时完成行列级 PII 脱敏、拦截即席误写受管表，并物理隔离重型 ETL 与低延迟 BI。 |
| [幂等写入、外部调度与弹性成本控制](./recipes/idempotent-pipelines.md) | `POST /api/v1/uploads` (`X-Content-SHA256`) · `goose copy` · `idempotency_key` · `expected_version` · `--idle-exit` · `--state-uri` | 让 Airflow、Dagster 与 Kubernetes CronJob 在弱网重试与节点重启下零重复写入，硬性阻断超预算扫描（`quota_exceeded`），空闲自动缩容至零成本。 |
| [BI、Notebook、AI Agent 接入与 7×24 免停机维护](./recipes/bi-agents-and-maintenance.md) | `--pg-port` · `pygoose` `PyCapsule` · `goose mcp` · `iceberg_snapshots()` (`goose.*`) · `query:maintain` `OPTIMIZE TABLE` | 同时服务 PGWire BI 看板、零拷贝 Python Notebook 与受限 AI Agent，并基于快照水位线 7×24 在线合并高频更新表。 |

## 参考手册、系统架构与基准测试

- **[参考手册（Reference）](../reference/index.md)** — 六大分类速查目录与可运行样例，涵盖 SQL、CLI、`Goosefile`、HTTP API、`goose-profile-v1`、Python/C11 与文件格式。
- **[系统架构（Architecture）](../architecture/index.md)** — 五卷叙事型模块设计书，从一条查询的生命周期讲透 Crate 边界、优化器、Morsel 执行、内存落盘、存储缓存与分布式 Shuffle。
- **[基准测试（Benchmarks）](../benchmarks/index.md)** — AWS Graviton4（`m8gd`）SF1000 与 SF100 基准套件、算子微基准与复现指南。
