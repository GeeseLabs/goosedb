---
title: "12. Flock 算力控制面"
description: Flock 如何解耦算力池生命周期与客户端会话——透明 Catalog 路由、按需回环 Coordinator 启动、空闲自动退出与有界作业引用。
source: /architecture/compute-control-plane
---

# 12. Flock 算力控制面

分析工作流最恼人的断层在于“从本机到集群”：先在 `pygoose` 里跑得飞快，一碰到 200 GB 数据就得改连接代码、手工起停守护进程、配一套新凭据。

**[Flock](/reference/glossary)** 通过把**算力池运维**与**客户端会话**彻底解耦来抹平这条断层：运维侧定义单节点物理上限（`threads`、`memory_limit` 或 `--node-size`）、静态 `workers` 数量与可选 `idle_secs` 空闲回收时间；CLI、Python 与 `Goosefile` 客户端随时加入或退出具名 Flock，从不触碰算力 sizing 与进程生命周期。

<ArchDiagram id="compute-control-plane" />

## 算力放置：同一连接无缝切换本地与远端

调用方在同一 `pygoose.compute.ComputeProvider` 接口上选择两种清晰语义：
- **嵌入式连接 + 远端 Catalog**：`SELECT 1` 等纯本地语句留在进程内跑；查询绑定的远端 Catalog 自动路由到目标算力；混查本地与远端表在启动算力前即刻拒绝。`EXPLAIN PLACEMENT` 可完全离线运行。
- **显式 Flock 会话（`connect(flock="analytics")`）**：所有语句发往该 Flock 的服务端 Catalog；打开会话本身**不启动任何进程**，直到第一条真正需要算力的 SQL 到来才触发懒启动。

## 进程生命周期状态机

本地 Flock（`LocalFlock` + `WorkerController`）串行化首次启动并严格绑定回环地址：
- **挂起 → 运行**：并发首次 `acquire()` 合并为单次启动——在系统分配端口拉起 Coordinator、启动静态 Worker 并等待注册就绪；若启动失败立即清理全部子进程回到挂起态。
- **运行 → 挂起**：无活跃作业且超过 `idle_secs` 或宿主进程退出时，Coordinator 优雅关闭并释放所有 Worker 与临时目录。
- **任意态 → 关闭**：匿名连接关闭或属主退出具名上下文时回收；借用会话退出不影响共享 Flock 存活。

## 作用域凭据与有界作业引用

每次启动生成独立的只读会话 Token、运维 Token、哈希化配置与集群 Token。作业引用携带 `(coordinator_id, job_id)`，`attach()` **只查找原始存活 Coordinator**：若 Coordinator 已因空闲退出或结果过期则直接报错，**绝不在新进程上静默重跑 SQL**（防止源表快照变化导致静默结果漂移）。

## 代码入口与导航

- `crates/goose-cli/src/flock.rs`、`serve.rs`、`crates/goose-dataframe/src/database/placement.rs`
- `python/src/pygoose/compute.py`、`flock.py`、`_local_workers.py`
- **上一章：** [← 11. 分布式执行](./distributed.md) · **下一章：** [13. Coordinator 服务与 CLI →](./coordinator.md)
