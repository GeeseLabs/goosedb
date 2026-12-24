---
title: "1. 一条查询的生命周期与系统架构"
description: GooseDB 如何把 SQL 变成流式列存批次——零 I/O 核心赌注、端到端查询演练、Crate 职责划分与全书章节导览。
source: /architecture/index
---

# 1. 一条查询的生命周期与系统架构

绝大多数分析型 SQL 引擎在早期就会裂成两套代码库：一套面向笔记本和 Notebook 的轻量化进程内库，另一套面向集群的重型分布式服务。两套代码一旦分叉，很快就会在类型提升、空值语义、内存记账和性能表现上漂移——本机跑得通的查询上集群莫名失败，修完一边另一边还要等几个月。

GooseDB 建立在一条单一而强硬的架构赌注上：**一套纯同步、零 I/O 的引擎内核运行在所有场景**——既可以嵌入 `pygoose`、C11 动态库和 `goose` CLI，也可以横向铺开到无状态 HTTP Coordinator 与同构 Worker 池。所有触碰文件、套接字、对象存储、凭据或异步运行时的逻辑全部待在边缘层，仅通过 Trait 注入内核。

本架构书沿着一条查询从原始 SQL 文本走到 64 字节对齐列向量、Morsel 调度、外部落盘、对象缓存与分布式阶段的完整路径展开。公共术语定义见 [术语表 (EN)](/reference/glossary)。

## 端到端跟踪一条查询

为了看清各子系统如何咬合，我们跟踪一条跨表关联并聚合排序的真实分析 SQL（同一条 SQL 既可跑在单机，也可跑在 16 Worker Flock 上）：

```sql
SELECT c.region, COUNT(*) AS n, SUM(o.amount) AS revenue
FROM orders o
JOIN customers c ON o.customer_id = c.id
WHERE o.order_date >= DATE '2026-01-01'
GROUP BY c.region
ORDER BY revenue DESC
LIMIT 20;
```

<ArchDiagram id="query-lifecycle" />

1. **解析（`goose-sql`）**：词法分析器给每个 Token 打上 UTF-8 字节跨度（Span），预测式规则解析器配合 Pratt 表达式解析器在不碰磁盘和目录的前提下构建 AST；仅当语法失败时才重放一次 Token 流收集精确的期望语法诊断。→ [第 3 章：SQL 前端](./sql.md)
2. **绑定与类型检查（`goose-sql`、`goose-function`）**：绑定器对照当前 Catalog 快照解析 `orders` 与 `customers`，在唯一共享函数注册表中选定 `COUNT`、`SUM` 与 `>=` 的重载并插入隐式转换，把所有列名改写为稠密数字 `ColumnId`。→ [第 3 章：SQL 前端](./sql.md)、[第 4 章：类型与向量](./types.md)
3. **Pass 1：拓扑无关逻辑改写（`goose-optimizer`）**：在还不知道有多少台机器参与之前，`optimize_pre_routing` 先完成恒有收益的改写：子查询去关联、单次使用 CTE 内联、常量折叠、将 `order_date >= DATE '2026-01-01'` 下推到 `orders` 扫描、裁剪除 `customer_id`/`amount`/`region` 外的所有死列，并单趟派生 `LogicalProperties`。→ [第 5 章：两阶段优化器](./optimizer.md)
4. **准入与 Pass 2：拓扑感知 Join 排序（`goose-optimizer`、`goose-control`）**：此时运行时决定查询在本机跑还是分配到 `N` 台无状态 Worker，并载入快照统计信息（如 Iceberg 清单区间与 Puffin Theta 草图）。随后 `finalize_for_topology` 运行 `JoinReorder`——因为共享内存里最优的 Join 树，一旦引入网络 Shuffle 往往不再是最优。→ [第 5 章：两阶段优化器](./optimizer.md)
5. **物理规划（`goose-exec`）**：把逻辑节点下沉为具体物理算子（`HashJoin`、`HashAgg`、`TopN`），在一趟遍历中联合强制分布、唯一性、排序和过滤器血缘属性，决定是否广播小表 `customers`，并标记让 `customers` 构建侧向 `orders` 扫描下推运行时过滤器。→ [第 6 章：物理规划](./physical-plan.md)
6. **向量化 Morsel 执行（`goose-exec`）**：输入切分为细粒度 *morsel*（Parquet 行组或 `.goose` 条带的行切片），在共享 `MorselThreadPool` 上以 2.5 ms 加权公平队列（WFQ）时间片调度，避免一条大报表饿死交互查询。任何算子在分配哈希表或排序缓冲前必须向分层 `MemoryPool` 预留字节；被拒绝时直接切换为 `--scratch-dir` 下的 4 MiB LZ4+CRC32 落盘块。→ [第 7 章：Morsel 执行引擎](./execution.md)、[第 8 章：内存与落盘](./memory.md)
7. **分布式阶段与自适应优化（可选，`goose-exec`、`goose-control`）**：集群模式下 Coordinator 将物理计划编排为 `StageDag`，用有界负载 Rendezvous Hashing（`c = 1.25`）稳定分配扫描范围以保持 Worker 缓存温热，并通过直连 TCP 或对象存储完成三级蓄水池 Shuffle；`batch` 模式下 AQE 可在运行中触发广播晋升、稀疏分区合并与热桶拆分。→ [第 11 章：分布式执行](./distributed.md)
8. **存储 I/O 与结果流（`goose-io`、`goose-dataframe`）**：所有读写 S3、Iceberg、Parquet 与 `.goose` 的字节都经由 `goose-io`，由 `TrustPosture`、`SecretRegistry`、两级对象缓存（`metadata.cache` + `blocks.cache`）与 `HostIoScheduler` 统一把关安全与公平准入。最终结果以 64 字节对齐的 `GooseFrame`（`GSF1`）按信用背压流向 CLI、Arrow C Stream（`pygoose`/C11）或 HTTP Arrow IPC / NDJSON。→ [第 9 章：存储与缓存](./storage.md)、[第 14 章：嵌入与 C11 ABI](./embedding.md)

## 全书结构导览

| 卷次 | 章节 | 涵盖重点 |
| --- | --- | --- |
| **第一卷 · 全局观** | [1. 查询生命周期](./index.md)、[2. Crate 边界](./crates.md) | 零 I/O 核心赌注、`cargo x lint` 依赖围墙与 `GlobalContext` 确定性宿主边界。 |
| **第二卷 · 编译与规划** | [3. SQL 前端](./sql.md)、[4. 类型与向量](./types.md)、[5. 两阶段优化器](./optimizer.md)、[6. 物理规划](./physical-plan.md) | SQL 绑定、64B 对齐内存模型、围绕准入拆分的优化器及四属性联合强制。 |
| **第三卷 · 执行与资源治理** | [7. Morsel 执行引擎](./execution.md)、[8. 内存与外部落盘](./memory.md) | WFQ 线程池、缓存友好的聚合/关联内核、RAII 内存池与 Grace Hash Join。 |
| **第四卷 · 存储与格式** | [9. 存储、缓存与 I/O 调度](./storage.md)、[10. `.goose` 线协议 (EN)](/architecture/goose-format-spec) | 信任姿态、Iceberg CAS 并发提交、两级缓存与预取、设备级 WFQ 准入与 `.goose` 容器。 |
| **第五卷 · 分布式、控制面与护栏** | [11. 分布式与 Shuffle](./distributed.md)、[12. Flock 控制面](./compute-control-plane.md)、[13. Coordinator 与 CLI](./coordinator.md)、[14. 嵌入与 C11](./embedding.md)、[15. 安全与多租户](./security.md)、[16. 可观测性与剖析](./observability.md)、[17. 测试与验证](./testing.md) | 无状态 Worker、三级 Shuffle、Flock 生命周期、热重载、C11 ABI、`goose-profile-v1` 与四模式差分验证。 |

## Crate 划分与边界理由

工作区划分的铁律是：**引擎核心层绝不触碰外部世界**，并由 `cargo x lint`（`xtask/src/policy.rs`）在 CI 中机械化强校验：

- **核心层（Core，零 I/O）**：`goose-ir`（公共词汇、IR、统计与 `GlobalContext`）、`goose-vector`（64B 列存、`StringView`、`SelectivityVector`、`GooseFrame` 与存储 Trait）、`goose-function`（绑定与执行共享的唯一函数注册表）、`goose-optimizer`（两阶段重写与 Join 排序）、`goose-exec`（物理规划、Morsel 调度、内存池、落盘与分布式阶段运行时）。
- **边缘层（Edge）**：`goose-sql`（纯同步词法/语法/绑定）、`goose-format`（原生 `.goose` 编码与裁剪索引）、`goose-parquet`（同步单文件 Parquet 解码）、`goose-io`（OpenDAL 对象存储、Iceberg/Parquet/文本/`.goose`、`cache2` 两级缓存、凭据与 `Goosefile`）、`goose-dataframe`（`Database`/`Session` 与 16 符号 C11 ABI）、`goose-control`（无状态 HTTP Coordinator 与 Web Console）、`goose-cli`（单一 `goose` 二进制）。
- **测试与基准**：`goose-test-utils`（逐行参考引擎与四模式 `.slt`）、`goose-bench`、`goose-test-s3`。

完整依赖白名单见 [第 2 章：Crate 边界与依赖纪律](./crates.md)。

## 延伸阅读

- 仓库根摘要：[ARCHITECTURE.md](https://github.com/GeeseLabs/GooseDB/blob/main/ARCHITECTURE.md)
- 工程博客：[2026 年的终极查询引擎](../blog/2026/why-we-build-goosedb.md)
- **下一章：** [2. Crate 边界与依赖纪律 →](./crates.md)
