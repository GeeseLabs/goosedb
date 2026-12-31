---
title: "7. Morsel 驱动执行引擎"
description: goose-exec 如何在一台机器上高效运行物理计划——存储 Trait 抽象、2.5 ms WFQ 共享线程池、尾部扫描窃取、缓存友好聚合/关联内核与信用流控。
source: /architecture/execution
---

# 7. Morsel 驱动执行引擎

传统火山模型逐行虚函数调用、每查询绑死 OS 线程的做法在现代多核机器上有两大死穴：逐行分发让 CPU 流水线空转，而独占线程会让一条重型扫描轻松饿死同机上的交互查询。

**`goose-exec`** 采用 **Morsel 驱动、全向量化、原生多租户**执行模型：把表扫描切分为细粒度的 *morsel*（Parquet 行组或 `.goose` 条带的行切片），让所有并发查询的流水线驱动（Driver）共享同一个由加权公平队列（WFQ）仲裁的线程池。

<ArchDiagram id="morsel-execution-engine" />

## 五个存储 Trait：零 I/O 隔离边界

核心执行引擎从不直接打开文件或网络套接字，所有外部读写通过 **`goose-vector::source`** 中的五个 Trait 进入，由 `goose-io` 实现并由 `goose-dataframe`/`goose-control` 注入：
`TableSource`（按 Morsel 扫描与尾部窃取）、`SinkRuntime`（写出结果）、`SpillRuntime`（外部落盘）、`ShuffleStore`（分布式 Shuffle）与 `WorkerStorageProvider`（Worker 阶段存储绑定）。

## 2.5 ms WFQ 调度与尾部工作窃取

- **共享线程池（`MorselThreadPool` + `WfqClock`）**：每个查询携带租户标签 `TenantTag` 与调度权重。驱动每执行一个 **2.5 ms 时间片**（`DEFAULT_CPU_QUANTUM_NS`）检查一次 `should_yield()`（无争用路径仅耗时 **~1 ns**）；争用时挂起等待轮次，并由带代际编号的 `DriverSignal` 唤醒，彻底消除陈旧唤醒误判。这套 WFQ 模型在 CPU、设备 I/O（[第 9 章](./storage.md)）与集群准入（[第 15 章](./security.md)）三层保持统一。
- **扫描尾部窃取（`split_scan_tail`）**：接近扫描尾声时，空闲驱动可在对齐的 Parquet 页边界切走慢分片的剩余行，并**原子移交对应的 `MemoryReservation`**，消除多核长尾且绝不双重记账。

## 核心向量化算子设计

### 向量表达式与 CPU 分块执行

`ExprCompiler` 把输入列绑定到具体位置，并确定表达式 DAG 中每个节点的类型。对支持的过滤、投影和单阶段哈希聚合，`LaneLowerer` 将输出依赖的节点编译为 `LaneProgram`。每个寄存器在所属块内只定义一次。受条件保护的分支拥有独立的块，因此 `CASE` 分支内的除法只会在选中该分支的行上报错。

CPU 后端每次处理最多 64 行。每个寄存器用有效性掩码记录非空值，另一个活动掩码记录仍参与计算的行。执行 `SELECT x + 1 AS a, x + 1 AS b` 时，两列共享一次计算产生的数据和有效性位图。独立投影保留原行号，过滤与投影融合后可以直接紧凑输出。无法编译到寄存器的投影表达式仍用已绑定的 DAG 节点在相同的活动行上求值。

在 `SELECT (x + y) * 2, (x + y) + 3` 中，两个表达式可以共用寄存器中的和。如果还要输出 `x + y`，执行器就必须把这个和写成一整列。`lane_ir` 微基准用同一份输入运行这两种投影，可以直接测量多输出一列的开销。

独立投影在整批至少有 4,096 行且全部参与计算时，可以选用整列内核。引用的输入列必须是平坦向量，表达式只能包含 `BIGINT` 类型的列、字面量和加减乘运算，并且每一步算术结果都要输出。此时内核可以直接写入结果列。如果整列求值的额外记账开销导致内存超限，执行器会释放本次求值的预留，再用分块程序尝试一次。

聚合驱动只在成功接收一块数据后推进游标。切换执行路径时，驱动迁移已累计的状态，只把尚未消费的行交给常规算子。迁移已累计的分组前，驱动先按批次求值顺序检查剩余表达式。即便输入列布局变化或内存不足触发了切换，迁移失败也不会掩盖 SQL 错误。每个物理过滤算子分别记录输入和输出行数。

单阶段聚合中，若 BIGINT 表达式和谓词绑定到相同的输入，`SUM(x) FILTER (WHERE p)` 和 `COUNT(x) FILTER (WHERE p)` 可以共享一个寄存器。只有谓词为真的行才会计算可能报错的参数或后续合取条件。受保护的值只能在该谓词的作用域内复用。带过滤条件的 `COUNT(*)` 统计谓词为真的行，即使该行的 `x` 为 NULL。分组和未过滤的聚合仍能看到所有活动行。整组没有匹配行时，过滤后的和为 NULL，两种过滤计数都为零。

### 聚合与关联

- **哈希聚合（`AggHashTable<K>`）**：按 Key 宽度特化列式紧致存储；字符串 Key 内联高位哈希标签（`TAG_SLOTS`）避免无效比较；`StringArena` 直接接管稠密输入 Slab 减少拷贝；字符串 `MIN`/`MAX` 通过 `ViewExtrema` 零拷贝借用视图；重复整型 Key 批内预聚合；`COUNT(DISTINCT)` 区分窄整型连续表与 UTF-8 64 KiB 页；规划器证明输入唯一时走 `StreamStep::UniqueGroup` 免建表直出。
- **哈希关联与延迟物化（`HashJoinTable`、`AsofJoin`、`SubqueryJoin`）**：支持 `IS NOT DISTINCT FROM`、唯一键并行直索引/平表构建、关联内融合 Decimal 乘积、匹配后再投影残余列；当唯一键 Join 衔接 `HashAgg -> TopN` 时，甚至跨多跳延迟到最终排名阶段再融合取回负载列。外/半连接使用连续 `WitnessGroups`。
- **窗口、排序与 Top-N**：无 `ORDER BY` 的整分区 Decimal 窗口直接广播标量；`Sort` 做前导位归一化并支持拉取式外部归并（`MergeCursor`、`SortOutput`）；`TopN` 维护有界堆避免全量排序。
- **运行时过滤器**：Join 构建侧实时产出 Bitset、布隆过滤器、Zone Map 或兄弟聚合键域，反向回推至扫描层提前跳块（跨阶段版本见 [第 11 章](./distributed.md)）。

## 输出边界与单批信用流控

完成态聚合与物化根节点经由统一输出调度器协调顺序、写入并发、内存预算与取消检查（无序 Hash Exchange 多写并行，有序/流式保留单写）。本地流式读取（`QueryStream`）向结果生产者授予**恰好 1 个批次的信用**：调用方暂停消费时，生产者自动挂起释放线程给其他查询；每个上下文按 CPU 核数最多缓存 1 个空闲生产者以便复用。

## 代码入口与延伸阅读

本地查询和 Worker 都会进入 `crates/goose-exec/src/engine.rs` 的 `execute_node_stream`。从这里沿着一批数据的处理顺序读下去。

| `crates/goose-exec/src/` 下的文件 | 读这段代码能了解什么 |
| --- | --- |
| `engine/pipeline/decompose.rs` | 哪些算子可以串成一条流水线，在哪里切分。 |
| `engine/steps.rs`、`engine/pipeline.rs` | 数据从哪里来，经过哪些变换，每个 Driver 如何写入结果。 |
| `engine/pipeline/stage.rs`、`pool.rs`、`pool/morsel.rs` | 如何启动 Driver、分配扫描任务和调度执行。 |
| `operators/`、`primitives/` | 算子如何维护状态，向量内核如何处理每批数据。 |

- `crates/goose-ir/src/wfq.rs`、`crates/goose-vector/src/source.rs`、`runtime_filter/`
- 工程博客：[单机性能（上）：SF100 121 条查询对标](../blog/2026/single-node-performance.md) · [16 核只跑满 1 核：到底谁在占着 CPU？](../blog/2026/thread-heat.md)
- **上一章：** [← 6. 物理规划](./physical-plan.md) · **下一章：** [8. 内存预算与外部落盘 →](./memory.md)
