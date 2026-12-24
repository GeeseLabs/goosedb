---
title: "6. 物理规划与属性强制"
description: goose-exec 如何把优化后的逻辑计划下沉为具体物理算子，一趟联合强制分布、唯一性、排序与运行时过滤器血缘，并选择聚合与关联策略。
source: /architecture/physical-plan
---

# 6. 物理规划与属性强制

优化后的逻辑计划确定了“算什么”和“按什么顺序 Join”，但还没有回答“用什么算法算”和“数据在哪跨机移动”。GooseDB 的物理规划器位于 **`goose-exec/src/planner/`**，**本机查询与分布式查询走同一套规划器**——产出完全一致的物理算子，区别仅在于分布式查询会在分布不匹配处插入 Exchange 交由 [第 11 章](./distributed.md) 编排为阶段图。

## 模块化下沉流程

`planner/` 将各职责清晰拆分：`physical`（逻辑节点下沉）、`properties`（四属性联合强制）、`join`/`aggregate`/`order`（算法择优）、`build_side`（外连接/半连接构建策略）、`prune`（残余死列裁剪）、`eager`、`cardinality`/`size`（共用 `goose-ir::stats` 并按**解码后内存行宽**估算字节数，使广播阈值与 `MemoryPool` 真实占用对齐）以及 `display`。

## 一趟联合强制四项物理属性（`properties.rs`）

把分布、排序、唯一性与过滤器血缘拆成互不相干的补丁很容易打架（例如后插的 Hash Exchange 会冲掉先放好的 Sort）。`properties.rs` 在同一趟规划中协同维护四项属性：

1. **分布与重复 Shuffle 折叠**：按算子需求插入重分区或广播 Exchange；若两个同键 Hash Exchange 之间仅隔投影，后序遍历 `collapse_hash_exchange` 会直接消掉冗余交换。对于相关 `IN` / `NOT IN` 标记关联，规划器保证同一外层绑定的所有候选行汇入同一 Worker（小表广播或按相关等值键双侧重分区），使含 `NULL` 的三值成员判定在本地严格准确。
2. **局部 vs. 全局唯一性（`UniqueKeySet`）**：分别追踪分区内唯一（`local`）与全查询唯一（`global`），让下游算子安全启用免哈希表直出（`StreamStep::UniqueGroup`）而不误判跨节点唯一性。
3. **排序保持**：必需排序统一安放在哈希去重与 Exchange 之后，防止网络汇合或哈希迭代打乱顺序。
4. **运行时过滤器血缘（`LineageUse`、`ProbeScope`）**：精确追踪哪些扫描可以安全接收下游哪次 Join 的运行时过滤器，并允许将某次分组探测/构建的键域发布给兄弟聚合。

## 算子策略择优

- **`COUNT(DISTINCT)`（`aggregate.rs`）**：根据拓扑与内存预算在“两阶段 `(group, value)` 去重”与“紧凑本地去重”之间按代价二选一。
- **Join 构建侧策略（`build_side.rs`）**：对比本地常驻内存占用，为需保留未匹配行的外连接/半连接/不等值连接绑定成员测试、分片见证（`WitnessSpec::sharded`）或连续开放寻址见证组（`WitnessGroups`）。
- **执行模式标注**：在物理计划上记录 `StageExecutionMode`（`auto` / `interactive` / `batch`），供分布式运行时决策流水线重叠或物化重放。

## 代码入口与延伸阅读

- `crates/goose-exec/src/planner.rs`、`planner/properties.rs`、`aggregate.rs`、`build_side.rs`、`cardinality.rs`、`size.rs`
- 工程博客：[零 C++ 改动：用纯 SQL 构建三级跨阶段运行时过滤器](../blog/2026/pure-sql-runtime-filter.md)
- **上一章：** [← 5. 两阶段优化器](./optimizer.md) · **下一章：** [7. Morsel 执行引擎 →](./execution.md)
