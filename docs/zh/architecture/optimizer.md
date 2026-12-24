---
title: "5. 两阶段优化器与计划校验"
description: 为何 GooseDB 围绕集群准入把优化器拆成两阶段、LogicalProperties 与 CTE 共享策略、有界前沿 Join 排序及 Debug 逐规则不变量校验。
source: /architecture/optimizer
---

# 5. 两阶段优化器与计划校验

传统优化器喜欢在运行时看到集群之前就把整个逻辑计划一口气优化到底。但这在“单机嵌入 + 多机无状态集群”二合一引擎里行不通：
- 准入前还不知道查询会落在几台 Worker 上，却**必须先完成**子查询去关联、列裁剪与共享 CTE 去重，准入才能按真实扫描量定价；
- 反过来，如果还没定下 Worker 数量就过早敲定 **Join 顺序**，单机共享内存里最优的左深树放到 16 台机器上可能引发灾难性网络 Shuffle。

因此 `goose-optimizer`（仅看逻辑计划与 `goose-ir::stats`，零文件 I/O）围绕准入拆成清晰的**两阶段**：

<ArchDiagram id="two-pass-optimizer" />

- **Pass 1 · 路由前（`optimize_pre_routing`）**：执行与执行拓扑无关、恒有收益的代数改写。
- **Pass 2 · 准入后（`finalize_for_topology`）**：在明确单机或 `N` Worker 拓扑后，运行有界前沿 `JoinReorder` 及依赖 Join 顺序的二次清理。

## Pass 1：拓扑无关重写与 `LogicalProperties`

Pass 1 先做规范化，再驱动**不动点重写循环**（跑完一整轮不再产生任何变化即停止）：

- **子查询去关联与同源标量聚合转窗口**：相关子查询和单次使用的 CTE 规范化为普通 Join；针对每行与同一张表上的全局/按键聚合比较的经典模式，优化器自动改写为单次扫描上的分区 **`Window`**，配合 `NULL`/空组守卫与 `tag_dimension` 标签维度保证行重数严格等价，直接砍掉一半扫描 I/O。
- **单趟派生 `LogicalProperties`**：常量折叠、谓词下推、等价类推理与列裁剪统一读取一次遍历算出的 `LogicalProperties`——记录 `infallible`（是否可能抛运行时错）、`UniqueKeySet`（唯一键集合）、常量列与已知排序，通过 `rewrite_with_properties` 杜绝越过可能报错表达式的不安全下推。

## CTE 决策：内联还是共享（`WithCtes`）

承接第 3 章的词法绑定，Pass 1 对 CTE 遵循四条明确规则：
1. **单次引用 → 内联**。
2. **仅含别名、全定义无错过滤与投影的重复扫描 → 内联**：让每个消费者独立裁剪列并下推各自的 Join 过滤器。
3. **含聚合、Join、Limit 或可能报错表达式的多次引用 → 共享（`WithCtes` + `CteRef`）**：去重同组判定，准入按定义只计费一次扫描而非乘以引用次数。
4. **显式 `MATERIALIZED` → 始终求值一次并共享**。

## Pass 2：面向目标拓扑的 `JoinReorder`

准入敲定单机或 Worker 池并载入内存态统计信息（含 [第 9 章](./storage.md) 的 Iceberg 清单区间与 Puffin Theta 草图）后，`finalize_for_topology` 运行有界前沿搜索：对连通 Join 子集只枚举一次并在单机/多机池模型间共享搜索结果，随后补跑一轮依赖 Join 顺序的下推、化简与列裁剪。

## Debug 逐规则计划校验

优化器 Bug 最可怕的是潜伏到执行期才静默算错。GooseDB 内置双层校验器：`LogicalPlan::verify` 检查列解析、Schema 推导（允许可空性保守放宽，禁止反向收窄）、布尔谓词、可比 Join 键、CTE 定义前置及 `Optimized` 阶段零残留子查询；`goose_optimizer::verify::verify_plan` 进一步对照 `goose-function` 全量复核函数签名、Decimal 精度标度与零残留按名引用。

在 **Debug 构建**中，引擎不仅校验输入与终态，还在**每一条报告改动的规则之后立刻校验**，一旦出错直接报出罪魁规则名与改写前后计划；**Release 构建**零开销跳过。

## 代码入口与延伸阅读

- `crates/goose-optimizer/src/lib.rs`、`rules/`、`join_reorder/`、`subquery/`、`cte.rs`
- `crates/goose-ir/src/properties.rs`、`stats/`、`verify.rs`、`crates/goose-optimizer/src/verify.rs`
- 工程博客：[基数估计：连接排序里最烦人的部分](../blog/2026/cardinality-estimation.md) · [做减法比做加法难](../blog/2026/compiler-subtraction.md)
- **上一章：** [← 4. 类型与向量](./types.md) · **下一章：** [6. 物理规划 →](./physical-plan.md)
