---
title: "6. 物理规划与属性强制"
description: GooseDB 如何比较物理算子、推导输出属性，并在需要的位置补充数据交换和排序。
source: /architecture/physical-plan
---

# 6. 物理规划与属性强制

本地查询和分布式查询共用一套物理规划器。规划器从优化后的逻辑计划出发，比较各个算子的实现方式，决定数据需要在哪些 Worker 之间移动。[分布式协调器](./distributed.md) 沿选中计划里的 Exchange 边界切分执行阶段。

## 从逻辑节点到物理算子

`PhysicalPlanner` 从根节点开始搜索。每个逻辑节点向子节点请求候选计划，比较包含子树在内的总代价。父节点要求的重分区和排序也计入候选代价。

| `crates/goose-exec/src/planner/` 下的模块 | 职责 |
| --- | --- |
| `physical` | 定义算子树、输出 schema 和子节点遍历方式。 |
| `search`、`search/intern` | 按逻辑节点、作用域、属性请求和相关 CTE 绑定缓存选中的计划。 |
| `search/operators` | 按逻辑节点类型分派，比较候选计划。 |
| `search/cte`、`search/demand`、`search/trace` | 处理 CTE 绑定，追踪所需的列，记录候选计划的取舍。 |
| `search/order`、`search/window` | 规划排序、Limit、Top-N 和窗口。 |
| `join`、`aggregate`、`aggregate/eager` | 生成 Join、分组聚合和 Join 下方预聚合的候选计划。 |
| `properties` | 推导算子输出属性，检查父节点的要求。 |
| `cost`、`cost/profile` | 比较累计代价，估算单个操作的代价。 |
| `prune`、`join/build_side` | 在选中的计划上裁剪无用的 Join 输出列，准备构建侧策略。 |
| `physical/verify`、`physical/display` | 校验物理计划，生成 EXPLAIN 和性能分析所需的展示信息。 |

**硬约束**要求选中的计划必须满足指定属性。**软偏好**只影响排名，例如某个候选可以让父节点少做一次 Shuffle。两者共用算子构造逻辑，结果分开缓存，因为满足偏好的候选仍可能需要父节点补一次交换。

软偏好的缓存键还包含父节点预计要交换的字节数。两个窗口可以共用同一个 Join，按相同的键分区，却保留不同数量的行。局部 Top-1 之后需要交换的数据很少，广播较小的 Join 输入可能更划算。K 较大时，先对 Join 两侧重分区可能更省。

搜索缓存只考虑子树引用的公共表表达式（CTE）绑定。代价上界可以提前淘汰无法胜出的候选。搜索状态数达到预算后，规划器沿同一套构造逻辑做贪心选择。

## 分布和排序

`RequiredProps` 从父节点向下传递要求，`DeliveredProps` 随候选计划向上返回输出属性。搜索可以利用已证明的列等价关系、常量和函数依赖。函数依赖表示一组列的取值能够确定另一组列的取值。

以按 `a`、`b` 两列分组为例。在 Worker 数相同的情况下，分组和精确分区需要的保证不同。

| 输入哈希键 | 相同的组会落在一起 | 精确匹配 `(a, b)` 的哈希分区 |
| --- | --- | --- |
| `(a)` | 是 | 否 |
| `(b, a)` | 是 | 否 |
| `(a, a)` | 是 | 否 |
| `(a, b)` | 是 | 是 |

`DeliveredDist` 描述搜索阶段的分布。执行阶段的 `PhysicalLayout` 使用能在实际输入列上求值的带类型表达式。两者共用按位置匹配、别名映射和 Union 分支求交的逻辑。只要一个哈希键位置的所有别名都丢失，就无法继续证明完整的分区布局。仅凭函数依赖也无法确定一行归哪个 Worker。

`UNION` 按输出位置对齐各个分支。读取物化的 CTE 时，保留原 `ColumnId` 的列可以换序。若所有列都获得了新 ID，规划器会先核对生产端和消费端的列数、类型和可空性，再按位置映射别名。搜索、计划校验和执行阶段共用 `CteReplay`。例如，哈希键是 `CAST(b AS DOUBLE)` 时，三处都要检查 `b` 能否唯一绑定到消费端的一列。

`EnforceAction` 表示需要补充的步骤。Exchange 会打乱输入顺序，因此所需排序放在交换之后。构造哈希交换时，只有键和 Worker 数匹配，且中间只隔着直接列投影，才会折叠重复交换。算子内部的 `OutputLayout` 会检查具体分区，并在需要时先完成去重，再做最终排序。

对于相关 `IN` 和 `NOT IN`，负责判断某个外层绑定的 Worker 必须看到它的所有候选行，包括 NULL。规划器可以广播构建侧，或按兼容的相关等值键对两侧重分区。没有适用的相关键时，广播构建侧能保留 SQL 三值逻辑的语义。

## 唯一性和运行时过滤器

`KeyFacts` 分别记录分区内唯一的键和整个结果中唯一的键。广播后每份副本内仍可保留唯一性，把多份副本汇集起来则可能出现重复。[执行器](./execution.md) 根据这些证明跳过冗余去重，或直接输出已确定唯一的分组。

运行时过滤器根据 Join 构建侧的值裁剪探测侧的输入行。`filter_lineage` 沿安全的算子向下追踪所需列，找到可以接收过滤器的扫描。这个过程会检查投影表达式，并尊重外连接引入 NULL 的边界。分组探测侧或构建侧向另一个聚合共享键域时也需要这些证明。

## 算子策略选择

计算 `COUNT(DISTINCT)` 时，规划器可以合并紧凑的局部集合，也可以先对分组键和值的组合去重，再按组计数。这个选择会影响数据倾斜时单个分组占用的内存和跨节点交换的字节数。

派发计划前，规划器比较可选构建侧的常驻内存占用。需要保留构建侧行时，成员测试和见证策略会跟踪匹配状态。`WitnessSpec::sharded` 将工作分给多个驱动线程，`WitnessGroups` 连续存放相关状态。

`HashJoin` 节点也可能适用依赖排序的算法。`SortedJoinPlan` 优先识别不等值扫描，因为它可能重排输入。归并连接要求两侧的连接键排列、排序方向和 NULL 位置都匹配。执行流水线根据驱动线程数、剩余内存和下游顺序要求决定是否采用该算法。只有确定能保留的排序前缀才能用于满足下游要求。

<a id="cardinality-and-size"></a>

## 行数和解码后的字节数

物理规划器和逻辑优化器共用 `goose-ir` 的行数估计。广播和内存决策使用解码后的内存行宽，包括字符串视图和向量开销。`PhysicalCost` 对网络传输、计算工作量和状态大小加权计分，并在同分时按固定顺序比较各项代价。

## 执行阶段模式

[分布式协调器](./distributed.md) 从执行配置读取 `StageExecutionMode`。auto、interactive 和 batch 三种设置影响执行阶段能否重叠，以及是否物化交换结果以供重放。

## 代码入口

- `crates/goose-exec/src/planner.rs` 启动搜索，并对选中的算子树做最后处理。
- `planner/search.rs` 管理搜索预算、代价和候选缓存。
- `planner/properties/distribution.rs` 和 `planner/properties/enforcer.rs` 匹配布局，构造交换和排序。
- `planner/aggregate.rs` 和 `planner/join/build_side.rs` 负责聚合和构建侧策略。
- `planner/join/sorted.rs` 和 `engine/pipeline/sorted_join_source.rs` 判断依赖排序的 Join 算法是否适用，并打开选中的数据源。
- `planner/cost/cardinality.rs` 和 `planner/cost/size.rs` 估算行数和解码后的字节数。

延伸阅读见[跨阶段运行时过滤器](../blog/2026/pure-sql-runtime-filter.md)。

[← 5. 两阶段优化器](./optimizer.md) · [7. Morsel 执行引擎 →](./execution.md)
