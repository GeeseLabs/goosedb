---
title: "11. 分布式阶段、三级 Shuffle 与容错"
description: GooseDB 如何将物理计划编译为 StageDag 下发至无状态 Worker——有界负载 Rendezvous 扫描亲和、三级蓄水池 Shuffle、跨阶段过滤器、AQE 与长尾推测备份。
source: /architecture/distributed
---

# 11. 分布式阶段、三级 Shuffle 与容错

分布式分析引擎扩到数十台节点时常见三道坎：有状态 Worker 让扩缩容变成数据重平衡噩梦、脆弱的内存 Shuffle 一遇数据倾斜就 OOM、静态计划猜错 10× 基数却只能硬着头皮跑完。

GooseDB 的分布式运行时（`goose-exec/src/distributed/`）坚持一条铁律：**Worker 在查询之间完全无状态**。每台 Worker 运行同一份二进制、不保存目录或会话状态、可承接任意阶段分片——节点亲和只为保缓存温热，节点故障只触发局部阶段重放。

<ArchDiagram id="distributed-cluster" />

## `StageDag` 与三种执行模式

Coordinator 按 Exchange 边界将物理计划切为阶段图 `StageDag`，边类型包括物化交换、直推交换（观察数据量超估算 `4×` 或撞内存上限时自动切回保留行并向下游传播）、共享 CTE、跨阶段过滤边、重叠边以及 AQE 广播晋升。

`StageExecutionMode` 在低延迟与低成本恢复间显式权衡：`auto`（默认，廉价处直推/重叠，其余物化）、`interactive`（全流水线并发流转）与 `batch`（每阶段物化，支持分片级重放与 AQE）。

## 扫描放置与 TCP v1 协议

- **有界负载 Rendezvous Hashing（`c = 1.25`）**：在冻结的 `StageSplitPolicy.worker_ring` 上按 `hash(worker, range)` 稳定指派扫描切片且单节点负载不超均值 1.25×，既让同类对象反复命中同一 Worker 的 NVMe 缓存，又避免增删节点引发全局抖动；非属主重放带 `replay_off_owner` 不污染缓存；同机多 Worker 读本地 Parquet 时自动切回均衡负载以共用 OS Page Cache。
- **强版本 TCP 协议（`PROTOCOL_VERSION = 1`）**：握手期校验版本，单次编码 `EncodedStageScan` 广播全阶段 Worker（`.goose` 最多带 64 段条带并由 Worker 自读校验 Footer，Parquet Footer 上限 8 MiB），并随普通回复顺带回传 `ExecutionProgress`。

## 三级蓄水池 Pull Shuffle（`ShuffleMode::Auto` / `DirectTcp` / `ObjectStore`）

默认 64 个哈希桶（`virtual_shuffle_buckets`），通过 `ShufflePartitionStore` + 紧凑 `ExchangeDirectory` 彻底告别静态基数盲猜：

1. **65% / 45% 双水位滞回**：内存占用低于 65% 时分块留在 RAM（远端 `HotWire`，同机消费者零拷贝 `HotLocal`）；越过 65% 开启排泄闸，将最大未消费分区块（最大 5 MiB）落盘直至回落至 45%，杜绝水位抖动。
2. **本地 NVMe 优先 + 无缝溢出对象存储（`C_local` / `C_s3`）**：本地盘健康、容量 `< 80%` 且有槽位时先落本地盘；一旦盘满 `>= 80%`、遇 `ENOSPC`/I/O 错误或本地写槽满载，立即转走对象存储上传槽；两者全满且达内存顶时生产者协作让步。
3. **混合 `Local + Remote` 清单与可达性守卫**：同一阶段允许部分分区留本地、重倾斜块溢 S3（`RemoteBlockExtent`），由 `ExchangeDirectory` 统一索引零重零丢；含 `--transport tunnel` Worker 的多机阶段自动写 `Remote` 段；Worker 丢失时仅重放其缺失的 `Local` 分片，`Remote` 分区零重放。
4. **纯对象存储与形式化验证**：大扇出合并为 `ceil(sqrt(N))` 组，p95 后最多 5% 对冲读并在 `429`/`503` 后退避，任务结束/取消自动清前缀（失败转入 `reconcile_cleanup` 重试至零残留）；内存池上界、无振荡、S3 溢出与零泄漏清理已由 Lean 4 机械证明（`formal/memory-protocol/LeanMemoryProtocol/ShuffleProtocol.lean`）。

## 跨阶段过滤、AQE 与长尾推测执行

- **跨阶段 `KeyRange` 过滤器**：上游 Join 产出精确键窗口或布隆过滤器（上限 128 MiB，超 128 KiB 跨驱动共享），支持日期/时间戳位图、Decimal/UTF-8 边界与分块布隆，并自动丢弃无选择性或饱和过滤器。
- **自适应执行（AQE）**：利用已提交交换的真实字节数动态执行广播晋升、小分区合并、热桶拆分，以及可选构建/探测侧互换（`GOOSE_AQE_SWAP_BUILD=1`，默认 3× 阈值）。
- **容错与推测备份**：Coordinator 每 250 ms 核验 Worker 租约并触发失联重试；只读未发布流式作业支持从 `ScanCheckpoint` 切 `batch` 重试一次并围栏 `CreditJob`。当阶段完成 `>= 75%`（且 `>= 2` 分片）而某长尾分片运行超过 `max(500 ms, 2.5 × 中位数)` 时，自动在最快空闲 Worker 上启动最多 `max(1, floor(10% × n))` 个备份分片，先到先得并向败者发 `CancelAttempt` 保证严格一次语义。
- **信用流控根结果**：根阶段以 `StageResultBatch` + `ResultCredit` 按背压流回 Coordinator。

## 代码入口与延伸阅读

- `crates/goose-exec/src/distributed/`（`cluster/stage_dag.rs`、`coordinator.rs`、`worker.rs`、`stage_recovery.rs`、`aqe.rs`、`join_filter.rs`、`shuffle.rs`、`result_stream.rs`）
- `crates/goose-exec/src/engine/affinity.rs`、`crates/goose-io/src/shuffle_store.rs`
- 工程博客：[性能（下）：从单机扩展到 1 TB S3 集群](../blog/2026/scaling-to-one-terabyte.md) · [Shuffle 压缩还划算吗？](../blog/2026/shuffle-compression.md)
- **上一章：** [← 9. 存储与缓存](./storage.md) · **下一章：** [12. Flock 算力控制面 →](./compute-control-plane.md)
