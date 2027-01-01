---
title: "16. 可观测性、goose-profile-v1 与执行剖析"
description: GooseDB 如何以近零空载开销贯通 EXPLAIN ANALYZE、goose-profile-v1 NDJSON 与 4 阶段压缩、统一 Profile Player、分布式关键路径反事实分析与 Prometheus /metrics。
source: /architecture/observability
---

# 16. 可观测性、`goose-profile-v1` 与执行剖析

分析引擎的性能排障常常支离破碎：`EXPLAIN ANALYZE` 只有静态总量看不到“卡在哪一秒”，火焰图缺失算子上下文，多机抓取动辄几百 MB，分享剖面又怕泄露客户 SQL。

GooseDB 用单一规范格式 **`goose-profile-v1`（`.gprof.jsonl`）** 与同一套 **Console Profile Player** 统一了全部排障面：空载路径近零开销，在线作业、离线 HTML 与本地抓取一脉相承。

<ArchDiagram id="observability-pipeline" />

## 四个协同观测面

1. **`EXPLAIN ANALYZE`**：把优化器预估行数与实测算子耗时、Iceberg 计划/运行时文件裁剪率（`planned_pruned_files` vs. `executed_pruned_files` / `executed_pruned_row_groups`）以及全局 `TopN` 细项直接对齐。每个物理算子都有独立的 `PlanId`。自连接两侧即使读取同一张表，也会按各自的谓词记录裁剪结果。例如，左侧排除 3 个文件中的 1 个，右侧排除 2 个，剖析结果会在各自的扫描节点下并列显示计划和实际裁剪数。
2. **`goose-profile-v1`（`.gprof.jsonl`）与 `--perf` / `--perf-out`**：按行 JSON 统一承载 `header`、`tick`、`mem`、`lanes`、`summary`（详见 [Profile 格式规范](../reference/profile-format.md)），具备三项核心能力：
   - **能力驱动界面**：`header.capabilities` 声明实际存在的面板，播放器只渲染有真实数据支撑的视图。
   - **4 阶段确定性体积压缩**：默认预算 `16 MiB`（HTTP `?max_bytes=` 可配至 `64 MiB`），依次粗化泳道、抽稀 `tick`/`mem`（强制保留首尾 tick 与峰值 RSS）、裁剪可选明细，**始终保全规范 DAG 与终结汇总**，并在 `summary.compaction` 如实记录压缩账目。
   - **一等脱敏门禁（REPL `.perf export --no-sql` / HTTP `?redacted=true`）**：剔除原始 SQL、计划树与算子字面量并标 `redacted = true`，可安全附入外部工单。
3. **统一 Profile Player（`Console ⌘4` / 离线 HTML / `?mode=player`）**：同一份前端实现支撑在线作业跳转、本地拖放（显示 `Local in browser`）、Flow Replay、Thread CPU Heatmap、DAG、Timeline、Plans 与双剖析 Diff。
4. **Prometheus `/metrics`**：暴露 `goose_tenant_*`、`HostIoScheduler` 设备队列、推测执行与缓存命中等集群指标。

## 本地栈采样与分布式 Shuffle / 关键路径反事实分析

- **本地 `--perf` / `--perf-out` 与 REPL `.perf`**：通过 `goose-ir::timeline` 同步锚定算子边界（子算子耗时独占归因不重复计入父节点，区分就绪队列等待与物理线程等待），按扩展名直接导出 `.gprof.jsonl`、离线自包含 `.html`、`.svg` 或 `.json` 报告。
- **分布式 Shuffle 与长尾诊断**：`shuffle.edges` 按 `(exchange_id, sender, receiver)` 聚合编码/压缩/收发字节、线程 CPU 纳秒、信用等待、对象存储 6 档延迟直方图与落盘字节（超上限折叠至 `omitted_counters` 精确一次计总）。报告自动标出最大耗时超阶段中位数 **`1.5×`** 的长尾阶段，并拆解 `phase_ns` 与 `driver_skew_ns`。
- **关键路径反事实估算（`shuffle.critical_path`）**：在固定阶段依赖图上独立重放四类假设——**某阶段组耗时减半**、**均衡分片耗时**、**消除某类采样等待**与**消除调度间隙**——用量化 `savings_ns` 直接指出下一步最值得做的优化实验。
- **实时流采样（`goose-flow-v0`）**：仅当 `GOOSE_FLOW_SAMPLE_MS > 0` 且设置 `GOOSE_FLOW_SAMPLE_OUT` 时启用；关闭时热路径仅检查一次 Relaxed 原子计数 `ACTIVE_SAMPLERS`，零分配零后台线程。

## 代码入口与延伸阅读

- `crates/goose-control/src/profile_v1.rs`、`metrics.rs`、`crates/goose-cli/src/profile/`、`console/src/components/ProfilePlayer.tsx`
- `crates/goose-ir/src/timeline.rs`、`crates/goose-exec/src/metrics.rs`、`metrics/flow.rs`
- 工程博客：[给查询装上心电监护仪](../blog/2026/query-heart-monitor.md) · [16 核只跑满 1 核：到底谁在占着 CPU？](../blog/2026/thread-heat.md)
- **上一章：** [← 15. 安全与多租户](./security.md) · **下一章：** [17. 验证体系与测试 →](./testing.md)
