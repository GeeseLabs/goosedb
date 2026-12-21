---
title: 执行数据流
description: GooseDB 算子执行 DAG 与线程 CPU 热度同步回放，支持 goose-flow-v0 JSONL 采样格式与本地文件加载。
source: /benchmarks/flow
aside: false
pageClass: flow-replay-page
---

<script setup>
import FlowReplay from '../../.vitepress/theme/components/FlowReplay.vue'
</script>

# 执行数据流

<FlowReplay lang="zh" />

::: details 录制本地轨迹与格式说明

```sh
GOOSE_FLOW_SAMPLE_MS=20 \
  GOOSE_FLOW_SAMPLE_OUT=trace.jsonl \
  goose sql "CALL sample_query('tpch', 9)"
```

将任意 `goose-flow-v0` `.jsonl` 轨迹直接拖入上方画布或点击「加载 .jsonl」即可回放，详见[性能剖析与可观测性](../guide/profiling.md)。

- **算子 DAG**：主探测流水线自左向右，虚线为 Build 侧输入；点击算子展开明细。
- **CPU 热度与时间轴**：点击或拖动定位，悬停单元格查看线程与算子。
- **缺口不插值**：超过 `1.5 × sample_ms` 的空窗以斜线标记；模拟数据自动显示 `SYNTHETIC` 横幅。

:::
