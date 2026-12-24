---
layout: page
title: 弹性扩展基准测试
description: 无状态 GooseDB Flock 在 1 TB (SF1000) S3 上的弹性扩展（64→128 核、1×→20× 节点及 480 核纯冷 S3）对比 Amazon Athena DuckDB Scales (120 DPU) 与 Athena Engine v3 (Trino)，以及多租户并发压测。
source: /benchmarks/scale-out
hasTranslation: true
---

<script setup>
import BenchScaleOut from '../../.vitepress/theme/components/BenchScaleOut.vue'
</script>

<BenchScaleOut lang="zh" />
