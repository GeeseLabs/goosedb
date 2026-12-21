---
title: Execution flow
description: Interactive GooseDB execution dataflow DAG and per-thread CPU heatmap reading goose-flow-v0 JSONL traces.
aside: false
pageClass: flow-replay-page
---

<script setup>
import FlowReplay from '../.vitepress/theme/components/FlowReplay.vue'
</script>

# Execution flow

<FlowReplay />

::: details Record a local trace & format notes

```sh
GOOSE_FLOW_SAMPLE_MS=20 \
  GOOSE_FLOW_SAMPLE_OUT=trace.jsonl \
  goose sql "CALL sample_query('tpch', 9)"
```

Drop any `goose-flow-v0` `.jsonl` trace onto the canvas above or click **Load .jsonl**. See the [Profiling guide](../guide/profiling.md) for details.

- **Operator DAG**: Probe spine flows left to right; dashed edges mark build inputs. Click any operator for per-worker counters.
- **CPU heatmap & timeline**: Click or drag to scrub; hover cells for thread and operator details.
- **No synthetic interpolation**: Sampling gaps wider than `1.5 × sample_ms` render hatched; synthetic traces show a `SYNTHETIC` banner.

:::
