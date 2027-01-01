---
title: Profile 格式 (.gprof.jsonl)
description: GooseDB 标准执行剖析格式 goose-profile-v1（.gprof.jsonl）的 NDJSON 记录结构、4 阶段确定性体积压缩、脱敏契约及 CLI/HTTP 导出规范。
source: /reference/profile-format
---

# Profile 格式 (`.gprof.jsonl`)

`goose-profile-v1`（`.gprof.jsonl` / `.gprof.jsonl.gz`）是 GooseDB 可流式读取的单文件执行剖析格式，将规范算子 DAG（`nodes`）、实时数据流采样（`tick`）、内存轨迹（`mem`）、线程/驱动时间轴泳道（`lanes`）以及终态算子与 Shuffle 汇总（`summary`）统一在同一文件中，驱动 Web Console **`Profile (⌘4)`** 页签与离线 HTML/SVG 导出。

## 格式与演进规则

- **编码**：UTF-8 按行分隔 JSON（`application/x-ndjson`），每行一个带 `"t"` 判别字段的 JSON 对象。
- **首行契约**：第 1 行必须为 `"t": "header"`，携带 `"format": "goose-profile-v1"` 与 `"schema_version": 1`。
- **前向兼容**：读取端必须忽略未知 `"t"` 记录与未知字段；`1.x` 写入端仅新增可选字段，不更改既有字段类型或单位。
- **显式单位与 64 位安全**：数值字段名以 `_ns`、`_us`、`_ms`、`_bytes` 标明单位；64 位标识符（`query.id`、`local_operator_ids`）序列化为字符串。

## 五类记录结构

| `"t"` | 数量 | 核心字段 |
| --- | --- | --- |
| `"header"` | 必需（第 1 行） | `format`、`schema_version`、`capabilities`（`["dag","flow","timeline","memory","shuffle","critical_path","plans"]` 子集）、`redacted`（`bool`）、`query`、`nodes`（扁平算子 DAG）、可选 `plans`（`redacted: true` 时省略）。 |
| `"tick"` | `0..N` | `{ t_ms, worker, ops: [[node_id, rows_in, rows_out, bytes_in, bytes_out], ...], mem_bytes, disk_bytes, s3_bytes_read, prefetch_bytes?, cpu_busy, threads? }`。 |
| `"mem"` | `0..N` | `{ t_ms, worker?, rss_bytes?, allocated_bytes?, active_bytes?, resident_bytes?, retained_bytes?, mapped_bytes?, top_ops? }`。 |
| `"lanes"` | `0..N` | `{ title, unit, extent, window_us?, lanes }`（驱动执行区间与 CPU/堆采样泳道）。 |
| `"summary"` | `0..1`（末尾） | `{ status, wall_ms, error?, query_timing_ns?, operators, shuffle?, stage_memory?, memory_summary?, compaction?, groups?, driver_intervals?, dropped_intervals?, window_us? }`。 |

## 物理算子标识

在一次执行中，`header.nodes[].plan_id` 按物理计划中的位置标识算子。即使多次扫描同一张表，每处扫描的 ID 也不同。可通过 `summary.operators[node_id].plan_id` 将估算值和实际行数对应起来。图中的节点仍通过字符串节点 ID 关联采样记录。工作节点上的本地 ID 只在该节点内有效。

## 融合流水线

融合算子的 `header.nodes[].pipeline` 和 `summary.operators[node_id].pipeline_id` 对应 `summary.pipelines` 中的数字 `id`。`operator_ids` 按执行顺序列出物理算子 ID。每条记录还包含指令块数、寄存器数、每个驱动的固定暂存字节数、输入行数、Tile 数，以及经过或跳过压紧的 Tile 数。

`compute_wall_ns` 累计各驱动的实测时长，扣除向下游交付输出的耗时。有线程 CPU 时钟时，`compute_cpu_ns` 给出相应的 CPU 总耗时。循环每 64 个 Tile 采样一次算子间相对耗时，`sampled_fused_cpu_ns` 据此估算单个算子分摊的 CPU 时间。解读较短的查询时，可对照 `sampled_tiles` 和 `tiles`。没有测量值时相应字段会省略。

## 独立执行阶段

`summary.operators[node_id].phases` 以纳秒记录融合循环外的工作。例如，连接分别记录 `build_cpu_ns` 和 `probe_cpu_ns`，聚合分别记录 `ingest_cpu_ns` 和 `finalize_cpu_ns`。各阶段的 CPU 耗时共同构成 `self_cpu_ns`。`wall_time_ns` 已包含 `wait_credit_ns`、`wait_spill_ns` 等等待时间，再将它们相加会重复计时。如果有参与执行的线程无法读取 CPU 时钟，记录会省略相应的 CPU 字段。

## 算子内存

末行 `summary.operators` 以首行的字符串节点 ID 为键。`active_reserved_bytes` 记录采样时尚未释放的预留字节数，`peak_reserved_bytes` 记录该算子同时持有的最大预留字节数。共享缓冲区一直计入原算子，直到最后一个读者释放它。多个工作节点的副本取其中最大的峰值。不同算子可以在不同时刻达到峰值，直接相加无法得出查询峰值。

`spilled_bytes` 和 `spill_files` 累计该算子运行期间写入的溢写字节数和文件数，可用来区分内存峰值偏高和反复溢写回读。

## 最小样例

```json
{"t":"header","format":"goose-profile-v1","schema_version":1,"capabilities":["dag","flow","memory"],"redacted":false,"query":{"id":"job_01J...","hash":"9c4a12f0","sql":"SELECT COUNT(*) FROM orders","routing_mode":"LocalScaleUp","sample_ms":20},"nodes":[{"id":"op_0","parent_id":null,"children":["op_1"],"kind":"HashAgg","label":"HashAgg (global)","pipeline":1,"local_operator_ids":["0"]},{"id":"op_1","parent_id":"op_0","children":[],"kind":"ParquetScan","label":"Scan orders","table":"orders","pipeline":0,"local_operator_ids":["1"]}]}
{"t":"tick","t_ms":20,"worker":"local","ops":[["op_1",0,65536,0,524288],["op_0",65536,0,524288,0]],"mem_bytes":4194304,"disk_bytes":0,"s3_bytes_read":0,"cpu_busy":3.8}
{"t":"mem","t_ms":20,"worker":"local","rss_bytes":134217728,"allocated_bytes":16777216,"resident_bytes":33554432}
{"t":"summary","status":"SUCCEEDED","wall_ms":42,"operators":{"op_0":{"rows_in":65536,"rows_out":1,"wall_ns":4100000},"op_1":{"rows_in":0,"rows_out":65536,"wall_ns":36500000}}}
```

## 4 阶段确定性体积压缩与导出

导出默认执行 **`16 MiB`** 体积预算（HTTP `?max_bytes=<bytes>` 最高可设 **`64 MiB`**）。超限时依次执行 **1. 泳道 2× 合并粗化 → 2. `tick`/`mem` 保首尾与峰值均匀抽稀 → 3. 可选明细裁剪 → 4. `summary.compaction` 显式记账**，始终保留完整 `nodes` DAG 与终态算子汇总计数。

```sh
goose --perf-out query.gprof.jsonl "SELECT COUNT(*) FROM sample.tpch.lineitem"
goose --perf-out report.html "SELECT COUNT(*) FROM sample.tpch.lineitem"
curl -fsS "http://127.0.0.1:8080/api/v1/jobs/$JOB_ID/profile?redacted=true&max_bytes=4194304" -o query.gprof.jsonl
```

在交互式 REPL 中可通过 `.perf export [--no-sql] query.gprof.jsonl` 导出最近一次查询的剖析文件。
