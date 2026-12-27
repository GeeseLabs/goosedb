---
title: Profile 格式规范（goose-profile-v1）
description: GooseDB 标准执行剖析格式 goose-profile-v1（.gprof.jsonl）的 NDJSON 记录结构、4 阶段确定性体积压缩、脱敏契约及 CLI/HTTP 导出方式。
source: /reference/profile-format
---

# Profile 格式规范（`goose-profile-v1`）

`goose-profile-v1` 是 GooseDB 统一、可流式读取的单文件执行剖析格式（`.gprof.jsonl` / `.gprof.jsonl.gz`）。它把静态算子指标、实时数据流采样（Flow Tick）、线程/驱动时间轴泳道、内存曲线以及分布式 Shuffle 与关键路径汇总收敛在同一张规范算子 DAG（`nodes`）之下，直接驱动 Web Console **`Profile ⌘4`** 与离线 HTML 播放器。

## 文件格式与演进规则

- **编码**：UTF-8 按行分隔 JSON（`application/x-ndjson`），每行一个独立 JSON 对象。
- **类型判别字段**：每条记录均带 `"t"` 字段（`"header"`、`"tick"`、`"mem"`、`"lanes"` 或 `"summary"`）。
- **版本声明**：第 1 行必须为 `"header"`，包含 `"format": "goose-profile-v1"` 与 `"schema_version": 1`。
- **前向兼容**：读取端必须忽略未知的 `"t"` 记录类型与未知字段；`1.x` 写入端仅新增可选字段，不修改既有字段的语义或单位。
- **显式单位与 64 位安全**：所有数值单位写在字段名后缀中（`_ms`、`_ns`、`_us`、`_bytes`）；64 位标识符（`query.id`、`local_operator_ids`）统一序列化为字符串。

## 五类记录结构

1. **`header`（必需，第 1 行）**
   - `format`：`"goose-profile-v1"`，`schema_version`：`1`。
   - `capabilities`：`["dag", "flow", "timeline", "memory", "shuffle", "critical_path", "plans"]` 的子集，告知播放器当前文件实际包含哪些面板数据。
   - `redacted`：当通过 REPL `.perf export --no-sql` 或 HTTP `?redacted=true` 剔除了 SQL 文本、计划树与算子字面量时为 `true`。
   - `query`：`{ id, hash, sql?, routing_mode?, started_at_ms?, engine_version?, build_commit?, sample_ms?, workers? }`。
   - `nodes`：扁平规范算子 DAG 数组（`{ id: "op_0", parent_id?, children, kind, label, table?, pipeline?, stage_id?, local_operator_ids }`）。
   - `plans`：可选 `{ logical?, optimized?, physical?, rbo_trace? }`（脱敏时省略）。
2. **`tick`（0..N，可选）**
   - 周期性逐 Worker 数据流与资源快照：`{ t_ms, worker, ops: [[node_id, rows_in, rows_out, bytes_in, bytes_out], ...], mem_bytes, disk_bytes, s3_bytes_read, prefetch_bytes?, cpu_busy, threads? }`。
3. **`mem`（0..N，可选）**
   - 周期性进程 RSS 与内存分配器采样：`{ t_ms, worker?, rss_bytes?, allocated_bytes?, active_bytes?, resident_bytes?, retained_bytes?, mapped_bytes?, top_ops? }`。
4. **`lanes`（0..N，可选）**
   - 泳道时间轴数据集（线程/驱动执行区间、采样 CPU/堆火焰图）：`{ title, unit, extent, window_us?, lanes }`。
5. **`summary`（可选终结行）**
   - 最终执行状态与汇总指标：`{ status, wall_ms, error?, query_timing_ns?, operators: { "<node_id>": MetricsDto }, shuffle?, stage_memory?, memory_summary?, groups?, driver_intervals?, dropped_intervals?, window_us? }`。

## 最小 `.gprof.jsonl` 样例

```json
{"t":"header","format":"goose-profile-v1","schema_version":1,"capabilities":["dag","flow","memory"],"redacted":false,"query":{"id":"job_01J...","hash":"9c4a12f0","sql":"SELECT COUNT(*) FROM orders","routing_mode":"LocalScaleUp","sample_ms":20},"nodes":[{"id":"op_0","parent_id":null,"children":["op_1"],"kind":"HashAgg","label":"HashAgg (global)","pipeline":1,"local_operator_ids":["0"]},{"id":"op_1","parent_id":"op_0","children":[],"kind":"ParquetScan","label":"Scan orders","table":"orders","pipeline":0,"local_operator_ids":["1"]}]}
{"t":"tick","t_ms":20,"worker":"local","ops":[["op_1",0,65536,0,524288],["op_0",65536,0,524288,0]],"mem_bytes":4194304,"disk_bytes":0,"s3_bytes_read":0,"cpu_busy":3.8}
{"t":"mem","t_ms":20,"worker":"local","rss_bytes":134217728,"allocated_bytes":16777216,"resident_bytes":33554432}
{"t":"summary","status":"SUCCEEDED","wall_ms":42,"operators":{"op_0":{"rows_in":65536,"rows_out":1,"wall_ns":4100000},"op_1":{"rows_in":0,"rows_out":65536,"wall_ns":36500000}}}
```

## 体积控制与 4 阶段确定性压缩

每次导出 `goose-profile-v1` 都会强制执行可配置的字节预算（默认 **`16 MiB`**，HTTP 可通过 `?max_bytes=<bytes>` 配置，服务端硬上限 **`64 MiB`**）。若原始采样超出预算，写入端会按以下四阶段确定性压缩，且**始终保留完整算子 DAG 与终结汇总指标**：

1. **泳道粗化**：优先按每轮 2× 合并相邻时间轴条块，尽量不直接丢弃泳道。
2. **时序抽稀**：均匀降采样 `tick` 与 `mem` 记录，但强制保留每个 Worker 的首尾 tick 以及峰值 RSS 采样点。
3. **冗余明细裁剪**：按需裁剪可选的 `groups`、`driver_intervals`、`rbo_trace`、`plans` 与明细 `shuffle.edges`（保留 `critical_path` 与 `stages`）。
4. **显式压缩记账**：在 `summary.compaction` 中记录 `budget_bytes`、`original_bytes`、`final_bytes` 以及丢弃计数，播放器据此展示明确的 `Compacted` 徽章，避免误把压缩采样当成无损记录。

## 导出方式

- **HTTP API**：`GET /api/v1/jobs/{id}/profile`（支持 `?redacted=true` 与 `?max_bytes=2097152`）直接下载任意可见作业的 `.gprof.jsonl`。
- **CLI 导出（`--perf-out`）**：在 `goose` / `goose sql` 上传入 `--perf-out <PATH>`，按扩展名直接输出 `.gprof.jsonl`、离线自包含 `.html`、`.svg` 或 `.json`（支持本地与 `--connect` 远端）：

```sh
goose --perf-out query.gprof.jsonl "SELECT COUNT(*) FROM sample.tpch.lineitem"
goose --perf-out report.html "SELECT COUNT(*) FROM sample.tpch.lineitem"
goose --perf-out preview.svg "SELECT COUNT(*) FROM sample.tpch.lineitem"
```

- **REPL 导出**：在交互式 REPL 中执行 `.perf export query.gprof.jsonl` 或 `.perf export --no-sql query.gprof.jsonl`（同样支持 `.html`、`.svg`、`.json`）导出最近一次查询的剖析文件。
