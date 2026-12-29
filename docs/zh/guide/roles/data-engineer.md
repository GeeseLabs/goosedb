---
title: 日常操作手册 · 数据工程师与湖仓构建者
description: 数据工程师使用 GooseDB 构建湖仓的日常操作——Iceberg v3 增量写入与 OPTIMIZE、.goose 热加速层物化、读写 Flock 隔离及用 Profile Diff 定位性能退化。
source: /guide/roles/data-engineer
---

# 日常操作手册 · 数据工程师与湖仓构建者

数据工程师关心数据新鲜度、文件布局、云成本与流水线 SLA。GooseDB 让你用同一份二进制在 CI、批处理任务和生产 Flock 中直接以 SQL 驱动 Parquet、Apache Iceberg（读 v1–v3，写 v2–v3）与原生 `.goose` 热加速层。

## 1. 日常增量写入 Iceberg v3

在 `Goosefile.toml` 挂载 S3 目录型 Iceberg 仓库或 Iceberg REST Catalog 后，若需支持重试不重复的**幂等**增量装载，请按唯一键 `event_id` 使用 `MERGE INTO`（普通 `INSERT INTO` 仅执行追加写，对同一批落地数据重复执行会产生重复行）：

```sql
-- 按 event_id 幂等写入分区 Iceberg v3 表（安全可重跑）
MERGE INTO lake.silver.events AS dst
USING (
  SELECT
    event_id,
    CAST(event_ts AS TIMESTAMP) AS event_ts,
    CAST(event_ts AS DATE) AS event_date,
    service,
    amount
  FROM landing.raw_events
  WHERE event_date = DATE '2026-12-24'
) AS src
ON dst.event_id = src.event_id
WHEN MATCHED THEN UPDATE SET
  event_ts = src.event_ts,
  event_date = src.event_date,
  service = src.service,
  amount = src.amount
WHEN NOT MATCHED THEN INSERT (event_id, event_ts, event_date, service, amount)
VALUES (src.event_id, src.event_ts, src.event_date, src.service, src.amount);

-- 仅在确保批次输入不重叠的纯追加场景使用 INSERT INTO：
-- INSERT INTO lake.silver.events SELECT ... FROM landing.raw_events WHERE ...;
```

需要回刷分区时使用 `INSERT OVERWRITE` 或 `COPY ... TO ... WITH (OVERWRITE TRUE)`。若仓库中已有仅含 `v*.metadata.json` 的存量 Iceberg 目录，先执行一次 `REGISTER TABLE` 纳入目录指针管理再进行写入。

使用 `COPY ... TO` 导出 Parquet 时，GooseDB 默认将每个 `Variant` 列写成一个带有 `LogicalType::Json` 标注的扁平 `BYTE_ARRAY` 列。数组和对象在该列中保留为 JSON 值。

## 2. 攒批写入、合并小文件与维护快照窗口

Iceberg 每次写入语句都会生成独立快照与清单文件，因此**高频写入务必在客户端攒批**（例如每批 1,000+ 行仅需 ~0.13s，切勿逐行 `INSERT`）。

高频微批追加会产生大量小 Parquet 与删除文件，拖慢 BI 查询。定期在写入 Flock 上执行 `OPTIMIZE TABLE` 合并小数据文件以加速读取；若同时需要重写清单、过期旧快照并清理孤儿文件，可执行 `OPTIMIZE TABLE ... WITH (ALL)`（或显式开启 `EXPIRE_SNAPSHOTS`）：

```sql
-- 合并小数据文件并应用删除向量以加速读取
OPTIMIZE TABLE lake.silver.events;

-- 完整维护：合并数据文件与清单、过期旧快照并清理孤儿文件
OPTIMIZE TABLE lake.silver.events WITH (ALL);
```

请为下游只读分析 Flock 留出足够的快照保留窗口，防止正在扫描旧快照的 BI 查询被提前过期（详见 [跨 Flock 共享数据](../share-across-flocks.md)）。

## 3. 物化 `.goose` 热分析集市

针对高频查询的核心看板表或本地 NVMe 热数据层，可在可写 `cas` Catalog 中物化为单表 `.goose` 快照（或使用 `COPY ... TO './marts/orders_hot.goose' WITH (FORMAT GOOSE, OVERWRITE TRUE)` 直接导出独立 `.goose` 文件），并按列定制编码与压缩：

```sql
CREATE OR REPLACE TABLE lake.marts.orders_hot (
  order_id BIGINT NOT NULL ENCODING 'delta',
  customer_id BIGINT NOT NULL ENCODING 'for',
  order_date DATE NOT NULL,
  region VARCHAR ENCODING 'dictionary',
  amount DECIMAL(15, 2) COMPRESSION 'zstd(3)'
) USING goose AS
SELECT order_id, customer_id, order_date, region, amount
FROM lake.silver.orders
WHERE order_date >= DATE '2026-01-01';
```

`.goose` 在对象存储上一次 64 KiB 尾部范围读即可打开，并内置 Stripe Zone Map、`PGI1` 页索引与可选 XXH3-64 布隆过滤器。

## 4. 用独立 Flock 隔离 ETL 写入与 BI 查询

不要让夜间全量回刷把 BI 集群温热的 NVMe 块缓存冲掉或抢占 Shuffle 内存：

- **写入 Flock（`etl-flock`）**：授予 `write_roles`，设置 `stage_execution_mode = "batch"`，让 TB 级 Shuffle 物化落盘并启用 AQE（广播晋升、分区合并、倾斜拆分）。
- **只读 Flock（`bi-flock`）**：以 `read_only = true` 挂载同一份 S3 Iceberg 仓库——零数据拷贝、完全独立的内存预算与对象缓存。

## 5. 后台提交批作业与用 Profile Diff 查退化

调度任务推荐用 `--detach` 与 `--tag` 提交，避免终端断连中断跟踪：

```sh
export GOOSE_CONNECT=https://etl-flock.internal
export GOOSE_TOKEN="$(cat /run/secrets/etl-token)"

goose sql --detach --tag nightly_silver -f pipelines/build_silver.sql
goose job wait @nightly_silver
```

当某晚作业耗时突然翻倍时：

1. 拉取基线作业与慢作业的标准 `.gprof.jsonl`：

```sh
curl -fsS -H "Authorization: Bearer $GOOSE_TOKEN" \
  "$GOOSE_CONNECT/api/v1/jobs/$BASELINE_ID/profile" -o baseline.gprof.jsonl

curl -fsS -H "Authorization: Bearer $GOOSE_TOKEN" \
  "$GOOSE_CONNECT/api/v1/jobs/$SLOW_ID/profile" -o slow.gprof.jsonl
```

2. 打开 **Console → Profile (`⌘4`)**，载入 `slow.gprof.jsonl` 并在 **Diff** 视图对比 `baseline.gprof.jsonl`。
3. 依次核对三个核心信号：
   - **扫描裁剪率变化**：`executed_pruned_files` 是否因谓词失效或小文件堆积而骤降；
   - **内存与落盘曲线**：`disk_bytes` 是否陡增（缺少分区过滤或数据倾斜触发 Grace Hash Join）；
   - **关键路径与分片长尾（`shuffle.critical_path`）**：是否有单个 Worker 分片耗时超过阶段中位数的 `1.5×`。

## 相关指南与参考

- [Parquet、Iceberg 与云对象存储](../data-sources.md)
- [跨 Flock 共享数据](../share-across-flocks.md)
- [性能剖析与可观测性](../profiling.md)
- [DDL / DML 与维护参考 (EN)](/reference/sql/dml-and-ddl) · [原生 `.goose` 格式 (EN)](/reference/formats/goose-format)
