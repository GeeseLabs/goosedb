---
title: 日常操作手册 · 数据分析师与 BI
description: 数据分析师使用 GooseDB 的日常工作流——快速探查 Parquet/Iceberg、TUI REPL 与 Web Console SQL ⌘1、导出报表、PGWire 对接 BI 工具及 Profile ⌘4 慢查询自查。
source: /guide/roles/analyst
---

# 日常操作手册 · 数据分析师与 BI

作为数据分析师，你每天的核心工作是从 Parquet 目录、Iceberg 表、CSV 文件或共享集群 Catalog 中快速回答业务问题——无需等 ETL 排期，也不必写繁琐的导入脚本。

## 1. 上手先探查：扫描前看清 Schema 与分布

拿到一个陌生数据目录时，先用 `DESCRIBE` / `SUMMARIZE`（或 `goose ui ./exports/orders/`）看清字段类型、空值率与值域，再写复杂查询：

```sh
# 在命令行直接探查字段类型与 12 列摘要统计，无需全量加载
goose -c "DESCRIBE './exports/orders/*.parquet'"
goose -c "SUMMARIZE './exports/orders/*.parquet'"
```

交互式探索直接运行 `goose` 进入内联 TUI REPL（单行 `SHOW`、`DESCRIBE`、`SUMMARIZE`、`USE` 无需分号回车即跑）：

```sql
SHOW CATALOGS
USE analytics
SHOW TABLES
DESCRIBE analytics.sales.orders
SUMMARIZE analytics.sales.orders
```

在 REPL 中：按 **`Tab`** 补全目录表、本地文件路径及本地数据文件列名，按 **`Ctrl+X Ctrl+E`** 调 `$EDITOR` 编辑长 SQL，按 **`Ctrl+O`**（`F2`）打开只读二维结果/执行计划/算子剖析查看器（按 `Enter` 展开 JSON/`Variant` 单元格，`q`/`Esc` 秒退）。完整目录树可视化浏览请使用 `goose ui ./exports/orders/`。

## 2. 在 Web Console（`SQL ⌘1`）里可视化迭代

需要编写多段 CTE 或与同事共享结果时，启动本地 Web Console 或打开团队 Coordinator 地址：

```sh
# 在 http://127.0.0.1:8080 启动本地工作台（自动发现当前目录 ./Goosefile）
goose ui
```

- **`SQL ⌘1`**：多标签 SQL 编辑器，支持目录补全、列分布统计与结果筛选导出。
- **`Jobs ⌘2`**：查看历史查询记录，一键复制 Job ID，或对慢查询点击 **Open in Profile Player**。
- **`Profile ⌘4`**：可视化查看耗时算子与内存/线程曲线（见第 5 节）。

## 3. 日常高频分析 SQL 模式

GooseDB 的现代分析型 SQL 写法能省去大量模板代码：

```sql
-- FROM 前置 + 通配符列修饰：快速剔除宽表里的冗余原始字段
FROM './events/dt=2026-12-*.parquet'
SELECT * EXCLUDE (raw_payload) RENAME (event_ts AS ts)
WHERE status >= 500
LIMIT 50;

-- Iceberg 时间旅行：直接对比历史快照与当前数据
SELECT region, SUM(amount) AS revenue
FROM analytics.sales.orders AT (VERSION => 48291042)
GROUP BY ALL
ORDER BY revenue DESC;

-- 用 QUALIFY 取每个区域的 Top 3 商品，无需套外层子查询
SELECT
  region,
  product_id,
  SUM(amount) AS revenue,
  ROW_NUMBER() OVER (PARTITION BY region ORDER BY SUM(amount) DESC) AS rk
FROM analytics.sales.orders
GROUP BY ALL
QUALIFY rk <= 3;
```

## 4. 导出交付物与对接 BI 工具

直接导出 Markdown 贴进文档/PR，或写出压缩 Parquet 给下游 Notebook 使用：

```sh
# 执行 SQL 文件并直接输出 Markdown 表格
goose -f daily_kpis.sql --format markdown

# 将筛选后的切片物化为 ZSTD 压缩 Parquet，或用 `-o` 按后缀写出 CSV
goose -c "COPY (
  SELECT order_date, region, SUM(amount) AS revenue
  FROM analytics.sales.orders
  WHERE order_date >= DATE '2026-12-01'
  GROUP BY ALL
) TO './daily_kpis.parquet' WITH (FORMAT PARQUET, COMPRESSION 'ZSTD(3)')"
goose -c "SELECT * FROM './daily_kpis.parquet' WHERE revenue > 1000" -o ./daily_kpis.csv
```

如果团队习惯使用 `psql`、DBeaver、DataGrip 或其他支持 PostgreSQL 协议的 BI 工具，直接连启用了 `--pg-port 5432` 的 Coordinator：

```sh
psql "host=127.0.0.1 port=5432 user=analyst dbname=analytics"
```

## 5. 查询变慢时的 60 秒自查

把慢查询丢给平台同学前，自己就能快速看清瓶颈：

1. **用 `EXPLAIN ANALYZE` 看裁剪率与行数膨胀：**

```sql
EXPLAIN ANALYZE
SELECT c.region, COUNT(*), SUM(o.amount)
FROM analytics.sales.orders o
JOIN analytics.sales.customers c ON o.customer_id = c.id
WHERE o.order_date >= DATE '2026-12-01'
GROUP BY c.region;
```

重点观察扫描节点上的 `planned_pruned_files` / `executed_pruned_files`，以及关联节点上的预估行数与实际行数差异。

2. **在 Console `Profile ⌘4` 中打开（或本地用 `--perf-out` 导出）：**

```sh
goose --perf-out slow_profile.html -f daily_kpis.sql
goose --perf-out slow_profile.gprof.jsonl -f daily_kpis.sql
```

需要脱敏版本（剔除 SQL 文本与字面量）以便安全分享时，可从 Coordinator 下载 `GET /api/v1/jobs/{id}/profile?redacted=true`，或在 REPL 中运行 `.perf export --no-sql slow_redacted.gprof.jsonl`。

把 `slow_profile.gprof.jsonl` 拖进 **Console → Profile (`⌘4`)**（或直接打开 `slow_profile.html`），即可直观看到哪个算子占用了墙钟时间、是否发生磁盘落盘，或线程是否在等待 S3 I/O。

## 相关指南与参考

- [CLI 与交互式 REPL](../cli-and-repl.md)
- [Parquet、Iceberg 与云对象存储](../data-sources.md)
- [性能剖析与可观测性](../profiling.md)
- [SQL 查询语法参考 (EN)](/reference/sql/queries) · [SQL 函数索引 (EN)](/reference/sql/functions)
