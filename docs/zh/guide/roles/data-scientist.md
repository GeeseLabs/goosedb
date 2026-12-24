---
title: 日常操作手册 · 数据科学家与 ML 工程师
description: 使用 pygoose 的日常 Python 工作流——零拷贝对接 Arrow/Polars/pandas、可复现 Goosefile 工作区、特征工程与笔记本到远端 Flock 的无缝切换。
source: /guide/roles/data-scientist
---

# 日常操作手册 · 数据科学家与 ML 工程师

数据科学实验最常见的痛点是：先在笔记本里用 pandas 跑通 200 MB 样本，一碰到 50 GB Parquet 就 OOM，被迫重写整套 SQL 方言与集群 SDK。借助零强制依赖的 **`pygoose`**，你可以在本机进程内以零拷贝 Arrow 缓冲区迭代，数据超过本机内存时零改 SQL 直接切到远端 Flock 执行。

## 1. 用 `Goosefile.toml` 固化项目数据工作区

把存储路径、S3 凭据与目录挂载统一声明在项目根目录的 `Goosefile.toml` 中，避免把路径和密钥散落在 Notebook Cell 里：

```toml
[auth.lake]
type = "aws_chain"
scope = "s3://ml-lake/"
region = "us-east-1"

[catalogs.features]
type = "directory"
uri = "s3://ml-lake/features"
auth = "lake"

[catalogs.local_exp]
type = "directory"
uri = "./data"
```

实验前离线校验一次：

```sh
goose workspace check ./Goosefile.toml
```

## 2. 与 Arrow、Polars、pandas 零拷贝交互

`pygoose` 通过标准 Arrow C Stream `PyCapsule`（`"arrow_array_stream"`）交换结果，在 GooseDB、PyArrow、Polars 和 pandas 之间无需逐行 Python 序列化：

```python
import pygoose
import polars as pl

with pygoose.connect(workspace="./Goosefile.toml") as db:
    # 在 Rust 引擎内完成大表过滤与聚合，只把紧凑特征表零拷贝交回 Polars
    arrow_stream = db.sql("""
        SELECT
            user_id,
            COUNT(*) AS txn_30d,
            AVG(amount) AS avg_amount,
            STDDEV_POP(amount) AS std_amount
        FROM features.transactions
        WHERE event_ts >= TIMESTAMP '2026-11-25 00:00:00'
        GROUP BY user_id
    """).to_arrow_reader()

    df = pl.from_arrow(arrow_stream)

    # 把内存里的标签 DataFrame 零拷贝注册回 GooseDB 直接参与 SQL Join
    labels = pl.DataFrame({"user_id": [101, 204, 309], "churned": [1, 0, 1]})
    db.register("labels", labels)

    joined = db.sql("""
        SELECT l.user_id, l.churned, COUNT(t.event_ts) AS events
        FROM labels l
        LEFT JOIN features.transactions t ON l.user_id = t.user_id
        GROUP BY ALL
    """).fetchall()
```

## 3. 限制笔记本内存并显式开启本地落盘

在笔记本上整理大训练集时，显式指定 `memory_limit` 与 `scratch_dir`，让大排序或大 Join 平滑落盘到 SSD 而不触发系统 OOM：

```python
import pygoose

with pygoose.connect(
    workspace="./Goosefile.toml",
    memory_limit="6GiB",
    scratch_dir="/tmp/goose-scratch",
    cache_dir="/tmp/goose-cache",
) as db:
    db.sql("""
        COPY (
            SELECT * FROM features.events
            WHERE event_date BETWEEN DATE '2026-10-01' AND DATE '2026-12-01'
            ORDER BY user_id, event_ts
        ) TO './training_set.parquet' (FORMAT PARQUET, COMPRESSION 'ZSTD(3)')
    """)
```

## 4. 不改一行 SQL，把重查询切到远端 Flock

当特征关联超出本机容量时，在 `Goosefile.toml` 中将目标 Catalog 指向团队 Coordinator，并用 `EXPLAIN PLACEMENT` 离线确认执行位置：

```python
import pygoose

query = """
    SELECT region, COUNT(*) AS users, AVG(lifetime_value) AS avg_ltv
    FROM prod.customer_features
    GROUP BY region
"""

with pygoose.connect(
    workspace="./Goosefile.toml",
    compute={"https://flock.internal": "https://flock.internal"},
) as db:
    # 离线检查该 SQL 会在本机执行还是发往远端 Flock
    print(db.sql("EXPLAIN PLACEMENT " + query).fetchone()[0])

    # 异步提交作业，只拉回有界预览行，不把全量结果拖到本机
    job = db.submit(query)
    job.wait(timeout=120)
    print(job.routing_mode, job.needed_workers)
    preview = job.preview(100)
```

需要逐批消费大规模远端结果时，在远端会话上使用 `result_mode="stream_arrow"` 获取流式游标，避免 Coordinator 全量物化。

## 5. 排查特征流水线耗时

每个远端 `Job` 对象都直接带有结构化 `job.profile`，你也可以从 `GET /api/v1/jobs/{id}/profile` 下载标准 `.gprof.jsonl`，或在本地脚本前加上 `GOOSE_FLOW_SAMPLE_MS=25 GOOSE_FLOW_SAMPLE_OUT=run.jsonl`，随后在 Console **`Profile ⌘4`** 中查看线程热点与落盘曲线。

## 相关指南与参考

- [Python 嵌入（`pygoose`）](../embed/python.md)
- [从本地到集群](../local-to-cluster.md)
- [内存预算、缓存与落盘](../caching-and-spill.md)
- [Workspace DSL（Goosefile）](../../reference/workspace-dsl.md) · [Python API 参考 (EN)](/reference/clients/python)
