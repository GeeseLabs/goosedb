---
title: Daily Playbook · Data Scientist & ML Engineer
description: Day-to-day Python workflows with pygoose — zero-copy Arrow, Polars, and pandas interchange, reproducible Goosefile workspaces, feature engineering, and scaling seamlessly from laptop to Flock.
---

# Daily Playbook · Data Scientist & ML Engineer

Data science notebooks fail when exploration starts in pandas on a 200 MB sample, hits an out-of-memory wall on 50 GB of Parquet, and forces a full rewrite into a different SQL dialect or cluster SDK. With `pygoose` (zero required Python dependencies), you explore locally in-process with zero-copy Arrow buffers and promote the exact same SQL to a remote Flock when datasets outgrow laptop RAM.

## 1. Pin Your Project Workspace Once (`Goosefile.toml`)

Keep storage paths, S3 credentials, and sample mounts out of notebook cells by putting a `Goosefile.toml` at your project root:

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

Validate it before running experiments:

```sh
goose workspace check ./Goosefile.toml
```

## 2. Zero-Copy Exploration With Arrow, Polars & pandas

`pygoose` exchanges query outputs via Arrow C Stream `PyCapsule`s (`"arrow_array_stream"`), so converting between GooseDB, PyArrow, Polars, and pandas avoids Python row-by-row serialization:

```python
import pygoose
import polars as pl

with pygoose.connect(workspace="./Goosefile.toml") as db:
    # Filter & aggregate billions of rows in Rust, pull only the compact feature table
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

    # Register an in-memory DataFrame back into GooseDB with zero copy for SQL joins
    labels = pl.DataFrame({"user_id": [101, 204, 309], "churned": [1, 0, 1]})
    db.register("labels", labels)

    joined = db.sql("""
        SELECT l.user_id, l.churned, COUNT(t.event_ts) AS events
        FROM labels l
        LEFT JOIN features.transactions t ON l.user_id = t.user_id
        GROUP BY ALL
    """).fetchall()
```

## 3. Bound Laptop Memory & Enable Local Spill Explicitly

When preparing large training sets locally, set an explicit memory cap and scratch directory so heavy sorts or joins spill to SSD instead of triggering the OS OOM killer:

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

## 4. Promote Heavy Queries to a Remote Flock Without Rewriting SQL

When a feature join outgrows your laptop, point the heavy catalog at your team's coordinator in `Goosefile.toml` and check placement offline before running:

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
    # Verify offline whether this SQL runs locally or on the Flock
    print(db.sql("EXPLAIN PLACEMENT " + query).fetchone()[0])

    # Submit asynchronously, keep a tiny reference, and pull only a bounded preview
    job = db.submit(query)
    job.wait(timeout=120)
    print(job.routing_mode, job.needed_workers)
    preview = job.preview(100)
```

For large remote result sets that you want to process incrementally in Python without materializing everything on the coordinator, pass `result_mode="stream_arrow"` on a remote session.

## 5. Debug Feature Pipelines & Inspect `job.profile`

Every remote `Job` exposes its structured `job.profile` summary, and you can download the canonical `goose-profile-v1` file (`GET /api/v1/jobs/{id}/profile`) or capture locally with `GOOSE_FLOW_SAMPLE_MS=25 GOOSE_FLOW_SAMPLE_OUT=run.jsonl python train_prep.py` to inspect thread utilization and spill pressure visually in Console **`Profile ⌘4`**.

## Related Guides & Reference

- [Python Embedding (`pygoose`)](../embed/python.md)
- [From Local to Cluster](../local-to-cluster.md)
- [Memory Budgets, Cache & Spill](../caching-and-spill.md)
- [Python API Reference](../../reference/clients/python.md) · [Workspace DSL Reference](../../reference/workspace-dsl.md)
