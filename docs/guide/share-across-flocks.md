---
title: Share data across Flocks
description: Point independent GooseDB Flocks at the same S3 Iceberg warehouse for zero-copy data sharing with isolated compute, memory, and blast radius.
---

# Share data across Flocks

In GooseDB, compute and storage are completely decoupled. You can run multiple independent Flocks — for example, a dedicated **ETL / ingestion Flock** and one or more **BI / analytics reader Flocks** — against the exact same Apache Iceberg warehouse on S3 (or an Iceberg REST Catalog) with zero data copying.

Each Flock isolates its own CPU, memory pool, L1/L2 object cache, authentication policy, and failure domain while reading the same immutable Parquet data files and Iceberg snapshots.

## What is shared — and what is not

Understanding the isolation boundary prevents surprises in production:

| Layer | Shared across Flocks? | Details |
| --- | --- | --- |
| **Object storage files** (Parquet, Puffin delete vectors) | **Yes** | Immutable files in S3 / GCS / Azure Blob are read directly with zero copy. |
| **Iceberg table metadata & snapshots** | **Yes** | Every Flock resolves the latest committed Iceberg snapshot (or an explicit `AT (VERSION => <snapshot_id>)`). |
| **Worker memory pools & spill scratch** | **No** | Each Flock enforces its own 80% host/cgroup RAM pool and local `--scratch-dir`. Heavy ETL cannot OOM a BI Flock. |
| **L1/L2 object caches (`metadata.cache`, `blocks.cache`)** | **No** | Each Flock warms and evicts its own local cache independently; objects are keyed by remote version/ETag so stale reads cannot happen. |
| **Coordinator job state & query execution** | **No** | **A single SQL query never spans multiple remote Flocks.** Each query executes end-to-end inside the Flock that receives it. |

## Recommended topology: Writer Flock + Reader Flocks

Give the ingestion Flock write access (`read_only = false`) and lock analytics/BI Flocks to read-only (`read_only = true` plus `goose serve --read-only`).

### 1. Writer Flock (`etl-goosefile.toml`)

```toml
[defaults]
catalog = "lake.analytics"

[auth.s3_writer]
type = "aws_chain"
scope = "s3://company-analytics/warehouse/"
region = "us-east-1"
internal = true

[catalogs.lake]
type = "iceberg"
uri = "s3://company-analytics/warehouse"
auth = "s3_writer"
read_only = false
```

Start the writer Flock with its dedicated cluster token and scratch disk:

```sh
goose serve -w /etc/goose/etl-goosefile.toml \
  --http 0.0.0.0:8080 \
  --token-file /run/secrets/etl-client.token \
  --cluster-token-file /run/secrets/etl-cluster.token \
  --scratch-dir /mnt/nvme/goose-scratch
```

### 2. Reader Flock (`bi-goosefile.toml`)

```toml
[defaults]
catalog = "lake.analytics"

[auth.s3_reader]
type = "aws_chain"
scope = "s3://company-analytics/warehouse/"
region = "us-east-1"
internal = true

[catalogs.lake]
type = "iceberg"
uri = "s3://company-analytics/warehouse"
auth = "s3_reader"
read_only = true
```

Start the reader Flock with `--read-only` so even ad-hoc client SQL cannot mutate tables:

```sh
goose serve -w /etc/goose/bi-goosefile.toml \
  --read-only \
  --http 0.0.0.0:8080 \
  --token-file /run/secrets/bi-client.token \
  --cluster-token-file /run/secrets/bi-cluster.token \
  --scratch-dir /mnt/nvme/goose-scratch
```

> [!TIP]
> For multi-writer concurrency or centralized table governance across many Flocks, mount an [Iceberg REST Catalog](./data-sources.md) (`type = "iceberg_rest"`) instead of direct path-based Iceberg mounts.

## Snapshot retention during `OPTIMIZE TABLE`

Because reader Flocks do not coordinate live locks with the writer Flock, expiring snapshots too aggressively can delete Parquet data files that a long-running reader query is still scanning.

Always configure a snapshot retention window larger than your longest reader query timeout (`--default-timeout`):

```sql
-- Compact small files and expire only snapshots older than 24 hours,
-- while always retaining at least the last 10 snapshots.
-- Target the mounted catalog table so the configured internal s3_writer credential applies.
OPTIMIZE TABLE lake.analytics.orders WITH (
  ALL,
  TARGET_FILE_SIZE '128MiB',
  EXPIRE_SNAPSHOTS,
  RETAIN_LAST 10,
  OLDER_THAN '24h'
);
```

- **Rule of thumb**: Set `OLDER_THAN` to at least `2×` the maximum allowed query timeout across all reader Flocks (for example, `24h` when BI queries time out after `30m`), and keep `RETAIN_LAST` >= `5` so time-travel queries (`AT (VERSION => <snapshot_id>)`) continue to work predictably.
- **Pinning a consistent snapshot across multiple queries**: Capture the current snapshot ID and query `SELECT ... FROM lake.analytics.orders AT (VERSION => <snapshot_id>)` when a dashboard needs multiple charts to reflect the exact same point in time.

## Next steps

- [Parquet, Iceberg & Cloud Storage](./data-sources.md) — AWS IAM Role (`aws_chain`), Iceberg v1–v3, and Iceberg REST Catalog configuration.
- [Security & Deployment](./cluster/security-and-deployment.md) — Docker Compose, Kubernetes, AWS ECS, and multi-tenant token isolation.
- [Operations Runbook](./cluster/operations-runbook.md) — worker drain/undrain, Prometheus `/metrics`, and upgrade procedures.
