---
title: 跨 Flock 共享数据
description: 让多个独立 GooseDB Flock 零拷贝共享同一份 S3 Iceberg 仓库，隔离算力、内存与故障域。
source: /guide/share-across-flocks
---

# 跨 Flock 共享数据

GooseDB 采用彻底的存算分离架构。你可以同时运行多个完全独立的 Flock —— 例如一个专用的 **ETL / 写入 Flock** 和一个或多个 **BI / 分析只读 Flock** —— 共同挂载 S3 上的同一份 Apache Iceberg 仓库（或 Iceberg REST Catalog），实现零拷贝数据共享。

每个 Flock 独立隔离各自的 CPU、内存池、L1/L2 对象缓存、鉴权策略与故障影响面，同时直接读取相同的不可变 Parquet 数据文件与 Iceberg 快照。

## 共享什么，不共享什么

部署前明确隔离边界，可避免生产环境中的误解：

| 层级 | 是否跨 Flock 共享 | 说明 |
| --- | --- | --- |
| **对象存储数据文件**（Parquet、Puffin 删除向量） | **共享** | 直接零拷贝读取 S3 / GCS / Azure Blob 中的不可变数据文件。 |
| **Iceberg 表元数据与快照** | **共享** | 各 Flock 均可解析最新提交的 Iceberg 快照（或通过 `AT (VERSION => <snapshot_id>)` 指定历史快照）。 |
| **Worker 内存池与落盘目录** | **不共享** | 每个 Flock 独立执行 80% 宿主机/cgroup 内存包络与本地 `--scratch-dir`，重型 ETL 不会拖垮 BI Flock。 |
| **L1/L2 对象缓存（`metadata.cache`、`blocks.cache`）** | **不共享** | 各 Flock 独立预热与淘汰本地缓存；缓存键绑定远端对象版本/ETag，不会产生脏读。 |
| **Coordinator 作业状态与查询执行** | **不共享** | **单条 SQL 查询绝不跨越多个远端 Flock 执行。**每条查询只在其提交到的那一个 Flock 内部完整执行。 |

## 推荐拓扑：写入 Flock + 只读分析 Flock

为数据摄入 Flock 授予写权限（`read_only = false`），并将分析/BI Flock 锁定为只读（`read_only = true` 并配合 `goose serve --read-only`）。

### 1. 写入 Flock（`etl-goosefile.toml`）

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

使用独立集群令牌与本地临时盘启动写入 Flock：

```sh
goose serve -w /etc/goose/etl-goosefile.toml \
  --http 0.0.0.0:8080 \
  --token-file /run/secrets/etl-client.token \
  --cluster-token-file /run/secrets/etl-cluster.token \
  --scratch-dir /mnt/nvme/goose-scratch
```

### 2. 只读分析 Flock（`bi-goosefile.toml`）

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

配合 `--read-only` 启动只读 Flock，确保客户端即席 SQL 也无法写入：

```sh
goose serve -w /etc/goose/bi-goosefile.toml \
  --read-only \
  --http 0.0.0.0:8080 \
  --token-file /run/secrets/bi-client.token \
  --cluster-token-file /run/secrets/bi-cluster.token \
  --scratch-dir /mnt/nvme/goose-scratch
```

> [!TIP]
> 若存在多写入端并发提交或需要集中治理表元数据，请改用 [Iceberg REST Catalog](./data-sources.md)（`type = "iceberg_rest"`）替代路径直挂。

## `OPTIMIZE TABLE` 快照保留窗口

由于只读 Flock 不会与写入 Flock 持有跨集群读锁，如果快照过期窗口过短，压实清理可能会删掉正在被长查询扫描的旧 Parquet 文件。

执行维护时，务必将快照保留窗口设置得明显大于所有只读 Flock 的最长查询超时（`--default-timeout`）：

```sql
-- 合并小文件，仅清理 24 小时之前的旧快照，并始终保留最近 10 个快照
-- 请使用已挂载的 Catalog 表名，以便复用 catalogs.lake 绑定的 internal s3_writer 凭据
OPTIMIZE TABLE lake.analytics.orders WITH (
  ALL,
  TARGET_FILE_SIZE '128MiB',
  EXPIRE_SNAPSHOTS,
  RETAIN_LAST 10,
  OLDER_THAN '24h'
);
```

- **经验法则**：`OLDER_THAN` 至少设为所有只读 Flock 最大查询超时的 `2×`（例如 BI 查询超时 `30m` 时保留 `24h`），同时保留 `RETAIN_LAST >= 5`，保障时间旅行查询（`AT (VERSION => <snapshot_id>)`）稳定可用。
- **跨查询固定同一快照**：看板多图表需要严格一致的时间点时，先读取当前快照 ID，再在多条查询中显式指定 `SELECT ... FROM lake.analytics.orders AT (VERSION => <snapshot_id>)`。

## 下一步

- [Parquet、Iceberg 与对象存储](./data-sources.md) — AWS IAM Role（`aws_chain`）、Iceberg v1–v3 与 Iceberg REST Catalog 配置。
- [安全与多租户部署](./cluster/security-and-deployment.md) — Docker Compose、Kubernetes、AWS ECS 与多租户令牌隔离。
- [集群运维手册](./cluster/operations-runbook.md) — Worker `drain`/`undrain`、Prometheus `/metrics` 与升级回滚手册。
