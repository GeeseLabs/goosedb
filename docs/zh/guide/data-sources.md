---
title: 数据源、Iceberg 与云对象存储
description: 使用 GooseDB 显式配置云对象存储凭证，并直接查询与写入本地及远端的 Parquet、CSV、JSONL 与 Apache Iceberg 表。
---

# 数据源、Iceberg 与云对象存储

GooseDB 直接在本地文件系统与云对象存储上读写 Apache Parquet、Apache Iceberg（支持读取 v1–v3、写入 v2–v3）、CSV/TSV、JSON Lines，以及实验性的原生单表列存格式 `.goose`（`FILE_VERSION = 1`，不纳入 `v1.0` 稳定性契约；跨版本持久化请使用 Parquet 或 Iceberg）。为杜绝隐式环境凭证泄漏与越权访问，GooseDB 将纯声明式 SQL 与存储认证彻底分离，所有外部对象存储与数据目录（`Catalog`）凭证均通过 `Goosefile` 或 SDK 的工作区配置显式声明。

## 显式凭证安全边界（`Goosefile`）

在受信任的工作区中用 `[auth.<name>]` 引用 IAM Role、环境变量或凭据文件。远程作业无法读取宿主机凭据。在 AWS 上优先使用 `type = "aws_chain"`（EC2 Instance Profile / EKS IRSA / ECS Task Role）；在服务端 `Goosefile.toml` 中可加 `internal = true` 将运维级凭据与客户端隔离：

```toml
# 推荐（AWS EC2 / EKS / ECS）：自动使用 IAM Role 凭据链
[auth.ec2_warehouse]
type = "aws_chain"
region = "us-east-1"
scope = "s3://company-analytics/warehouse/"
internal = true

# 显式静态密钥（本地或非 AWS S3 兼容存储）
[auth.s3_lake]
type = "s3"
scope = "s3://company-analytics/"
region = "us-east-1"
access_key_id.env = "AWS_ACCESS_KEY_ID"
secret_access_key.env = "AWS_SECRET_ACCESS_KEY"

[auth.analytics_gcs]
type = "gcs"
credential_file = "./secrets/account.json"
scope = "gs://analytics-gcs/"

[auth.warehouse_az]
type = "azure"
account_name = "warehouse"
sas_token.env = "AZURE_SAS_TOKEN"
```

## 查询与写入 Parquet、CSV 及 JSONL

配置好 `Goosefile`（或针对本地文件直接运行）后，可以通过单引号路径、通配符（`*`、`**`）、Hive 分区路径（`dt=2026-01-*`）或 `read_*` 表函数直接扫描文件，也可以将文件目录挂载为只读或可写 `Catalog`。

### 直接文件扫描与导出

```sql
-- Parquet：自动利用 RowGroup 统计信息、PageIndex 与字典下推裁剪，支持附加虚拟 filename 列
SELECT dt, COUNT(*) AS rows
FROM './events/dt=2026-01-*/part-*.parquet'
GROUP BY dt
ORDER BY dt;

SELECT filename, COUNT(*) AS rows
FROM read_parquet('s3://company-analytics/lake/logs/*.parquet', filename = true)
GROUP BY filename;

-- CSV / TSV：自动识别 .gz 与 .zst 压缩流并并行解析记录块
SELECT *
FROM read_csv('./raw/*.csv.gz', delim = ',', header = true, nullstr = 'N/A', ignore_errors = true);

-- JSON Lines：嵌套结构自动提升为 Variant 类型
SELECT CAST(payload['service'] AS VARCHAR) AS svc, COUNT(*) AS cnt
FROM read_json('./logs/events.jsonl')
GROUP BY ALL;

-- 写出分区 Parquet（支持 fast_query、balanced、compact_archive 编码配置档）
COPY (SELECT * FROM sample.tpch.orders)
TO './exports/orders/' (FORMAT PARQUET, PARTITION_BY (o_orderstatus), PROFILE 'balanced', MODE OVERWRITE);
```

### 将文件目录挂载为 `Catalog`

在 `Goosefile` 中通过 `[catalogs.<alias>]`（`type = "directory"`）可将本地或对象存储路径挂载为 `Catalog`，其下的 `.parquet`、`.csv`、`.tsv`、`.jsonl` 与 `.goose` 文件可作为 `Catalog` 表按名称查询：


```toml
[catalogs.raw]
type = "directory"
uri = "s3://company-analytics/lake/landing"
auth = "s3_lake"
```

```sql
SHOW TABLES FROM raw;
SELECT COUNT(*) FROM raw.default.daily_clicks;
```

## Apache Iceberg 实战（读 v1–v3，写 v2–v3）

GooseDB 原生读取 Apache Iceberg v1–v3 表（涵盖分区清单裁剪、v2 位置/等值删除文件与 v3 Puffin 删除向量），并支持写入 v2 与 v3 表（默认写入 **`FORMAT_VERSION = 3`**）。根据元数据管理方式，共有四种接入模式。

### 1. 路径直读、快照回溯与 `COPY` 写出

无需预先配置 `Catalog`，直接按本地或对象存储表根目录读写 Iceberg 表，或按 `snapshot_id` 执行时间旅行查询：

```sql
-- 将查询结果直接写出为 Iceberg v3 表（如需 v2 可加 FORMAT_VERSION 2）
COPY (SELECT * FROM sample.tpch.orders)
TO './warehouse/orders' (FORMAT ICEBERG, MODE OVERWRITE);

-- 追加新快照
COPY (SELECT * FROM sample.tpch.orders WHERE o_orderpriority = '1-URGENT')
TO './warehouse/orders' (FORMAT ICEBERG, MODE APPEND);

-- 读取最新快照或指定历史快照
SELECT COUNT(*) FROM read_iceberg('./warehouse/orders');
SELECT * FROM iceberg_scan('s3://company-analytics/warehouse/orders', snapshot_id = 48291042);
```

### 2. 仓库目录挂载（`[catalogs.<name>]` `type = "iceberg"`）与 `REGISTER TABLE`

将本地或对象存储前缀挂载为 `iceberg` 类型的 `Catalog` 后，既可以通过 `REGISTER TABLE` 原地注册已有 Iceberg 表（不移动任何底层数据文件），也可以通过标准 DDL/DML 创建与更新表：


```toml
[catalogs.lake]
type = "iceberg"
uri = "s3://company-analytics/warehouse"
auth = "ec2_warehouse"
read_only = false

[defaults]
catalog = "lake.sales"
```

```sql
-- 注册仓库下已有的 Iceberg 表目录（也可指向具体 *.metadata.json 固定版本）
REGISTER TABLE lake.sales.events USING ICEBERG LOCATION 's3://company-analytics/warehouse/events';

-- 在挂载的 Iceberg Catalog 上创建分区表并写入数据
CREATE ICEBERG TABLE lake.sales.orders (
  order_id BIGINT NOT NULL ENCODING 'delta',
  order_date DATE NOT NULL,
  amount DECIMAL(15, 2) ENCODING 'byte_stream_split' COMPRESSION 'zstd(6)'
) PARTITION BY (order_date)
WITH (FORMAT_VERSION = 3, COMPRESSION = 'snappy');

INSERT INTO lake.sales.orders VALUES (1001, DATE '2026-03-01', 299.50);

-- 对已挂载的 Catalog 表按快照 ID 查询历史版本
SELECT * FROM lake.sales.orders VERSION AS OF 48291042;
```

### 3. Iceberg REST Catalog（`[catalogs.<name>]` `type = "iceberg_rest"`）

对接标准 Apache Iceberg REST Catalog 时，支持 `oauth2`、`bearer`、`iceberg` 密钥、服务端下发临时存储凭证（`vended-credentials`）以及调用方 JWT 透传或交换（`auth.passthrough`）：


```toml
[auth.catalog_oauth]
type = "oauth2"
token_url = "https://idp.example.com/oauth/token"
client_id.env = "ICEBERG_CLIENT_ID"
client_secret.file = "./secrets/iceberg_client_secret"
audience = "iceberg-prod"

[catalogs.prod_lake]
type = "iceberg_rest"
uri = "https://catalog.example.com"
warehouse = "prod"
auth = "catalog_oauth"
read_only = false
```

```sql
SHOW SCHEMAS IN prod_lake;
SELECT region, SUM(amount) FROM prod_lake.mart.revenue GROUP BY 1;

INSERT INTO prod_lake.mart.revenue SELECT * FROM './new_revenue.parquet';
OPTIMIZE TABLE prod_lake.mart.revenue (ALL);
```

设置 `read_only = false` 后，REST Catalog 中的表支持 `CREATE [OR REPLACE] TABLE`、`INSERT INTO`、`INSERT OVERWRITE`、`DROP TABLE` 与 `OPTIMIZE`。写入优先使用 Catalog 下发的临时凭证，未下发时使用工作区凭证。`INSERT INTO` 与 `OPTIMIZE` 遇到并发提交时会基于最新快照自动重试，总计最多提交五次；覆盖写入遇到冲突会直接失败。

### 4. 表压缩与元数据维护（`OPTIMIZE TABLE`）

对于路径直管的 Iceberg 表，以及可写 `iceberg` 与 `iceberg_rest` 挂载中的命名表，可以使用 `OPTIMIZE TABLE` 合并碎片数据文件、重写 Manifest 清单、过期旧快照并清理孤儿文件：

```sql
OPTIMIZE TABLE './warehouse/orders' (
  ALL,
  TARGET_FILE_SIZE '128MiB',
  SORT_BY (o_orderdate, o_orderkey),
  RETAIN_LAST 5
);
```

命名表的维护结果通过对应 Catalog 提交。完整的编码属性与 DDL 选项请参阅 [开放表与文件格式参考 (EN)](../../reference/formats/open-formats.md) 与 [DDL 与 DML 参考 (EN)](../../reference/sql/dml-and-ddl.md)。
