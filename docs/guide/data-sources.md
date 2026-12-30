---
title: Parquet, Iceberg & Cloud Storage
description: Query and write Apache Parquet, Apache Iceberg v1-v3, CSV/TSV, and JSON Lines across local files, Amazon S3, Cloudflare R2, MinIO, GCS, Azure Blob Storage, and Alibaba Cloud OSS.
---

# Parquet, Iceberg & Cloud Storage

GooseDB reads and writes Apache Parquet, Apache Iceberg (v1–v3 read, v2–v3 write), CSV/TSV, and JSON Lines directly on local filesystems and cloud object storage. Storage credentials and catalog mounts live outside SQL in a declarative [`Goosefile`](../reference/workspace-dsl.md) or session overlay, so queries remain identical from laptop scripts to stateless clusters.

> [!IMPORTANT]
> **Zero ambient cloud credentials by default**: GooseDB never implicitly reads host `AWS_*` environment variables, `~/.aws/credentials`, or cloud instance metadata endpoints (IMDS). Remote object-store requests run anonymously unless you explicitly declare an `[auth.<name>]` block (such as `type = "aws_chain"` for EC2/ECS/EKS IAM roles) in a trusted `Goosefile` or call `db.apply_workspace(...)`.

## 1. Local Files, Globs & `COPY ... TO`

Wrap file paths or glob patterns (`*`, `?`, `**`) in single quotes, or pass options to `read_parquet`, `read_csv`, `read_tsv`, `read_jsonl`, and `read_avro`:

```sql
-- Scan partitioned Parquet directories and inspect schemas
SELECT * FROM './events/dt=2026-01-*/part-*.parquet' LIMIT 10;
DESCRIBE './events/dt=2026-01-*/part-*.parquet';

-- Include the source path as a virtual column
SELECT filename, COUNT(*) AS rows
FROM read_parquet('./orders/*.parquet', filename = true)
GROUP BY filename;

-- Parse compressed CSV, TSV, and newline-delimited JSON
SELECT * FROM read_csv('./raw/*.csv.gz', header = true, nullstr = 'N/A');
SELECT CAST(payload['service'] AS VARCHAR) AS svc, COUNT(*) AS events
FROM read_jsonl('./logs/*.jsonl')
GROUP BY 1;
```

Export query results to Parquet (default), partitioned directories, CSV, or JSON Lines with `COPY ... TO ... WITH (...)`:

```sql
COPY (SELECT * FROM sample.tpch.orders)
TO './exports/orders.parquet' WITH (FORMAT PARQUET, COMPRESSION 'ZSTD(3)');

COPY (SELECT * FROM sample.tpch.orders)
TO './exports/orders_by_status/' WITH (FORMAT PARQUET, PARTITION_BY (o_orderstatus), OVERWRITE true);

COPY (SELECT * FROM sample.market.instruments)
TO './exports/instruments.jsonl' WITH (FORMAT JSONL);
```

## 2. Cloud object storage

Use named `[auth.<name>]` entries in a trusted `Goosefile` and reference them from your catalogs. On AWS (EC2, ECS Fargate, EKS IRSA, or local SSO profiles), prefer `type = "aws_chain"` so GooseDB resolves short-lived IAM role credentials via IMDSv2 / WebIdentity / ECS task metadata with zero static keys. For operator-only coordinator state or shuffle buckets, mark `[auth.<name>]` with `internal = true`.

```toml
# Recommended on AWS (EC2 / ECS / EKS IAM Role or named AWS CLI profile)
[auth.prod_s3]
type = "aws_chain"
scope = "s3://company-lake/"
region = "us-east-1"

# Operator-only IAM role credential for coordinator --state-uri / --shuffle-uri
[auth.cluster_state]
type = "aws_chain"
internal = true
scope = "s3://company-lake/_goose/"
region = "us-east-1"

# Static S3-compatible stores (R2, MinIO, custom endpoints)
[auth.r2_store]
type = "s3"
scope = "s3://analytics-r2/"
endpoint = "https://account-id.r2.cloudflarestorage.com"
region = "auto"
access_key_id.env = "R2_ACCESS_KEY_ID"
secret_access_key.env = "R2_SECRET_ACCESS_KEY"

[auth.analytics_gcs]
type = "gcs"
credential_file = "./secrets/account.json"
scope = "gs://analytics-gcs/"

[auth.warehouse_az]
type = "azure"
account_name = "warehouse"
sas_token.env = "AZURE_SAS_TOKEN"

[catalogs.raw]
type = "directory"
uri = "s3://company-lake/landing"
auth = "prod_s3"
```

Load this configuration with `pygoose.connect(workspace="./Goosefile.toml")`. File references are relative to the declaring file.

## 3. Apache Iceberg: Three Ways to Query and Write

GooseDB reads Iceberg v1–v3 tables (including v2 positional/equality deletes and v3 Puffin deletion vectors) and writes v2 or v3 tables (default **v3**).

### Way 1: Direct Table Path (`read_iceberg` & `CREATE ... LOCATION`)

Scan or create an Iceberg table directory on local disk or object storage without configuring a catalog service:

```sql
-- Read the latest snapshot or pin a historical snapshot ID
SELECT * FROM read_iceberg('s3://company-lake/warehouse/sales/orders') LIMIT 10;
SELECT * FROM read_iceberg('s3://company-lake/warehouse/sales/orders', snapshot_id => 48291042);

-- Create a new partitioned Iceberg v3 table at a path
CREATE TABLE orders_v3 (
  order_id BIGINT NOT NULL ENCODING 'delta',
  order_date DATE NOT NULL,
  amount DECIMAL(15, 2) COMPRESSION 'zstd(3)'
)
USING iceberg
PARTITION BY (order_date)
LOCATION 's3://company-lake/warehouse/sales/orders_v3'
WITH (FORMAT_VERSION = 3);
```

### Way 2: Mount an Iceberg Warehouse or REST Catalog

Mount a storage-backed `iceberg` warehouse or an `iceberg_rest` catalog in your `Goosefile` to query tables by three-part name (`catalog.namespace.table`) and run `AT (...)` time travel:


```toml
[auth.prod_s3]
type = "aws_chain"
scope = "s3://company-lake/"
region = "us-east-1"

[auth.catalog_oauth]
type = "oauth2"
token_url = "https://idp.example.com/oauth/token"
client_id.env = "ICEBERG_CLIENT_ID"
client_secret.file = "./secrets/iceberg_client_secret"
audience = "iceberg-prod"

[catalogs.rest_lake]
type = "iceberg_rest"
uri = "https://catalog.example.com"
warehouse = "prod"
auth = "catalog_oauth"
read_only = false

[catalogs.storage_lake]
type = "iceberg"
uri = "s3://company-lake/warehouse"
auth = "prod_s3"
read_only = false

[defaults]
catalog = "rest_lake.sales"
```

```sql
SHOW TABLES FROM rest_lake.sales;
SELECT * FROM orders AT (VERSION => 48291042) LIMIT 10;

CREATE TABLE storage_lake.sales.daily_revenue AS
SELECT o_orderdate, SUM(o_totalprice) AS revenue
FROM sample.tpch.orders
GROUP BY 1;

INSERT INTO rest_lake.sales.orders SELECT * FROM './new_orders.parquet';
OPTIMIZE TABLE rest_lake.sales.orders WITH (ALL);
```

Both kinds of mount accept writes and maintenance when `read_only = false`. See [Iceberg REST catalog tables](../reference/sql/dml-and-ddl.md#iceberg-rest-catalog-tables) for how REST commits handle credentials and conflicts.

#### AWS Glue and Amazon S3 Tables

GooseDB signs requests to an `iceberg_rest` catalog with AWS Signature Version 4 when its `auth` names AWS credentials. Use `aws_chain` for the IAM role of the host, `s3` for explicit keys, or `oidc_sts` for a role that each JWT caller assumes.

```toml
[auth.aws]
type = "aws_chain"
region = "us-east-1"

# Warehouse: the AWS account ID, or `<account>:s3tablescatalog/<table-bucket>`
[catalogs.glue]
type = "iceberg_rest"
uri = "https://glue.us-east-1.amazonaws.com/iceberg"
warehouse = "111122223333"
auth = "aws"
read_only = false

# Warehouse: the ARN of the table bucket
[catalogs.s3_tables]
type = "iceberg_rest"
uri = "https://s3tables.us-east-1.amazonaws.com/iceberg"
warehouse = "arn:aws:s3tables:us-east-1:111122223333:bucket/analytics"
auth = "aws"
read_only = false
```

- **Signing scope**: The host name of an AWS endpoint supplies the region and service. Set `sigv4_region` and `sigv4_service` for any other host, such as a proxy or a custom domain. The service then defaults to `execute-api`, and the region to that of `auth`.
- **Route prefix**: The catalog reports its prefix for the `warehouse`. If you set `prefix` yourself, write it as it appears in request paths, for example `catalogs/111122223333`.
- **Table data**: GooseDB uses the storage credentials the catalog vends. Without them it uses an `[auth.<name>]` entry whose `scope` covers the table, and then the credentials that sign the catalog requests. Set `region` in `auth` to the region of the tables, and grant that identity access to their data.
- **Credential renewal**: GooseDB renews temporary credentials before they expire. If AWS rejects a request because its credentials or signing time are stale, GooseDB signs and sends it once more.

S3 Tables chooses the location of each table, so `CREATE TABLE` cannot name a `LOCATION`. S3 Tables also requires `DROP TABLE ... PURGE`.

On REST catalogs without staged creation, including S3 Tables, `CREATE TABLE AS` creates an empty table before running the query. If the write fails, GooseDB leaves the table in place because another writer may have committed rows or replaced the table. Check the table UUID and snapshots before retrying or removing it.

### Way 3: Register Existing Iceberg Tables (`REGISTER TABLE`)

Attach an existing Iceberg table directory (or a pinned `*.metadata.json` file) into a writable `iceberg` warehouse mount without copying data files:

```sql
REGISTER TABLE storage_lake.sales.events
USING iceberg LOCATION 's3://company-lake/warehouse/events';

SHOW TABLES FROM storage_lake.sales;
SELECT COUNT(*) FROM storage_lake.sales.events;
```

## Working Sets & Table Maintenance

- **Row-level Iceberg DML, zero-copy `CLONE` & time travel**: Writable Iceberg v2/v3 tables support `INSERT INTO [BY NAME]`, `INSERT OVERWRITE`, `UPDATE`, `DELETE`, `MERGE INTO` (emitting Puffin Deletion Vectors and preserving `_row_id` lineage on v3 tables, with automatic rebase across disjoint concurrent commits), zero-copy `CREATE [OR REPLACE] TABLE dst CLONE src [AT (...)]`, snapshot/timestamp/branch/tag time travel (`AT (VERSION | TIMESTAMP | BRANCH | TAG => ...)`), and metadata/diff inspection (`iceberg_{snapshots,history,files,manifests,partitions,diff}`).
- **Compact Iceberg tables**: Run `OPTIMIZE TABLE './orders_iceberg' WITH (ALL, TARGET_FILE_SIZE '128MiB')` to rewrite small data files, compact manifests, expire old snapshots, and clean up orphan files.
- **Single-table `.goose` snapshots (experimental)**: Use `.goose` files (`FILE_VERSION = 1`, immutable single-table columnar format, excluded from `v1.0` stability guarantees) for portable local snapshots via `COPY ... TO './table.goose' WITH (FORMAT GOOSE)` and `read_goose('./table.goose')`. For durable multi-engine tables, use Parquet or Apache Iceberg.

See [Open Formats](../reference/formats/open-formats.md), [Goosefile (`Goosefile`)](../reference/workspace-dsl.md), [DML, DDL & Maintenance](../reference/sql/dml-and-ddl.md), and [Native `.goose` Format](../reference/formats/goose-format.md) for full syntax specifications.
