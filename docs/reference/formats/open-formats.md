# Open Table & File Formats

GooseDB reads and writes Apache Parquet, Apache Iceberg (v1–v3), CSV, TSV, and JSONL/NDJSON directly across local filesystems and object storage. For custom Rust format plugins, see [Storage Architecture](../../architecture/storage.md).

Supported remote URI schemes: `s3://`, `s3a://`, `s3n://`, `gs://`, `gcs://`, `az://`, `azblob://`, `abfs://`, `abfss://`, `http://`, and `https://` (HTTP probes fall back to `GET Range: bytes=0-0` when `HEAD` returns `403`, `405`, or `501`).

## Apache Parquet

Query single files, globs (`*`, `?`, `**`), and Hive `col=val` partitioned directories directly as quoted table paths or via `read_parquet`:

```sql
SELECT * FROM './events/dt=2026-01-*/part-*.parquet' LIMIT 10;
SELECT filename, COUNT(*) FROM read_parquet('s3://bucket/logs/*.parquet', filename = true) GROUP BY filename;
```

- **Logical types**: Signed and unsigned integers, `DECIMAL(p, s)`, `UTF8`, `BINARY`, `BOOLEAN`, `FLOAT`, `DOUBLE`, `FLOAT16` (`→ Float32`), `DATE`, `TIMESTAMP(MILLIS|MICROS|NANOS)`, `INT96` (`→ TimestampMicros`), `TIME` (`→ Int64` microseconds), `UUID` (`→ Utf8`), and `JSON`, logical `VARIANT`, or nested `STRUCT` / `LIST` / `MAP` (`→ Variant`).
- **Pruning & late materialization**:
  - Skips row groups using min/max zone maps and split-block Bloom filters, and prunes pages through cached `ColumnIndex` and `OffsetIndex` metadata.
  - Pushes join runtime filters (including lossless integer-widened keys) and `LIKE` / `STARTS_WITH` prefix bounds into row-group and page pruning.
  - Evaluates predicates directly on dictionary codes before decoding payloads, projects accessed `Variant` struct leaves, and unions heterogeneous file schemas by column name with lossless numeric widening.
- **Write profiles & encodings**:
  - GooseDB reads nested groups, JSON, and logical `VARIANT` as `Variant` (normalizing terminal JSON `null` to SQL `NULL` on path extraction and projecting accessed nested leaves). Standalone Parquet `COPY ... TO` exports each `Variant` column as one flat `BYTE_ARRAY` leaf annotated with `LogicalType::Json`; writes to Apache Iceberg tables whose target schema defines typed `struct`, `list`, or `map` fields encode `Variant` values into matching typed Parquet trees with recursive `PARQUET:field_id` metadata and per-leaf manifest statistics.
  - Parallel row-group writers target `64 MiB` row groups and `8 MiB` column chunks with dictionary encoding enabled by default on non-`Boolean`, non-`Null` columns.
  - `PROFILE` selects `fast_query` (`SNAPPY` + row-group stats), `balanced` (`ZSTD(3)` + page stats), or `compact_archive` (`ZSTD(3)` + page stats + `BYTE_STREAM_SPLIT` float fallback).
  - `COMPRESSION` accepts `auto`, `UNCOMPRESSED` / `NONE`, `SNAPPY`, `ZSTD[(1..=22)]`, `GZIP`, and `LZ4` / `LZ4_RAW`.

| Parquet `ENCODING` | Compatible GooseDB Column Types |
| --- | --- |
| `auto` / `plain` | All non-`Null` types |
| `dictionary` / `rle_dictionary` | All non-`Null` types except `Boolean` |
| `delta` / `delta_binary_packed` | Signed/unsigned integers, `Date32`, `TimestampMicros`, `Decimal(1..=18, s)` |
| `delta_length_byte_array` | `Utf8`, `Binary`, `Variant` |
| `delta_byte_array` | `Utf8`, `Binary`, `Variant`, `Decimal(19..=38, s)` |
| `byte_stream_split` | Integers, floats, `Date32`, `TimestampMicros`, `Decimal(1..=38, s)` |
| `rle` | `Boolean` |

## Apache Iceberg (v1–v3)

GooseDB reads Iceberg v1–v3 tables and writes v2 or v3 (default **v3**) over warehouse paths, local and S3 warehouse mounts (`type = "iceberg"`), and Iceberg REST catalogs:

```toml
# Workspace catalog configuration for a serverless S3-CAS Iceberg catalog
[auth.s3_lake]
type = "s3"
region = "us-east-1"
access_key_id = { env = "AWS_ACCESS_KEY_ID" }
secret_access_key = { env = "AWS_SECRET_ACCESS_KEY" }

[catalogs.lake]
type = "iceberg"
uri = "s3://my-bucket/warehouse"
auth = "s3_lake"
read_only = false
```

```sql
SELECT * FROM read_iceberg('s3://warehouse/sales/orders');
SELECT * FROM iceberg_scan('./warehouse/orders', snapshot_id = 48291042);
SELECT * FROM lake.analytics.orders FOR VERSION AS OF 48291042;
SELECT * FROM iceberg_diff('lake.analytics.orders', 48291042, 48291099);

CREATE ICEBERG TABLE lake.analytics.orders (
  order_id BIGINT NOT NULL ENCODING 'delta',
  order_date DATE NOT NULL,
  amount DECIMAL(15, 2) ENCODING 'byte_stream_split' COMPRESSION 'zstd(6)'
) PARTITION BY (order_date)
WITH (FORMAT_VERSION = 3, COMPRESSION = 'snappy');
```

- **Zero-catalog Iceberg warehouse (`type = "iceberg"`, legacy alias `iceberg-s3`)**: Uses one layout across both local directory paths (`uri = "./warehouse"`) and S3 (`uri = "s3://bucket/warehouse"`), storing namespace markers (`_catalog/namespaces/<encoded>/_namespace.json`), table pointers (`_catalog/tables/<encoded>/<table-name>.json`), and persisted Iceberg View v1 pointers (`_catalog/views/<encoded>/<view-name>.json`) directly under the warehouse root without a separate catalog service. Every table or view commit publishes an immutable metadata file and atomically advances the pointer via local companion file locks + atomic rename or S3 conditional writes (`If-None-Match: *` and `If-Match: <etag>`). An `INSERT INTO` that loses a race to another commit rebases on it, up to five commits in total, unless the columns changed or the statement names an `expected_snapshot_id`; other writes fail with `cas_conflict`. Definitive `412 Precondition Failed` conflicts clean up staged metadata; uncertain transport errors return `DurabilityUncertain` (HTTP `503`) and preserve staged metadata for reconciliation. Supports full SQL `CREATE [OR REPLACE] TABLE`, `CREATE [OR REPLACE] [TEMP] VIEW`, `DROP TABLE [PURGE]`, `DROP VIEW`, `INSERT [INTO ... WITH ('summary.*', 'expected_snapshot_id')]`, `COPY`, `ALTER TABLE`, `CREATE SCHEMA`, `DROP SCHEMA`, `OPTIMIZE TABLE` (orphan cleanup defaults to 72 hours with a 24-hour floor for non-`Override` writes), `REGISTER TABLE`, `SHOW CATALOGS` / `SHOW SCHEMAS` / `SHOW TABLES` / `SHOW VIEWS`, `FOR VERSION` / `FOR TIMESTAMP AS OF` time travel, metadata tables, and `iceberg_diff`.
- **Ownership write fence (`goose.managed_by`) & persisted views**: Tables and views stamped with `goose.managed_by = "<owner>"` reject ad hoc writes and cross-owner mutations with `403`, and ad hoc table or view creation/replacement cannot set `goose.managed_by`. `Managed(owner)` jobs automatically stamp `goose.managed_by = "<owner>"` on create and preserve it across `CREATE OR REPLACE` (and `query:maintain` with role `managed-writer:<owner>` authorizes statement-level `OPTIMIZE`); `Override` writes require `cluster:admin`. Persisted views execute as `SECURITY INVOKER` with live query type binding (rejecting only explicit pinned-column count mismatches) and never expose raw view SQL in `SHOW VIEWS` or `GET /api/v1/tables`.
- **Snapshot idempotency, compaction CAS fast-forward & health watermarks**: Iceberg commits record `goose.idempotency_key` in snapshot summaries to replay duplicate retries safely across coordinator restarts. Logical writers supplying `expected_snapshot_id` fast-forward cleanly across intervening pure physical `replace` `OPTIMIZE` commits when schema and partition specs are unchanged, and maintenance rewrites carry forward custom snapshot summary entries. Every committed Iceberg snapshot summary publishes four canonical compaction health watermarks: `goose.small_data_files` (live data files below `64 MiB`), `goose.puffin_dv_files` (distinct live v3 Puffin DV files), `goose.delete_row_ratio` (fixed 6-decimal ratio `"0.000000"`–`"1.000000"`), and `goose.unclustered_bytes` (overlapping or unbounded bytes under the default identity sort order, `"0"` when unsorted).
- **Per-statement pointer freshness**: On every SQL read and write statement, mounted Iceberg catalogs check each referenced table's single-key catalog pointer without listing `metadata/`, lazily discovering externally created tables/views and failing closed with `AmbiguousIdentifier` if both a table and a view pointer share the same name.

- **Persisted write properties**: Table properties under `goose.write.*` preserve `profile`, `compression`, per-column encodings/codecs, and stripe/row-group sizing across `INSERT` and `OPTIMIZE TABLE`.
- **Manifest pruning & row-level deletes**: Prunes manifests and data files across `identity`, `year`, `month`, `day`, `hour`, `bucket[N]`, and `truncate[W]` transforms. Scans lazily apply v2 positional and equality delete files as well as v3 Puffin Deletion Vectors (`deletion-vector-v1`).
- **Schema evolution & atomic commits**: Resolves columns by Parquet field ID, falling back to `schema.name-mapping.default` and column names across type promotions (`Int32 → Int64`, `Float32 → Float64`, `Decimal` widening, `Utf8 → Variant`). Supports v3 default values and row-lineage fields (`_row_id`, `_last_updated_sequence_number`), and retries appends to a remote table path without a catalog up to 3 attempts.
- **Types with another SQL type**: Existing tables can hold types that `CREATE TABLE` cannot declare. Reads, filters, manifest pruning, row-group pruning and appends support them:

  | Iceberg type | SQL type | Notes |
  | --- | --- | --- |
  | `uuid` | `VARCHAR` | Lowercase hyphenated text. Writes accept either case and reject other text. |
  | `fixed[L]` | `VARBINARY` | Writes require exactly `L` bytes. Manifest bounds of another length are ignored. |
  | `timestamp_ns`, `timestamptz_ns` (v3) | `TIMESTAMP` | Read in microseconds, rounded down. Writes fail outside the range of 64-bit nanoseconds. |

  Nanosecond columns have further limits. GooseDB rejects data compaction of their tables, because it would drop nanoseconds, and equality deletes keyed on them. It cannot write to a table with an `identity` partition on one. Tables with these columns are available by path, but not through a directory or S3 warehouse mount, nor for writes through a REST catalog.
- **Metadata tables**: Named Iceberg tables expose five read-only metadata relations via dotted suffixes — `<table>.snapshots`, `<table>.history`, `<table>.files`, `<table>.manifests`, and `<table>.partitions` (also inspectable with `DESCRIBE`):
  - **Nested-namespace precedence**: Relation lookup always checks for an exact table match first. If a real table exists at `sales.snapshots`, `FROM sales.snapshots` resolves to that real table, while `FROM sales.snapshots.snapshots` resolves to its `snapshots` metadata relation.
  - **Column-name scoping**: Metadata suffixes only apply in relation (`FROM`/`JOIN`/`DESCRIBE`) position; qualified column references such as `SELECT events.snapshots FROM events` resolve to columns in the active query scope, and both can coexist in the same query (`SELECT e.snapshots, s.snapshot_id FROM events AS e CROSS JOIN events.snapshots AS s`).
  - **Read-only & Iceberg-only**: Metadata relations cannot be mutated (`INSERT`/`DROP`/`OPTIMIZE`), and applying a metadata suffix to a non-Iceberg table or CTE fails closed.

## CSV, TSV & JSONL / NDJSON

Local scan drivers parse record-aligned blocks of plain, `.gz`, or `.zst` text in parallel. `read_json` (aliases `read_jsonl`, `read_ndjson`) accepts newline-delimited objects, multiline JSON objects, and JSON object arrays, and both CSV/TSV and JSON readers accept `-` (`stdin` up to `64 MiB`).

```sql
SELECT * FROM read_csv('./logs/*.csv.gz', delimiter = ',', header = true, nullstr = 'N/A', ignore_errors = true, filename = true);
SELECT * FROM read_tsv('./metrics.tsv.zst');
SELECT CAST(payload['route'] AS VARCHAR) AS route, COUNT(*) FROM read_json('./events.jsonl') GROUP BY ALL;
```

| Option | Applies To | Default | Notes |
| --- | --- | --- | --- |
| `delimiter` | CSV, TSV | `,` / `\t` | Single-byte field delimiter (`'\t'` accepted) |
| `quote` | CSV, TSV | `"` | Single-byte quote character |
| `escape` | CSV, TSV | doubled quote | Single-byte escape character inside quoted fields |
| `sample_size` | CSV, TSV | `8192` | Maximum rows sampled during schema inference |
| `all_varchar` | CSV, TSV | `false` | Disable type inference and bind every column as `Utf8` |
| `columns` / `types` | CSV, TSV | none | Per-column SQL type overrides as a map literal, e.g. `columns => {'order_no': 'VARCHAR', 'amount': 'DECIMAL(18, 4)'}` |
| `null_padding` | CSV, TSV | `false` | Pad short rows with trailing `NULL` columns |
| `header` | CSV, TSV | `true` | `false` generates column names `column0`, `column1`, ... |
| `nullstr` / `null` | CSV, TSV | `""` & `"null"` | String or list of extra `NULL` markers (quoted strings in `Utf8` columns remain text) |
| `ignore_errors` | CSV, TSV, JSONL | `false` | Skip malformed records instead of aborting the scan |
| `filename` | Parquet, CSV, TSV, JSONL | `false` | Append virtual `filename` (`Utf8`) source path column |

Type inference samples up to `8,192` records (`2 MiB`) across up to 8 files, promoting nested JSON values and mixed-type JSON fields to `Variant`. Individual text records are capped at `16 MiB`.
