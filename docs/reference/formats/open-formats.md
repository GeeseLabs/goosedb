---
title: Parquet, Iceberg, CSV & JSONL
description: Open file and table format reference for GooseDB — Apache Parquet, Apache Iceberg v1–v3 (zero-ops CAS and REST catalogs), CSV, TSV, JSONL/NDJSON, Avro, and remote URI schemes.
---

# Parquet, Iceberg, CSV & JSONL

GooseDB reads and writes Apache Parquet, Apache Iceberg (v1–v3 read, v2–v3 write), CSV, TSV, and JSONL/NDJSON (plus read-only Apache Avro) across local filesystems and cloud object storage. For custom Rust format plugins, see [Ch. 9: Storage, Cache & I/O Scheduling](../../architecture/storage.md).

Supported remote URI schemes: `s3://`, `s3a://`, `s3n://`, `gs://`, `gcs://`, `az://`, `azblob://`, `abfs://`, `abfss://`, `http://`, and `https://` (HTTP object probes fall back to `GET Range: bytes=0-0` when `HEAD` returns `403`, `405`, or `501`).

## Apache Parquet

Query single files, globs (`*`, `?`, `**`), and Hive `col=val` partitioned directories directly as single-quoted SQL relation paths or via `read_parquet`:

```sql
SELECT * FROM './events/dt=2026-01-*/part-*.parquet' LIMIT 10;
SELECT filename, COUNT(*) AS rows
FROM read_parquet('s3://bucket/logs/*.parquet', filename => true)
GROUP BY filename;
```

- **Logical types**: Signed and unsigned integers (`8`..`64` bits), `DECIMAL(1..=38, s)`, `UTF8`, `BINARY`, `BOOLEAN`, `FLOAT`, `DOUBLE`, `FLOAT16` (`→ Float32`), `DATE`, `TIMESTAMP(MILLIS|MICROS|NANOS)`, `INT96` (`→ TimestampMicros`), `TIME` (`→ Int64` microseconds), `UUID` (`→ Utf8`), and `JSON`, logical `VARIANT`, or nested `STRUCT` / `LIST` / `MAP` (`→ Variant`).
- **Pruning & late materialization**:
  - Skips row groups via min/max statistics and Split-Block Bloom Filters (`Sbbf`), and prunes pages using cached `ColumnIndex` and `OffsetIndex` structures.
  - Pushes hash-join runtime filters and `LIKE` / `STARTS_WITH` prefix bounds into row-group and page pruning.
  - Evaluates predicates directly on dictionary codes before materializing payloads, projects only referenced nested `Variant` leaves, and unions multi-file schemas by column name with lossless numeric widening.
- **Write profiles, codecs & encodings**:
  - Parallel writers target `64 MiB` row groups and `8 MiB` column chunks with dictionary encoding enabled by default on non-`Boolean`, non-`Null` columns.
  - Standalone `COPY ... TO` writes `Variant` columns as flat UTF-8 JSON `BYTE_ARRAY` leaves annotated with `LogicalType::Json`; writes to Apache Iceberg tables with structured `struct`, `list`, or `map` fields encode `Variant` columns into matching typed Parquet trees with recursive `PARQUET:field_id` metadata and per-leaf manifest statistics.
  - `PROFILE`: `fast_query` (`SNAPPY` + row-group stats), `balanced` (`ZSTD(3)` + page stats), or `compact_archive` (`ZSTD(3)` + page stats + `BYTE_STREAM_SPLIT` float fallback).
  - `COMPRESSION`: `auto`, `UNCOMPRESSED` / `NONE`, `SNAPPY`, `ZSTD[(1..=22)]`, `GZIP`, or `LZ4` / `LZ4_RAW`.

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

GooseDB reads Iceberg v1–v3 tables and writes v2 or v3 (default **v3**) over standalone table URIs, built-in zero-ops `cas` (`_catalog/`) catalogs, and `iceberg_rest` catalogs:

```toml
[auth.s3_lake]
type = "aws_chain"
region = "us-east-1"
scope = "s3://company-lake/"

[catalogs.lake]
type = "cas"
uri = "s3://company-lake/warehouse"
auth = "s3_lake"
read_only = false
```

```sql
SELECT * FROM read_iceberg('s3://company-lake/warehouse/sales/orders');
SELECT * FROM lake.sales.orders AT (VERSION => 48291042);
SELECT * FROM iceberg_snapshots('lake.sales.orders');
SELECT * FROM iceberg_diff('lake.sales.orders', 48291042, 48291099);

CREATE TABLE lake.sales.orders (
  order_id BIGINT NOT NULL ENCODING 'delta',
  order_date DATE NOT NULL,
  amount DECIMAL(15, 2) ENCODING 'byte_stream_split' COMPRESSION 'zstd(6)'
) USING iceberg
PARTITION BY (order_date)
WITH (FORMAT_VERSION = 3, COMPRESSION = 'snappy');
```

- **Zero-ops `_catalog/` CAS catalog (`type = "cas"`, alias `"iceberg"`)**: Uses one self-contained storage layout across local directories and object storage without an external database or catalog service. Metadata lives under `_catalog/catalog_meta.json`, `_catalog/namespaces/<encoded>/_namespace.json`, `_catalog/tables/<encoded>/<table>.json`, and `_catalog/views/<encoded>/<view>.json`, supporting `iceberg`, `parquet`, `csv`, `jsonl`, `goose`, and persisted Iceberg View v1 relations. Every commit writes immutable metadata and swaps the table/view pointer via S3 conditional writes (`If-None-Match: *` / `If-Match: <etag>`) or local lockfiles + atomic rename. Definitive `412` races clean up staged files (or rebase up to 5 attempts on disjoint `INSERT INTO` / DML / `OPTIMIZE`); uncertain network failures return HTTP `503` and retain staged metadata for reconciliation.
- **Ownership write fence (`goose.managed_by`) & `SECURITY INVOKER` views**: Tables and views stamped with `goose.managed_by = "<owner>"` reject ad-hoc and cross-owner writes with `403`, and `adhoc` jobs cannot stamp `goose.managed_by` on create or replace. Jobs submitted with `write_origin = {"managed": "<owner>"}` stamp and preserve `goose.managed_by = "<owner>"` automatically (`query:maintain` with role `managed-writer:<owner>` authorizes statement-level `OPTIMIZE`); `"override"` requires authenticated `cluster:admin`. Persisted views bind live upstream types as `SECURITY INVOKER` and never expose raw view SQL in `system.views` or `SHOW VIEWS`.
- **Commit governance, idempotency & compaction watermarks**: Inserts accept `WITH ('expected_version' = '...', 'commit.<k>' = '...')` (and Iceberg aliases `'expected_snapshot_id'` / `'summary.<k>'`), failing with `cas_conflict` on competing logical writes while fast-forwarding cleanly across pure physical `OPTIMIZE` `replace` commits when schema and partition specs are unchanged. Snapshot summaries record `goose.idempotency_key` for duplicate-free retries and emit four compaction health watermarks on every commit: `goose.small_data_files` (`< 64 MiB`), `goose.puffin_dv_files`, `goose.delete_row_ratio` (`"0.000000"`..`"1.000000"`), and `goose.unclustered_bytes`.
- **Manifest pruning, deletes & schema evolution**: Prunes manifests and data files across `identity`, `year`, `month`, `day`, `hour`, `bucket[N]`, and `truncate[W]` partition specs; applies v2 positional/equality delete files and v3 Puffin Deletion Vectors (`deletion-vector-v1`); resolves evolved columns by field ID (`Int32 → Int64`, `Float32 → Float64`, `Decimal` precision widening, `Utf8 → Variant`); and preserves v3 `_row_id` and `_last_updated_sequence_number` lineage.
- **Mapped Iceberg types**: Existing Iceberg tables containing `uuid` (`VARCHAR`), `fixed[L]` (`VARBINARY` of exact length `L`), or v3 `timestamp_ns` / `timestamptz_ns` (`TIMESTAMP`, rounded down to microseconds; direct path reads/appends supported, data compaction and identity partitioning rejected to avoid dropping nanosecond digits) remain readable and appendable.
- **Inspection functions**: Query [`iceberg_snapshots`, `iceberg_history`, `iceberg_files`, `iceberg_manifests`, `iceberg_partitions`, and `iceberg_diff`](../sql/functions.md#iceberg-integration-table-functions) against any mounted table name or URI.

<a id="csv-tsv-jsonl-ndjson"></a>

## CSV, TSV, JSONL & Avro

Text readers scan record-aligned chunks of plain, `.gz`, or `.zst` files in parallel (and accept `'-'` for `stdin` up to `64 MiB`). `read_jsonl` handles newline-delimited JSON objects, multiline JSON objects, and top-level JSON object arrays. `read_avro` reads Apache Avro Object Container Files (`null`, `deflate`, `snappy`, and `zstandard` codecs).

```sql
SELECT *
FROM read_csv('./logs/*.csv.gz', delimiter => ',', header => true, nullstr => 'N/A', ignore_errors => true, filename => true);

SELECT payload['route']::VARCHAR AS route, COUNT(*) AS hits
FROM read_jsonl('./events.jsonl.zst')
GROUP BY ALL;
```

| Reader Option | Formats | Default | Description |
| --- | --- | --- | --- |
| `delimiter` | CSV, TSV | `','` / `'\t'` | Single-byte ASCII field separator. |
| `quote` | CSV, TSV | `'"'` | Single-byte quote character. |
| `escape` | CSV, TSV | doubled quote | Single-byte escape character inside quoted strings. |
| `header` | CSV, TSV | `true` | `false` assigns synthetic names `column0`, `column1`, ... |
| `sample_size` | CSV, TSV | `8192` | Rows sampled during type inference (`2 MiB` / 8-file cap). |
| `all_varchar` | CSV, TSV | `false` | Bind every column as `VARCHAR` without type inference. |
| `columns` *(alias `types`)* | CSV, TSV | none | Explicit SQL type map, e.g. `columns => {'id': 'BIGINT', 'amt': 'DECIMAL(18,4)'}`. |
| `null_padding` | CSV, TSV | `false` | Pad short lines with trailing `NULL`s. |
| `nullstr` *(alias `null`)* | CSV, TSV | `""` & `"null"` | String or array of extra `NULL` sentinel tokens. |
| `ignore_errors` | CSV, TSV, JSONL | `false` | Skip malformed records (`<= 16 MiB` record limit) instead of failing. |
| `filename` | Parquet, CSV, TSV, JSONL, Avro | `false` | Append virtual `filename` (`VARCHAR`) source path column. |
