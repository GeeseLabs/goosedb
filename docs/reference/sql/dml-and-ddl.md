---
title: DDL, DML & OPTIMIZE
description: Format-neutral table, schema, and view DDL, zero-copy CLONE, REGISTER TABLE, INSERT with commit governance, row-level UPDATE/DELETE/MERGE, COPY, and OPTIMIZE in GooseDB.
---

# DDL, DML & OPTIMIZE

GooseDB manages schemas, tables, and views across open formats (`iceberg`, `parquet`, `csv`, `jsonl`, and experimental `goose`), executes atomic `INSERT`, row-level `UPDATE` / `DELETE` / `MERGE INTO`, and parallel `COPY` pipelines, and compacts storage with `OPTIMIZE`. For `system.*` views, `SHOW`, `DESCRIBE`, and `SET` / `RESET`, see [System Views & Settings](./system-views.md).

## `CREATE TABLE` & Session `TEMP` Tables

```sql
CREATE [OR REPLACE] [TEMP | TEMPORARY] TABLE [IF NOT EXISTS] <name> (
  col_name <type> [NOT NULL | NULL] [ENCODING '<enc>'] [COMPRESSION '<codec>'] [, ...]
)
[USING <format>]
[PARTITION BY (<partition_expr>, ...)]
[LOCATION '<path_or_uri>']
[WITH (<key> [= <value>], ...)];

CREATE [OR REPLACE] [TEMP | TEMPORARY] TABLE [IF NOT EXISTS] <name>
[(col_name <type> [NOT NULL | NULL] [ENCODING '<enc>'] [COMPRESSION '<codec>'] [, ...])]
[USING <format>]
[PARTITION BY (<partition_expr>, ...)]
[LOCATION '<path_or_uri>']
[WITH (<key> [= <value>], ...)]
AS <query>;
```

- **Format selection (`USING <format>`)**: Accepts `iceberg` (default `format_version = 3`, also `2`), `parquet`, `csv`, `jsonl` (`ndjson`), `goose`, or a registered custom format plugin. Schema-only `CREATE TABLE` in `cas` (`iceberg`) and `iceberg_rest` catalogs defaults to `iceberg` (while `cas` catalogs also register `parquet`, `csv`, `jsonl`, and `goose` tables); `CREATE TABLE ... AS` defaults to the target catalog's table format or `parquet` / `goose` (inferred from a `.goose` `LOCATION`) for standalone locations.
- **Typed `CREATE TABLE ... AS`**: Declaring an explicit column list on CTAS validates column counts, casts query outputs to the declared types, and enforces `NOT NULL` constraints before committing.
- **Column encoding & compression**: `.goose`, Parquet, and Iceberg columns accept inline `ENCODING '<enc>'` and `COMPRESSION '<codec>'` (or dotted `WITH ('encoding.<col>' = ..., 'compression.<col>' = ...)` options; disallowed on `TEMP`, `CSV`, and `JSONL`).
- **Replace & property preservation**: On `CREATE OR REPLACE TABLE` against an existing Iceberg table, omitted table properties (including `goose.managed_by`) survive, new `WITH (...)` keys override existing ones, `'key' = NULL` deletes a property, and compatible columns with matching names retain their Iceberg field IDs. Ad hoc writers (`write_origin = "adhoc"`) cannot set `goose.managed_by` when creating or replacing tables or views.
- **Session `TEMP` tables**: Stored in memory under the session's `MemoryPool` budget; `USING`, `LOCATION`, `PARTITION BY`, and `WITH` are disallowed. Stateless `goose serve` HTTP jobs reject `TEMP TABLE` DDL (use `WITH` CTEs or catalog tables).

### Partitioning & Partition Transforms (`PARTITION BY`)

`parquet`, `csv`, and `jsonl` tables accept Hive-style identity partition columns `PARTITION BY (col, ...)` (writing `<col>=<val>/` subdirectories and validating partition layout on subsequent appends). Apache Iceberg tables accept both plain column names and hidden partition transforms in `PARTITION BY (...)`:

```sql
CREATE TABLE lake.analytics.visits (
  region VARCHAR,
  visited_at TIMESTAMPTZ,
  account_id BIGINT,
  code VARCHAR
) USING iceberg
PARTITION BY (region, day(visited_at), bucket(32, account_id), truncate(3, code));
```

| Partition Expression | Source Column Types | Partition Value |
| --- | --- | --- |
| `col` or `identity(col)` | `BOOLEAN`, `INT`, `BIGINT`, `FLOAT`, `DOUBLE`, `DECIMAL`, `DATE`, `TIME`, `TIMESTAMP`, `TIMESTAMPTZ`, `VARCHAR`, `BINARY` | Unchanged source value. |
| `year(col)` | `DATE`, `TIMESTAMP`, `TIMESTAMPTZ` | Years since `1970`. |
| `month(col)` | `DATE`, `TIMESTAMP`, `TIMESTAMPTZ` | Months since `1970-01`. |
| `day(col)` | `DATE`, `TIMESTAMP`, `TIMESTAMPTZ` | UTC calendar date. |
| `hour(col)` | `TIMESTAMP`, `TIMESTAMPTZ` | Hours since `1970-01-01 00:00:00Z`. |
| `bucket(N, col)` | `INT`, `BIGINT`, `DECIMAL`, `DATE`, `TIME`, `TIMESTAMP`, `TIMESTAMPTZ`, `VARCHAR`, `BINARY` | Murmur3 hash bucket `0 .. N - 1` (`1 <= N <= 2,147,483,647`). |
| `truncate(W, col)` | `INT`, `BIGINT`, `DECIMAL`, `VARCHAR`, `BINARY` | Lower multiple of `W` for integers/unscaled decimals, or prefix of `W` Unicode code points / bytes (`1 <= W <= 2,147,483,647`). |

Iceberg `TIME` / `TIME(6)` columns read and write in SQL as `BIGINT` microseconds since midnight (`0 ..= 86,399,999,999`).

### Zero-Copy Table Clone (`CLONE`)

`CLONE` creates an independent Apache Iceberg v2 or v3 table pointing at the source snapshot's existing Parquet data and delete files without copying data bytes:

```sql
CREATE [OR REPLACE] TABLE [IF NOT EXISTS] <dst>
CLONE <src> [AT (VERSION | TIMESTAMP | BRANCH | TAG => ...)]
[LOCATION '<path_or_uri>'];
```

```sql
CREATE TABLE lake.sales.orders_sandbox CLONE lake.sales.orders;
CREATE OR REPLACE TABLE lake.sales.orders_audit
  CLONE lake.sales.orders AT (TAG => 'eom-2026-11')
  LOCATION 's3://warehouse/sales/orders_audit';
```

The clone inherits schema, field IDs, partition specs, and v3 row-lineage watermarks. Subsequent DML or `OPTIMIZE` commits on `<dst>` and `<src>` evolve independently without mutating shared immutable files.

## `REGISTER TABLE`

`REGISTER TABLE` attaches an existing table directory or pinned metadata file under a writable `cas` (`iceberg`) catalog warehouse without copying data files (`USING` defaults to `iceberg`):

```sql
REGISTER TABLE <catalog>.<schema>.<table> [USING <format>] LOCATION '<uri_or_metadata_json>';
```

```sql
REGISTER TABLE lake.sales.events LOCATION 's3://warehouse/sales/events';
REGISTER TABLE lake.sales.events_pinned USING iceberg
  LOCATION 's3://warehouse/sales/events_v3/metadata/00003-8f12c9a4.metadata.json';
```

- Requires a writable `cas` / `iceberg` catalog (`read_only = false`); both the table root and metadata path must reside inside the catalog's warehouse URI.
- Passing a table directory discovers its latest `*.metadata.json`; passing an explicit `*.metadata.json` URI pins that snapshot revision.
- Returns one row `(table_name VARCHAR, table_uuid VARCHAR)`. Re-registering the exact same identifier, root location, and `table_uuid` is idempotent; conflicting names, duplicate UUIDs, or overlapping locations fail with `cas_conflict`.

## Schemas & Views

### `CREATE SCHEMA` & `DROP SCHEMA`

```sql
CREATE SCHEMA [IF NOT EXISTS] [<catalog>.]<schema>;
DROP SCHEMA [IF EXISTS] [<catalog>.]<schema> [RESTRICT | CASCADE];
```

Manages namespaces in writable `cas` (`iceberg`) and `iceberg_rest` catalogs (`CREATE TABLE` also creates missing parent schemas automatically). `DROP SCHEMA` defaults to `RESTRICT` (failing if tables or views remain); `CASCADE` drops contained tables and views first, leaving underlying data files untouched unless hosted on a catalog service such as Amazon S3 Tables that reclaims storage on drop.

### `CREATE VIEW` & `DROP VIEW`

```sql
CREATE [OR REPLACE] [TEMP | TEMPORARY] VIEW [IF NOT EXISTS] <name> [(col, ...)] AS <query>;
DROP VIEW [IF EXISTS] <name>;
```

Persisted views in writable `cas` (`iceberg`) and `iceberg_rest` catalogs store Apache Iceberg View Spec v1 metadata and execute with `SECURITY INVOKER` live query binding. Raw view SQL definitions are never exposed in `SHOW VIEWS`, `system.views`, or `information_schema.views`.

## `ALTER TABLE` & `DROP TABLE`

### `ALTER TABLE`

Each `ALTER TABLE` statement performs one metadata evolution step without rewriting existing data files. Column, type, and partition evolution (`ADD/DROP/RENAME/ALTER COLUMN`, `ADD/DROP PARTITION FIELD`) require a writable Apache Iceberg table, while `ALTER TABLE ... SET/UNSET PROPERTIES` and `ALTER TABLE ... RENAME TO` also apply to generic non-Iceberg tables (`parquet`, `goose`, `csv`, `jsonl`) registered in a writable `cas` catalog:

```sql
ALTER TABLE <name> ADD [COLUMN] [IF NOT EXISTS] <col> <type> [COMMENT '<text>'];
ALTER TABLE <name> DROP COLUMN [IF EXISTS] <col>;
ALTER TABLE <name> RENAME COLUMN <col> TO <new_col>;
ALTER TABLE <name> ALTER COLUMN <col> [SET DATA] TYPE <type>;
ALTER TABLE <name> ALTER COLUMN <col> DROP NOT NULL;
ALTER TABLE <name> ALTER COLUMN <col> [SET] COMMENT '<text>';
ALTER TABLE <name> SET PROPERTIES ('<key>' = '<value>', ...);
ALTER TABLE <name> UNSET PROPERTIES [IF EXISTS] ('<key>', ...);
ALTER TABLE <name> ADD PARTITION FIELD <col_or_transform> [AS <field_name>];
ALTER TABLE <name> DROP PARTITION FIELD <field_name>;
ALTER TABLE <name> RENAME TO [[<catalog>.]<schema>.]<new_name>;
```

- **Columns & types**: Added columns must be nullable (`NULL` for prior rows). Columns referenced by an active partition field cannot be dropped until the partition field is dropped. Supported type widenings are `INT → BIGINT`, `REAL → DOUBLE`, and `DECIMAL(P, S) → DECIMAL(P2, S)` for `P2 > P`; `SET NOT NULL` is rejected per the Iceberg spec.
- **Properties & partition evolution**: Reserved format keys (such as `format-version`) cannot be altered via `SET PROPERTIES`. Partition spec changes apply to subsequent writes while historical files remain readable under their original spec. Concurrent metadata commits retry automatically up to 5 attempts.

### `DROP TABLE`

```sql
DROP [TEMP | TEMPORARY] TABLE [IF EXISTS] <name> [PURGE];
```

Removes the table entry from its catalog. Adding `PURGE` deletes owned data and metadata files after verifying directory ownership (protecting catalog roots, active schemas, symlinks, and multi-table directories).

## `INSERT` & Commit Governance

```sql
INSERT INTO <table> [(<col>, ...) | BY NAME]
  [WITH (<commit_options>)]
  { VALUES (...), ... | <query> };

INSERT OVERWRITE <table> [(<col>, ...) | BY NAME]
  [WITH (<commit_options>)]
  { VALUES (...), ... | <query> };
```

- `INSERT INTO` appends rows (`BY NAME` aligns projected columns by name; an explicit column list reorders and casts positionally). `INSERT OVERWRITE` atomically replaces the target dataset or snapshot.
- **Iceberg commit governance (`WITH (...)`)**: Writable Apache Iceberg tables accept compare-and-swap snapshot preconditions and custom commit summary metadata immediately before the source query (`'expected_version'` and `'commit.<key>'` apply exclusively to Iceberg tables):

```sql
INSERT INTO lake.sales.events (id, ts, kind)
WITH ('expected_version' = '0', 'commit.batch_id' = 'b-20261228-01')
SELECT id, ts, kind FROM staging_events;
```

| Commit Option | Iceberg Alias | Behavior |
| --- | --- | --- |
| `'expected_version' = '<ver>'` | `'expected_snapshot_id'` | Requires the table's current version/snapshot to match `<ver>` (`'0'` or `NULL` requires an empty/uncommitted table). Fails immediately with `cas_conflict` on competing logical commits or schema/partition changes; pure physical `OPTIMIZE` `replace` commits with unchanged schema and partition layout fast-forward cleanly. |
| `'commit.<key>' = '<value>'` | `'summary.<key>'` | Attaches custom key-value metadata to the committed version / Iceberg snapshot summary (preserved across subsequent `OPTIMIZE` rewrites). |

When submitted with an HTTP/CLI `idempotency_key`, commits also record `goose.idempotency_key` in the commit summary so retries across coordinator restarts never double-append.

## Row-Level DML (`DELETE`, `UPDATE` & `MERGE INTO`)

Writable Apache Iceberg v2 and v3 tables and session `TEMP` tables support row-level mutations:

```sql
DELETE [FROM] <table> [[AS] <alias>] [WHERE <predicate>];

UPDATE <table> [[AS] <alias>]
SET <col> = <expr> [, ...]
[FROM <source_rel> [, ...]]
[WHERE <predicate>];

MERGE [INTO] <table> [[AS] <alias>]
USING <source_rel>
ON <join_condition>
  { WHEN MATCHED [AND <cond>] THEN { UPDATE SET <col> = <expr> [, ...] | DELETE }
  | WHEN NOT MATCHED [BY TARGET] [AND <cond>] THEN INSERT [(<col>, ...)] VALUES (<expr>, ...) }...;
```

- **Delete vectors & v3 row lineage**: Iceberg v3 tables write Puffin Deletion Vectors (`deletion-vector-v1`) and preserve `_row_id` and `_last_updated_sequence_number` across updated rows; Iceberg v2 tables write Parquet position-delete files.
- **`MERGE INTO` rules**: Clauses evaluate in declaration order. Multiple source rows matching the same target row raise a runtime cardinality-violation error (`WHEN NOT MATCHED BY SOURCE` is not supported).
- **Optimistic concurrency**: Concurrent DML statements rebase automatically across up to 5 attempts when their file and partition write sets are disjoint, and fail with `cas_conflict` on overlapping mutations.

## `COPY TO`, `COPY FROM` & Storage Options

```sql
COPY { <table> | (<query>) } TO '<path_or_uri>' [WITH (<options>)];
COPY <table> FROM '<path_or_uri>' [WITH (<options>)];
```

```sql
COPY (SELECT * FROM sample.tpch.orders WHERE o_orderstatus = 'F')
TO './fulfilled_orders.parquet'
WITH (FORMAT PARQUET, COMPRESSION 'ZSTD(3)', OVERWRITE TRUE);

COPY lake.sales.orders FROM 's3://landing/orders/*.csv.gz'
WITH (FORMAT CSV, HEADER TRUE, DELIMITER ',', OVERWRITE FALSE);
```

- `COPY ... TO` defaults to `OVERWRITE = TRUE` for directory/Parquet/CSV/JSONL targets (`OVERWRITE = FALSE` default for single-file `.goose`), accepts `WITH (APPEND)` to append new part files into an existing Parquet, CSV, or JSONL directory dataset while checking schema and partition layout compatibility, and infers format from `.parquet`/`.pq`, `.csv`, `.jsonl`/`.ndjson`, or `.goose`. Extensionless destinations (such as `'./out/'`) have no implicit fallback and require an explicit `WITH (FORMAT PARQUET)` (or another format).
- `COPY ... FROM` appends by default (`OVERWRITE = TRUE` replaces rows), infers `.parquet`, `.csv`, `.tsv`, `.jsonl`/`.ndjson`, `.avro`, or `.goose` (including `.gz` and `.zst` text), and accepts [file scan options](../formats/open-formats.md#csv-tsv-jsonl-ndjson).
- Executing any DML or `COPY` sink returns `(rows_written BIGINT, files_written BIGINT, bytes_written BIGINT, target VARCHAR)`. `EXPLAIN [ANALYZE] [VERBOSE] [FORMAT {TEXT | JSON}]` inspects `INSERT`, `UPDATE`, `DELETE`, `MERGE`, `COPY`, and `CREATE TABLE ... AS`.

### Table & Sink `WITH (...)` Options

| Option | Values & Behavior |
| --- | --- |
| `format` | `parquet`, `iceberg`, `csv`, `jsonl` (`ndjson`, `json`), `goose`, or custom format plugin. |
| `profile` | `fast_query` (`fast`), `balanced` (`default`), or `compact_archive` (`compact`, `archive`). |
| `overwrite` | Bare flag or boolean (`TRUE` replaces target; `FALSE` fails on existing `CREATE`/`COPY TO` or appends on `COPY FROM`). |
| `append` | Bare flag or boolean for `COPY ... TO` on directory Parquet, CSV, and JSONL targets (appends compatible part files instead of overwriting). |
| `location` | Target directory or file URI. |
| `partition_by` | Partition column list `(col1, col2)` (unsupported for `.goose`). |
| `format_version` | Iceberg format version: `2` or `3` (default `3`). |
| `compression` | Parquet/Iceberg: `auto`, `UNCOMPRESSED`/`NONE`, `SNAPPY`, `ZSTD[(1..=22)]`, `GZIP`, `LZ4`/`LZ4_RAW`; `.goose`: `auto`, `uncompressed`/`none`, `lz4`, `snappy`, `zstd[(1..=22)]`. |
| `'encoding.<col>'` | Per-column encoding for `.goose`, Parquet, and Iceberg (quote mixed-case identifiers as `'encoding."Col"'`). |
| `'compression.<col>'` | Per-column codec override for `.goose`, Parquet, and Iceberg. |
| `row_group_size` | Target row-group or `.goose` stripe byte size (`> 0`, supports SI/IEC units such as `'64MiB'`). |
| `target_column_chunk_bytes` | Target column-chunk byte size (`> 0`). |
| `max_file_size` | Maximum output data-file size (`> 0`, e.g. `'512MiB'`). |
| `row_group_rows` | Maximum rows per row group or `.goose` stripe (`.goose`: `1 ..= 1,048,576`). |

Unrecognized `WITH (...)` keys on Iceberg `CREATE TABLE` persist as Iceberg table properties; per-column write settings persist under `goose.write.*` across `INSERT` and `OPTIMIZE`.

## `OPTIMIZE`

```sql
OPTIMIZE [TABLE] <target> [WITH (<options>)];
```

```sql
OPTIMIZE TABLE lake.sales.orders
WITH (ALL, TARGET_FILE_SIZE '128MiB', SORT_BY (o_orderdate, o_orderkey), RETAIN_LAST 5, OLDER_THAN '7d');
```

Compacts writable Apache Iceberg tables (locally or distributed across Flock workers on `goose serve`), returning `(target VARCHAR, kind VARCHAR, files_before BIGINT, files_after BIGINT, bytes_before BIGINT, bytes_after BIGINT, dry_run BOOLEAN)`:

| Option | Default | Description |
| --- | --- | --- |
| `data` | `true` (when no phase flag is given) | Compact small data files, fold position/Puffin deletes into rewritten files, and preserve Iceberg v3 row lineage. |
| `manifests` | `false` (`true` with `all`) | Rewrite fragmented Iceberg manifest lists and manifests. |
| `expire_snapshots` | `false` (`true` with `all`) | Expire historical snapshots beyond `retain_last` and `older_than`. |
| `remove_orphans` | `false` (`true` with `all`) | Delete unreferenced files under the table root (defaults to `72h` age threshold; enforces a `24h` minimum floor except under `override` / `cluster:admin`). |
| `all` | `false` | Run `data`, `manifests`, `expire_snapshots`, and `remove_orphans` in one command. |
| `dry_run` | `false` | Plan and report file/byte counts without mutating storage. |
| `force` | `false` | Rewrite all live data files even when already sized within bounds. |
| `target_file_size` / `min_file_size` | Format default | Compaction target and eligibility byte thresholds (e.g. `'128MiB'`, `'16MiB'`). |
| `profile` | Table setting / `balanced` | `fast_query`, `balanced`, or `compact_archive`. |
| `sort_by` | none | Clustering sort keys `(c1, c2)` or `'c1,c2'`. |
| `retain_last` / `older_than` | `5` / none (`'72h'` for orphans) | Snapshot and orphan retention bounds (`older_than` accepts durations such as `'7d'`, `'24h'`, `'30m'`, or integer seconds). |

Callers with `query:maintain` scope (plus role `managed-writer:<owner>` on `goose.managed_by` tables) may execute statement-level `OPTIMIZE` without general `query:write` privileges. Every Iceberg commit updates four snapshot-summary health watermarks: `goose.small_data_files`, `goose.puffin_dv_files`, `goose.delete_row_ratio`, and `goose.unclustered_bytes`.

## Iceberg REST Catalog Tables

Writable `iceberg_rest` catalogs (`read_only = false`) support `CREATE [OR REPLACE] TABLE`, `CLONE`, `CREATE/DROP VIEW`, `CREATE/DROP SCHEMA`, `INSERT INTO`, `INSERT OVERWRITE`, `UPDATE`, `DELETE`, `MERGE INTO`, `ALTER TABLE`, `DROP TABLE [PURGE]`, and `OPTIMIZE`:

- **Locations & credentials**: The REST catalog assigns new table locations unless `LOCATION` is specified, and vends per-table storage credentials (`X-Iceberg-Access-Delegation: vended-credentials`), falling back to workspace `[auth.*]` credentials (including SigV4 signing for AWS Glue and Amazon S3 Tables).
- **Concurrency & unknown commit outcomes**: `INSERT INTO` and `OPTIMIZE` rebase and retry up to 5 commits; `INSERT OVERWRITE`, `CREATE OR REPLACE TABLE`, and writes carrying `expected_version` / `expected_snapshot_id` fail on the first conflict (`cas_conflict`). If a network drop leaves a REST commit outcome uncertain after catalog verification, GooseDB returns non-retryable `commit_unknown` and preserves written files so callers can inspect snapshots before retrying.

<a id="catalog-introspection-system-views-session-settings"></a>

## Catalog Introspection & Session Settings

Built-in read-only metadata views (`system.*` and `information_schema.*`), `SHOW`, `DESCRIBE`, and `SET` / `RESET` session settings are documented in [System Views & Settings](./system-views.md).
