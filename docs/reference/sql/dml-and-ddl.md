# DDL, DML & Maintenance

GooseDB creates, clones, alters, and drops tables, registers existing Iceberg tables, inserts, updates, deletes, merges, or copies data, compacts storage with `OPTIMIZE`, manages session settings with `SET`/`RESET`, and exposes read-only `system.*` and `information_schema.*` metadata views across formats.

**Quick Jump:** [Creating Tables & `CLONE`](#creating-tables-session-temp) · [`INSERT`, `COPY TO` & `COPY FROM`](#insert-copy-to-copy-from) · [Row-Level DML (`UPDATE`, `DELETE`, `MERGE`)](#row-level-iceberg-dml-update-delete-merge) · [Storage & Sink Options](#storage-sink-options) · [`REGISTER TABLE`](#register-table) · [Schemas & Views](#create-schema-drop-schema) · [`ALTER TABLE`](#alter-table-iceberg) · [`system.*`, `SHOW` & `SET`](#catalog-introspection-system-views-session-settings)

## Minimal Runnable Examples

```sql
-- Create a session TEMP table, load rows, export compressed Parquet, and inspect
CREATE TEMP TABLE summary AS
SELECT o_orderstatus AS status, COUNT(*) AS orders
FROM sample.tpch.orders
GROUP BY 1;

COPY (SELECT * FROM summary ORDER BY orders DESC)
TO './summary.parquet' WITH (FORMAT PARQUET, COMPRESSION 'ZSTD(3)');

DESCRIBE './summary.parquet';
```

## Creating Tables & Session `TEMP`

```sql
CREATE [OR REPLACE] [TEMP|TEMPORARY] TABLE [IF NOT EXISTS] <name> (
  id BIGINT NOT NULL ENCODING 'delta',
  event_date DATE NOT NULL,
  payload VARIANT COMPRESSION 'zstd(6)'
)
[USING <format>] [PARTITION BY (event_date)] [LOCATION '<path_or_uri>'] [WITH (<options>)];

CREATE [OR REPLACE] [TEMP|TEMPORARY] TABLE [IF NOT EXISTS] <name>
[(col_name <type> [NOT NULL | NULL] [ENCODING '<enc>'] [COMPRESSION '<codec>'], ...)]
[USING <format>] [PARTITION BY (<cols>)] [LOCATION '<path_or_uri>'] [WITH (<options>)] AS <query>;
```

- **Defaults**: Schema-only creation defaults to `goose` (for `.goose` targets and mounts) or `Iceberg` (default `format_version = 3`, also `2`), supporting `Iceberg`, `goose`, `TEMP` memory, and custom format plugins. CTAS defaults to `goose` or `Parquet`, and typed CTAS checks column counts, casts types, and enforces `NOT NULL`.
- **Column modifiers**: `.goose`, Parquet, and Iceberg columns accept `ENCODING '<enc>'` and `COMPRESSION '<codec>'` (disallowed on `TEMP`, `CSV`, and `JSONL`).
- **Session `TEMP` tables**: Stored in memory (`memory://<name>`) under `--memory-limit`, disallowing `LOCATION`, `USING`, `WITH`, and `PARTITION BY`. `CREATE TEMP TABLE`, `DROP TEMP TABLE`, and `CALL load_sample(..., temp = true)` are rejected on `goose serve` (use `WITH` CTEs or mounted durable tables).

### Iceberg partition transforms

Use `PARTITION BY` on an Iceberg table to group rows by values derived from source columns. Queries filter the original columns, and GooseDB uses the partition values to skip files. You can mix plain column names and transforms in the same specification.

```sql
CREATE TABLE visits (
  region VARCHAR, visited_at TIMESTAMPTZ, account_id BIGINT, code VARCHAR
) USING iceberg
PARTITION BY (region, day(visited_at), bucket(32, account_id), truncate(3, code))
LOCATION './visits';
```

| Expression | Supported source types | Partition value |
| --- | --- | --- |
| `col` or `identity(col)` | `BOOLEAN`, `INT`, `BIGINT`, `FLOAT`, `DOUBLE`, `DECIMAL`, `DATE`, `TIME`, `TIMESTAMP`, `TIMESTAMPTZ`, `VARCHAR`, `BINARY` | The original value |
| `year(col)` | `DATE`, `TIMESTAMP`, `TIMESTAMPTZ` | Years since 1970 |
| `month(col)` | `DATE`, `TIMESTAMP`, `TIMESTAMPTZ` | Months since January 1970 |
| `day(col)` | `DATE`, `TIMESTAMP`, `TIMESTAMPTZ` | Calendar date |
| `hour(col)` | `TIMESTAMP`, `TIMESTAMPTZ` | Hours since midnight on 1970-01-01 |
| `bucket(N, col)` | `INT`, `BIGINT`, `DECIMAL`, `DATE`, `TIME`, `TIMESTAMP`, `TIMESTAMPTZ`, `VARCHAR`, `BINARY` | Iceberg hash bucket from 0 through N − 1 |
| `truncate(W, col)` | `INT`, `BIGINT`, `DECIMAL`, `VARCHAR`, `BINARY` | Lower multiple of W for integers and unscaled decimals, or a prefix of up to W Unicode characters or bytes |

The bucket count and truncation width must be integer literals from 1 through 2,147,483,647. Each transform takes one source column and preserves `NULL`. Temporal transforms use UTC for `TIMESTAMPTZ`.

Declare Iceberg time-of-day columns as `TIME` or `TIME(6)`. SQL reads and writes them as signed 64-bit integers counting microseconds since midnight, from 0 through 86,399,999,999. For example, noon is `43200000000`.

`INSERT INTO` and `INSERT OVERWRITE` use the active partition specification. Tables with unsupported transforms remain readable, but both statements fail if GooseDB cannot reproduce the layout.

### Zero-copy Iceberg table clone (`CLONE`)

`CREATE [OR REPLACE] TABLE ... CLONE` creates an independent Apache Iceberg v2 or v3 table referencing the source snapshot's existing Parquet data and Puffin delete files without copying data bytes:

```sql
CREATE [OR REPLACE] TABLE [IF NOT EXISTS] <dst>
CLONE <src> [<table_version>] [LOCATION '<path_or_uri>'];
```

```sql
CREATE TABLE lake.sales.orders_sandbox CLONE lake.sales.orders;
CREATE OR REPLACE TABLE lake.sales.orders_audit
  CLONE lake.sales.orders AT (BRANCH => 'review')
  LOCATION 's3://warehouse/sales/orders_audit';
```

- `<table_version>` accepts any [Iceberg time-travel selector](./queries.md#iceberg-time-travel) (`AT (VERSION => ... | TIMESTAMP => ... | BRANCH => ... | TAG => ...)`), defaulting to the source table's current snapshot.
- The cloned table inherits the source schema, field IDs, partition specification, and row lineage state. Subsequent writes, `UPDATE`/`DELETE`/`MERGE` mutations, or `OPTIMIZE` runs on `<dst>` and `<src>` diverge independently without mutating shared data files.

## `INSERT`, `COPY TO` & `COPY FROM`

For Iceberg tables, batch rows in multi-row statements, query-driven `INSERT` / `MERGE`, or `COPY FROM` so each commit covers a meaningful batch rather than one snapshot per row.

```sql
INSERT INTO events (id, event_date, payload) VALUES (1, DATE '2026-01-15', PARSE_JSON('{"ok":true}'));
INSERT INTO events BY NAME SELECT payload, id, event_date FROM staging_events;
INSERT OVERWRITE events SELECT id, event_date, payload FROM staging_events;
COPY (SELECT * FROM './raw/*.csv' WHERE amount > 100) TO './out.goose' WITH (FORMAT GOOSE, PROFILE 'compact_archive');
COPY orders TO 's3://bucket/exports/orders/' WITH (FORMAT PARQUET, PARTITION_BY (order_year), OVERWRITE = TRUE);
COPY orders FROM './imports/orders.parquet';
COPY orders FROM './imports/orders.csv' WITH (DELIMITER ',', HEADER TRUE, OVERWRITE FALSE);
COPY orders FROM './imports/orders.avro';
COPY orders FROM './custom/batch.bcol' WITH (FORMAT bcol);
```

- `INSERT INTO` appends rows (optionally aligning columns by name with `INSERT INTO <table> BY NAME <query>`, or as a trailing sink `<pipeline> INSERT INTO <table> [(<cols>)]`) and `INSERT OVERWRITE` replaces the target data. An explicit column list casts or reorders expressions to match the target schema.
- `COPY ... TO` defaults to `OVERWRITE = TRUE` and infers the output format from `.goose`, `.jsonl` / `.ndjson`, or `.csv`, falling back to `Parquet`.
- For Parquet, `COPY ... TO` writes each `Variant` column as a flat `BYTE_ARRAY` annotated with `LogicalType::Json` by default. Arrays and objects stay in that column even when the source used nested Parquet groups.
- `COPY ... FROM` appends by default (`OVERWRITE = TRUE` replaces target rows), infers built-in formats from `.parquet`, `.csv`, `.tsv`, `.jsonl` / `.ndjson`, `.avro`, or `.goose` (with optional `.gz` / `.zst` compression on text files), accepts explicit `FORMAT` plus built-in scan options (`delimiter`, `header`, `quote`, `escape`, `sample_size`, `all_varchar`, `null_padding`, `nullstr`, `ignore_errors`, `filename`), and also supports registered custom format plugins.
- Target the enclosing table when writing Hive partitions or Iceberg data. All `COPY` modes reject writes inside these datasets. Every remote write requires access to check each ancestor for Iceberg metadata.
- Parquet, CSV and JSONL directory overwrites check the format and ownership of every entry, including hidden files and directories. Discovery skips names beginning with a dot or underscore. Choose partition column names without these prefixes.
- `EXPLAIN [ANALYZE] [VERBOSE] [FORMAT {TEXT | JSON}]` accepts `INSERT`, `UPDATE`, `DELETE`, `MERGE`, `COPY`, and `CREATE TABLE ... AS` (rejected for column-only `CREATE TABLE`, `CREATE TABLE ... CLONE`, or sample loads). Executing a data sink returns `(rows_written INT64, files_written INT64, bytes_written INT64, target UTF8)`.

## Row-Level Iceberg DML (`UPDATE`, `DELETE` & `MERGE`)

Writable Apache Iceberg v2 and v3 tables (in `iceberg` and `iceberg_rest` catalogs or tables created with `USING iceberg LOCATION`) and session `TEMP` tables support row-level `DELETE`, `UPDATE`, and `MERGE INTO`:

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

```sql
DELETE FROM lake.sales.orders WHERE o_orderstatus = 'P' AND o_orderdate < DATE '1993-01-01';

UPDATE lake.sales.orders AS o
SET o_comment = 'vip-expedite'
FROM lake.sales.vip_customers AS v
WHERE o.o_custkey = v.c_custkey AND o.o_orderstatus = 'O';

MERGE INTO lake.sales.orders AS t
USING staging.order_updates AS s
ON t.o_orderkey = s.o_orderkey
WHEN MATCHED AND s.op = 'D' THEN DELETE
WHEN MATCHED THEN UPDATE SET o_orderstatus = s.o_orderstatus, o_totalprice = s.o_totalprice
WHEN NOT MATCHED THEN INSERT (o_orderkey, o_custkey, o_orderstatus, o_totalprice, o_orderdate)
  VALUES (s.o_orderkey, s.o_custkey, s.o_orderstatus, s.o_totalprice, s.o_orderdate);
```

- **Delete files & Iceberg v3 lineage**: On Iceberg v3 tables, row-level deletes and updates emit Puffin Deletion Vectors (DVs) and preserve `_row_id` and `_last_updated_sequence_number` across updated rows. On Iceberg v2 tables, mutations write Parquet position-delete files.
- **`MERGE` semantics**: `WHEN MATCHED` and `WHEN NOT MATCHED [BY TARGET]` clauses evaluate in declaration order. If multiple source rows match the same target row under `ON`, the statement fails with a cardinality violation error rather than picking an arbitrary winner. `WHEN NOT MATCHED BY SOURCE` is not supported.
- **Optimistic concurrency**: Concurrent row-level DML commits rebase automatically when their file- and partition-level write sets are disjoint, and fail with `cas_conflict` when two writers mutate overlapping rows or delete files.

## Storage & Sink Options

A column declaration accepts at most one nullability constraint (`NULL` or `NOT NULL`). Unrecognized keys in `WITH (...)` become Iceberg table properties on creation and require an Iceberg target; ad hoc writes cannot set `goose.managed_by` when creating or replacing tables or views. When replacing an existing Iceberg table, omitted properties survive, including the managed owner. Supply new values in `WITH (...)` to override them. Use an unquoted SQL `NULL` to remove a property, for example `WITH ('retired.key' = NULL)`. Removal fails if the table does not exist. Compatible columns with the same name retain their field IDs. New and incompatible columns receive IDs above the previous high-water mark.

Iceberg inserts accept only snapshot summaries and an expected snapshot ID after the optional column list. For example, `INSERT INTO events (id) WITH ('summary.batch'='a', 'expected_snapshot_id'='0') SELECT 1` requires a table without a current snapshot. Use `NULL` or zero for that condition, or supply an existing snapshot ID. A competing logical commit or layout change returns `cas_conflict` without retry; an intervening pure physical `replace` `OPTIMIZE` commit with unchanged schema and partition layout fast-forwards cleanly across `expected_snapshot_id`. Snapshot summaries also honor `goose.idempotency_key` for duplicate-free replay across retries or restarts. A query starting with `WITH name AS (...)` still introduces a CTE.

Pass table, sink, and maintenance options exclusively via `WITH (...)`:

| Option | Values / Scope |
| --- | --- |
| `format` | `parquet`, `iceberg`, `jsonl` (`ndjson`, `json`), `csv`, `goose`, or custom format plugin |
| `profile` | `fast_query` (`fast`), `balanced` (`default`), `compact_archive` (`compact`, `archive`) |
| `overwrite` | Bare flag or boolean (`TRUE` overwrites, `FALSE` fails if target exists on `CREATE`/`COPY TO` or appends on `COPY FROM`) |
| `location` | Destination path or URI |
| `partition_by` | Column list (unsupported for `FORMAT GOOSE`) |
| `row_group_size` | Target row-group or `.goose` stripe byte size (`> 0`; supports byte integers and SI/IEC suffixes such as `'64MiB'`) |
| `target_column_chunk_bytes` | Target column chunk byte size (`> 0`) |
| `max_file_size` | Maximum output file size (`> 0`; supports byte integers and SI/IEC suffixes such as `'512MiB'`) |
| `row_group_rows` | Row cap per row group or stripe (`.goose`: `1..=1_048_576`) |
| `'encoding.<col>'` | Per-column encoding for `.goose`, Parquet, and Iceberg (disallowed on `CSV`, `JSONL`, `TEMP`; bare `encoding` rejected; see [Native `.goose`](../formats/goose-format.md) & [Open Formats](../formats/open-formats.md)) |
| `'compression.<col>'` | Per-column compression override for `.goose`, Parquet, and Iceberg |
| `compression` | Parquet/Iceberg: `auto`, `UNCOMPRESSED`/`NONE`, `SNAPPY`, `ZSTD[(1..=22)]`, `GZIP`, `LZ4`/`LZ4_RAW`; `.goose`: `auto`, `uncompressed`/`none`, `lz4`, `snappy`, `zstd[(1..=22)]` |
| `format_version` | Iceberg version: `2` or `3` (default `3`) |

Quote mixed-case columns as `'encoding."MixedCol"'`. Duplicate inline column and dotted overrides fail at bind time. Per-column options persist in `.goose` metadata and Iceberg `goose.write.*` properties across `INSERT` and `OPTIMIZE`. Custom plugins accept up to 128 key-value options (`<= 1 KiB` key, `<= 64 KiB` value, `<= 1 MiB` total).

## `REGISTER TABLE`

`REGISTER TABLE` attaches an existing table inside a mounted directory `iceberg` warehouse to the catalog without rewriting or copying its Parquet data files (`USING` defaults to `iceberg`):

```sql
REGISTER TABLE <catalog>.<schema>.<table> [USING <format>] LOCATION '<uri_or_metadata_json>';
```

When the active [Goosefile](../workspace-dsl.md) sets `[defaults] catalog = "<catalog>.<schema>"`, `<table_name>` may omit the prefix:

```sql
REGISTER TABLE analytics.sales.events LOCATION 's3://warehouse/sales/events';
REGISTER TABLE analytics.sales.events_v3 USING iceberg LOCATION 's3://warehouse/sales/events_v3/metadata/00003-8f12c9a4.metadata.json';
```

- **Catalog mount requirement**: The target identifier must resolve to a writable directory `iceberg` catalog (`[catalogs.<alias>]` with `type = "iceberg"`, `uri = "<warehouse_uri>"`, and `read_only = false`), and `USING <format>` currently accepts `iceberg`. Registration fails on `read_only` sessions or catalogs, and is rejected on `iceberg_rest` or non-Iceberg catalogs. Both the table root and metadata path must reside under the mounted warehouse root.
- **Directory root vs. `*.metadata.json` pinning**:
  - **Table directory URI** (for example `'s3://warehouse/sales/events'`): discovers the latest `*.metadata.json` revision under that directory and verifies that the metadata's recorded `location` matches the directory root.
  - **Explicit metadata file URI** (ending in `.metadata.json`): pins the registered catalog pointer directly to that specific Iceberg snapshot metadata file.
- **Returned summary columns**: Returns a single row with `(table_name UTF8, table_uuid UTF8)`.
- **Idempotency & conflicts**: Re-running `REGISTER TABLE` with the same table identifier, root location, and Iceberg `table_uuid` succeeds idempotently and preserves the currently published catalog revision. Registering an already-bound table name, duplicate `table_uuid`, or overlapping table location fails with a `cas_conflict` error.
- **Read/write lifecycle**: Registered tables appear in `SHOW TABLES`, `DESCRIBE`, `system.*`, and `information_schema.*`, and support SQL reads (`SELECT`, `AT (VERSION => <snapshot_id>)`) as well as atomic CAS commits (`INSERT INTO`, `INSERT OVERWRITE`, `DROP TABLE`). Coordinate handover from any external writer before registering: subsequent commits made outside GooseDB do not advance the directory catalog's head pointer.

## `CREATE SCHEMA` & `DROP SCHEMA`

```sql
CREATE SCHEMA [IF NOT EXISTS] [<catalog>.]<schema>;
DROP SCHEMA [IF EXISTS] [<catalog>.]<schema> [RESTRICT | CASCADE];
```

These statements manage the namespaces of writable `iceberg` and `iceberg_rest` catalogs. Without a catalog name, they use the current catalog.

- `DROP SCHEMA` fails if the schema still contains tables or views. `RESTRICT` names this default.
- `CASCADE` first drops every table and view in the schema, then the schema. If one of them cannot be dropped, the statement stops and keeps the rest. Table files stay in place, as they do after `DROP TABLE` without `PURGE`. Amazon S3 Tables deletes them.
- `CREATE TABLE` also creates a missing schema.

## `ALTER TABLE` (Iceberg)

`ALTER TABLE` changes the metadata of an Iceberg table without rewriting its data files. It applies to tables in writable `iceberg` and `iceberg_rest` catalogs and to tables registered with an explicit `LOCATION`. Each statement makes one change:

```sql
ALTER TABLE <name> ADD [COLUMN] [IF NOT EXISTS] <column> <type> [COMMENT '<text>'];
ALTER TABLE <name> DROP COLUMN [IF EXISTS] <column>;
ALTER TABLE <name> RENAME COLUMN <column> TO <new_column>;
ALTER TABLE <name> ALTER COLUMN <column> [SET DATA] TYPE <type>;
ALTER TABLE <name> ALTER COLUMN <column> DROP NOT NULL;
ALTER TABLE <name> ALTER COLUMN <column> [SET] COMMENT '<text>';
ALTER TABLE <name> SET PROPERTIES ('<key>' = '<value>', ...);
ALTER TABLE <name> UNSET PROPERTIES [IF EXISTS] ('<key>', ...);
ALTER TABLE <name> ADD PARTITION FIELD <column_or_transform> [AS <field>];
ALTER TABLE <name> DROP PARTITION FIELD <field>;
ALTER TABLE <name> RENAME TO [[<catalog>.]<schema>.]<new_name>;
```

- **Added columns**: Existing rows read `NULL`, so an added column cannot be `NOT NULL`. A column added under the name of a dropped one does not bring back the old values.
- **Dropped columns**: A column cannot be dropped while a partition field uses it. Drop the partition field first.
- **Type changes**: `INT` to `BIGINT`, `REAL` to `DOUBLE`, and `DECIMAL(P, S)` to a larger `P` with the same `S`. Other changes are rejected.
- **Nullability**: `SET NOT NULL` is rejected because Iceberg does not allow an optional column to become required.
- **Properties**: Properties that GooseDB or Iceberg maintains, such as `format-version`, are reserved. `UNSET` fails for a missing property unless `IF EXISTS` is present.
- **Partition fields**: A new partition layout applies to later writes. Existing files keep the layout they were written with and stay readable. Without `AS`, the field is named after the column and transform, such as `ts_day` or `id_bucket_16`.
- **Renaming**: A table can move to another schema of the same catalog, but not to another catalog. Its files stay where they are.
- **Conflicts**: A change is applied again to the latest metadata after a concurrent commit, up to five commits in total.

## `DROP TABLE` & `OPTIMIZE`

```sql
DROP [TEMP|TEMPORARY] TABLE [IF EXISTS] <name> [PURGE];
OPTIMIZE [TABLE] [<target>] [WITH (<options>)];
OPTIMIZE TABLE './warehouse/events' WITH (ALL, TARGET_FILE_SIZE '128MiB', SORT_BY (event_date, id), RETAIN_LAST 5, OLDER_THAN '7d');
```

- `DROP TABLE` removes a catalog entry. A directory mount discovers tables directly from storage, so use `PURGE` to delete owned files or unmount the directory to keep them. Mount roots, warehouse roots and unowned locations are protected.
- Directory `PURGE` checks the full directory before deleting files. A Parquet dataset can contain writer parts and populated Hive partition directories such as `year=2026/`. A directory of independently named files such as `orders.parquet` and `customers.parquet` cannot be purged or replaced as one table. An Iceberg table can contain only its metadata and referenced files under `metadata/` and `data/`. A child table, unrelated file, symbolic link or native database file blocks the operation.
- A directory mount protects active schemas, Iceberg snapshot directories and Hive partitions from table replacement and `PURGE`. When a directory contains writer-generated Parquet parts or visible Hive partition directories, Parquet files at its root also contribute rows. You cannot purge one of those files as a separate table.
- For a dedicated local file such as `events.goose` under a writable directory mount, `DROP TABLE files.events PURGE` deletes the file after verifying that it contains only the matching table. For shared or remote files, mount the file as a Goose database and drop the named table there.
- `OPTIMIZE TABLE` compacts writable Iceberg tables (reclaiming small files, rewriting manifests, expiring snapshots, and removing orphan files).
- `OPTIMIZE` runs locally or fans out Iceberg data compaction across workers on `goose serve`, returning `(target UTF8, kind UTF8, files_before INT64, files_after INT64, bytes_before INT64, bytes_after INT64, dry_run BOOLEAN)`:

| Option | Default | Description |
| --- | --- | --- |
| `data` | `true` (if no phase set) | Rewrite fragmented data files or `.goose` tables |
| `manifests` / `expire_snapshots` / `remove_orphans` | `false` (`true` with `all`) | Rewrite Iceberg manifests, expire snapshots, or remove orphan files |
| `all` | `false` | Enable all four Iceberg maintenance phases |
| `dry_run` / `force` (`force_rewrite_all`) | `false` | Report impact without writing, or force-rewrite all data files |
| `target_file_size` / `min_file_size` | — | Compaction target and minimum file size thresholds (raw bytes or SI/IEC suffixes such as `'128MiB'`, `'16MB'`) |
| `profile` | `balanced` | `fast_query`, `balanced`, or `compact_archive` |
| `sort_by` | none | Clustering sort columns (`(c1, c2)` or `'c1,c2'`) |
| `retain_last` / `older_than` | `5` / none | Snapshot and orphan retention (`older_than` accepts durations such as `'7d'`, `'24h'`, `'30m'`, `'0s'`, or whole seconds). Orphan cleanup defaults to 72 hours and enforces a 24-hour minimum except for cluster-admin overrides. |

For Iceberg `OPTIMIZE TABLE ... WITH (DATA)`, the file counts include live data and delete files. Both byte totals cover all live data files, including untouched partitions. A dry run or a rewrite with no eligible files reports the current totals on both sides. Compaction applies deletes to rewritten rows and retains delete files still needed by untouched data files.

Compaction uses the table's write settings. For Parquet, the default `balanced` profile uses Zstd, while `fast_query` uses Snappy unless a compression override applies. File size can grow when the codec or row group layout changes. Iceberg v3 rewrites also store `_row_id` and `_last_updated_sequence_number` to preserve row lineage. These columns take space even when the user columns compress to the same size.

`OPTIMIZE` also accepts the names of tables in writable `iceberg` and `iceberg_rest` catalogs and publishes through the catalog. All phases are available; `query:maintain` (with role `managed-writer:<owner>` for `goose.managed_by` tables) authorizes statement-level `OPTIMIZE` without granting arbitrary table writes. Maintenance commits carry forward custom snapshot summary entries and update the four canonical compaction health watermarks (`goose.small_data_files`, `goose.puffin_dv_files`, `goose.delete_row_ratio`, and `goose.unclustered_bytes`) alongside every Iceberg snapshot summary.

## Iceberg REST Catalog Tables

A writable `iceberg_rest` mount (`read_only = false`) supports `CREATE [OR REPLACE] TABLE`, `CREATE TABLE ... CLONE`, `INSERT INTO`, `INSERT OVERWRITE`, `UPDATE`, `DELETE`, `MERGE INTO`, `ALTER TABLE`, `DROP TABLE [PURGE]`, `CREATE SCHEMA`, `DROP SCHEMA` and `OPTIMIZE`.

- **Location**: The catalog assigns the location of a new table, unless the statement names one with `LOCATION`. `CREATE TABLE` creates missing namespaces.
- **Credentials**: GooseDB writes with the storage credentials the catalog vends for the table, and otherwise with those of the workspace. See [AWS Glue and Amazon S3 Tables](../../guide/data-sources.md#aws-glue-and-amazon-s3-tables) for catalogs that require AWS request signatures.
- **Conflicts**: `INSERT INTO` and `OPTIMIZE` rebase on a concurrent commit and retry, up to five commits in total. `INSERT OVERWRITE`, `CREATE OR REPLACE TABLE` and an `INSERT` with `expected_snapshot_id` fail on the first conflict. Data compaction also fails if the concurrent commit removed a file it rewrote or added deletes that apply to one.
- **Unknown outcomes**: If the response to a commit is lost, GooseDB looks for its snapshot in the catalog. When that does not settle the outcome, the statement fails with an unknown commit outcome and leaves its files in place. Check the table before repeating the statement.
- **Dropping**: `DROP TABLE` removes the table from the catalog. `PURGE` asks the catalog to delete its files too.
- **Creation**: `CREATE TABLE AS` stages the table and publishes it with its rows in one commit. If the catalog rejects staged creation, GooseDB creates an empty table and then commits the rows. Other readers can see the empty table while the query runs. If the query fails, GooseDB removes the empty table. If removal also fails, the error names the table that remains.

## Catalog Introspection, `system.*` Views & Session Settings

### Built-in Read-Only `system.*` & `information_schema.*` Views

GooseDB reserves two read-only metadata schemas — `system` and ANSI `information_schema` — across all local and distributed sessions. Every metadata view honors mount visibility and caller RBAC policies, pushes equality filters on `catalog_name`/`schema_name` (and `table_catalog`/`table_schema`) into metadata discovery so unreferenced catalogs are not probed, never exposes raw view SQL definitions, and is excluded from external storage `ScanByteBudget` admission.

| View | Columns | Description |
| --- | --- | --- |
| `system.catalogs` | `catalog_name`, `catalog_type`, `read_only` | Mounted catalogs visible to the caller (including built-in `memory` and `sample`). |
| `system.schemas` | `catalog_name`, `schema_name` | Visible namespaces across mounted catalogs (`default` on flat mounts). |
| `system.tables` | `catalog_name`, `schema_name`, `table_name`, `table_type`, `format`, `read_only` | Visible tables and views with storage format (`parquet`, `iceberg`, `csv`, `jsonl`, `goose`, `memory`, `view`, etc.) and writability. |
| `system.views` | `catalog_name`, `schema_name`, `view_name` | Visible SQL and Iceberg views (omits raw view SQL definitions). |
| `system.columns` | `catalog_name`, `schema_name`, `table_name`, `column_name`, `ordinal_position`, `data_type`, `is_nullable` | 1-based column definitions across visible tables and views (`is_nullable` is `'YES'` or `'NO'`). |
| `system.table_properties` | `catalog_name`, `schema_name`, `table_name`, `key`, `value` | Table metadata and write properties (such as Iceberg table properties and `goose.*` metadata). |
| `system.settings` | `name`, `value`, `default_value`, `locked`, `description` | Effective SQL session settings and monotonic sandbox ceilings. |
| `system.functions` | `function_name`, `function_kind`, `signatures` | Registered built-in `scalar`, `aggregate`, `window`, and `table` functions and their call signatures. |
| `information_schema.schemata` | `catalog_name`, `schema_name` | ANSI schema listing matching `system.schemas`. |
| `information_schema.tables` | `table_catalog`, `table_schema`, `table_name`, `table_type` | ANSI table and view listing (`BASE TABLE`, `VIEW`, `LOCAL TEMPORARY`). |
| `information_schema.views` | `table_catalog`, `table_schema`, `table_name`, `table_type` | ANSI view listing (without view-definition SQL text). |
| `information_schema.columns` | `table_catalog`, `table_schema`, `table_name`, `column_name`, `ordinal_position`, `data_type`, `is_nullable` | ANSI column listing matching `system.columns`. |

For format-specific Apache Iceberg snapshot, manifest, file, partition, lineage, and row-level diff inspection, use the [`iceberg_*` table functions](./functions.md#iceberg-integration-table-functions).

### Canonical `SHOW` & `DESCRIBE` Commands

Every `SHOW` statement lowers directly to an ordinary query over `system.*`, sharing one implementation, authorization check, and result schema (`IN` is accepted as an alias for `FROM`):

```sql
SHOW CATALOGS;                           -- SELECT catalog_name, catalog_type, read_only FROM system.catalogs ORDER BY catalog_name
SHOW SCHEMAS [FROM sample];              -- SELECT catalog_name, schema_name FROM system.schemas [WHERE ...] ORDER BY catalog_name, schema_name
SHOW TABLES [FROM lake.analytics];       -- SELECT table_name, schema_name FROM system.tables [WHERE ...] ORDER BY table_name, schema_name
SHOW VIEWS [FROM lake.analytics];        -- SELECT view_name, schema_name FROM system.views [WHERE ...] ORDER BY view_name, schema_name
SHOW PROPERTIES FROM lake.analytics.orders; -- SELECT key, value FROM system.table_properties WHERE ... ORDER BY key
SHOW SETTINGS;                           -- SELECT name, value, default_value, locked, description FROM system.settings ORDER BY name

DESCRIBE lake.analytics.orders;          -- returns (column_name, data_type, nullable, partition_key)
DESCRIBE 's3://bucket/events/*.parquet'; -- alias: DESC [TABLE] <relation_or_quoted_path>
```

### Session Settings (`SET` & `RESET`)

`SET`, `RESET`, `SHOW SETTINGS`, and `system.settings` read and update one session settings registry (in stateless `goose serve` HTTP jobs, configure execution caps via per-job `limits` or `goose.toml` `[execution]`):

```sql
SET [LOCAL | SESSION] <name> = <value | DEFAULT>;  -- `TO` is also accepted in place of `=`
RESET <name>;
```

Executing `SET` or `RESET` returns the `system.settings` columns `(name, value, default_value, locked, description)`.

| Setting | Values | Behavior |
| --- | --- | --- |
| `max_recursion_depth` | Non-negative integer (default `10000`) | Maximum iterations of a `WITH RECURSIVE` CTE (`0` disables the iteration cap, subject to `sandbox_max_recursion_depth`). |
| `sandbox_read_only` | `true` / `false` | Reject statements that mutate tables, views, or catalogs (monotonic: cannot be relaxed once enabled). |
| `sandbox_deny_local` | `true` / `false` | Deny access to local filesystem paths (monotonic: cannot be relaxed once enabled). |
| `sandbox_max_scan_bytes` | Positive byte size (e.g. `'100MiB'`, `1048576`) | Maximum bytes a query may scan (monotonic: can only be lowered). |
| `sandbox_max_memory` | Positive byte size (e.g. `'512MiB'`) | Maximum query memory in bytes (monotonic: can only be lowered). |
| `sandbox_timeout_ms` | Positive duration (e.g. `'5s'`, `5000`) | Maximum query duration in milliseconds (monotonic: can only be lowered). |
| `sandbox_max_recursion_depth` | Positive integer | Ceiling for `max_recursion_depth` (monotonic: can only be lowered). |
| `sandbox_lock` | `true` / `false` | Seal every `sandbox_*` setting for the remainder of the session. |
