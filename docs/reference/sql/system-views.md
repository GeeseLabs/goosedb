---
title: System Views & Settings
description: Reference for GooseDB's read-only system.*, information_schema.*, and pg_catalog.* metadata views, canonical SHOW and DESCRIBE commands, and SET/RESET session settings.
---

# System Views & Settings

GooseDB exposes catalog, schema, table, view, column, property, function, and session metadata through three reserved read-only SQL schemas — native `system`, ANSI `information_schema`, and PostgreSQL-compatible `pg_catalog` — alongside `SHOW`, `DESCRIBE`, and `SET` / `RESET`. Every metadata surface shares one binder registry and honors caller RBAC and workspace visibility across embedded, CLI, HTTP `/api/v1/query`, and PostgreSQL wire sessions.

## Metadata Isolation & Scan Scoping

- **Reserved 2-part names**: Two-part references `system.<view>`, `information_schema.<view>`, and `pg_catalog.<view>` always resolve to built-in read-only metadata views and cannot be shadowed by user catalogs (while 3-part `<schema_alias>.<schema>.<table>` references continue to address any mounted catalog sharing that alias). Attempts to mutate any reserved metadata schema fail with an access error.
- **Scoped discovery & RBAC**: Equality predicates on `catalog_name` / `table_catalog` and `schema_name` / `table_schema` push directly into catalog enumeration so unreferenced catalogs are never probed, and one unavailable remote catalog does not mask remaining catalogs unless explicitly targeted.
- **Zero view-SQL leakage & zero scan-budget charge**: None of `system.views`, `information_schema.views`, or `pg_catalog.pg_views` exposes raw view-definition SQL text, and metadata scans are exempt from external storage `ScanByteBudget` limits.
- **Ephemeral HTTP introspection**: Over `POST /api/v1/query` or `POST /api/v1/jobs`, pass `"ephemeral": true` when querying `system.*` from UIs or agents so helper queries stay omitted from default `GET /api/v1/jobs` listings and isolated from user result caches.

## `system.*` Metadata Views

All columns in `system.*` are non-nullable (`NOT NULL`).

### `system.catalogs`

Lists every catalog visible to the active session, including the built-in `memory` catalog and `sample` when present.

| Column | Type | Description |
| --- | --- | --- |
| `catalog_name` | `VARCHAR` | Mounted catalog alias (for example `lake`, `raw`, `memory`, `sample`). |
| `catalog_type` | `VARCHAR` | Runtime catalog kind (`cas`, `iceberg`, `iceberg_rest`, `directory`, `sample`, `memory`). |
| `read_only` | `BOOLEAN` | `true` when writes are disabled on the catalog or session. |

### `system.schemas`

Lists visible namespaces across visible catalogs (`default` for flat catalogs and in-memory tables).

| Column | Type | Description |
| --- | --- | --- |
| `catalog_name` | `VARCHAR` | Enclosing catalog name. |
| `schema_name` | `VARCHAR` | Namespace name (multi-level namespaces join with `.`). |

### `system.tables`

Lists visible base tables, temporary tables, and views with their physical storage format and effective writability.

| Column | Type | Description |
| --- | --- | --- |
| `catalog_name` | `VARCHAR` | Enclosing catalog name (`memory` for unqualified session tables and views). |
| `schema_name` | `VARCHAR` | Enclosing schema name (`default` when unqualified). |
| `table_name` | `VARCHAR` | Table or view identifier. |
| `table_type` | `VARCHAR` | `'BASE TABLE'`, `'VIEW'`, or `'LOCAL TEMPORARY'`. |
| `format` | `VARCHAR` | Lowercase storage format: `'iceberg'`, `'parquet'`, `'csv'`, `'tsv'`, `'jsonl'`, `'avro'`, `'goose'`, `'memory'`, `'view'`, `'sample'`, `'directory'`, or custom plugin name. |
| `read_only` | `BOOLEAN` | Effective read-only posture combining session, catalog, and table settings. |

### `system.views`

Lists visible persisted Iceberg views and session SQL views without exposing view SQL text.

| Column | Type | Description |
| --- | --- | --- |
| `catalog_name` | `VARCHAR` | Enclosing catalog name. |
| `schema_name` | `VARCHAR` | Enclosing schema name. |
| `view_name` | `VARCHAR` | View identifier. |

### `system.columns`

Lists 1-based column definitions across visible tables and views.

| Column | Type | Description |
| --- | --- | --- |
| `catalog_name` | `VARCHAR` | Enclosing catalog name. |
| `schema_name` | `VARCHAR` | Enclosing schema name. |
| `table_name` | `VARCHAR` | Table or view identifier. |
| `column_name` | `VARCHAR` | Column name. |
| `ordinal_position` | `BIGINT` | 1-based column index within the relation. |
| `data_type` | `VARCHAR` | Canonical GooseDB SQL type name (for example `'BIGINT'`, `'DECIMAL(18,2)'`, `'TIMESTAMP'`, `'VARIANT'`). |
| `is_nullable` | `VARCHAR` | `'YES'` or `'NO'`. |

### `system.table_properties`

Lists persisted table and view properties (including Apache Iceberg table properties, `goose.managed_by`, `goose.write.*`, and custom format plugin options).

| Column | Type | Description |
| --- | --- | --- |
| `catalog_name` | `VARCHAR` | Enclosing catalog name. |
| `schema_name` | `VARCHAR` | Enclosing schema name. |
| `table_name` | `VARCHAR` | Table or view identifier. |
| `key` | `VARCHAR` | Property key. |
| `value` | `VARCHAR` | Property value rendered as text. |

### `system.settings`

Lists every registered SQL session setting alongside its current effective value, baseline default, and sandbox lock state.

| Column | Type | Description |
| --- | --- | --- |
| `name` | `VARCHAR` | Lowercase setting identifier. |
| `value` | `VARCHAR` | Effective session value (`'unbounded'` when no numeric cap is active). |
| `default_value` | `VARCHAR` | Default value on a fresh un-sandboxed session. |
| `locked` | `BOOLEAN` | `true` once `SET sandbox_lock = true` has sealed the session sandbox. |
| `description` | `VARCHAR` | Human-readable summary of the setting's contract. |

### `system.functions`

Lists every built-in SQL scalar, aggregate, window, and table function (including registered aliases).

| Column | Type | Description |
| --- | --- | --- |
| `function_name` | `VARCHAR` | Lowercase function or alias name. |
| `function_kind` | `VARCHAR` | `'scalar'`, `'aggregate'`, `'window'`, or `'table'`. |
| `signatures` | `VARCHAR` | Accepted arity or parameter signature text. |

For format-specific Apache Iceberg snapshot, history, manifest, data/delete file, partition, and row-diff metadata, query [`iceberg_{snapshots,history,files,manifests,partitions,diff}`](./functions.md#iceberg-integration-table-functions).

## `information_schema.*` Views

GooseDB provides four ANSI-compatible views backed by the same metadata snapshots as `system.*`:

| View | Columns (`NOT NULL`) | Notes |
| --- | --- | --- |
| `information_schema.schemata` | `catalog_name VARCHAR`, `schema_name VARCHAR` | Matches `system.schemas`. |
| `information_schema.tables` | `table_catalog VARCHAR`, `table_schema VARCHAR`, `table_name VARCHAR`, `table_type VARCHAR` | `'BASE TABLE'`, `'VIEW'`, or `'LOCAL TEMPORARY'`. |
| `information_schema.views` | `table_catalog VARCHAR`, `table_schema VARCHAR`, `table_name VARCHAR`, `table_type VARCHAR` | Lists views (`table_type = 'VIEW'`) without raw SQL definitions. |
| `information_schema.columns` | `table_catalog VARCHAR`, `table_schema VARCHAR`, `table_name VARCHAR`, `column_name VARCHAR`, `ordinal_position BIGINT`, `data_type VARCHAR`, `is_nullable VARCHAR` | Matches `system.columns`. |

## `SHOW`, `DESCRIBE` & `USE`

Every `SHOW` command lowers directly in the binder to an ordered `SELECT` over `system.*` (`IN` is accepted as a synonym for `FROM`):

| Command | Equivalent `system.*` Query |
| --- | --- |
| `SHOW CATALOGS` | `SELECT catalog_name, catalog_type, read_only FROM system.catalogs ORDER BY catalog_name` |
| `SHOW SCHEMAS [FROM <catalog>]` | `SELECT catalog_name, schema_name FROM system.schemas [WHERE catalog_name = '<catalog>'] ORDER BY catalog_name, schema_name` |
| `SHOW TABLES [FROM <catalog>[.<schema>]]` | `SELECT table_name, schema_name FROM system.tables [WHERE ...] ORDER BY table_name, schema_name` |
| `SHOW VIEWS [FROM <catalog>[.<schema>]]` | `SELECT view_name, schema_name FROM system.views [WHERE ...] ORDER BY view_name, schema_name` |
| `SHOW PROPERTIES FROM <relation>` | `SELECT key, value FROM system.table_properties WHERE catalog_name = ... AND schema_name = ... AND table_name = ... ORDER BY key` |
| `SHOW SETTINGS` | `SELECT name, value, default_value, locked, description FROM system.settings ORDER BY name` |

### `DESCRIBE` & `USE`

```sql
DESCRIBE [TABLE] <relation_or_quoted_path>;
DESC [TABLE] <relation_or_quoted_path>;

USE <catalog>[.<schema>];
```

- `DESCRIBE` (alias `DESC`) inspects a catalog table, view, or quoted file/glob/URI without scanning full data files and returns `(column_name VARCHAR, data_type VARCHAR, nullable BOOLEAN, partition_key BOOLEAN)`.
- `USE <catalog>[.<schema>]` switches the active default catalog and optional namespace in stateful local or interactive REPL sessions (disallowed on stateless `goose serve` HTTP jobs; set `[defaults].catalog` in `Goosefile.toml` instead).

## Session Settings (`SET` & `RESET`)

```sql
SET [LOCAL | SESSION] <name> = { <value> | DEFAULT };
SET [LOCAL | SESSION] <name> TO { <value> | DEFAULT };
RESET <name>;
```

Executing `SET` or `RESET` returns the updated single-row `system.settings` tuple `(name, value, default_value, locked, description)`. Stateless `goose serve` HTTP requests reject `SET` / `RESET` and take per-job caps via `limits` (`timeout_ms`, `memory_limit`, `max_scan_bytes`, `max_inflight_reads`) or server `goose.toml` `[execution]`.

| Setting | Accepted Values | Default | Contract |
| --- | --- | --- | --- |
| `max_recursion_depth` | Non-negative 64-bit integer | `10000` | Maximum iterations of a `WITH RECURSIVE` CTE (`0` disables the iteration cap unless bounded by `sandbox_max_recursion_depth`). |
| `sandbox_read_only` | `true` / `false` (`on`/`off`, `1`/`0`) | `false` | Monotonic: once set to `true`, rejects all DDL/DML writes and cannot be reset or relaxed. |
| `sandbox_deny_local` | `true` / `false` | `false` | Monotonic: once set to `true`, denies local filesystem paths (including previously registered local tables/views) and cannot be relaxed. |
| `sandbox_max_scan_bytes` | Positive byte size (`1048576`, `'100MiB'`, `'2GB'`) | `unbounded` | Monotonic ceiling on bytes scanned per query; subsequent `SET` calls can only lower the cap, and `RESET` is rejected. |
| `sandbox_max_memory` | Positive byte size (`'512MiB'`, `'4GiB'`) | `unbounded` | Monotonic ceiling on per-query `MemoryPool` bytes; can only be lowered. |
| `sandbox_timeout_ms` | Positive duration (`5000`, `'5000ms'`, `'5s'`, `'2m'`, `'1h'`) | `unbounded` | Monotonic ceiling on per-query wall-clock duration in milliseconds; can only be lowered. |
| `sandbox_max_recursion_depth` | Positive 64-bit integer (`> 0`) | `unbounded` | Monotonic ceiling clamping `max_recursion_depth`; prevents disabling (`0`) or raising recursion limits above the cap. |
| `sandbox_lock` | `true` / `false` | `false` | Permanently seals all `sandbox_*` settings and `max_recursion_depth` for the session and any forked child sessions (`session.fork()`). |

```sql
-- Lock down an embedded session before running untrusted user/agent SQL
SET sandbox_read_only = true;
SET sandbox_deny_local = true;
SET sandbox_max_scan_bytes = '256MiB';
SET sandbox_timeout_ms = '10s';
SET sandbox_lock = true;
```
