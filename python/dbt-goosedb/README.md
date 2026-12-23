# dbt-goosedb

Run [dbt](https://docs.getdbt.com) projects on GooseDB, either embedded in the dbt process or on a remote coordinator. Tables and views are stored in an Iceberg catalog.

## Install

Python 3.10 or later and dbt Core 1.8 or later are required. From a checkout:

```sh
cargo build --release --locked -p goose-dataframe
python3 -m pip install ./python ./python/dbt-goosedb
```

To connect only to a coordinator, skip the Cargo build and set `GOOSE_NO_BUNDLE_LIB=1` for the second command.

## Profiles

### Embedded, with a Goosefile

```yaml
# profiles.yml
shop:
  target: dev
  outputs:
    dev:
      type: goosedb
      path: /srv/shop/Goosefile.toml
      catalog: lake
      schema: analytics
      threads: 4
```

```toml
# Goosefile.toml
[defaults]
catalog = "lake"

[catalogs.lake]
type = "iceberg"
uri = "./warehouse"
read_only = false
```

A relative `path` starts at the directory where dbt runs. Paths inside the Goosefile start at the Goosefile.

### Remote coordinator

```yaml
shop:
  target: prod
  outputs:
    prod:
      type: goosedb
      url: goosedb+https://db.example.com:8443
      token: "{{ env_var('DBT_ENV_SECRET_GOOSEDB_TOKEN') }}"
      catalog: lake
      schema: analytics
      threads: 8
```

`goosedb+http://`, `http://` and `https://` also work. Use HTTPS whenever you send a token. dbt does not print the token in `dbt debug`, and the adapter removes it from error messages.

### In memory

```yaml
shop:
  target: scratch
  outputs:
    scratch: {type: goosedb, path: ":memory:"}
```

Relations live in `memory.default` until the process exits, so use `dbt build` rather than separate `dbt run` and `dbt test` commands. Custom schemas are not available.

### Fields

| Field | Meaning |
| --- | --- |
| `path` | Goosefile path or `:memory:` (default) |
| `workspace` | Goosefile path or inline Goosefile text. Use it in place of `path`, or with `url` to send a workspace to the coordinator. |
| `url`, `token` | Coordinator address and optional bearer token |
| `catalog`, `schema` | Where dbt writes. The catalog must be writable. |
| `purge_on_drop` | Delete the files of dropped tables (default `true`). Set it to `false` for REST catalogs that refuse purge requests. |

## Materializations

| Type | Behavior |
| --- | --- |
| `view` | `CREATE OR REPLACE VIEW` |
| `table` | `CREATE TABLE AS`, or `CREATE OR REPLACE TABLE` in one commit when the table exists |
| `incremental` | `append`, `delete+insert` or `insert_overwrite` |
| `ephemeral`, seeds, snapshots | Supported |

Set `partition_by` (a string or a list) and `table_properties` (a mapping) to control the Iceberg layout.

```sql
{{ config(
    materialized='incremental',
    incremental_strategy='insert_overwrite',
    partition_by=['month(ordered_at)'],
    table_properties={'compression': 'zstd(3)'}
) }}
select * from {{ ref('stg_orders') }}
{% if is_incremental() %}
where ordered_at >= (select date_trunc('month', max(ordered_at)) from {{ this }})
{% endif %}
```

- `append` inserts the new rows. It is the default without a `unique_key`.
- `delete+insert` replaces rows whose `unique_key` appears in the new rows. It is the default with a `unique_key`. In `incremental_predicates`, refer to the existing table as `DBT_INTERNAL_DEST`.
- `insert_overwrite` replaces the partitions that appear in the new rows, or the whole table without `partition_by`. It supports plain columns and the `identity`, `year`, `month`, `day` and `hour` transforms.

GooseDB has no row-level `DELETE`, `UPDATE` or `MERGE`. `delete+insert`, partitioned `insert_overwrite`, snapshots and schema changes therefore rewrite the table in a single `INSERT OVERWRITE` or `CREATE OR REPLACE TABLE`. Each one costs a full table scan and write, and the reported row count includes the rows that were kept.

## Limitations

- Every statement commits on its own. A failed run does not undo statements that already finished.
- Changing a model between `table` and `view` drops the old relation first. The adapter checks that the new query plans before it does so.
- Views cannot be renamed. Renaming a table copies it and does not keep its partitioning.
- The `merge` and `microbatch` strategies, grants, `persist_docs`, Python models and materialized views are not supported.
- Contracts enforce data types and `not_null`. Other constraints are not enforced.
- A schema is created with its first table. Dropping a schema drops its relations and leaves an empty namespace.
- Writes to a table partitioned by `day(...)` currently fail in the engine with `invalid partition value`. Use `month(...)`, `hour(...)` or a plain `DATE` column.
- Iceberg tables cannot hold `VARIANT`, `SMALLINT`, `TINYINT` or untyped `NULL` columns. Cast these in the model.

## Tests

```sh
python3 -m pip install -e './python/dbt-goosedb[test]'
python3 -m pytest python/dbt-goosedb/tests
```

The functional tests need the native library. Set `GOOSEDB_TEST_URL` (and `GOOSEDB_TEST_TOKEN`) to run them against a coordinator that has a writable Iceberg catalog named `lake` as its default.
