---
title: Sample Datasets
description: Built-in stateless tpch, telemetry, and market sample catalogs, 30 analytical queries, CALL load_sample materialization, and source-checkout Parquet generation.
---

# Built-in Sample Datasets

GooseDB includes three stateless O(1)-seek sample datasets (`tpch`, `telemetry`, `market`) and 30 built-in analytical queries.

- **Defaults & bounds**: seed `0x5450_4348_3230_3236` (`6075429874681524790`), `sf = 0.01`, valid `0.0..=1_000.0` (`sf = 0` gives 0 rows).
- **Execution**: identical results across single-thread, parallel, and worker scans, with projection pushdown, O(1) `COUNT(*)`, deadlines, and scan-byte budgets.

## Datasets

| Dataset | Tables | Default `sf` | Rows (`sf = 1.0`) | Rows (`sf = 0.01`) | Queries |
| --- | --- | ---: | ---: | ---: | ---: |
| `tpch` | `region`, `nation`, `supplier`, `customer`, `part`, `partsupp`, `orders`, `lineitem` | `0.01` | `8,660,030` | `86,630` | `1..=22` |
| `telemetry` | `users`, `sessions`, `events` | `0.01` | `1,300,000` | `13,000` | `1..=4` |
| `market` | `instruments`, `quotes`, `trades` | `0.01` | `1,250,064` | `12,564` | `1..=4` |

| `tpch` Table (all non-nullable; `DECIMAL(15, 2)`, `DATE`, `INT64`, `INT32`, `UTF8`) | `sf = 1.0` | `sf = 0.01` | Notes |
| --- | ---: | ---: | --- |
| `region` / `nation` | `5` / `25` | `5` / `25` | Fixed counts for `sf > 0` |
| `supplier` / `customer` | `10,000` / `150,000` | `100` / `1,500` | Stratified nations; 1/3 customers have 0 orders |
| `part` / `partsupp` | `200,000` / `800,000` | `2,000` / `8,000` | 4 suppliers per part (`sf >= 0.0004`) |
| `orders` / `lineitem` | `1,500,000` / `6,000,000` | `15,000` / `60,000` | Dates `1992-01-01..=1998-08-02`; 1..=7 lineitems per order |

- **`telemetry`**: `users` (`50,000 * sf`: `user_id INT64`, `signup_ts TIMESTAMP`, `country UTF8`, `attributes VARIANT`), `sessions` (`250,000 * sf`: `session_id BINARY`, `user_id INT64`, `session_start TIMESTAMP`, `duration_ms UINT32`, `device UTF8`), `events` (`1,000,000 * sf`: `event_id INT64`, `session_id BINARY`, `event_ts TIMESTAMP`, `event_type UTF8`, `status_code UINT16`, `latency_ms UINT32`, `payload VARIANT`).
- **`market`**: `instruments` (`64` rows for `sf > 0`: `instrument_id INT32`, `symbol UTF8`, `venue UTF8`), `quotes` (`1,000,000 * sf`, ordered by `quote_ts`: `quote_ts TIMESTAMP`, `instrument_id INT32`, `bid`/`ask DECIMAL(18,4)`, `bid_size`/`ask_size UINT32`), `trades` (`250,000 * sf`, ordered by `trade_ts`: `trade_ts TIMESTAMP`, `instrument_id INT32`, `price DECIMAL(18,4)`, `quantity UINT32`, `side UTF8`).

## Querying Sample Datasets

Every session includes a read-only `sample` catalog (`sf = 0.01`; a `[catalogs.sample]` declaration shadows it). You can also mount a custom `sf` or `seed` (always `read_only = true`; rejects `auth`, `endpoint`, `prefix`, and `warehouse`):

```sh
goose "CALL sample_query('tpch', 6)"
goose "SELECT * FROM sample.market.trades LIMIT 5"
goose "CALL sample_query('telemetry', 1)"
goose "sample://tpch?sf=0.1" "CALL sample_query('tpch', 6)"
goose serve "sample://tpch?sf=1"
```

```toml
[catalogs.tpch]
type = "sample"
dataset = "tpch"
sf = 0.1
seed = 42

[defaults]
catalog = "tpch"
```

```sql
SHOW DATABASES;
SHOW TABLES FROM sample;
SELECT * FROM sample_datasets();
SELECT dataset, query_nr, title FROM sample_queries('telemetry');
SELECT query_nr, query FROM sample_queries('tpch') WHERE query_nr = 6;
SELECT COUNT(*) FROM sample('tpch', 'lineitem', sf = 0.05);
SELECT symbol, venue FROM sample('market', 'instruments', sf => 0.01, seed => 42) LIMIT 5;
```

## Materialize with `CALL load_sample`

```sql
CALL load_sample('tpch', sf = 0.01);
CALL load_sample('tpch', 0.01, tables = ('region', 'nation'), format = 'parquet', location = './out');
CALL load_sample('tpch', 0.1, location = './demo.goose');
CALL load_sample('telemetry', sf = 0.05, temp = true);
CALL load_sample('market', 0.01, format = 'parquet', location = './market_out', overwrite = true);
```

Both `key = value` and `key => value` accept 12 canonical options (16 keys with aliases):

| Option | Alias | Default | Behavior |
| --- | --- | --- | --- |
| `sf` | `scale_factor` | `0.01` | Scale factor `0.0..=1_000.0` (also positional) |
| `seed` | — | `6075429874681524790` | Unsigned 64-bit seed |
| `overwrite` | — | `FALSE` | Replace targets (exclusive with `if_not_exists`) |
| `if_not_exists` | — | `FALSE` | Skip existing tables (`status = 'skipped'`) |
| `temp` | `temporary` | `FALSE` | Load session `TEMP` tables (no `location`/durable `format`) |
| `prefix` / `suffix` | — | `""` | Identifier prefix/suffix on leaf names |
| `tables` | `table` | all tables | Subset (`'region, nation'` or `('region', 'nation')`) |
| `format` | — | inferred | `'temp'`/`'memory'`, `'goose'`, `'parquet'`, `'iceberg'`, or custom format |
| `location` | — | active default | `.goose` file, directory, or single file |
| `catalog` | `database` | active database | Target mounted catalog alias |
| `schema` | — | active namespace | Target schema |

GooseDB validates permissions, paths, and conflicts before writing (`goose serve` rejects `temp = true` and `format = 'temp'` / `'memory'`), returning `(table_name UTF8, rows INT64, format UTF8, bytes INT64, status UTF8)`. See [Goosefile](../reference/workspace-dsl.md).

With `if_not_exists = true`, existing relations are skipped even when they have no writable destination. The summary reports the existing storage format for rediscovered tables. Before writing the first table, GooseDB checks each overwrite destination for unrelated files and verifies the current Iceberg schema and next sequence number. For Iceberg v3, it checks that the row IDs can accommodate every generated row. GooseDB checks write access to each existing local `.goose` file it will modify, including files that will receive a new table. Each table commits separately.

When you specify the active catalog and omit `schema`, the load keeps the active namespace. A load into a directory Iceberg catalog publishes both new and replaced tables to the catalog. For an existing table, an explicit `location` must resolve to the registered table directory after GooseDB appends the table name.

## Built-In Queries

```sql
CALL sample_query('tpch', 6);
EXPLAIN CALL sample_query('tpch', 6);
EXPLAIN ANALYZE VERBOSE CALL sample_query('market', 1);
```

- `CALL sample_query('tpch', 1..=22)` runs TPC-H; `CALL sample_query('telemetry'|'market', 1..=4)` exercises `Variant`/`UNNEST`/`PIVOT` and `LEFT ASOF JOIN`/`QUALIFY`.
- Unqualified names resolve in the active namespace first, then fall back to `sample.<dataset>.<table>` (allowed read-only; `CALL load_sample` is blocked under read-only mode).

## Generate Local TPC-H Parquet Files (Source Checkout Required)

> [!NOTE]
> `cargo x tpchgen` is an internal workspace `xtask` tool that requires a **GooseDB git repository source checkout** and **Rust 1.98.0+**. To materialize TPC-H Parquet files from `pygoose` or a standalone `goose` binary without a source checkout, run `CALL load_sample('tpch', sf = 1.0, format = 'parquet', location = './tpch-sf1')` above.

From the repository root, run the Rust generator with a fresh output directory:

```sh
cargo x tpchgen --sf 1 --out /tmp/tpch-sf1
cargo x tpchgen --sf 1 --zipf 1.2 --seed 42 --correlate --out /tmp/tpch-skew
```

Each directory contains the eight tables as Zstandard Parquet files and a JSON manifest with the settings and row counts. Mount it as a directory to run SQL. The default preserves the base generator's rows. A positive `--zipf s` draws the customer for each order from all customer keys with probability proportional to `rank^-s`. The seed permutes customer ranks across the key space and selects the order assignments. Adding `--correlate` assigns five equally sized customer rank bands (within one row) to market segments. The most popular fifth belongs to `BUILDING`, so a dimension filter can select a much larger share of orders.

The supported scale range is `0.001` through `1000`. Some very small fractional scales produce duplicate part/supplier pairs in the base data and are rejected. `SF 0.01` is suitable for a small fixture.

For parallel generation, run one process per shard with the same settings, a distinct output directory, and `--part 1 --parts N` through `--part N --parts N`. Read each table across all shard directories. Shard 1 owns the `nation` and `region` rows. The combined rows match single-process generation with the same settings.
