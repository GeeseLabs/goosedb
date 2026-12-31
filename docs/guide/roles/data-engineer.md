---
title: Daily Playbook · Data Engineer & Lakehouse Builder
description: Day-to-day lakehouse engineering with GooseDB — Iceberg ingestion and compaction, .goose hot-layer materialization, cross-Flock writer/reader isolation, and diagnosing spill or shuffle regressions.
---

# Daily Playbook · Data Engineer & Lakehouse Builder

Data engineers own freshness, table layout, cost, and pipeline SLAs. GooseDB lets you run SQL-first lakehouse transformations against Parquet, Apache Iceberg (v1–v3 read, v2–v3 write), and native `.goose` hot caches—using the exact same binary in CI, batch workers, and production Flocks.

## 1. Daily Incremental Ingestion Into Iceberg v3

Mount your Iceberg warehouse (directory catalog on S3 or Iceberg REST catalog) in `Goosefile.toml`. For **idempotent** daily ingestion that survives retries without duplicating rows, upsert on a unique `event_id` with `MERGE INTO` (plain `INSERT INTO` is strictly append-only and duplicates rows if re-run against unchanged landing data):

```sql
-- Idempotent daily upsert into a partitioned Iceberg v3 table (safe to re-run)
MERGE INTO lake.silver.events AS dst
USING (
  SELECT
    event_id,
    CAST(event_ts AS TIMESTAMP) AS event_ts,
    CAST(event_ts AS DATE) AS event_date,
    service,
    amount
  FROM landing.raw_events
  WHERE event_date = DATE '2026-12-24'
) AS src
ON dst.event_id = src.event_id
WHEN MATCHED THEN UPDATE SET
  event_ts = src.event_ts,
  event_date = src.event_date,
  service = src.service,
  amount = src.amount
WHEN NOT MATCHED THEN INSERT (event_id, event_ts, event_date, service, amount)
VALUES (src.event_id, src.event_ts, src.event_date, src.service, src.amount);

-- Use plain INSERT INTO only for strictly append-only batches with non-overlapping inputs:
-- INSERT INTO lake.silver.events SELECT ... FROM landing.raw_events WHERE ...;
```

Need atomic upserts, row-level corrections, or partition replacement? Writable Iceberg v2/v3 tables support `MERGE INTO`, `UPDATE`, `DELETE` (emitting Puffin Deletion Vectors and preserving `_row_id` lineage on v3 tables with automatic rebase across disjoint concurrent commits), `INSERT OVERWRITE`, and zero-copy `CREATE TABLE ... CLONE` for isolated staging branches. Verify output parity across pipeline runs with standard Unix `diff <(goose -c "SELECT * FROM 'before.parquet' ORDER BY event_id") <(goose -c "SELECT * FROM 'after.parquet' ORDER BY event_id")` (or SQL `EXCEPT ALL`). If you have legacy local or S3 Iceberg directories with standalone `v*.metadata.json` files, run `REGISTER TABLE` once to attach them to the catalog before writing.

When exporting to Parquet with `COPY ... TO`, expect one flat `BYTE_ARRAY` column with `LogicalType::Json` per `Variant` column by default. Arrays and objects remain JSON values in that column.

## 2. Batch Writes, Compact Small Files & Maintain Snapshot Hygiene

Each Iceberg write statement commits an immutable snapshot and manifest file, so **always batch high-frequency writes on the client side** (for example, 1,000+ rows per batch completes in ~0.13 s; avoid single-row `INSERT` loops).

Frequent micro-batch appends accumulate tiny Parquet files and delete files that slow down BI readers. Schedule periodic `OPTIMIZE TABLE` runs on your writer Flock to compact small data files and accelerate reads, or run `OPTIMIZE TABLE ... WITH (ALL)` (or explicit `EXPIRE_SNAPSHOTS`) when you also want to rewrite manifests, expire old snapshots, and reclaim orphan files while respecting a safe retention window for concurrent reader Flocks:

```sql
-- Compact small data files and apply deletion vectors to speed up reads
OPTIMIZE TABLE lake.silver.events;

-- Full maintenance: compact data + manifests, expire old snapshots, and remove orphan files
OPTIMIZE TABLE lake.silver.events WITH (ALL);
```

Always coordinate retention windows with downstream read-only Flocks so active BI queries never race with expired snapshots (see [Share Data Across Flocks](../share-across-flocks.md)).

## 3. Materialize Hot Analytical Marts as `.goose`

For frequently queried marts or dashboard tables on local NVMe or hot S3 prefixes where low-latency scans matter most, materialize a single-table `.goose` snapshot in a writable `cas` catalog (or export directly with `COPY ... TO './marts/orders_hot.goose' WITH (FORMAT GOOSE, OVERWRITE TRUE)`) using tuned per-column encodings:

```sql
CREATE OR REPLACE TABLE lake.marts.orders_hot (
  order_id BIGINT NOT NULL ENCODING 'delta',
  customer_id BIGINT NOT NULL ENCODING 'for',
  order_date DATE NOT NULL,
  region VARCHAR ENCODING 'dictionary',
  amount DECIMAL(15, 2) COMPRESSION 'zstd(3)'
) USING goose AS
SELECT order_id, customer_id, order_date, region, amount
FROM lake.silver.orders
WHERE order_date >= DATE '2026-01-01';
```

`.goose` opens in a single 64 KiB tail read on object storage and carries built-in stripe zone maps, `PGI1` page indexes, and optional XXH3-64 Bloom filters.

## 4. Isolate ETL Writers From BI Readers With Separate Flocks

Never let an overnight backfill evict the BI cluster's warm NVMe block cache or compete for shuffle memory:

- **Writer Flock (`etl-flock`):** granted `write_roles`, configured with `stage_execution_mode = "batch"` so multi-terabyte shuffles materialize safely and AQE (broadcast promotion, partition coalescing, skew splitting) runs automatically.
- **Reader Flock (`bi-flock`):** mounted `read_only = true` over the exact same S3 Iceberg warehouse—zero data duplication, isolated caches, isolated memory envelopes.

## 5. Run Batch Jobs Detached & Diagnose Regressions With Profile Diff

Submit scheduled ETL scripts cleanly with `--detach` and tagged references:

```sh
export GOOSE_CONNECT=https://etl-flock.internal
export GOOSE_TOKEN="$(cat /run/secrets/etl-token)"

goose --detach --tag nightly_silver -f pipelines/build_silver.sql
goose job wait @nightly_silver
```

When a nightly job suddenly runs 2× slower than yesterday:

1. Download both the baseline and regressed job profiles:

```sh
curl -fsS -H "Authorization: Bearer $GOOSE_TOKEN" \
  "$GOOSE_CONNECT/api/v1/jobs/$BASELINE_ID/profile" -o baseline.gprof.jsonl

curl -fsS -H "Authorization: Bearer $GOOSE_TOKEN" \
  "$GOOSE_CONNECT/api/v1/jobs/$SLOW_ID/profile" -o slow.gprof.jsonl
```

2. Open **Console → Profile (`⌘4`)**, load `slow.gprof.jsonl`, and open the **Diff** tab with `baseline.gprof.jsonl`.
3. Inspect three signals first:
   - **Scan pruning delta:** did `executed_pruned_files` drop because a predicate stopped pushing down or small files piled up?
   - **Memory & spill curve:** did `disk_bytes` spike (missing partition filter or skew hitting Grace hash join)?
   - **Critical path & skew (`shuffle.critical_path`):** did one worker fragment exceed `1.5×` median duration?

## Related Guides & Reference

- [Parquet, Iceberg & Cloud Storage](../data-sources.md)
- [Share Data Across Flocks](../share-across-flocks.md)
- [Profiling & Observability](../profiling.md)
- [DDL, DML & Maintenance Reference](../../reference/sql/dml-and-ddl.md) · [Native `.goose` Format](../../reference/formats/goose-format.md)
