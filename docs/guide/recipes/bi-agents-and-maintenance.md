---
title: BI, Notebooks, AI Agents & 24/7 Zero-Downtime Maintenance
description: Connect BI dashboards over PGWire, Python notebooks via zero-copy Arrow PyCapsule, and bounded AI agents via MCP while compacting high-churn Iceberg tables 24/7 without downtime.
---

# BI, Notebooks, AI Agents & 24/7 Zero-Downtime Maintenance

Production lakehouses serve three distinct interactive consumers at once: BI dashboards polling SQL over PostgreSQL drivers, data scientists iterating in Python notebooks, and AI agents exploring schemas and running ad-hoc diagnostics. At the same time, continuous CDC and micro-batch streams accumulate small Parquet files and Puffin deletion vectors that degrade read latency unless compacted online.

GooseDB serves all three client surfaces from one stateless runtime—combining `--pg-port` PGWire, zero-copy `pygoose` Arrow `PyCapsule` streams, and bounded `goose mcp` / `--format jsonl` sessions—while keeping tables fast 24/7 through `goose.*` snapshot health watermarks and least-privilege `query:maintain` `OPTIMIZE TABLE` jobs ([Glossary](../../reference/glossary.md)).

## Architecture Topology

BI tools, notebooks, and AI agents share the same binder, RBAC policies, and Weighted Fair Queuing (WFQ) scheduler against live snapshots, while background `query:maintain` workers fold deletion vectors and rewrite small files into new atomic snapshots.

<ArchDiagram id="recipe-bi-agents-maintenance" />

| Surface or Loop | Primitive | Production Contract |
| --- | --- | --- |
| **BI tools & SQL IDEs** | `goose serve --pg-port 5432` + `pg_catalog.*` & `information_schema.*` | Metabase, Apache Superset, DBeaver, and `psql` introspect catalogs via `pg_catalog.*` (`pg_namespace`, `pg_class`, `pg_attribute`, `pg_type`) and ANSI `information_schema.*` views without raw view-SQL leakage. |
| **Python notebooks** | `pygoose.connect()` + Arrow `PyCapsule` (`__arrow_c_stream__`) | Zero-copy Arrow handoff to Polars and PyArrow in Marimo and Jupyter, locally or over HTTP Arrow IPC. |
| **Bounded AI agents** | `goose mcp --max-scan-bytes 64MiB` + `goose --format jsonl` | Read-only 8-tool MCP server and structured CLI output discovering schemas via `system.*` under strict byte caps. |
| **Physical health telemetry** | `iceberg_snapshots('...')` (`goose.*` + `total-*`) | Fast-path `goose.*` compaction watermarks on every commit, with standard Iceberg `total-*` stats fallback. |
| **24/7 online compaction** | `query:maintain` + `OPTIMIZE TABLE ... WITH (DATA, MANIFESTS)` | Folds Puffin DVs and small files without `query:write` privileges, maintenance windows, or Postberg GC races. |

## 1. Connect BI Dashboards Over PGWire (`--pg-port`)

Enable `[server].pg_port` in [`goose.toml`](../../reference/configuration.md) (or pass `--pg-port 5432` on `goose serve`) to accept standard PostgreSQL v3 wire connections from Metabase, Apache Superset, DBeaver, DataGrip, or `psql` alongside the HTTP `/api/v1` API.

```sh
goose serve \
  --config /etc/goose/goose.toml \
  -w /etc/goose/Goosefile.toml \
  --http 0.0.0.0:8080 \
  --pg-port 5432
```

```sh
# Connect with psql or configure the same host/port/user/password in Metabase or Superset
PGPASSWORD="$(cat /run/secrets/bi-analyst.token)" \
psql "host=127.0.0.1 port=5432 user=analyst dbname=curated" \
  -c "SELECT table_schema, table_name, table_type FROM information_schema.tables WHERE table_catalog = 'curated' ORDER BY 1, 2"
```

- **PostgreSQL & ANSI metadata discovery:** BI drivers populate their schema browsers from both `pg_catalog.*` (`pg_namespace`, `pg_class`, `pg_attribute`, `pg_type`) and `information_schema.*` (`schemata`, `tables`, `views`, `columns`). These read-only compatibility views share one binder registry with `system.*`, honor caller `[auth.catalogs.*]` RBAC, charge zero bytes against `ScanByteBudget`, and omit raw view SQL definitions.
- **Multi-chart snapshot consistency:** When a multi-tile executive dashboard requires every chart to reflect the exact same point in time during continuous CDC ingestion, read the current `snapshot_id` once from `iceberg_snapshots('curated.default.regional_revenue')` and query `FROM curated.default.regional_revenue AT (VERSION => 48291042)`.

## 2. Run Zero-Copy Interactive Notebooks With `pygoose` & Polars

Inside Marimo or Jupyter notebooks, `pygoose.connect()` opens either an embedded C11 in-process [Session](../../reference/glossary.md) or a remote HTTP coordinator session using the exact same Python API. `QueryResult` and lazy `Relation` objects implement the Arrow C Stream `PyCapsule` protocol (`__arrow_c_stream__`) and `.to_polars()`, moving columnar batches directly into Polars and PyArrow without Python object allocation.

```python
import os
import polars as pl
import pygoose

# Connect to a remote Serving Flock (or pass ":memory:" + workspace="./Goosefile.toml" locally)
with pygoose.connect(
    os.environ.get("GOOSE_CONNECT", "http://127.0.0.1:8080"),
    token=os.environ.get("GOOSE_TOKEN"),
    read_only=True,
    timeout=30,
) as db:
    # Non-destructive preview in Jupyter / Marimo retains batches for downstream Arrow consumption
    result = db.sql(
        """
        SELECT
          region,
          tier,
          channel,
          paid_orders,
          revenue_cents / 100.0 AS revenue_usd
        FROM curated.default.regional_revenue
        WHERE paid_orders >= $min_orders
        ORDER BY revenue_usd DESC
        """,
        params={"min_orders": 5},
    )
    result.show(max_rows=10)

    # Zero-copy Arrow PyCapsule handoff straight into a Polars DataFrame
    df = result.to_polars()
    print(df.group_by("region").agg(pl.col("revenue_usd").sum()))
```

When exploring local files alongside local DataFrames in an embedded notebook session (`pygoose.connect(read_only=True, memory_limit_bytes=2 * 1024**3)`), `db.register("weights", polars_df)` imports Polars or PyArrow tables over the Arrow C Stream interface with zero serialization, and pressing `Ctrl-C` cancels in-flight local or remote jobs cleanly.

## 3. Confine AI Agents With `goose mcp`, `--format jsonl` & `system.*`

AI coding and data agents need full schema visibility with strict upper bounds on scan cost, row volume, and write permissions.

### MCP Hosts (`goose mcp`)

Register `goose mcp` (Model Context Protocol `2025-03-26`, read-only by default) with `--max-scan-bytes 64MiB` so every tool call enforces a 64 MiB scan ceiling, 100-row default result cap (`--max-rows`), and 32 KiB payload cap (`--max-output-bytes`):

```json
{
  "mcpServers": {
    "goosedb": {
      "command": "goose",
      "args": [
        "mcp",
        "--connect",
        "http://127.0.0.1:8080",
        "--token-file",
        "/run/secrets/agent-reader.token",
        "--max-scan-bytes",
        "64MiB",
        "--max-rows",
        "100"
      ]
    }
  }
}
```

The server exposes eight bounded tools: `workspace_status`, `list_catalogs`, `list_tables`, `describe_table`, `summarize_table`, `sample_table`, `explain_query`, and `query`.

### Shell & HTTP Tool-Calling Agents (`goose --format jsonl` & `system.*`)

Agents invoking the CLI or HTTP `/api/v1/query` directly should discover metadata exclusively through `system.*` views (passing `"ephemeral": true` over HTTP so discovery queries stay out of `GET /api/v1/jobs` history) and run bounded analytical queries with pure TSV or `--format jsonl`:

```sh
# Emit structured JSON envelopes or Markdown tables via `-c`
goose -C prod --format markdown -c "
SELECT catalog_name, schema_name, table_name, table_type, format
FROM system.tables
WHERE catalog_name = 'curated'
ORDER BY schema_name, table_name
"

# Stream machine-readable JSONL rows (stdout stays clean data, stderr holds diagnostics)
goose -C prod --format jsonl -c "
SELECT column_name, data_type, is_nullable
FROM system.columns
WHERE catalog_name = 'curated'
  AND schema_name = 'default'
  AND table_name = 'regional_revenue'
ORDER BY ordinal_position
"
```

When embedding untrusted agent SQL inside a local `pygoose` or Rust process, seal monotonic session guardrails before executing model-generated text:

```sql
SET sandbox_read_only = true;
SET sandbox_deny_local = true;
SET sandbox_max_scan_bytes = '64MiB';
SET sandbox_timeout_ms = '10s';
SET sandbox_lock = true;

SELECT name, value, locked FROM system.settings WHERE name LIKE 'sandbox_%' ORDER BY name;
```

## 4. Inspect Physical Table Health via `iceberg_snapshots` & `iceberg_files`

Every Iceberg commit written by GooseDB or Postberg updates four physical compaction watermarks inside the snapshot `summary` (`Variant`), alongside standard Apache Iceberg `total-*` counters. Query `iceberg_snapshots('...')` and `iceberg_files('...')` in standard SQL to monitor fragmentation and delete-vector accumulation without external metadata crawlers:

```sql
-- Inspect fast-path goose.* watermarks and standard Iceberg total-* summary counters
SELECT
  snapshot_id,
  committed_at,
  operation,
  CAST(summary['goose.small_data_files'] AS BIGINT) AS small_data_files,
  CAST(summary['goose.puffin_dv_files'] AS BIGINT) AS puffin_dv_files,
  CAST(summary['goose.delete_row_ratio'] AS DOUBLE) AS delete_row_ratio,
  CAST(summary['goose.unclustered_bytes'] AS BIGINT) AS unclustered_bytes,
  CAST(summary['total-data-files'] AS BIGINT) AS total_data_files,
  CAST(summary['total-delete-files'] AS BIGINT) AS total_delete_files,
  CAST(summary['total-records'] AS BIGINT) AS total_records
FROM iceberg_snapshots('curated.default.clean_orders')
ORDER BY committed_at DESC
LIMIT 5;

-- Break down live data files (content = 0) vs. position/Puffin delete files (content = 1)
SELECT
  content,
  file_format,
  COUNT(*) AS file_count,
  SUM(record_count) AS records,
  SUM(file_size_in_bytes) AS total_bytes
FROM iceberg_files('curated.default.clean_orders')
GROUP BY content, file_format
ORDER BY content;
```

- **Standard-stats-first compaction with `goose.*` fast-path watermarks:** `gooseflow optimize` evaluates standard Iceberg `total-data-files`, `total-delete-files`, `total-files-size`, and `total-records` summary statistics across any compliant Iceberg table—so tables written by external engines remain eligible for automated maintenance—and uses `goose.small_data_files` (`< 64 MiB`), `goose.puffin_dv_files`, `goose.delete_row_ratio`, and `goose.unclustered_bytes` as exact zero-manifest-scan fast-path triggers whenever present.

## 5. Run Least-Privilege 24/7 Compaction & Coordinate Online GC

Grant your maintenance service principal `scopes = ["query:read", "query:maintain"]` and `roles = ["compactor", "managed-writer:gooseflow"]` in `goose.toml` (with `maintain_roles = ["compactor"]` on `[auth.catalogs.curated]`). The `query:maintain` scope authorizes statement-level `OPTIMIZE TABLE` on `goose.managed_by` tables while denying `INSERT`, `UPDATE`, `DELETE`, `ALTER`, and `DROP`.

```sh
# Dry-run compaction plan first to inspect files_before / files_after without mutating storage
goose -C writer-flock --token-file /run/secrets/compactor.token --write-origin managed:gooseflow "
OPTIMIZE TABLE curated.default.clean_orders
WITH (DATA, MANIFESTS, TARGET_FILE_SIZE '128MiB', DRY_RUN)
"

# Execute online data + manifest compaction folding Puffin Deletion Vectors
goose -C writer-flock \
  --token-file /run/secrets/compactor.token \
  --write-origin managed:gooseflow \
  --idempotency-key compact-clean-orders-20261228-04 \
  "OPTIMIZE TABLE curated.default.clean_orders WITH (DATA, MANIFESTS, TARGET_FILE_SIZE '128MiB', SORT_BY (customer_id, updated_at))"

# Or evaluate watermark thresholds across every model in models.sql via gooseflow
GOOSE_TOKEN="$(cat /run/secrets/compactor.token)" \
gooseflow optimize /etc/gooseflow/models.sql \
  -w /etc/goose/Goosefile.toml \
  --profile prod \
  --state-uri s3://company-lake/curated/_gooseflow/control \
  --tenant maintenance \
  --token-env GOOSE_TOKEN
```

### Zero-Downtime Retention & Postberg GC Coordination

Online maintenance never blocks concurrent BI, notebook, or agent queries because `OPTIMIZE TABLE` publishes an atomic `replace` snapshot while existing readers finish scanning immutable prior snapshots—and concurrent `INSERT ... WITH ('expected_version' = ...)` pipelines fast-forward cleanly across pure physical `replace` commits:

1. **Curated tables (GooseDB-owned retention):** Keep daily `WITH (DATA, MANIFESTS)` passes decoupled from periodic expiration, or include `EXPIRE_SNAPSHOTS` and `REMOVE_ORPHANS` with `OLDER_THAN` set to at least `2×` your longest BI/notebook timeout (`OLDER_THAN '24h', RETAIN_LAST 10`; `REMOVE_ORPHANS` enforces a `24h` minimum floor for non-admin principals).
2. **Raw CDC tables (Postberg-owned retention):** When Postberg replicates into `raw` with `retention_owner = "postberg"`, Postberg's lease-aware online GC already expires old CDC snapshots and orphan files safely against active replication leases. Leave `raw` mounted `read_only = true` on GooseDB so a single retention owner governs physical file deletion under `raw/`.

```sql
-- Periodic snapshot & orphan cleanup on curated tables with a 24h safety window
OPTIMIZE TABLE curated.default.clean_orders WITH (
  DATA,
  MANIFESTS,
  TARGET_FILE_SIZE '128MiB',
  EXPIRE_SNAPSHOTS,
  REMOVE_ORPHANS,
  RETAIN_LAST 10,
  OLDER_THAN '24h'
);
```

## Related Guides & Reference

- [Python (`pygoose`) Guide](../embed/python.md) · [Daily Playbook · App & AI Agent Dev](../roles/app-and-agent.md) · [Daily Playbook · Data Analyst & BI](../roles/analyst.md)
- [Real-Time CDC Ingestion & Incremental Serving](./cdc-to-serving.md) — Postberg online GC and GooseFlow incremental refresh waves.
- [CLI (`goose`) Reference](../../reference/cli.md) · [DDL, DML & OPTIMIZE Reference](../../reference/sql/dml-and-ddl.md) · [Functions Reference (`iceberg_*`)](../../reference/sql/functions.md#iceberg-integration-table-functions)
