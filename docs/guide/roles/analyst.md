---
title: Daily Playbook · Data Analyst & BI
description: Day-to-day SQL exploration with GooseDB — inspecting Parquet and Iceberg files, working in the TUI REPL and Web Console, exporting reports, connecting BI tools over PGWire, and diagnosing slow queries.
---

# Daily Playbook · Data Analyst & BI

As an analyst, your day revolves around answering questions quickly from Parquet folders, Iceberg tables, CSV drops, and shared cluster catalogs—without waiting for ETL tickets or writing boilerplate ingestion scripts.

## 1. Morning Check: Inspect Unknown Files Before Scanning

Never guess column names or date ranges on a new folder of files. Use `goose inspect` or `SUMMARIZE` to inspect schemas and value distributions first:

```sh
# Preview a local file directly (opens the TUI Data Explorer on a TTY)
goose ./exports/orders.parquet

# Inspect schema, distinct counts, top values, percentiles, and data-quality flags
goose inspect ./exports/orders/

# Quick 12-column summary or keyed dataset diff directly from the shell
goose "SUMMARIZE './exports/orders/*.parquet'"
goose diff ./exports/orders_yesterday.parquet ./exports/orders_today.parquet --key order_id
```

When exploring interactively, launch the inline TUI REPL (`goose`):

```sql
.catalogs
.use analytics
.tables
.describe analytics.sales.orders
.summarize analytics.sales.orders
```

Inside the REPL, press **`Ctrl+B`** for the inline Catalog & Schema Explorer, **`Ctrl+O`** (`F2`) to focus the interactive `ResultGrid` Data Explorer (`f` column filter, `=` exact match, `s` sort, `g` group-by top-50 counts, `n` null filter, `S` summarize, `u` undo, `e` load compiled SQL into the prompt, `Enter` to inspect nested JSON/`Variant` cells), and **`Ctrl+S`** (`x`) to export to CSV, TSV, JSONL, JSON, or Markdown. Configure `GOOSE_AI_CMD` to ask `? <question>` using schema-only metadata without auto-executing generated SQL.

## 2. Work Visually in the Web Console (`SQL ⌘1`)

When iterating on multi-CTE queries or sharing visual results with teammates, launch the local Web Console or open your team's coordinator URL:

```sh
# Local workbench on http://127.0.0.1:8080 (discovers ./Goosefile automatically)
goose ui
```

- **`SQL ⌘1`**: write multi-statement SQL with syntax highlighting, inspect per-column summary stats, and filter or export result grids directly.
- **`Jobs ⌘2`**: review recent query history, copy job IDs, or click **Open in Profile Player** on any slow run.
- **`Profile ⌘4`**: inspect where time went without reading raw text plans (see step 5 below).

## 3. Daily Ad-Hoc SQL Patterns

GooseDB's analytical SQL cuts down repetitive boilerplate during exploration:

```sql
-- Leading FROM + wildcard modifiers: drop bulky raw columns and rename inline
FROM './events/dt=2026-12-*.parquet'
SELECT * EXCLUDE (raw_payload) RENAME (event_ts AS ts)
WHERE status >= 500
LIMIT 50;

-- Group, count distinct users, filter aggregates, and rank in standard SQL
SELECT
  service,
  COUNT(*) AS errors,
  COUNT(DISTINCT user_id) AS affected_users
FROM './events/dt=2026-12-*.parquet'
WHERE status >= 500
GROUP BY service
HAVING COUNT(*) >= 10
ORDER BY errors DESC
LIMIT 20;

-- Time-travel an Iceberg table by snapshot, timestamp, branch, or tag
SELECT region, SUM(amount) AS revenue
FROM analytics.sales.orders AT (VERSION => 48291042)
GROUP BY ALL
ORDER BY revenue DESC;

-- Top-3 products per region with QUALIFY (no wrapper subquery needed)
SELECT
  region,
  product_id,
  SUM(amount) AS revenue,
  ROW_NUMBER() OVER (PARTITION BY region ORDER BY SUM(amount) DESC) AS rk
FROM analytics.sales.orders
GROUP BY ALL
QUALIFY rk <= 3;
```

## 4. Export Clean Deliverables & Connect BI Tools

Export directly to Markdown for PRs/docs, CSV for spreadsheets, or Parquet for downstream notebooks:

```sh
# Paste-ready Markdown table straight from a SQL file
goose sql -f daily_kpis.sql --format markdown

# Materialize a filtered slice as compressed Parquet
goose "COPY (
  SELECT order_date, region, SUM(amount) AS revenue
  FROM analytics.sales.orders
  WHERE order_date >= DATE '2026-12-01'
  GROUP BY ALL
) TO './daily_kpis.parquet' WITH (FORMAT PARQUET, COMPRESSION 'ZSTD(3)')"
# Or copy/convert format and filter in one zero-SQL command
goose copy ./daily_kpis.parquet ./daily_kpis.csv --where "revenue > 1000" --overwrite
```

If your team uses `psql`, DBeaver, DataGrip, or BI tools that speak PostgreSQL wire protocol, connect straight to a coordinator started with `--pg-port 5432`:

```sh
psql "host=127.0.0.1 port=5432 user=analyst dbname=analytics"
```

## 5. When a Query Feels Slow: 60-Second Triage

Before escalating a slow dashboard query to platform engineers, check two things yourself:

1. **Check pruning and row explosion with `EXPLAIN ANALYZE`:**

```sql
EXPLAIN ANALYZE
SELECT c.region, COUNT(*), SUM(o.amount)
FROM analytics.sales.orders o
JOIN analytics.sales.customers c ON o.customer_id = c.id
WHERE o.order_date >= DATE '2026-12-01'
GROUP BY c.region;
```

Look at `planned_pruned_files` vs. `executed_pruned_files` on scans and compare estimated vs. actual row counts on joins.

2. **Open the job in Console `Profile ⌘4` (or capture locally with `--perf-out`):**

```sh
goose --perf-out slow_profile.html -f daily_kpis.sql
goose --perf-out slow_profile.gprof.jsonl -f daily_kpis.sql
```

For a redacted `.gprof.jsonl` archive safe to share externally (strips SQL text and literals), download `GET /api/v1/jobs/{id}/profile?redacted=true` from the coordinator or run `.perf export --no-sql slow_redacted.gprof.jsonl` in the REPL.

Drag `slow_profile.gprof.jsonl` into **Console → Profile (`⌘4`)** (or open `slow_profile.html`) to see which operator dominated wall time, whether memory spilled to disk, or whether threads were idle waiting on S3.

## Related Guides & Reference

- [CLI & Interactive REPL](../cli-and-repl.md)
- [Parquet, Iceberg & Cloud Storage](../data-sources.md)
- [Profiling & Observability](../profiling.md)
- [SQL Query Syntax Reference](../../reference/sql/queries.md) · [Functions Reference](../../reference/sql/functions.md)
