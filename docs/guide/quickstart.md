---
title: Quickstart
description: Run SQL in Python or the CLI, read and write Parquet and Iceberg, and connect to a coordinator with Docker Compose.
---

# Quickstart

Choose Python or the CLI to query built-in samples and local files in an empty directory. To send a query to another process, go straight to [From local to cluster](./local-to-cluster.md). The optional Docker Compose example at the end requires a repository checkout.

::: tip Using a coding agent?
Paste this prompt into Claude Code, Codex, Cursor, or any AI agent:

`Read https://goosedb.org/skill.md and install GooseDB for this workspace.`

The hosted [Agent Skill (`skill.md`)](https://goosedb.org/skill.md) installs `pygoose` or the `goose` CLI, saves the skill locally on request, and covers machine-readable `--format jsonl` and detached job workflows.
:::

## 1. Query five regions in Python

Use Python 3.10+ on a [supported platform](./installation.md). The wheel includes the engine. Pass `--pre` while `v1.0` is in release candidate. Skip the first two lines if you already have a virtual environment.

```sh
python3 -m venv .venv
. .venv/bin/activate
python3 -m pip install --pre pygoose
```

```python
import pygoose

query = "SELECT r_name FROM sample.tpch.region ORDER BY r_name"
pygoose.sql(query).show()
```

Expect five rows, from `AFRICA` to `MIDDLE EAST`. This query runs in the current Python process.

### Read and write Parquet and Iceberg

Run the following script in the same directory. It writes sample orders to disk and queries both a Parquet file and an Iceberg v3 table.

```python
import pygoose

# 1. Run TPC-H Q6 on the sample catalog
pygoose.sql("CALL sample_query('tpch', 6)").show()

with pygoose.connect() as db:
    # Query built-in market trades joined with instruments (zero files on disk)
    db.sql(
        """
        SELECT i.symbol, t.side, COUNT(*) AS fills
        FROM sample.market.trades AS t
        JOIN sample.market.instruments AS i USING (instrument_id)
        GROUP BY 1, 2
        ORDER BY fills DESC, i.symbol
        LIMIT 5
        """
    ).show()

    # 2. Export sample orders to local Parquet and query the file directly
    db.sql("COPY (SELECT * FROM sample.tpch.orders) TO './orders.parquet'")
    db.sql(
        """
        SELECT o_orderstatus, COUNT(*) AS orders, SUM(o_totalprice) AS revenue
        FROM './orders.parquet'
        GROUP BY 1
        ORDER BY 1
        """
    ).show()

    # 3. Create a local Apache Iceberg v3 table and scan it
    db.sql(
        """
        CREATE TABLE orders_iceberg
        USING iceberg LOCATION './orders_iceberg'
        AS SELECT * FROM './orders.parquet'
        """
    )
    db.sql(
        """
        SELECT o_orderpriority, COUNT(*) AS orders
        FROM read_iceberg('./orders_iceberg')
        GROUP BY 1
        ORDER BY 1
        """
    ).show()

    # 4. Or chain queries lazily with the zero-dependency Relation builder
    (
        db.read("./orders.parquet")
        .filter("o_orderstatus = $status", params={"status": "F"})
        .group_by("o_orderpriority")
        .agg(orders="COUNT(*)", revenue="SUM(o_totalprice)")
        .order_by("revenue DESC")
        .show()
    )
```

### Export to PyArrow and Polars

`QueryResult` implements the Apache Arrow PyCapsule C Stream protocol (`__arrow_c_stream__`). Install both `pyarrow` and `polars` to run this example.

```python
import pygoose

arrow_table = pygoose.sql(
    "SELECT l_returnflag, COUNT(*) AS items FROM sample.tpch.lineitem GROUP BY 1 ORDER BY 1"
).to_arrow()
print(arrow_table)

polars_df = pygoose.sql(
    "SELECT instrument_id, symbol, venue FROM sample.market.instruments LIMIT 5"
).to_polars()
print(polars_df)
```

## 2. `goose` CLI Workflow

Install the prebuilt binary on Linux (`x86_64`/`aarch64`, `glibc >= 2.28` or static `musl`) or macOS Apple Silicon with one command (pass `--pre` for `v1.0` release candidates; on Windows x64 download `goose-<tag>-x86_64-pc-windows-msvc.zip` from GitHub Releases, or build from source with Rust `1.98.0+`, see [Installation & Platforms](./installation.md)):

```sh
curl -fsSL https://goosedb.org/install.sh | sh -s -- --pre
```

Then run the same Parquet and Iceberg workflow from a fresh directory:

```sh
mkdir goose-demo && cd goose-demo

# 1. Query built-in sample catalogs and auto-sniffed CSV on stdin (`_` or `stdin`)
goose -c "CALL sample_query('tpch', 6)"
printf 'id,amount\n1,125\n2,340\n' | goose -c "SELECT id, amount FROM _ WHERE amount > 200" --format jsonl

# 2. Materialize, summarize, convert with `-o`, and query a local Parquet file
goose -c "SELECT * FROM sample.tpch.orders" -o ./orders.parquet
goose -c "SUMMARIZE './orders.parquet'"
goose -c "SELECT o_orderstatus, COUNT(*) AS orders FROM './orders.parquet' GROUP BY o_orderstatus ORDER BY o_orderstatus"
goose -c "SELECT * FROM './orders.parquet' WHERE o_totalprice > 250000 LIMIT 20" -o ./orders_top.jsonl

# 3. Materialize and query a local Apache Iceberg v3 table
goose -c "CREATE TABLE cli_orders USING iceberg LOCATION './cli_orders_iceberg' AS SELECT * FROM './orders.parquet'"
goose -c "SELECT o_orderpriority, COUNT(*) AS orders FROM read_iceberg('./cli_orders_iceberg') GROUP BY 1 ORDER BY 1"
```

Unquoted names (`FROM orders`) resolve mounted catalog tables; wrap file paths or globs in single quotes (`'./orders.parquet'`) or call `read_parquet` and `read_iceberg`. When `stdout` is piped or redirected without an explicit `--format`, `goose` emits headerless, borderless pure TSV so `n=$(goose -c "SELECT COUNT(*) FROM './orders.parquet'")`, `| awk`, and `| cut` work cleanly.

Start the interactive inline REPL with `goose` (or launch the local Web Console on a file with `goose ui ./orders.parquet`):

```sql
local ❯ SHOW TABLES FROM sample.tpch
local ❯ CALL sample_query('tpch', 6);
local ❯ .quit
```

## 3. Connect to a local cluster

To try remote execution with just two processes, follow [From local to cluster](./local-to-cluster.md). To start a coordinator with two workers, return to the repository root on a machine with Docker Compose.

```sh
# Pull published GHCR image (pin GOOSE_VERSION to a release tag such as v1.0.0-rc1)
GOOSE_VERSION=v1.0.0-rc1 docker compose -f deploy/compose.yaml up -d --wait

# Or build from your local checkout
docker compose -f deploy/compose.yaml -f deploy/compose.local.yaml up --build -d --wait
```

Open `http://127.0.0.1:8080` or connect with either client below. Replace the development token if you set `GOOSE_CLIENT_TOKEN`. The cluster reads its own samples. Files from the earlier steps stay on the client.

```python
import pygoose

with pygoose.connect("http://127.0.0.1:8080", token="goose-dev-token") as cluster:
    cluster.sql("CALL sample_query('tpch', 6)").show()
```

```sh
goose -C http://127.0.0.1:8080 --token goose-dev-token -c "CALL sample_query('tpch', 6)"
```

The coordinator may handle a small query itself. Compose starts a static pool of two workers up front. [Check whether a query used both](./cluster/operations-runbook.md), or resize the pool and configure worker routing in [Coordinator & Workers](./cluster/coordinator-and-workers.md).

Stop the cluster from the repository root when finished.

```sh
docker compose -f deploy/compose.yaml down
```

## Next Steps

- [Installation & Platforms](./installation.md) — Pre-release wheel matrix, source builds, C11 headers, and SDK setup.
- [Parquet, Iceberg & Cloud Storage](./data-sources.md) — Query S3, R2, GCS, Azure, OSS, and Iceberg REST catalogs with scoped `Goosefile` credentials.
- [CLI & Interactive REPL](./cli-and-repl.md) — Subcommands, dot-commands, output modes, and background jobs.
- [Python (`pygoose`)](./embed/python.md) · [Coordinator & Workers](./cluster/coordinator-and-workers.md)
