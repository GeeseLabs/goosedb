<h1 align="center">
  <a href="https://goosedb.org/">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="docs/public/brand/goosedb-lockup-dark.svg">
      <img src="docs/public/lockup-horizontal.svg" alt="GooseDB" width="380">
    </picture>
  </a>
</h1>

<p align="center">
  <strong>GooseDB by GeeseLabs — One engine to run them all, from a single goose to a flock.</strong>
</p>

<p align="center">
  <a href="https://github.com/GeeseLabs/GooseDB/actions/workflows/ci.yml"><img src="https://github.com/GeeseLabs/GooseDB/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI on main"></a>
  <a href="https://pypi.org/project/pygoose/"><img src="https://img.shields.io/pypi/v/pygoose?color=ff5c00" alt="pygoose on PyPI"></a>
  <a href="#build-from-source--ecosystem"><img src="https://img.shields.io/badge/Rust-1.98%2B-334155" alt="Rust 1.98 or newer"></a>
  <a href="LICENSE"><img src="https://img.shields.io/github/license/GeeseLabs/GooseDB" alt="Apache License 2.0"></a>
</p>

<p align="center">
  <a href="https://goosedb.org/guide/quickstart">Quickstart</a> ·
  <a href="https://goosedb.org/guide/">Guides</a> ·
  <a href="https://goosedb.org/reference/">SQL &amp; API Reference</a> ·
  <a href="https://goosedb.org/reference/stability">v1.0 Stability</a> ·
  <a href="https://goosedb.org/benchmarks/">Benchmarks</a> ·
  <a href="https://goosedb.org/blog/">Blog</a> ·
  <a href="https://goosedb.org/zh/">中文文档</a>
</p>

<p align="center">
  <img src="docs/public/brand/flock-muscle-crew.png" alt="GooseDB Flock Crew — Fast Analytical SQL Engine for Open Data" width="760">
</p>

> [!NOTE]
> **v1.0 Release Candidate — Interface Stability Contract Active**
> GooseDB follows the [v1.0 Stability Policy](docs/reference/stability.md) across analytical SQL, the CLI, HTTP `/api/v1/*`, `Goosefile.toml`, the `.goose` v1.0 file format, C11 ABI, and `pygoose`. Review the [Operations Runbook](docs/guide/cluster/operations-runbook.md) before production rollout.

**GooseDB by GeeseLabs** is an open-source analytical SQL engine written in Rust. Query Parquet, Apache Iceberg, JSONL, and CSV from a single binary or embedded inside Python, C11, or Rust — or run the exact same SQL across a stateless static worker pool (a Flock).

## 30-Second Local Experience

### Single Binary CLI & Embedded Console

Install `goose` on Linux (`x86_64`/`aarch64`, `glibc >= 2.28` or static `musl`) or macOS Apple Silicon (pass `--pre` for `v1.0` release candidates), download the Windows x64 zip (`goose-<tag>-x86_64-pc-windows-msvc.zip`) from [GitHub Releases](https://github.com/GeeseLabs/GooseDB/releases), or build locally (`cargo build --locked --release -p goose-cli`), then query Parquet, CSV, JSONL, and Apache Iceberg with zero server setup:

```sh
# Install the latest release candidate (omit `--pre` once v1.0.0 stable ships)
curl -fsSL https://goosedb.org/install.sh | sh -s -- --pre

# Materialize sample orders, then query or convert directly with `-c` and `-o`
goose -c "SELECT * FROM sample.tpch.orders" -o ./orders.parquet
goose -c "SELECT o_orderkey, o_orderstatus, o_totalprice
          FROM './orders.parquet'
          WHERE o_totalprice > 250000
          ORDER BY o_totalprice DESC LIMIT 5"

# Auto-sniff piped JSONL, CSV, TSV, Parquet, or .goose on stdin as `_` (or `stdin`),
# and emit headerless, borderless pure TSV when piped to other Unix tools
printf '{"svc":"api","ms":45}\n{"svc":"auth","ms":12}\n' \
  | goose -c "SELECT svc, ms FROM _ WHERE ms > 20"

# Standard analytical SQL directly over local files, globs, or object storage
goose -c "SELECT o_orderstatus,
                 COUNT(*) AS orders,
                 COUNT(DISTINCT o_custkey) AS customers,
                 SUM(o_totalprice) AS revenue
          FROM './orders.parquet'
          WHERE o_orderdate >= DATE '1995-01-01'
          GROUP BY o_orderstatus
          ORDER BY revenue DESC"

# Schema & distribution summaries, format conversion, and Unix diff
goose -c "SUMMARIZE './orders.parquet'"
goose -c "SELECT * FROM './orders.parquet' WHERE o_orderstatus = 'F' LIMIT 100" -o ./orders_sample.jsonl
diff <(goose -c "SELECT o_orderkey, o_totalprice FROM './orders.parquet' ORDER BY 1") \
     <(goose -c "SELECT o_orderkey, o_totalprice FROM './orders.parquet' ORDER BY 1")

# Apache Iceberg v3 tables with row-level DML and zero-copy CLONE
goose -c "CREATE TABLE orders_ice USING iceberg LOCATION './ice' AS SELECT * FROM './orders.parquet';
          DELETE FROM orders_ice WHERE o_orderstatus = 'P';
          CREATE TABLE orders_clone CLONE orders_ice LOCATION './ice_clone';
          SELECT COUNT(*) FROM orders_clone"

# Interactive inline TUI REPL, local Web Console, MCP server, and HTTP coordinator
goose                                                       # inline TUI REPL (native scrollback, Ctrl+O inspector)
goose ui ./orders.parquet                                   # local loopback Web Console focused on orders.parquet
goose mcp --max-scan-bytes 64MiB                            # stdio MCP 2025-03-26 server for AI clients
goose serve --http 127.0.0.1:8080                           # HTTP API + embedded Web Console
```

Or embed directly in Python (zero third-party Python dependencies, lazy `Relation` builder, and zero-copy Arrow export to PyArrow / Polars; pass `--pre` while `v1.0` is in release candidate):

```sh
python -m pip install --pre pygoose
```

```python
import pygoose

# Analytical SQL or zero-dependency lazy Relation builder
pygoose.sql("""
    SELECT side, COUNT(*) AS trades
    FROM sample.market.trades
    GROUP BY side
    ORDER BY side
""").show()

rel = (
    pygoose.read("./orders.parquet")
    .filter("o_orderstatus = $status", params={"status": "F"})
    .group_by("o_orderpriority")
    .agg(orders="COUNT(*)", revenue="SUM(o_totalprice)")
    .order_by("revenue DESC")
)
rel.show()
# reader = pyarrow.RecordBatchReader.from_stream(rel)
# frame  = rel.to_polars()
```

Or try the live read-only serverless endpoint with zero installation:

```sh
curl -sS -X POST -H "Content-Type: application/json" \
  -d '{"sql":"SELECT l_returnflag, COUNT(*) AS n FROM sample.tpch.lineitem GROUP BY 1 ORDER BY 1","wait_ms":15000}' \
  https://play.goosedb.org/api/v1/query
```

## Benchmarks

All results below are 100% cold-cache (`posix_fadvise(DONTNEED)` + `mincore()`), verified row for row on AWS Graviton4 (`i8g`) instances.

| Workload | Setup | GooseDB | Highlights |
| --- | --- | ---: | --- |
| **SF100 (100 GB, 121 queries)** | `1 × i8g.4xlarge` (16 cores, local NVMe) | **93.8 s** | 121/121 verified, 0 spill ([Part 1](https://goosedb.org/blog/2026/single-node-performance)) |
| **SF1000 (1 TB, 121 queries)** | `1 × i8g.8xlarge` (32 cores, local NVMe) | **449.8 s** | 121/121 verified, TPC-H 22/22 complete, bounded peak RSS ([Part 2](https://goosedb.org/blog/2026/scaling-to-one-terabyte)) |
| **SF1000 (1 TB, TPC-H 22)** | `16 × i8g.2xlarge` (128 cores, cold S3 Standard) | **246.0 s** | 4 min 06 s, 0 spill, Q01 5.85 s (1.03B rows/s), ~$0.21 Spot compute ([Part 2](https://goosedb.org/blog/2026/scaling-to-one-terabyte)) |

Explore per-query charts and reproduction harnesses at [goosedb.org/benchmarks](https://goosedb.org/benchmarks/).

## Why GooseDB

- **One engine, zero client sizing.** Write SQL or `pygoose.Relation` chains once. Clients connect to an embedded session or a logical Flock (`--connect`, `pygoose.connect(...)`) without passing cluster shapes or node counts.
- **Analytical SQL, Unix-first CLI & built-in MCP.** Run standard analytical SQL (`QUALIFY`, `ASOF JOIN`, `PIVOT`/`UNPIVOT`, `GROUP BY ALL`, recursive CTEs, `DESCRIBE`/`SUMMARIZE`, and `system.*` catalog views), compose pure-TSV shell pipelines and `-o` exports from the root `goose` command, inspect results interactively in the inline TUI REPL (`Ctrl+O`) or `goose ui [PATH]`, or expose bounded catalog and SQL tools to AI agents with `goose mcp`.
- **Open formats & Iceberg v2/v3 DML.** Read and write Parquet, Apache Iceberg (v1–v3 read, v2–v3 write), JSONL, Avro (read), and CSV/TSV on local NVMe or object storage (`s3://`, `gs://`, `az://`), with row-level `INSERT`, `UPDATE`, `DELETE`, `MERGE`, `OPTIMIZE`, zero-copy `CLONE`, `AT (...)` time travel, `iceberg_*` metadata/diff functions, and catalog-free `iceberg` warehouses.
- **Stateless, topology-aware execution.** One lightweight zero-external-database coordinator schedules queries across a static worker pool with credit-based backpressure and automatic Direct TCP or object-storage shuffle.
- **Hard resource & security boundaries.** Enforce per-query memory limits, scan budgets, deadlines, deterministic disk spill to `--scratch-dir`, `Goosefile` scoped credentials (`internal = true` operator secrets), and RBAC/OIDC auth.
- **Built-in Console & offline profiling.** `goose serve` embeds an air-gapped 4-tab Web Console (`SQL`, `Jobs`, `Cluster`, `Profile`), and `goose --perf` / `--perf-out` exports self-contained JSON, `.gprof.jsonl`, HTML, and SVG operator profiles.

See the [v1.0 Stability & Interface Contracts](docs/reference/stability.md) for Tier 1 SemVer guarantees across CLI, HTTP `/api/v1/*`, `Goosefile`, C11 ABI, and `pygoose`.

## From Single Goose to a Flock

Start a coordinator and attach workers on one host or across machines — clients use the exact same CLI and Python APIs:

```sh
# Coordinator + stateless worker pool
goose serve --http 127.0.0.1:8080
goose worker --join http://127.0.0.1:8080

# Or bring up a 1-coordinator + 2-worker Docker Compose cluster with Web Console
GOOSE_VERSION=v1.0.0-rc1 docker compose -f deploy/compose.yaml up -d --wait
# (Or build locally: docker compose -f deploy/compose.yaml -f deploy/compose.local.yaml up --build -d --wait)
```

Submit interactive or detached jobs from the CLI or Python (the Docker Compose stack enables client auth with default token `goose-dev-token`, whereas standalone loopback `goose serve` runs unauthenticated):

```sh
export GOOSE_CONNECT=http://127.0.0.1:8080
# Required for the Docker Compose stack (omit for unauthenticated loopback `goose serve`):
export GOOSE_TOKEN="${GOOSE_CLIENT_TOKEN:-goose-dev-token}"
job_id=$(goose --detach -c "SELECT l_returnflag, COUNT(*) FROM sample.tpch.lineitem GROUP BY 1")
goose job result "$job_id" --format jsonl
goose flock status
goose flock workers
```

```python
import os
import pygoose

# Pass token= when connecting to the Compose cluster or any authenticated coordinator
with pygoose.connect(
    "http://127.0.0.1:8080",
    token=os.environ.get("GOOSE_TOKEN"),
) as db:
    db.sql("SHOW CATALOGS").show()

# Or manage a local shared Flock (requires the `goose` CLI binary on PATH or GOOSE_BIN)
with pygoose.Flock("analytics", threads=4, memory_limit="4GiB"):
    with pygoose.connect(flock="analytics") as db:
        db.sql("SELECT COUNT(*) FROM sample.tpch.orders").show()
```

[From Local to Cluster](docs/guide/local-to-cluster.md) · [Coordinator & Workers](docs/guide/cluster/coordinator-and-workers.md) · [Security & Deployment](docs/guide/cluster/security-and-deployment.md) · [Operations Runbook](docs/guide/cluster/operations-runbook.md) · [Kubernetes](deploy/k8s/README.md)

## Workspaces (`Goosefile`) & Open Tables

Save the following workspace as `Goosefile.toml`. Auto-discovered project workspaces downgrade writable mounts (`read_only = false`) to read-only with a warning so read-only queries (`goose -c "SELECT 1"`) still run cleanly in the same directory; pass `-w Goosefile.toml` explicitly when you want writes enabled.

```toml
[defaults]
catalog = "lake"

[catalogs.raw]
uri = "./events"

[catalogs.lake]
type = "iceberg"
uri = "./warehouse"
read_only = false
```

Run `goose workspace check`, then start SQL with `-w Goosefile.toml` to enable writes (`goose -w Goosefile.toml`). To serve the same mounts, use `goose serve -w Goosefile.toml`.

```sql
CREATE TABLE lake.sales.clicks (id BIGINT, kind VARCHAR);
INSERT INTO lake.sales.clicks VALUES (1, 'click'), (2, 'view');
SELECT * FROM lake.sales.clicks;
```

Create a starter with `goose workspace init`. Check it with `goose workspace check` and inspect the resolved configuration with `goose workspace check --show`. [Goosefile](docs/reference/workspace-dsl.md)

## Profiling & Diagnostics

Inspect query plans with `EXPLAIN` / `EXPLAIN ANALYZE`, print terminal operator summaries with `--perf`, or export a self-contained JSON/HTML/SVG profile artifact with `--perf-out`:

```sh
goose --perf -c "CALL sample_query('tpch', 9)"
goose --perf-out report.html -c "CALL sample_query('tpch', 9)"
```

## Build From Source & Ecosystem

```sh
# Rust 1.98+
cargo build --locked --release -p goose-cli
export PATH="$PWD/target/release:$PATH"
cargo x bench --quick
```

- **Python**: `cargo build --release --locked -p goose-dataframe && pip install -e ./python` · [Python Package](python/README.md) · [Python Guide](docs/guide/embed/python.md)
- **C11 ABI & Rust**: [C Header](crates/goose-dataframe/include/goose.h) (`cargo build --locked --release -p goose-dataframe`) · [C ABI & Rust Guide](docs/guide/embed/c-abi-and-rust.md)
- **HTTP SDKs**: [TypeScript SDK](sdks/typescript/README.md) · [Go SDK](sdks/go/README.md) · [HTTP SDK Guide](docs/guide/embed/sdks.md)
- **Project**: [v1.0 Stability](docs/reference/stability.md) · [Documentation Site](docs/) · [Architecture](ARCHITECTURE.md) · [Contributing](CONTRIBUTING.md) · [Trademark Policy](TRADEMARK.md) · [Changelog](CHANGELOG.md) · [Apache-2.0](LICENSE)

## Trademark & Disambiguation

**GooseDB by GeeseLabs** (`https://goosedb.org`, `https://github.com/GeeseLabs/GooseDB`) is an independent open-source analytical SQL engine built from scratch in Rust by GeeseLabs. Source code is licensed under [Apache-2.0](LICENSE); see [TRADEMARK.md](TRADEMARK.md) for brand and trademark guidelines (Apache-2.0 Section 6).

GooseDB by GeeseLabs is **not affiliated with** ORASCOPE Co., Ltd. (Republic of Korea) or its commercial DuckDB-based products (`goosedb.ai` / `goosedb.net`, Korean Trademark Reg. No. `40-2508685`), nor with any other unrelated projects sharing a similar name.
