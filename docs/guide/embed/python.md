---
title: Python (pygoose)
description: Query local data in Python, use Arrow streams with dataframes and submit jobs to a remote coordinator.
---

# Python (`pygoose`)

Use `pygoose` with Python 3.10+ to query files in your process or connect to a coordinator over HTTP. The client requires no third-party Python packages.

## Installation

Install the prebuilt wheel from PyPI (bundles `libgoose_dataframe` on Linux `x86_64`/`aarch64` with `glibc >= 2.28`, macOS `14+` Apple silicon, and Windows `x86_64` `win_amd64`). Pass `--pre` while `v1.0` is in release candidate (or `uv pip install --prerelease=allow pygoose`):

```sh
python3 -m pip install --pre pygoose
```

For source builds, custom `GOOSE_LIB_PATH` overrides, or remote-only environments (`GOOSE_NO_BUNDLE_LIB=1`), see [Installation & Platforms](../installation.md).

For named compute connections and job recovery, [build from the same checkout as the coordinator](../local-to-cluster.md).

## In-Process Queries, `Goosefile.toml` & Forked Sessions

Open an in-memory `Session` with a `Goosefile.toml` path, inline TOML text, or a Python `dict`. Call `.fork(...)` (alias `.session(...)`) to create isolated child sessions that share the underlying object cache and scheduler while keeping their own workspace overlays, temp tables, memory limits, and tenant labels.

Passing a file path to `connect` or `apply_workspace` resolves local mounts and credential files relative to the `Goosefile.toml` directory. Inline text uses the working directory. A file follows the [workspace declaration rules](../../reference/workspace-dsl.md) even when applied to an open session.

```python
import pygoose

# One-shot in-memory SQL
pygoose.sql("CALL sample_query('tpch', 6)").show()

with pygoose.connect(
    workspace={"defaults": {"catalog": "sample.tpch"}},
    memory_limit_bytes=512 * 1024 * 1024,
    num_threads=4,
    scratch_dir="./goose-py",
    tenant_id="analytics",
) as db:
    # Note: db.apply_workspace(...) replaces the session workspace rather than merging,
    # so include every catalog/default you need when calling it later.
    res = db.sql(
        """
        SELECT o_orderpriority, COUNT(*) AS orders, SUM(o_totalprice) AS revenue
        FROM orders
        WHERE o_orderstatus = $status
        GROUP BY 1
        ORDER BY 1
        """,
        params={"status": "F"},
        timeout=30,
    )
    print(res.columns)  # tuple of column names
    print(res.to_pylist())

    # Fork a read-only child session sharing db's object cache and thread pool
    with db.fork(read_only=True, tenant_id="dashboard") as reader:
        trades = reader.sql("SELECT * FROM sample.market.trades LIMIT 5").fetchall()
```

- **Zero disk writes by default**: Omitting `scratch_dir` keeps all execution in memory. Setting `scratch_dir` isolates `<scratch_dir>/spill` and `<scratch_dir>/cache` for that connection.
- **Parameter & DB-API 2.0 support**: Parameter mappings and positional sequences accept numbers, strings, `bytes`, `Decimal`, `date`, `datetime`, `UUID`, and lists. Client-side parameter validation on `Session.sql`, `Session.submit`, and `Relation` raises `TypeError`, `ValueError`, or `OverflowError`, whereas PEP 249 cursors (`db.cursor()`) map parameter binding and range errors to `pygoose.dbapi.ProgrammingError` and `pygoose.dbapi.DataError`; engine, closed-handle, and coordinator errors raise `pygoose.GooseError` (a `pygoose.dbapi.DatabaseError` and `RuntimeError` subclass).
- **Thread-safe control**: Another thread can poll `db.progress()` or call `db.cancel()` while a query is running.

## Lazy `Relation` Builder

Build immutable relational pipelines in pure Python without writing raw string interpolation. `Relation` builders (`db.table`, `db.read`, `db.relation`, plus module-level `pygoose.table` and `pygoose.read`) compile to parameterized GooseDB SQL across embedded, remote HTTP, and Flock `Session` connections:

```python
import pygoose

with pygoose.connect() as db:
    orders = (
        db.table("sample.tpch.orders")
        .filter("o_orderstatus = $status", params={"status": "F"})
        .with_columns(order_year="EXTRACT(YEAR FROM o_orderdate)")
    )
    customers = (
        db.table("sample.tpch.customer")
        .filter("c_mktsegment = $status", params={"status": "BUILDING"})
        .select("c_custkey", "c_mktsegment")
    )

    # Joins hoist inputs into CTEs and rename colliding `$status` parameters automatically
    summary = (
        orders.join(customers, left_on="o_custkey", right_on="c_custkey", how="inner")
        .group_by("order_year", "o_orderpriority")
        .agg(orders="COUNT(*)", revenue="SUM(o_totalprice)")
        .order_by("revenue DESC")
        .limit(5)
    )
    print(summary.sql())
    summary.show()
    summary.write("./top_building_orders.parquet")
```

- **Unified file reads and writes**: `pygoose.read(source, *, format=None, **options)` and `db.read(...)` infer format from path extensions (including `.gz` / `.zst`) or accept an explicit `format="parquet"|"csv"|"tsv"|"json"|"jsonl"|"goose"`. `Relation.write(target, *, format=None, overwrite=True, **options)` writes Parquet, CSV, JSONL, or `.goose` files directly via `COPY`.
- **Zero-copy Arrow export**: `Relation` implements `__arrow_c_stream__` (`pyarrow.RecordBatchReader.from_stream(summary).read_all()`, `summary.to_polars()`, `db.register("cached", summary)`), `.to_arrow()`, `.to_polars()`, `.to_pandas()`, `.summarize()`, and `.explain()`.

## Run local and remote queries in one connection

For a complete example with two local processes, follow [From local to cluster](../local-to-cluster.md). These features use the current checkout of the bindings, native library and coordinator.

For a shared cluster, replace the example URL with your own HTTPS endpoint and set `SG_TOKEN`. The coordinator needs a `prod` catalog. Use `[catalogs.prod]\ntype="sample"\ndataset="tpch"` on the server for the example counts. The inline client workspace below can also live in a [Goosefile](../../reference/workspace-dsl.md).

```python
import os
import pygoose

def connect():
    endpoint = "https://sg.example.com"
    sg = pygoose.connect(endpoint, token=os.environ["SG_TOKEN"])
    return pygoose.connect(
        workspace=f'[catalogs.prod]\ntype="remote"\nendpoint="{endpoint}"',
        compute={endpoint: sg},
    )

with connect() as db:
    print(db.sql("SELECT 1").fetchone())
    job = db.submit("SELECT r_regionkey AS k FROM prod.region ORDER BY k")
    reference = job.reference

with connect() as db:
    job = db.resume("https://sg.example.com", **reference)
    db.register("page", job.preview(2, offset=1))
    print(db.sql("SELECT sum(k) FROM page").fetchone())     # (3,)
    print(job.sql("SELECT count(*) FROM prior").fetchone())  # (5,)
```

Use `sql()` for streaming and `submit()` for retained results. A reference contains only the job and coordinator IDs. Resuming requires access to the original coordinator and an unexpired result. Follow-up queries read the result as `prior` and obey the server's input row and byte limits.

## Arrow, Polars and pandas interoperability

Install `pyarrow` and `polars` to run this example. `QueryResult` implements `__arrow_c_stream__` and built-in `.to_arrow()`, `.to_polars()`, and `.to_pandas()` exporters. On embedded sessions, `db.register(name, obj)` imports Arrow tables, RecordBatch readers, Polars DataFrames/LazyFrames, and pandas DataFrames in-process without intermediate serialization (on remote HTTP sessions, `db.register(name, source)` streams local file paths directly without `pyarrow`, while uploading frames or Arrow producers requires `pyarrow` and serializes batches over Arrow IPC):

```python
import polars as pl
import pyarrow as pa
import pygoose

events = pa.table({"id": [1, 2, 3], "amount": [12.5, 40.0, 7.25]})
rates = pl.DataFrame({"id": [1, 2, 3], "multiplier": [2, 1, 4]})

with pygoose.connect(read_only=True) as db:
    # Explicit registration persists across queries in the session
    db.register("events", events)

    # Local queries also resolve in-scope Python DataFrames (like `rates`) by name
    enriched = db.sql(
        """
        SELECT e.id, e.amount * r.multiplier AS total
        FROM events AS e
        JOIN rates AS r USING (id)
        ORDER BY e.id
        """
    ).to_polars()
    print(enriched)
```

`to_pandas()` uses nullable integer dtypes for integer columns with missing values. This preserves integers above 2⁵³ and represents missing values with `pd.NA`. Keyword arguments pass through to PyArrow. Supply `types_mapper` to override the default mapping.

`to_pylist()` and `to_pydict()` consume the remaining rows after a partial fetch. They reserve all original names before suffixing duplicates, so columns named `x, x, x_2` produce keys `x, x_3, x_2`.

Remote sessions bind finite Python floats as `DOUBLE`. When a remote job fails, waiting or reading its result raises `GooseError` with the job ID in `job_id`. Inspect `code` for the reported error code and `category` for the embedded session's error category when available.

Preview methods (`show()`, `format_table()`, and Jupyter HTML previews) retain displayed batches so you can still call `fetchall()`, `to_arrow()`, or `to_polars()` afterward. Once a result stream is consumed, run a new query to produce a fresh stream.

## Remote Coordinator, Execution Modes & `Job` Diagnostics

Pass an `http://` or `https://` URL to `pygoose.connect(...)` to execute the exact same SQL on a `goose serve` cluster and stream results back as Arrow IPC without requiring `libgoose_dataframe`:

```python
import os
import pygoose

with pygoose.connect(
    "https://goose.example.com",
    token=os.environ["GOOSE_TOKEN"],
    workspace={"defaults": {"catalog": "sample.tpch"}},
    timeout=30,
) as cluster:
    job = cluster.submit(
        "SELECT o_orderstatus, COUNT(*) AS n FROM orders GROUP BY 1",
        stage_execution_mode="interactive",
    )
    job.wait(timeout=15)
    print(
        f"state={job.state} mode={job.stage_execution_mode} "
        f"queue_ms={job.queue_ms} wall_ms={job.wall_ms} "
        f"elapsed_ms={job.elapsed_ms} bytes_scanned={job.bytes_scanned}"
    )
    job.result().show()
```

- **Per-query execution mode**: Pass `stage_execution_mode="auto"`, `"interactive"` (low-latency pipelined execution), or `"batch"` (materialized stage boundaries with stage-level fault replay) on `cluster.sql(...)` or `cluster.submit(...)`.
- **Remote `Job` telemetry & notebooks**: Displaying a remote `Job` in a Jupyter notebook renders an HTML summary table of its live state and timings. After `job.wait()`, inspect `job.elapsed_ms`, `job.queue_ms`, `job.wall_ms`, `job.bytes_scanned`, and `job.profile` (the JSON operator profile tree).
- **Interrupt propagation**: Pressing `Ctrl-C` (`KeyboardInterrupt`) during `sql()`, `job.wait()`, or `job.result()` sends a synchronous best-effort `DELETE /api/v1/jobs/{id}` request before re-raising, which can briefly delay interrupt delivery and does not guarantee server-side cancellation.

## Complete API Reference

See [Python API (`pygoose`)](../../reference/clients/python.md) for the complete specification of `connect`, `Session`, `Relation` (`table`, `read`, `write`), `Flock`, `Job`, `QueryResult`, `GooseError`, and `pygoose.dbapi`.
