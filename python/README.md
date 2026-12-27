# pygoose Python Bindings

Run SQL in Python 3.10+ or send it to a GooseDB coordinator. `pygoose` has no third-party Python runtime dependencies.

## Installation

Install the platform wheel and query the built-in sample. Linux `manylinux_2_28`, macOS 14+ Apple silicon, and Windows x64 (`win_amd64`) wheels bundle the native library. Pass `--pre` while `v1.0` is in release candidate (or `uv pip install --prerelease=allow pygoose`).

If you already have a virtual environment active, skip the first two lines.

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

You should see five regions. No server, data files or optional packages are needed.

### Build from a checkout

Use a virtual environment and run these commands from the repository root. For a downloaded wheel, pass its path to `python3 -m pip install`.

```sh
cargo build --release --locked -p goose-dataframe
python3 -m pip install -e ./python
```

For a remote-only installation from source, run `GOOSE_NO_BUNDLE_LIB=1 python3 -m pip install ./python`. Direct HTTP connections use the Python standard library. Embedded connections need the native library.

The library lookup order is `GOOSE_LIB_PATH` → bundled `pygoose/_lib/libgoose_dataframe.{dylib,so,dll}` → `target/release/` → `target/debug/`.

## Lazy Relation Builder

Build composable queries in pure Python without third-party dependencies. `Relation` transforms (`select`, `filter`/`where`, `with_columns`, `drop`, `rename`, `group_by(...).agg(...)`, `join`, `order_by`, `distinct`, `limit`, `summarize`) are immutable and execute only when an action (`show`, `fetchall`, `to_pylist`, `to_arrow`, `to_polars`, `to_pandas`, `__arrow_c_stream__`) or writer (`write_parquet`, `write_csv`, `write_jsonl`, `write_goose`) is called:

```python
import pygoose

top_priorities = (
    pygoose.table("sample.tpch.orders")
    .filter("o_orderstatus = $status", params={"status": "F"})
    .with_columns(order_year="EXTRACT(YEAR FROM o_orderdate)")
    .group_by("o_orderpriority")
    .agg(orders="COUNT(*)", revenue="SUM(o_totalprice)")
    .order_by("revenue DESC")
    .limit(5)
)
print(top_priorities.sql())
top_priorities.show()
```

File readers (`pygoose.read_parquet`, `read_csv`, `read_tsv`, `read_json`, `read_goose`) and connection-scoped builders (`db.table`, `db.relation`, `db.read_*`) work across embedded `Database`, `Session`, `RemoteSession`, and `FlockSession` handles. Joins hoist inputs into CTEs and rename colliding `$param` placeholders automatically.

## SQLAlchemy 2

Install `pygoose[sqlalchemy]`. Each statement commits independently, so rollback cannot undo writes.

    from sqlalchemy import create_engine, text

    engine = create_engine("goosedb:///:memory:")
    with engine.connect() as conn:
        print(conn.execute(text("SELECT :n + 1"), {"n": 41}).scalar_one())
    engine.dispose()

Use `goosedb:///path/to/Goosefile.toml` for a relative workspace or four slashes for an absolute path. Mounted schemas appear as `catalog.schema`.

A host selects HTTP (`goosedb://db:8080/` or `goosedb+http://db:8080/`). For authenticated connections use `goosedb+https://db:8443/` and pass `connect_args={"token": provider}` with a callable returning the credential. A token query parameter is also accepted. Keep the original URL private because URL parsers can print query values before the dialect runs.

## Join a shared Flock

A Flock is a managed compute pool (hosted by an operator or started locally with a matching `goose` CLI / `GOOSE_BIN`). Clients join a Flock with `pygoose.connect(flock=...)` and leave when done without owning the pool's lifecycle.

```python
import pygoose
from pygoose import compute

print(compute.profiles())  # Recommended physical profiles for this host
# Operator / pool owner manages the Flock lifecycle (scales on demand, suspends on idle)
with pygoose.Flock("analytics", threads=2, memory_limit="2GiB") as pool:
    # Any Goose session can join, run queries, and leave while the Flock stays alive
    with pygoose.connect(flock="analytics") as db:
        job = db.submit("SELECT sum(x) FROM range(0, 10) t(x)")
        print(job.preview(limit=5).fetchall())  # [(45,)]
        print(pool.describe())
```

`threads` and `memory_limit` (or an optional recommended `profile` such as `"dev"` / `"small"`) set physical per-node limits; `workers` (default `0`) sets the static worker count and `idle_secs` sets the idle shutdown timeout. Clients never pass sizing options and can also join a CLI-managed Flock directly via `pygoose.connect(flock="analytics")`. Use `job.to_local(local_db, "summary", max_bytes=...)` to explicitly materialize a bounded remote result into an embedded `Database` for local joins.

## Local Database, `Goosefile` & Sessions

```python
import pygoose
print(pygoose.version())
q6 = pygoose.sql("CALL sample_query('tpch', 6)").to_pylist()
with pygoose.connect(":memory:", workspace='[defaults]\ncatalog = "sample.tpch"', memory_limit_bytes=256 * 1024 * 1024,
                   num_threads=4, scratch_dir="/tmp/goose-cache", read_only=False,
                   tenant_id="analytics") as db:
    res = db.sql(
        "SELECT CAST($tag AS UINT8) AS tag, $payload AS payload, PARSE_JSON('{\"ok\":true}') AS meta",
        params={"tag": 42, "payload": b"\xde\xad\xbe\xef"},
    )
    print(res.schema, res.to_pylist(), db.progress())
    with db.session(read_only=True, tenant_id="readers") as s:
        trades = s.sql("SELECT * FROM sample.market.trades LIMIT $n", params={"n": 5}).to_pylist()
```

- `params` binds mapping (`$name`) or positional (`$1`, `$2`, ...) parameters supporting `None`, `bool`, finite `int`/`float`, `bytes`, `Decimal`, `date`, `datetime`, `UUID`, and `list`; `sql(...)` runs semicolon-separated SQL scripts in order and returns the last statement's result (`RemoteSession` also exposes `.mount()` / `.unmount()`).
- `workspace` accepts a `Goosefile` path or inline TOML, JSON or YAML; `scratch_dir` isolates spill and disk cache per `connect()` call; `.tenant_id` (`1..=128` ASCII `[A-Za-z0-9-_.:@/]`, default `"default"`) is immutable from SQL.
- `read_only=True` blocks writes (`CREATE TABLE`, `INSERT`, `COPY`, `DROP`, `CALL load_sample`) while permitting `import_arrow_stream` and `sample.*` reads.

## Results & Arrow / Polars Interop

`show(max_rows=20, *, file=None)`, `format_table(max_rows=20)`, and `_repr_html_()` retain their displayed preview batches so `.fetchone()`, `.fetchmany(n)`, `.fetchall()`, `.to_arrow()`, `.to_polars()`, `.to_pandas()`, `.to_pylist()`, and `.to_pydict()` still read the complete stream; `db.cursor()` provides PEP 249 `execute()` / `executemany()` / `fetchone()` / `fetchmany()` / `fetchall()` compatibility alongside DB-API 2.0 constants (`apilevel`, `threadsafety`, `paramstyle`) and exception hierarchy. Local reads can also resolve a Python dataframe variable by name for a single query.

```python
import polars as pl
import pyarrow as pa
import pygoose

with pygoose.connect(read_only=True) as db:
    db.register("events", pa.table({"id": pa.array([1, 2, 3], type=pa.uint64()), "raw": [b"\x01\x02", b"\xff", None]}))
    arrow_table = pa.table(db.sql("SELECT id, OCTET_LENGTH(raw) AS nbytes FROM events ORDER BY id"))
    db.register("metrics", pl.DataFrame({"k": [1, 2], "v": [10, 20]}))
    polars_df = pl.DataFrame(db.sql("SELECT k, v * 2 AS doubled FROM metrics ORDER BY k"))
```

Pass a Polars frame directly to `register()`. GooseDB accepts Arrow `Utf8View` columns and copies the imported data into session-owned vectors. For several queries over the same frame, register it once and reuse the table name. If only a few columns are needed, select those columns before registration to reduce the amount copied.

Inputs support Arrow streams (`__arrow_c_stream__`), Arrow arrays (`__arrow_c_array__`, including `pyarrow.RecordBatch`), `__dataframe__` interchange objects and `polars.LazyFrame`. Dictionary values, nested `Variant` values and UTC microsecond timestamps are supported. `QueryResult` exports an Arrow C stream.

## Remote Coordinator & Async Jobs

To start your own coordinator, [install or build the CLI](https://goosedb.org/guide/installation) separately and run `goose serve --http 127.0.0.1:8080` in another terminal. The following query runs on that coordinator and prints a count of five. Stop the server with Ctrl+C when finished.

```python
import pygoose

with pygoose.connect("http://127.0.0.1:8080") as db:
    job = db.submit("SELECT COUNT(*) AS regions FROM sample.tpch.region")
    print(job.wait(timeout=10).result().to_pydict())
```

Both embedded and remote sessions support background jobs, cursors and workspaces. Remote connections also accept `token`, `timeout`, `tls_ca_file` and `ssl_context`. For a shared coordinator, use HTTPS and supply credentials separately.

To keep local tables in Python and send reads of one catalog to a remote service, follow [From local to cluster](https://goosedb.org/guide/local-to-cluster). The walkthrough uses the current checkout for named compute connections and shows how to save a job reference, resume it and fetch a page. See the [Python guide](https://goosedb.org/guide/embed/python) for the full connection options.

## API Reference

Exports (`dir(pygoose) == sorted(pygoose.__all__)`): `Database`, `Flock`, `GooseError`, `QueryResult`, `Relation`, `RemoteSession`, `SchemaField`, `Session`, `connect`, `read_csv`, `read_goose`, `read_json`, `read_parquet`, `read_tsv`, `relation`, `sql`, `table`, `version`, plus DB-API 2.0 constants (`apilevel`, `threadsafety`, `paramstyle`) and exceptions (`Warning`, `Error`, `InterfaceError`, `DatabaseError`, `DataError`, `OperationalError`, `IntegrityError`, `InternalError`, `ProgrammingError`, `NotSupportedError`).

| Symbol | Contract |
| --- | --- |
| `pygoose.version()` / `pygoose.sql(sql, params=None)` | Linked library version / one-shot `:memory:` query |
| `pygoose.table(name)` / `relation(sql, params=None)` / `read_parquet` / `read_csv` / `read_tsv` / `read_json` / `read_goose` | Zero-dependency immutable lazy `Relation` builders (also available on `Database`, `Session`, `RemoteSession`, and `FlockSession`) |
| `pygoose.connect(uri=":memory:", ...)` / `Database` / `RemoteSession` | Open embedded database (`:memory:`, dir, `sample://`), HTTP(S) coordinator (`http(s)://...`), or Flock (`flock://<name>`); `.session(...)` for CoW sessions |
| `sql(sql, params=None)` / `submit(...)` / `cursor()` | Run SQL scripts (`QueryResult`), submit async job (`.job_id`, `.state`, `.progress()`, `.wait()`, `.result()`, `.cancel()`), or open DB-API `Cursor` (`execute`, `executemany`, `fetchone`, `fetchmany`, `fetchall`) |
| `apply_workspace(ws)` / `mount(...)` / `unmount(...)` / `cancel()` / `progress()` / `close()` | Update workspace or remote mounts, cancel lock-free, read progress (`phase`, `current_stage`, `total_stages`, `splits_done`, `splits_total`, `rows_scanned`, `bytes_scanned`, `spilled_bytes`), or close |
| `register(name, obj)` | Register Arrow stream/array, `Relation`, `LazyFrame`, or `__dataframe__` producer on `Database` or `Session` (`import_arrow_stream` is a deprecated alias) |
| `Relation` | `.select`, `.filter`/`.where`, `.with_columns`, `.drop`, `.rename`, `.group_by(...).agg(...)`, `.join`, `.order_by`, `.distinct`, `.limit`, `.summarize`/`.describe`, `.sql()`, `.explain()`, `.schema`, `.columns`, `.execute()`, `.show()`, `.__arrow_c_stream__()`, `.to_arrow()`, `.to_polars()`, `.to_pandas()`, `.write_parquet()`, `.write_csv()`, `.write_jsonl()`, `.write_goose()` |
| `QueryResult` | `.schema` (`SchemaField(name, format, nullable, metadata)`), `.columns`, `repr()`, `.format_table()`, `.show()`, `._repr_html_()`, `.__arrow_c_stream__()`, `.to_arrow()`, `.to_polars()`, `.to_pandas()`, `.fetchone()`, `.fetchmany()`, `.fetchall()`, `.to_pylist()`, `.to_pydict()` |
| `GooseError` | `DatabaseError` / `RuntimeError` subclass raised on engine, stream, closed-handle, HTTP (`status`, `code`, `retryable`), or library errors |

Closing an embedded session cancels its most recent query, including a result still
being streamed. Consume that result before leaving the session context. Earlier
streams and independent sessions keep their own query handles. A one-shot
`pygoose.sql()` result remains readable after the call returns.

## Testing & License

```sh
python3 -m unittest discover -s python/tests
uv run --with pyarrow --with polars python -m unittest discover -s python/tests
```

Licensed under the [Apache License, Version 2.0](https://github.com/GeeseLabs/GooseDB/blob/main/LICENSE).
