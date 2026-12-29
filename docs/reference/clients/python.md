---
title: Python (pygoose)
description: Complete Python API reference for pygoose — embedded, remote HTTP, and Flock Sessions, lazy Relation builder, QueryResult Arrow PyCapsule interop, Job handles, and PEP 249 pygoose.dbapi.
---

# Python (`pygoose`)

`pygoose` (`Python >= 3.10`, zero third-party runtime dependencies) embeds GooseDB in-process over the C11 Arrow C Stream ABI (`libgoose_dataframe`) and connects to remote `goose serve` HTTP coordinators and Flocks over Python's standard HTTP library. For installation and usage guides, see [Python (`pygoose`) Guide](../../guide/embed/python.md).

## Module Exports & Top-Level Functions

`pygoose.__all__` exports 12 symbols: `Flock`, `GooseError`, `Job`, `QueryResult`, `Relation`, `Session`, `connect`, `dbapi`, `read`, `sql`, `table`, and `version` (plus `pygoose.__version__`).

Engine, closed-handle, and coordinator errors raise `pygoose.GooseError`, a subclass of `pygoose.dbapi.DatabaseError` and `RuntimeError` exposing `.code`, `.category`, `.hint`, `.suggestions`, `.retryable`, `.next_action`, `.job_id`, and optional HTTP `.status` / `.reason`. Client-side parameter validation on `Session.sql`, `Session.submit`, and `Relation` raises `TypeError`, `ValueError`, or `OverflowError`, whereas `pygoose.dbapi.Cursor` maps parameter binding errors to PEP 249 `ProgrammingError` or `DataError`. Native library resolution checks `GOOSE_LIB_PATH`, bundled `pygoose/_lib/libgoose_dataframe.{so,dylib,dll}`, `target/release/`, and `target/debug/` (remote-only installs import cleanly without a native library).

| Function | Return Type | Description |
| --- | --- | --- |
| `pygoose.connect(target=":memory:", *, workspace=None, memory_limit_bytes=None, num_threads=None, scratch_dir=None, allow_local_paths=True, read_only=False, tenant_id=None, token=None, timeout=30, tls_ca_file=None, ssl_context=None, compute=None, flock=None)` | `Session` | Opens an embedded `Session` (`:memory:`, directory, or `sample://`), connects to a remote coordinator (`http(s)://...`), or attaches to a Flock (`flock://<name>` or `flock=...`). Flock attachment rejects incompatible embedded/HTTP options (`workspace`, `memory_limit_bytes`, `num_threads`, `scratch_dir`, `allow_local_paths=False`, `tenant_id`, `token`, `tls_ca_file`, `ssl_context`, or combining `flock=` with a non-default `target`). Joining a CLI-managed local Flock uses reader credentials, so `.read_only` is `True`. |
| `pygoose.sql(sql, params=None, *, timeout=None)` | `QueryResult` | Runs `sql` in a fresh in-memory `Session` (`timeout` in positive seconds) and returns the final statement's `QueryResult`. |
| `pygoose.table(name)` | `Relation` | Creates a lazy `Relation` scanning `name` on the default embedded session. |
| `pygoose.read(source, *, format=None, **options)` | `Relation` | Creates a lazy `Relation` scanning a file, glob, or URI (`format` inferred from extension including `.gz`/`.zst` or `"parquet"`, `"csv"`, `"tsv"`, `"json"`, `"jsonl"`, `"goose"`). |
| `pygoose.version()` | `str` | Returns the linked `libgoose_dataframe` version string. |

## `Session`

Every `pygoose.connect(...)` call returns a context-managed `Session` (`with pygoose.connect(...) as db:`). Embedded sessions share an internal reference-counted database, buffer cache, and morsel thread pool across `.fork()` children; closing a parent leaves the shared database open until all forked sessions and active `QueryResult` streams close.

| Method / Property | Return Type | Description |
| --- | --- | --- |
| `.read_only` / `.tenant_id` | `bool` / `str \| None` | Effective read-only flag (`True` on CLI-managed reader Flocks) and tenant label (`1..=128` ASCII `[A-Za-z0-9-_.:@/]`, default `"default"` locally, `None` on Flock sessions). |
| `fork(*, memory_limit_bytes=None, num_threads=None, read_only=False, tenant_id=None)` *(alias `session(...)`)* | `Session` | Opens an isolated Copy-on-Write child session (remote sessions accept `workspace=`, `tenant_id=`, `read_only=`; Flock sessions accept `read_only=`). Read-only posture is monotonic across forks. |
| `sql(sql, params=None, *, timeout=None)` *(remote adds `inputs=`, `stage_execution_mode=`, `limits=`, `write_origin=`)* | `QueryResult` | Executes one or more SQL statements and returns a streaming `QueryResult` (embedded SQL auto-discovers `pyarrow`, `Polars`, and `pandas` frames from caller locals/globals when referenced by table name). |
| `table(name)` / `relation(sql, params=None)` / `read(source, *, format=None, **options)` | `Relation` | Creates an immutable lazy `Relation` bound to this `Session`. |
| `submit(sql, params=None)` *(remote adds `inputs=`, `stage_execution_mode=`, `limits=`, `write_origin=`)* | `Job` | Starts an asynchronous local background job or remote coordinator job and returns its `Job` handle. |
| `resume(compute, job_id, *, coordinator_id)` *(or `resume(job_id, *, coordinator_id)` on remote/Flock)* | `Job` | Reattaches to a retained remote job (`**job.reference`) without re-executing SQL. |
| `apply_workspace(workspace)` *(embedded & remote; unsupported on Flock)* | `None` | Applies a `Goosefile.toml` path, TOML text, or Python `dict` workspace (`read_only=True` enforces `RemoteUntrusted` rules). Raises `NotSupportedError` on Flock sessions, which use the workspace configured on their compute binding. |
| `register(name, obj)` *(embedded)* / `register(name, source)` & `unregister(name)` *(remote; unsupported on Flock)* | `None` | Embedded sessions import any `__arrow_c_stream__`, `__arrow_c_array__`, `__dataframe__`, `pyarrow`, `Polars`, `pandas`, or `Relation` object in-process without serialization. Remote sessions stage a local file path (`str`/`Path`, streamed directly without `pyarrow`) or serialize an Arrow/DataFrame producer as Arrow IPC (requires `pyarrow`). Raises `NotSupportedError` on Flock sessions. |
| `mount(name, kind, uri, **options)` / `unmount(name)` *(remote)* | `None` | Mutates the remote session's per-request workspace catalog overlay (`cas`/`iceberg`, `iceberg_rest`, `directory`, `remote`, `sample`). |
| `cursor()` | `Cursor` | Opens a PEP 249 row cursor on this session. |
| `progress()` | `dict` | Atomic snapshot of execution progress. Embedded sessions return `phase` (`idle`, `planning`, `running`, `succeeded`, `failed`, `cancelled`), stages, splits, `rows_scanned`, `bytes_scanned`, `spilled_bytes`, and `remaining_table_bytes` (embedded-only). Remote and Flock sessions return `{"phase": "idle"}` before any job runs and the remote job progress fields (`phase`, `stages_completed`, `stages_total`, `splits_done`, `splits_total`, `rows_scanned`, `bytes_scanned`, `spilled_bytes`, `pool_wait_ms`, etc., without `remaining_table_bytes`) while active. |
| `cancel()` / `close()` | `None` | Lock-free cancellation of the active query, or graceful handle release. |

- **Parameters (`params`)**: Pass a `dict` for `$name` placeholders or a `list`/`tuple` for `$1`, `$2`, ... placeholders. Accepts `None`, `bool`, `int`, finite `float`, `Decimal`, `str`, `bytes`, `datetime.date`, `datetime.datetime` (normalized to UTC microseconds), `uuid.UUID`, and homogeneous lists.
- **Remote `token` callback**: Remote `connect("https://...", token=...)` accepts either a Bearer string or a zero-argument callable `() -> str` invoked before each HTTP request.

## `Relation` (Lazy Query Builder)

`Relation` is an immutable, zero-dependency relational builder that compiles transforms to GooseDB SQL (hoisting joined subplans into CTEs with automatic `$param` collision renaming) and executes lazily:

| Method / Property | Return Type | Description |
| --- | --- | --- |
| `.select(*exprs)` / `.with_columns(**exprs)` | `Relation` | Projects expressions or appends named computed columns. |
| `.filter(predicate, params=None)` *(alias `.where`)* | `Relation` | Appends a parenthesized `WHERE` predicate with optional bound parameters. |
| `.drop(*cols)` / `.rename(mapping)` | `Relation` | Projects `* EXCLUDE (...)` or `* RENAME (...)`. |
| `.group_by(*keys).agg(*aggs, **named_aggs)` | `Relation` | Groups by key expressions and projects aggregate expressions. |
| `.join(other, on=None, how="inner", *, left_on=None, right_on=None)` | `Relation` | Joins two relations (`inner`, `left`, `right`, `full`, `cross`, `semi`, `anti`). |
| `.order_by(*exprs)` / `.distinct(*on)` / `.limit(n, offset=0)` | `Relation` | Orders, deduplicates (`DISTINCT` / `DISTINCT ON`), or slices rows. |
| `.summarize()` *(alias `.describe()`)* | `Relation` | Compiles a 12-column `SUMMARIZE` query. |
| `.sql()` / `.explain(analyze=False, verbose=False, *, format=None, timeout=None)` | `str` | Returns compiled SQL text or `EXPLAIN` plan (`format`: `"text"` or `"json"`). |
| `.schema` / `.columns` | `tuple` / `tuple[str, ...]` | Inspects output schema metadata via zero-row planning. |
| `.execute(timeout=None)` | `QueryResult` | Executes the compiled query and returns a streaming `QueryResult`. |
| `.fetchall()` / `.fetchone()` / `.fetchmany(n=1)` / `.to_pylist()` / `.to_pydict()` | Python objects | Executes and materializes Python tuples, row dicts, or column lists. |
| `.__arrow_c_stream__(requested_schema=None)` / `.to_arrow()` / `.to_polars()` / `.to_pandas(**kwargs)` | `PyCapsule` / DataFrame | Zero-copy Arrow PyCapsule stream export and DataFrame materialization. |
| `.show(max_rows=20, *, file=None)` / `.format_table(max_rows=20)` / `._repr_html_()` | `None` / `str` | Renders bounded previews. |
| `.write(target, *, format=None, overwrite=True, timeout=None, **options)` | `None` | Executes `COPY (...) TO target` (`parquet`, `csv`, `jsonl`, `goose`). |

## `QueryResult`, `Job`, `Flock` & `pygoose.dbapi`

### `QueryResult`

Wraps a live `ArrowArrayStream`. Non-destructive previews (`show()`, `format_table()`, `_repr_html_()`) buffer inspected batches so subsequent `fetchone()`, `fetchmany(size=1)`, `fetchall()`, `to_pylist()`, `to_pydict()`, `__arrow_c_stream__()`, `to_arrow()`, `to_polars()`, or `to_pandas()` calls still consume the complete result set. Schema entries in `result.schema` expose `.name`, `.format`, `.nullable`, `.metadata`, and `.timestamp_zone`.

### `Job`

Returned by `session.submit(...)`. `KeyboardInterrupt` during `wait()` or `result()` issues a synchronous best-effort cancellation request (`DELETE /api/v1/jobs/{id}` on remote sessions) before re-raising, which can briefly delay interrupt delivery and does not guarantee server-side cancellation:
- **Local & remote**: `.job_id`, `.state` (`QUEUED`, `RUNNING`, `SUCCEEDED`, `FAILED`, `CANCELLED`), `progress()`, `wait(timeout=None) -> Job`, `result() -> QueryResult`, `cancel()`.
- **Remote job inspection & chaining**: `.reference` (`{"job_id": ..., "coordinator_id": ...}`), `preview(limit=10, *, offset=0)`, `sql(sql, params=None, *, alias="prior")`, `to_local(target, alias, *, max_bytes=64<<20, max_rows=None) -> dict` (returns `{"alias", "rows", "bytes"}`), `.elapsed_ms`, `.queue_ms`, `.pool_wait_ms`, `.wall_ms`, `.routing_mode`, `.routing_reason`, `.needed_workers`, `.bytes_scanned`, `.stage_execution_mode`, and `.profile`.

### `Flock` & `pygoose.compute`

- **`pygoose.Flock(name=None, *, threads=None, memory_limit=None, profile=None, workers=0, provider=None, idle_secs=60)`** (and `pygoose.flock.LocalFlock`): Manages a local or custom-backend compute pool using physical node limits (see [CLI Flock profiles](../cli.md#goose-flock-profiles)). Inspect state without waking compute via `pool.status()` / `pool.describe()`.
- **Federated catalog routing (`compute=...`)**: Pass `compute={"https://goose-sg.example.com": remote_session_or_provider}` on `pygoose.connect(...)` to route statements referencing [`type = "remote"` catalogs](../workspace-dsl.md#read-local-and-remote-catalogs-in-one-session) through `ComputeProvider` / `OnDemandCompute`.

### `pygoose.dbapi` (PEP 249)

Exposes `apilevel = "2.0"`, `threadsafety = 1`, `paramstyle = "numeric_dollar"`, `connect`, `Cursor` (`description`, `arraysize`, `rowcount = -1`, `execute`, `executemany`, `fetchone`, `fetchmany`, `fetchall`, `close`), `GooseError`, and the standard PEP 249 exception hierarchy. `Cursor.execute` and `Cursor.executemany` map placeholder syntax (`?`, `:name`), parameter count or name mismatches, and unsupported parameter types to `ProgrammingError`, and map out-of-range integers, `Decimal` values exceeding 38 digits, and non-finite numeric values to `DataError`.
