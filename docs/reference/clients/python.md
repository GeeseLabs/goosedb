# Python API Reference (`pygoose`)

`pygoose` is GooseDB's zero-dependency Python client (`Python >= 3.10`) for embedded local databases, remote HTTP coordinators, and Flocks. Local sessions call `libgoose_dataframe` over the C11 Arrow C Stream ABI, while remote sessions stream Arrow IPC directly over Python's standard HTTP library without requiring the native shared library.

For installation, wheel platforms, and end-to-end recipes, see [Python Bindings](../../guide/embed/python.md).

## Module Exports & Top-Level Helpers

`pygoose.__all__` exports 12 symbols: `connect`, `Session`, `Relation`, `QueryResult`, `Job`, `Flock`, `GooseError`, `read`, `table`, `sql`, `dbapi`, and `version` (plus `pygoose.__version__`).

PEP 249 (DB-API 2.0) constants (`apilevel`, `threadsafety`, `paramstyle`), `connect`, `Cursor`, and exception hierarchy (`Warning`, `Error`, `InterfaceError`, `DatabaseError`, `DataError`, `OperationalError`, `IntegrityError`, `InternalError`, `ProgrammingError`, `NotSupportedError`) live under `pygoose.dbapi`. All engine, validation, closed-handle, and HTTP failures raise `pygoose.GooseError`, which subclasses `pygoose.dbapi.DatabaseError` and `RuntimeError` (carrying `.code`, `.category`, `.hint`, `.suggestions`, `.retryable`, `.next_action`, and `.job_id`; HTTP errors also carry `.status` and `.reason`).

Native library lookup checks `GOOSE_LIB_PATH`, the wheel's bundled `pygoose/_lib/libgoose_dataframe.{so,dylib,dll}`, `target/release/`, and `target/debug/`.

| Function / Signature | Return Type | Description |
| --- | --- | --- |
| `pygoose.connect(target=":memory:", *, workspace=None, memory_limit_bytes=None, num_threads=None, scratch_dir=None, allow_local_paths=True, read_only=False, tenant_id=None, token=None, timeout=30, tls_ca_file=None, ssl_context=None, compute=None, flock=None)` | `Session` | Opens an embedded `Session` (`:memory:`, `.goose` path, directory, or `sample://`), connects to an HTTP(S) coordinator (`http(s)://...`), or joins a Flock (`flock://<name>` or `flock=...`). |
| `pygoose.sql(sql, params=None, *, timeout=None)` | `QueryResult` | Executes `sql` in an isolated in-memory `Session` (optional positive `timeout` in seconds) and returns the final statement's streaming `QueryResult`. |
| `pygoose.table(name)` | `Relation` | Builds a lazy `Relation` over the default embedded session for a named table or view. |
| `pygoose.read(source, *, format=None, **options)` | `Relation` | Builds a lazy `Relation` scanning a local or remote file/glob/URI. Format is inferred from the path extension (including `.gz`/`.zst`/`.zstd`) or set explicitly via `format="parquet"\|"csv"\|"tsv"\|"json"\|"jsonl"\|"goose"`. |
| `pygoose.version()` | `str` | Returns the linked `libgoose_dataframe` semantic version string (for example `"0.1.0"`). |

## `Session`

`pygoose.connect(...)` always returns a `Session` (embedded, remote HTTP coordinator, or Flock). Embedded sessions share an underlying buffer pool, morsel scheduler, and base catalog across forked children: call `session.fork(...)` (alias `session.session(...)`) to create isolated Copy-on-Write child sessions with independent workspace overlays, temporary tables, memory caps, and tenant labels. Every `Session` supports Python context managers (`with pygoose.connect(...) as s:`).

### Opening, Forking & Properties

| Signature / Property | Type | Description |
| --- | --- | --- |
| `pygoose.connect(target=":memory:", *, workspace=None, memory_limit_bytes=None, num_threads=None, scratch_dir=None, allow_local_paths=True, read_only=False, tenant_id=None, compute=None)` | `Session` | Opens an embedded session. Omitting `scratch_dir` performs zero local disk writes; setting it enables `<scratch_dir>/spill` and `<scratch_dir>/cache`. `workspace` accepts a `Goosefile.toml` path, inline TOML text, or a Python `dict`. |
| `session.fork(*, memory_limit_bytes=None, num_threads=None, read_only=False, tenant_id=None)` / `session.session(...)` | `Session` | Spawns an isolated child session sharing the parent's underlying storage caches and thread pool (remote sessions accept `workspace=`, `tenant_id=`, `read_only=`; Flock sessions accept `read_only=`). A child of a read-only session remains read-only. |
| `.read_only` | `bool` | Whether writes are blocked on this session. |
| `.tenant_id` | `str \| None` | Read-only tenant label (`1..=128` ASCII `[A-Za-z0-9-_.:@/]`, default `"default"` on embedded sessions). |

### Execution, Workspace & Arrow Registration Methods

| Method / Signature | Return Type | Description |
| --- | --- | --- |
| `sql(sql, params=None, *, timeout=None)` | `QueryResult` | Executes one or more semicolon-separated SQL statements (forwarding positive `timeout` seconds to `GooseQueryOptions.timeout_ms` locally or `limits.timeout_ms` remotely) and streams the final result. Local SQL also discovers `pyarrow`, `Polars`, and `pandas` DataFrame variables from the caller's Python frame by table name. |
| `table(name)` / `relation(sql, params=None)` | `Relation` | Creates an immutable lazy `Relation` bound to this `Session`. |
| `read(source, *, format=None, **options)` | `Relation` | Creates an immutable lazy `Relation` scanning a file, glob, or URI with inferred or explicit `format` (`"parquet"`, `"csv"`, `"tsv"`, `"json"`, `"jsonl"`, `"goose"`) and reader keyword options. |
| `submit(sql, params=None)` | `Job` | Runs local SQL on a background thread or submits a remote job to the coordinator. |
| `resume(endpoint, job_id, *, coordinator_id)` / `resume(job_id, *, coordinator_id)` | `Job` | Reopens a retained job without resubmitting SQL (`session.resume("https://sg.example.com", **job.reference)` on catalog-routed embedded sessions, or `remote.resume(**job.reference)` on remote/Flock sessions). |
| `cursor()` | `Cursor` | Creates a PEP 249 row cursor bound to this session. |
| `apply_workspace(workspace)` | `None` | Applies a `Goosefile.toml` path, inline TOML text, or a workspace `dict`. `read_only=True` enforces `RemoteUntrusted` posture rules. |
| `register(name, obj)` | `None` | Registers an Arrow C Stream (`__arrow_c_stream__`), Arrow C Array (`__arrow_c_array__`), `pyarrow` Table/RecordBatch/Array, `Polars` DataFrame/LazyFrame, `pandas` DataFrame/Series (`__dataframe__`), `Relation`, or (on remote sessions) local file path as a named session table. |
| `progress()` | `dict[str, int \| str \| None]` | Atomic snapshot containing `phase`, `current_stage`, `total_stages`, `splits_done`, `splits_total`, `rows_scanned`, `bytes_scanned`, `spilled_bytes`, and `remaining_table_bytes` (`None` when unlimited). |
| `cancel()` | `None` | Thread-safe, lock-free cancellation of the currently running statement on this session. |
| `close()` | `None` | Releases the native or remote session handle once in-flight calls complete. Closing an embedded parent while forked children remain open keeps the shared database alive until the last child closes. |

**Parameter bindings (`params`)**: Pass a `dict` for named `$key` placeholders or a sequence (`list` / `tuple`) for positional `$1`, `$2`, ... placeholders. Supported Python values include `None`, `bool`, integers, finite `float`, `Decimal`, `str`, `bytes`, `datetime.date`, `datetime.datetime` (normalized to UTC microseconds), `uuid.UUID`, and homogeneous lists.

### Remote HTTP Sessions

Pass an `http://` or `https://` URL to `pygoose.connect(...)` to connect to `goose serve` over `/api/v1/jobs`, sending `Authorization: Bearer <token>`, `X-Goose-Tenant: <tenant_id>`, and `X-Goose-Coordinator-Id` headers to preserve coordinator affinity across job polling and Arrow IPC result streaming.

`connect` accepts a bearer token string or a zero-argument callback returning a token. A callback runs once before each HTTP request, including polling, cancellation, and results. Use the same identity for the life of a job. A missing, empty, or malformed callback result raises `GooseError` before transmission. Authentication failures do not trigger an automatic resubmission. Omit the token for an anonymous endpoint.

| Remote-specific option / method | Return Type | Description |
| --- | --- | --- |
| `connect("https://...", *, token=None, workspace=None, tenant_id=None, timeout=30, tls_ca_file=None, ssl_context=None, read_only=False)` | `Session` | Connects to an HTTP(S) coordinator (`timeout` sets per-socket timeout in seconds; `tls_ca_file` or `ssl_context` customizes TLS verification; `read_only=True` blocks writes on the coordinator). |
| `sql(sql, params=None, *, inputs=None, stage_execution_mode=None, limits=None, write_origin=None, timeout=None)` | `QueryResult` | Submits `sql` with `result_mode="stream_arrow"` (falling back automatically for multi-statement or DDL/DML scripts) and returns a streaming `QueryResult`. |
| `submit(sql, params=None, *, inputs=None, stage_execution_mode=None, limits=None, write_origin=None)` | `Job` | Submits an asynchronous remote job (`stage_execution_mode`: `"auto"`, `"interactive"`, or `"batch"`) and returns its `Job` handle immediately. |
| `mount(name, kind, uri, **options)` / `unmount(name)` | `None` | Adds, replaces, or removes a catalog entry (`iceberg_rest`, `iceberg`, `directory`, `remote`, `sample`) in the session's workspace overlay. |
| `unregister(name)` | `None` | Releases a staged remote upload registered via `register(name, source)`. |

### Flock Sessions

Use `pygoose.connect("flock://analytics")` or `pygoose.connect(flock="analytics")` inside a `pygoose.Flock` context or against a running CLI-managed local Flock. Alternatively pass a `compute` mapping to resolve the name explicitly against a URL, remote session, or provider. Unknown names fail before any query. Configure credentials, server workspace, and connection options on the binding.

Flock sessions support `sql`, `submit`, `resume`, `fork`/`session`, `table`, `read`, `relation`, `cursor`, `progress`, `cancel`, and `close`. Call `session.resume(**job.reference)` while the original coordinator retains the result. Closing a borrowed session leaves the Flock alive.

`pygoose.Flock(name=None, *, threads=None, memory_limit=None, profile=None, workers=0, provider=None, idle_secs=60)` manages a static compute pool configured with physical per-node limits (`threads`, `memory_limit`, or a recommended `profile` such as `"dev"` / `"small"`), a static worker count (`workers`), and idle shutdown timeout (`idle_secs`). Pass the object or its name to `pygoose.connect(flock=...)` or call `pool.connect()`.

Use `pygoose.compute.profiles(provider=...)` to list recommended physical profiles. The default local backend uses [the CLI profile resolver](../cli.md#goose-flock-profiles). Local limits apply to engine execution and do not reserve physical memory or processors.

A custom `pygoose.flock.FlockBackend` supplies `profiles()` and resolves each request with `resolve(profile=..., threads=..., memory_limit=..., workers=...)` returning `NodeLimits`. The first query calls `start(spec)` with the resolved physical spec (`FlockSpec`). Return a `RunningFlock` with a reader session, coordinator ID, and worker count. Its liveness check must never restart compute. Its close method releases that incarnation.

| Local backend | Contract |
| --- | --- |
| `pygoose.flock.LocalFlock(name, *, threads=None, memory_limit=None, profile=None, workers=0, workspace=None, binary=None, idle_secs=60, max_local_scan=None)` | Context manager and compute provider backed by `LocalFlockBackend`. Use a lowercase name, physical per-node limits (or recommended `profile`), optional server Goosefile path, and matching CLI executable (`GOOSE_BIN`, then `goose` on PATH). Set `idle_secs=0` for a fixed resident pool. A local scan threshold requires `workers > 0`. |
| `pool.describe()` or `pool.status()` | Return the name, state (`Suspended`, `Running`, or `Closed`), coordinator ID, active worker count, and physical `threads`/`memory_limit`. This call cannot wake compute. |

### Catalog Placement

Set `compute` on an embedded `connect(...)` call to map [remote catalog endpoints](../workspace-dsl.md#read-local-and-remote-catalogs-in-one-session) to authenticated remote sessions or providers from `pygoose.compute`. Forked child sessions inherit the mapping. Each routed statement gets a separate session with the target's credentials, TLS options, and workspace.

| Provider API | Contract |
| --- | --- |
| `ComputeProvider.acquire() -> Session` | Return a ready remote session for new work. Called after remote placement and parameter conversion. Local SQL and placement inspection skip this call. |
| `ComputeProvider.attach(coordinator_id) -> Session` | Locate an existing coordinator for `resume`. A provider must fail if it cannot find that instance. The client checks both IDs before returning the job. |
| `OnDemandCompute(start)` | Share one lazy target across sessions. The zero-argument factory returns a context manager yielding a ready remote session. Concurrent first reads serialize startup. After a failed start a new query may retry. |
| `OnDemandCompute.close()` | Exit the factory context once. The provider cannot reopen. Closing a session leaves the provider and other sessions intact. |

Providers are trusted application objects. They receive no SQL, parameters, or workspace declarations. They own resource cleanup. Keep the provider open for as long as jobs or result streams need the service.

With this mapping, pass one statement per parameterized call or asynchronous submission. Each unparameterized script statement is routed independently. Use `EXPLAIN PLACEMENT` to inspect the destination offline. See [the end-to-end example](../../guide/embed/python.md#run-local-and-remote-queries-in-one-connection).

## `Relation` (Lazy Query Builder)

`Relation` is a zero-dependency, immutable lazy relational query builder that compiles to GooseDB SQL and delegates execution to any `Session` (or to the lazily opened default embedded session via module-level `pygoose.read(...)` and `pygoose.table(...)`).

Every transform returns a new `Relation` without mutating the receiver or executing a query until an action or `.write(...)` is called. Joins hoist both inputs into top-level CTEs and rename colliding `$param` placeholders automatically.

| Method / Property | Return Type | Description |
| --- | --- | --- |
| `.select(*exprs)` | `Relation` | Projects SQL expressions. |
| `.filter(predicate, params=None)` / `.where(predicate, params=None)` | `Relation` | Filters rows with a SQL boolean predicate (chaining preserves boolean precedence with parentheses). |
| `.with_columns(**exprs)` | `Relation` | Appends computed expressions as named columns. |
| `.drop(*cols)` | `Relation` | Removes columns using `SELECT * EXCLUDE (...)`. |
| `.rename(mapping)` | `Relation` | Renames columns in place using `SELECT * RENAME (...)`. |
| `.group_by(*keys).agg(*aggs, **named_aggs)` | `Relation` | Groups by key expressions and computes aggregate projections. |
| `.join(other, on=None, how="inner", *, left_on=None, right_on=None)` | `Relation` | Joins two relations (`inner`, `left`, `right`, `full`, `cross`, `semi`, `anti`) using hoisted CTEs. |
| `.order_by(*exprs)` | `Relation` | Orders rows by SQL ordering expressions. |
| `.distinct(*on)` | `Relation` | Deduplicates rows (`SELECT DISTINCT` or `SELECT DISTINCT ON (...)`). |
| `.limit(n, offset=0)` | `Relation` | Bounds output rows with an optional non-negative offset. |
| `.summarize()` / `.describe()` | `Relation` | Compiles a lazy `SUMMARIZE` column profile. |
| `.sql()` | `str` | Returns the compiled GooseDB SQL string without executing. |
| `.explain(analyze=False, verbose=False, *, format=None, timeout=None)` | `str` | Returns the `EXPLAIN` plan string (`format`: `"text"` or `"json"`). |
| `.schema` / `.columns` | `tuple` / `tuple[str, ...]` | Inspects output schema metadata via a zero-row execution. |
| `.execute(timeout=None)` | `QueryResult` | Executes the relation and returns a streaming `QueryResult`. |
| `.show(max_rows=20, *, file=None)` / `.format_table(max_rows=20)` / `._repr_html_()` | `None` / `str` | Renders bounded previews directly from execution. |
| `.fetchall()` / `.fetchone()` / `.fetchmany(n=1)` / `.to_pylist()` / `.to_pydict()` | Python objects | Materializes rows or columns into Python structures. |
| `.__arrow_c_stream__(requested_schema=None)` / `.to_arrow()` / `.to_polars()` / `.to_pandas(**kwargs)` | PyCapsule / DataFrame | Zero-copy Arrow C Stream export (`pyarrow.table(rel)`, `polars.from_arrow(rel)`, `session.register("t", rel)`) and DataFrame conversions. |
| `.write(target, *, format=None, overwrite=True, timeout=None, **options)` | `None` | Writes the relation via GooseDB `COPY (...) TO ...`. Format is inferred from `target` or set explicitly (`"parquet"`, `"csv"`, `"jsonl"`, `"goose"`); extra options (`compression`, `delimiter`, `header`, `quote`) pass through directly. Pass `overwrite=False` to fail if the target exists. |

## `pygoose.dbapi` & `Cursor` (PEP 249 / DB-API 2.0)

Import `pygoose.dbapi` when integrating with DB-API 2.0 tools, SQLAlchemy (`goosedb://`), or `pandas.read_sql()`. `pygoose.dbapi` exports `apilevel` (`"2.0"`), `threadsafety` (`1`), `paramstyle` (`"numeric_dollar"`), `connect`, `Cursor`, `GooseError`, and the full PEP 249 exception hierarchy (`Warning`, `Error`, `InterfaceError`, `DatabaseError`, `DataError`, `OperationalError`, `IntegrityError`, `InternalError`, `ProgrammingError`, `NotSupportedError`).

`session.cursor()` returns a row-oriented `Cursor` that is iterable and supports `with session.cursor() as cur:`.

| Attribute / Method | Return Type | Description |
| --- | --- | --- |
| `cur.description` | `list[tuple] \| None` | 7-tuple `(name, format, None, None, None, None, nullable)` per output column, or `None` before execution. |
| `cur.arraysize` | `int` | Default batch count used by `fetchmany()` when `size` is omitted (default `1`). |
| `cur.rowcount` | `int` | Always `-1` (streaming results do not pre-materialize total row counts). |
| `cur.execute(operation, parameters=None)` | `Cursor` | Runs `operation`, populates `.description`, and opens the streaming row iterator. |
| `cur.executemany(operation, seq_of_parameters)` | `Cursor` | Executes `operation` sequentially for each parameter set in `seq_of_parameters`. |
| `cur.fetchone()` | `tuple \| None` | Returns the next row as a Python `tuple`, or `None` when exhausted. |
| `cur.fetchmany(size=None)` | `list[tuple]` | Returns up to `size` (or `cur.arraysize`) remaining rows. |
| `cur.fetchall()` | `list[tuple]` | Materializes all remaining rows as a list of tuples. |
| `cur.close()` | `None` | Immediately closes any underlying Arrow stream or HTTP response and detaches the cursor. |

## `QueryResult`

`QueryResult` wraps a live Arrow stream. Preview calls (`show()`, `format_table()`, and notebook `_repr_html_()`) buffer the previewed batches in memory so subsequent `fetch*()` or `to_arrow()` / `to_polars()` / `to_pandas()` calls still receive the complete result set.

Each element of `result.schema` exposes `.name` (`str`), `.format` (Arrow C Data Interface format string), `.nullable` (`bool`), `.metadata` (`dict[str, str]`), and `.timestamp_zone` (`tzinfo | None`).

| Property / Method | Return Type | Description |
| --- | --- | --- |
| `.schema` | `tuple` | Ordered tuple of column schema descriptors. |
| `.columns` | `tuple[str, ...]` | Ordered tuple of column names. |
| `fetchone()` | `tuple \| None` | Consumes and decodes the next row (`Variant` columns decode to native Python dicts/lists/scalars). |
| `fetchmany(size=1)` | `list[tuple]` | Consumes up to `size` rows. |
| `fetchall()` / `list(res)` | `list[tuple]` | Consumes all remaining rows as tuples. |
| `to_pylist()` | `list[dict[str, Any]]` | Consumes all remaining rows as a list of `{column: value}` dictionaries. |
| `to_pydict()` | `dict[str, list[Any]]` | Consumes all remaining rows into column-oriented Python lists. |
| `__arrow_c_stream__(requested_schema=None)` | `PyCapsule` | Arrow PyCapsule Interface stream producer (`"arrow_array_stream"`) for zero-copy handoff. |
| `to_arrow()` | `pyarrow.Table` | Exports the stream into a `pyarrow.Table` (requires `pyarrow`). |
| `to_polars()` | `polars.DataFrame` | Exports the stream into a `polars.DataFrame` (requires `polars`). |
| `to_pandas()` | `pandas.DataFrame` | Exports the stream into a `pandas.DataFrame` via `pyarrow`. |
| `show(max_rows=20, *, file=None)` | `None` | Prints a formatted preview table up to `max_rows` without losing buffered rows. |
| `format_table(max_rows=20)` | `str` | Renders the preview table as a string (Jupyter notebooks render `_repr_html_()` automatically). |

## `Job` Handle

`session.submit(...)` returns a `pygoose.Job` on embedded, remote HTTP, and Flock sessions. Pressing `Ctrl-C` (`KeyboardInterrupt`) during `wait()` or `result()` automatically sends a cancellation request before re-raising.

| Property / Method | Return Type | Availability | Description |
| --- | --- | --- | --- |
| `.reference` | `dict` | Remote | JSON-compatible job ID and coordinator ID. |
| `preview(limit=10, *, offset=0)` | `QueryResult` | Remote | Fetch one page of a retained result. Offsets start at zero. |
| `sql(sql, params=None, *, alias="prior")` | `QueryResult` | Remote | Execute a read query using the retained result as a table. The coordinator enforces input size and ownership checks. |
| `to_local(target, alias, *, max_bytes=64<<20, max_rows=None)` | `dict` | Remote | Explicitly materialize a bounded retained result into an embedded `Session` as table `alias`; rejects oversized results before transfer and on the wire. |
| `.job_id` | `str` | Local & Remote | Coordinator or local session job identifier. |
| `.state` | `str` | Local & Remote | Last observed lifecycle state (`"QUEUED"`, `"RUNNING"`, `"SUCCEEDED"`, `"FAILED"`, or `"CANCELLED"`). |
| `.elapsed_ms` | `int \| None` | Remote | Total milliseconds from job submission until completion (or current wall clock while running). |
| `.queue_ms` | `int \| None` | Remote | Time from submission to the start of job processing, before pool admission. |
| `.routing_mode` | `str \| None` | Remote | `LocalScaleUp` on the coordinator or `DistributedCluster` on workers. |
| `.routing_reason` | `str \| None` | Remote | Last dispatch decision, such as `warm_lease`, `pool_lease`, or `local_only`. |
| `.needed_workers` | `int \| None` | Remote | Requested width while waiting, granted width after dispatch. |
| `.pool_wait_ms` | `int \| None` | Remote | Cumulative wait for worker slots across attempts, included in wall time. |
| `.wall_ms` | `int \| None` | Remote | Coordinator-reported execution wall time in milliseconds. |
| `.bytes_scanned` | `int` | Remote | Maximum observed scan byte counter across job progress and terminal summary. |
| `.profile` | `dict \| None` | Remote | Operator execution profile dictionary once completed (when captured). |
| `.stage_execution_mode` | `str \| None` | Remote | Resolved execution mode (`"auto"`, `"interactive"`, or `"batch"`). |
| `progress()` | `dict` | Local & Remote | Refreshes and returns the live progress snapshot without waiting. |
| `wait(timeout=None)` | `Job` | Local & Remote | Waits until a terminal state and returns `self`; raises `GooseError` on `FAILED` (both local and remote) and `TimeoutError` if `timeout` seconds elapse. |
| `result()` | `QueryResult` | Local & Remote | Waits if needed and opens the Arrow `QueryResult` stream (raises `GooseError` on `FAILED` or `CANCELLED`). |
| `cancel()` | `None` | Local & Remote | Idempotently requests job cancellation (`DELETE /api/v1/jobs/{id}` on remote jobs). |
