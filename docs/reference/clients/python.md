# Python API Reference (`pygoose`)

`pygoose` is GooseDB's zero-dependency Python client (`Python >= 3.10`) for embedded local databases and remote HTTP coordinators. Local sessions call `libgoose_dataframe` over the C11 Arrow C Stream ABI, while remote sessions stream Arrow IPC directly over Python's standard HTTP library without requiring the native shared library.

For installation, wheel platforms, and end-to-end recipes, see [Python Bindings](../../guide/embed/python.md).

## Module Exports & Top-Level Helpers

`pygoose.__all__` exports `Flock`, `Relation`, `connect`, `sql`, `table`, `relation`, `read_parquet`, `read_csv`, `read_tsv`, `read_json`, `read_goose`, `version`, `Database`, `Session`, `RemoteSession`, `QueryResult`, `SchemaField`, `GooseError`, plus DB-API 2.0 constants (`apilevel`, `threadsafety`, `paramstyle`) and exception hierarchy (`Warning`, `Error`, `InterfaceError`, `DatabaseError`, `DataError`, `OperationalError`, `IntegrityError`, `InternalError`, `ProgrammingError`, `NotSupportedError`; `Cursor` is returned by `.cursor()`). Both `RemoteSession` and `FlockSession` subclass the unified `Session` protocol surface (retained as backward-compatible aliases). All engine, validation, closed-handle, and HTTP failures raise `pygoose.GooseError` (a `DatabaseError` and `RuntimeError` subclass carrying `.code`, `.category`, `.hint`, `.suggestions`, `.retryable`, `.next_action`, and `.job_id`; HTTP errors also carry `.status` and `.reason`).

Native library lookup checks `GOOSE_LIB_PATH`, the wheel's bundled `pygoose/_lib/libgoose_dataframe.{so,dylib,dll}`, `target/release/`, and `target/debug/`.

| Function / Signature | Return Type | Description |
| --- | --- | --- |
| `pygoose.connect(uri=":memory:", *, workspace=None, memory_limit_bytes=None, num_threads=None, scratch_dir=None, allow_local_paths=True, read_only=False, tenant_id=None, token=None, timeout=30, tls_ca_file=None, ssl_context=None, compute=None)` | `Database` \| `RemoteSession` \| `FlockSession` | Opens an embedded `Database` (`:memory:`, `.goose` path, directory, or `sample://`), returns a `RemoteSession` for `http(s)://...`, or joins a `FlockSession` for `flock://<name>`. |
| `pygoose.connect(*, flock, compute=None, read_only=False)` | `FlockSession` | Join a shared/managed Flock by object or name. Opening or closing the session does not own the Flock lifecycle. |
| `pygoose.sql(sql, params=None, *, timeout=None)` | `QueryResult` | Executes `sql` in an isolated in-memory `Database` (optional positive `timeout` in seconds) and returns the final statement's streaming `QueryResult`. |
| `pygoose.table(name)` / `pygoose.relation(sql, params=None)` | `Relation` | Builds a lazy `Relation` over the default embedded connection for a named table or SQL query. |
| `pygoose.read_parquet(path, **opts)` / `read_csv` / `read_tsv` / `read_json` / `read_goose(path, table=None, **opts)` | `Relation` | Builds a lazy `Relation` scanning local or remote files using the default embedded connection. |
| `pygoose.version()` | `str` | Returns the linked `libgoose_dataframe` semantic version string (for example `"0.1.0"`). |

## `Database` & `Session` (Embedded Engine)

`Database` owns a shared buffer pool, morsel scheduler, and base catalog, plus a default `Session`. Call `db.session(...)` to create isolated Copy-on-Write child sessions with independent workspace overlays, temporary tables, memory caps, and tenant labels. Both `Database` and `Session` support Python context managers (`with ... as s:`).

### Constructors & Properties

| Signature / Property | Type | Description |
| --- | --- | --- |
| `Database(uri=":memory:", *, workspace=None, memory_limit_bytes=None, num_threads=None, scratch_dir=None, allow_local_paths=True, read_only=False, tenant_id=None, compute=None)` | `Database` | Opens embedded storage. Omitting `scratch_dir` performs zero local disk writes; setting it enables `<scratch_dir>/spill` and `<scratch_dir>/cache`. |
| `db.session(*, memory_limit_bytes=None, num_threads=None, read_only=False, tenant_id=None)` | `Session` | Forks an isolated session sharing `db`'s storage caches and thread pool. |
| `.tenant_id` | `str` | Read-only tenant label (`1..=128` ASCII `[A-Za-z0-9-_.:@/]`, default `"default"`). |

### Flock sessions

Use `pygoose.connect(flock="analytics")` inside a `pygoose.Flock` context or against a running CLI-managed local Flock. Alternatively pass a `compute` mapping to resolve the name explicitly against a URL, remote session or provider. Unknown names fail before any query. Configure credentials, server workspace and connection options on the binding.

The session supports `sql`, `submit`, `resume`, `session`, `cursor`, `progress`, `cancel` and `close`. Call `db.resume(**job.reference)` while the original coordinator retains the result. Closing a borrowed session leaves the Flock alive. Closing the anonymous owner also ends access for child sessions.

`pygoose.Flock(name=None, *, threads=None, memory_limit=None, profile=None, workers=0, provider=None, idle_secs=60)` manages a static compute pool configured with physical per-node limits (`threads`, `memory_limit`, or a recommended `profile` such as `"dev"` / `"small"`), a static worker count (`workers`), and idle shutdown timeout (`idle_secs`). Pass the object or its name to `pygoose.connect(flock=...)` or call `pool.connect()`; clients can also join a CLI-started Flock directly by name (`pygoose.connect(flock="<cli-flock>")`).

Use `pygoose.compute.profiles(provider=...)` to list recommended physical profiles. The default local backend uses [the CLI profile resolver](../cli.md#goose-flock-profiles). Local limits apply to engine execution and do not reserve physical memory or processors.

A custom `pygoose.flock.FlockBackend` supplies `profiles()` and resolves each request with `resolve(profile=..., threads=..., memory_limit=..., workers=...)` returning `NodeLimits`. The first query calls `start(spec)` with the resolved physical spec (`FlockSpec`). Return a `RunningFlock` with a reader session, coordinator ID, and worker count. Its liveness check must never restart compute. Its close method releases that incarnation.

| Local backend | Contract |
| --- | --- |
| `pygoose.flock.LocalFlock(name, *, threads=None, memory_limit=None, profile=None, workers=0, workspace=None, binary=None, idle_secs=60, max_local_scan=None)` | Context manager and compute provider backed by `LocalFlockBackend`. Use a lowercase name, physical per-node limits (or recommended `profile`), optional server Goosefile path, and matching CLI executable (`GOOSE_BIN`, then `goose` on PATH). Set `idle_secs=0` for a fixed resident pool. A local scan threshold requires `workers > 0`. |
| `pool.describe()` or `pool.status()` | Return the name, state (`Suspended`, `Running`, or `Closed`), coordinator ID, active worker count, and physical `threads`/`memory_limit`. This call cannot wake compute. |

### Catalog placement

Set `compute` on an embedded database to map [remote catalog endpoints](../workspace-dsl.md#read-local-and-remote-catalogs-in-one-session) to authenticated `RemoteSession` objects or providers from `pygoose.compute`. Child sessions inherit the mapping. Each routed statement gets a separate session with the target's credentials, TLS options and workspace.

| Provider API | Contract |
| --- | --- |
| `ComputeProvider.acquire() -> RemoteSession` | Return a ready session for new work. Called after remote placement and parameter conversion. Local SQL and placement inspection skip this call. |
| `ComputeProvider.attach(coordinator_id) -> RemoteSession` | Locate an existing coordinator for `resume`. A provider must fail if it cannot find that instance. The client checks both IDs before returning the job. |
| `OnDemandCompute(start)` | Share one lazy target across databases. The zero-argument factory returns a context manager yielding a ready session. Concurrent first reads serialize startup. After a failed start a new query may retry. |
| `OnDemandCompute.close()` | Exit the factory context once. The provider cannot reopen. Closing a database leaves the provider and other databases intact. |

Providers are trusted application objects. They receive no SQL, parameters or workspace declarations. They own resource cleanup. Keep the provider open for as long as jobs or result streams need the service.

With this mapping, pass one statement per parameterized call or asynchronous submission. Each unparameterized script statement is routed independently. Use `EXPLAIN PLACEMENT` to inspect the destination offline. See [the end-to-end example](../../guide/embed/python.md#run-local-and-remote-queries-in-one-connection).

### Execution, Workspace & Arrow Registration Methods

The methods below are available identically on both `Database` (delegating to its default session) and `Session`:

| Method / Signature | Return Type | Description |
| --- | --- | --- |
| `sql(sql, params=None, *, timeout=None)` | `QueryResult` | Executes one or more semicolon-separated SQL statements (forwarding positive `timeout` seconds to `GooseQueryOptions.timeout_ms` locally or `limits.timeout_ms` remotely) and streams the final result. Local SQL also discovers `pyarrow`, `Polars`, and `pandas` DataFrame variables from the caller's Python frame by table name. |
| `table(name)` / `relation(sql, params=None)` | `Relation` | Creates an immutable lazy `Relation` bound to this `Database`, `Session`, `RemoteSession`, or `FlockSession`. |
| `read_parquet` / `read_csv` / `read_tsv` / `read_json` / `read_goose` | `Relation` | Creates an immutable lazy `Relation` scanning the given file path or URI with optional reader keyword options. |
| `submit(sql, params=None)` | `Job` | Runs local SQL on a background thread or submits a remote read to its named coordinator. |
| `resume(endpoint, job_id, *, coordinator_id)` | `Job` | Reopen a retained job with `db.resume("https://sg.example.com", **job.reference)`. |
| `cursor()` | `Cursor` | Creates a DB-API 2.0 row cursor bound to this database or session. |
| `apply_workspace(workspace)` | `None` | Applies [Goosefile](../workspace-dsl.md) text, a `Path` to a `Goosefile`, or a workspace `dict`. `read_only=True` enforces `RemoteUntrusted` posture rules. |
| `register(name, obj)` | `None` | Registers an Arrow C Stream (`__arrow_c_stream__`), Arrow C Array (`__arrow_c_array__`), `pyarrow` Table/RecordBatch/Array, `Polars` DataFrame/LazyFrame, or `pandas` DataFrame/Series (`__dataframe__`) as a named session table. `import_arrow_stream(name, obj)` is kept as a deprecated alias. |
| `progress()` | `dict[str, int \| str \| None]` | Atomic snapshot containing `phase`, `current_stage`, `total_stages`, `splits_done`, `splits_total`, `rows_scanned`, `bytes_scanned`, `spilled_bytes`, and `remaining_table_bytes` (`None` when unlimited). |
| `cancel()` | `None` | Thread-safe, lock-free cancellation of the currently running statement on this session. |
| `close()` | `None` | Releases the native session or database handle once in-flight calls complete. |

**Parameter bindings (`params`)**: Pass a `dict` for named `$key` placeholders or a sequence (`list` / `tuple`) for positional `$1`, `$2`, ... placeholders. Supported Python values include `None`, `bool`, integers, finite `float`, `Decimal`, `str`, `bytes`, `datetime.date`, `datetime.datetime` (normalized to UTC microseconds), `uuid.UUID`, and homogeneous lists.

## `Relation` (Lazy Query Builder)

`Relation` is a zero-dependency, immutable lazy relational query builder that compiles to GooseDB SQL and delegates execution to any `Database`, `Session`, `RemoteSession`, or `FlockSession` (or to the lazily opened default embedded connection via module-level `pygoose.read_parquet(...)`, `pygoose.read_csv(...)`, `pygoose.read_tsv(...)`, `pygoose.read_json(...)`, `pygoose.read_goose(...)`, `pygoose.table(...)`, and `pygoose.relation(...)`).

Every transform returns a new `Relation` without mutating the receiver or executing a query until an action or sink is called. Joins hoist both inputs into top-level CTEs and rename colliding `$param` placeholders automatically.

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
| `.schema` / `.columns` | `tuple[SchemaField, ...]` / `tuple[str, ...]` | Inspects output schema metadata via a zero-row execution. |
| `.execute(timeout=None)` | `QueryResult` | Executes the relation and returns a streaming `QueryResult`. |
| `.show(max_rows=20, *, file=None)` / `.format_table(max_rows=20)` / `._repr_html_()` | `None` / `str` | Renders bounded previews directly from execution. |
| `.fetchall()` / `.fetchone()` / `.fetchmany(n=1)` / `.to_pylist()` / `.to_pydict()` | Python objects | Materializes rows or columns into Python structures. |
| `.__arrow_c_stream__(requested_schema=None)` / `.to_arrow()` / `.to_polars()` / `.to_pandas(**kwargs)` | PyCapsule / DataFrame | Zero-copy Arrow C Stream export (`pyarrow.table(rel)`, `polars.from_arrow(rel)`, `db.register("t", rel)`) and DataFrame conversions. |
| `.write_parquet(path, *, overwrite=True, compression=None)` / `.write_csv(path, *, overwrite=True, delimiter=None, header=None, quote=None)` / `.write_jsonl(path, *, overwrite=True)` / `.write_goose(path, *, overwrite=True, compression=None)` | `None` | Writes the relation directly via GooseDB `COPY (...) TO ...` (pass `overwrite=False` to fail if the target exists). |

## `Cursor` (DB-API Style)

`db.cursor()`, `session.cursor()`, and `remote.cursor()` return a row-oriented `Cursor` compatible with DB-API consumers and `pandas.read_sql()`. `Cursor` is iterable and supports `with db.cursor() as cur:`.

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

## `QueryResult` & `SchemaField`

`QueryResult` wraps a live Arrow stream. Preview calls (`show()`, `format_table()`, and notebook `_repr_html_()`) buffer the previewed batches in memory so subsequent `fetch*()` or `to_arrow()` / `to_polars()` / `to_pandas()` calls still receive the complete result set.

### `SchemaField`

| Attribute | Type | Description |
| --- | --- | --- |
| `name` | `str` | Output column name. |
| `format` | `str` | Arrow C Data Interface format string (for example `"l"` for `Int64`, `"u"` for `Utf8`, `"d:18,2"` for `Decimal(18, 2)`). |
| `nullable` | `bool` | Whether the column permits SQL `NULL` (`ARROW_FLAG_NULLABLE`). |
| `metadata` | `dict[str, str]` | Arrow field metadata dictionary (such as `ARROW:extension:name = "goose.variant_json"`). |
| `timestamp_zone` | `str \| None` | Extracted timezone string for Arrow `ts*:` timestamp formats, or `None`. |

### `QueryResult`

| Property / Method | Return Type | Description |
| --- | --- | --- |
| `.schema` | `tuple[SchemaField, ...]` | Ordered tuple of column schema descriptors. |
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

## `RemoteSession` & `Job`

`RemoteSession` communicates with `goose serve` over `/api/v1/jobs`, sending `Authorization: Bearer <token>`, `X-Goose-Tenant: <tenant_id>`, and `X-Goose-Coordinator-Id` headers to preserve coordinator affinity across job polling and Arrow IPC result streaming.

### `RemoteSession`

Both `connect` and `RemoteSession` accept a bearer token string or a zero-argument callback returning a token. A callback runs once before each HTTP request, including polling, cancellation and results. Use the same identity for the life of a job. A missing, empty or malformed callback result raises `GooseError` before transmission. Authentication failures do not trigger an automatic resubmission. Omit the token for an anonymous endpoint.

| Method / Signature | Return Type | Description |
| --- | --- | --- |
| `RemoteSession(uri, *, token=None, workspace=None, tenant_id=None, timeout=30, tls_ca_file=None, ssl_context=None, read_only=False)` | `RemoteSession` | Connects to an HTTP(S) coordinator (`timeout` sets per-socket timeout in seconds; `tls_ca_file` or `ssl_context` customizes TLS verification; `read_only=True` blocks writes on the coordinator). |
| `sql(sql, params=None, *, stage_execution_mode=None, timeout=None)` | `QueryResult` | Submits `sql` with `result_mode="stream_arrow"` (falling back automatically for multi-statement or DDL/DML scripts; optional positive `timeout` seconds forwards to `limits.timeout_ms`) and returns a streaming `QueryResult`. |
| `submit(sql, params=None, *, stage_execution_mode=None)` | `Job` | Submits an asynchronous remote job (`stage_execution_mode`: `"auto"`, `"interactive"`, or `"batch"`) and returns its `Job` handle immediately. |
| `resume(job_id, *, coordinator_id)` | `Job` | Retrieve metadata for the original job with `remote.resume(**job.reference)`. |
| `apply_workspace(workspace)` | `None` | Applies Goosefile text, a file path, or a JSON-compatible `dict` into the session's per-request `workspace` overlay (validated under `RemoteUntrusted` rules). |
| `mount(name, kind, uri, **options)` | `None` | Adds or replaces a mount entry (`iceberg_rest`, `iceberg`, `directory`, `goose`, `sample`) in the session's workspace overlay. |
| `unmount(name)` | `None` | Removes `name` from the session's workspace mounts. |
| `session(*, workspace=None, tenant_id=None)` | `RemoteSession` | Clones a child `RemoteSession` inheriting connection settings and optionally overriding `workspace` or `tenant_id`. |
| `cursor()` | `Cursor` | Returns a DB-API `Cursor` backed by this `RemoteSession`. |
| `progress()` | `dict` | Fetches the latest progress dictionary for the most recently submitted job (or `{"phase": "idle"}`). |
| `cancel()` / `close()` | `None` | Cancels the last submitted job or closes the session. |

### `Job` Handle

`submit(...)` returns a `Job` on both local sessions and `RemoteSession`. Pressing `Ctrl-C` (`KeyboardInterrupt`) during `wait()` or `result()` automatically sends a cancellation request before re-raising.

| Property / Method | Return Type | Availability | Description |
| --- | --- | --- | --- |
| `.reference` | `dict` | Remote | JSON-compatible job ID and coordinator ID. |
| `preview(limit=10, *, offset=0)` | `QueryResult` | Remote | Fetch one page of a retained result. Offsets start at zero. |
| `sql(sql, params=None, *, alias="prior")` | `QueryResult` | Remote | Execute a read query using the retained result as a table. The coordinator enforces input size and ownership checks. |
| `to_local(target, alias, *, max_bytes=64<<20, max_rows=None)` | `dict` | Remote | Explicitly materialize a bounded retained result into an embedded `Database` or `Session` as table `alias`; rejects oversized results before transfer and on the wire. |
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
