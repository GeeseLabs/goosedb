# Embedding API

`goose-dataframe` is the API for running GooseDB inside another program. The Rust API, the C library, the Python package and the `goose` CLI are all built on it. It connects the engine core to `goose-io`, which is why it is the one crate that depends on both. User guides: [C ABI and Rust](../guide/embed/c-abi-and-rust.md), [Python](../guide/embed/python.md), [SDKs](../guide/embed/sdks.md).

## Database and Session

A `Database` is one engine instance. It is shared as `Arc<Database>` and owns its own global context and cache, so two databases in one process do not share state.

A `Session` is one user's view of a database. Sessions are copy-on-write: a new session starts from the current state and copies only what it changes.

A session can:

- apply a workspace (`apply_workspace*`);
- import an Arrow stream as a table (`import_arrow_stream`);
- run one statement with `query`, which returns a result stream (`QueryStream`);
- run a script of several statements (`execute_sql_script`);
- report progress and cancel the running query, without taking a lock (`progress`, `cancel`).

A `QueryStream` passes deadlines and cancellation down to the query. For a distributed query, it pulls results with a bounded buffer. Progress is returned as an `ExecutionProgressSnapshot`.

## C ABI

The C library exports 16 `extern "C"` functions, declared in `goose.h` for C11 callers. Alongside plain-text error messages, `goose_session_last_error_json` returns structured JSON diagnostics for the last session error.

Results and inputs use the Arrow C Stream interface. Parameters are passed as an Arrow struct (format string `"+s"`).

Memory rules for Arrow buffers handed across the boundary are in [Memory and spilling](memory.md#process-allocator).

## Python

The Python package has no dependencies (`dependencies = []`). It calls the C library through `ctypes`. Arrow results are passed as `PyCapsule`s named `"arrow_array_stream"`.

Wheels are built for `manylinux_2_28_*`, `macosx_14_0_arm64`, and `win_amd64`, plus a clean source distribution.

On a remote connection, a query can use the `stream_arrow` result mode, which returns a live streaming cursor; see [Coordinator service](coordinator.md#results).

## Other clients

TypeScript and Go clients talk to a coordinator over HTTP. They decode NDJSON results using the job's schema.

## Code entry points

- `crates/goose-dataframe/src/database.rs`, `context.rs`, `stream.rs`: Rust API.
- `crates/goose-dataframe/src/ffi.rs`: C ABI.
- `python/`: Python package.
- `sdks/`: TypeScript and Go clients.
