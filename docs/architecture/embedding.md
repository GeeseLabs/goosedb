---
title: "14. Embedding Surfaces: Rust, C11 ABI & Python"
description: How goose-dataframe bridges the zero-I/O core to goose-io, isolates multiple in-process Databases, exports a 16-symbol Arrow C Stream C11 ABI, and powers dependency-free pygoose.
---

# 14. Embedding Surfaces: Rust, C11 ABI & Python

Embedding an analytical database inside Python, C, or another Rust service breaks down when the library relies on process-global singletons (so two callers clobber each other's settings or caches), copies every row across FFI into host language objects, or breaks binary compatibility every minor release.

**`goose-dataframe`** wraps the shared **`goose-session`** runtime (which wires GooseDB's zero-I/O core—`goose-sql`, `goose-optimizer`, `goose-exec`—to `goose-io`) in an embeddable `Database` / `Session` API and C11 ABI. Every in-process surface—the Rust crate, the C11 shared library (`goose.h`), the zero-dependency Python package (`pygoose`), and the `goose` CLI itself—sits on top of this exact API, while `goose-control` depends directly on `goose-session` without pulling `goose-dataframe`.

User guides: [Rust & C11 ABI](../guide/embed/c-abi-and-rust.md), [Python (`pygoose`)](../guide/embed/python.md), [HTTP, TypeScript & Go SDKs](../guide/embed/sdks.md).

## `Database` and Copy-on-Write `Session`

In Rust, embedding starts with two clean ownership types:

- **`Database` (`Arc<Database>`):** one completely isolated engine instance owning its own `GlobalContext`, `MemoryPool` root, `HostIoScheduler`, and two-tier object cache. Creating two `Database` instances inside one process shares **zero** mutable state.
- **`Session`:** a single caller's view of a `Database`. Sessions are **copy-on-write**—cloning or opening a new session inherits the current catalog/settings cheaply and copies only what that session mutates.

A `Session` exposes a compact, composable lifecycle:

- `set_workspace`: parses and applies a TOML or JSON `Goosefile` under the session's `TrustPosture`.
- `import_arrow_stream`: registers an in-memory Arrow C Stream as a queryable table with zero row copies.
- `query`: runs one SQL statement and returns a pull-based **`QueryStream`** that propagates deadlines and cancellation down into the engine (and pulls distributed results through a bounded buffer when routed to a Flock).
- `execute_sql_script`: runs semicolon-separated statements sequentially.
- `progress` and `cancel`: inspect **`ExecutionProgressSnapshot`** or abort a running query **lock-free** from another thread.

## The 16-Symbol C11 ABI (`goose.h`)

Rather than exposing dozens of fragile Rust types or inventing a proprietary row format, GooseDB's C ABI makes three stability bets:

1. **Minimal surface (16 `extern "C"` symbols):** every handle is opaque, every option struct starts with `struct_size` for additive forward/backward ABI evolution, and structured diagnostics are retrievable alongside plain text via **`goose_session_last_error_json`**.
2. **Zero-copy Arrow C Data / Stream interchange:** query inputs, query outputs, and even typed SQL parameters (passed as an Arrow struct with format string `"+s"`) cross the FFI boundary using the standard Arrow C Data / Arrow C Stream interfaces.
3. **Allocator-safe buffer ownership:** every exported Arrow buffer carries a release callback tied to the exact Rust allocator (jemalloc on Linux glibc, system allocator elsewhere) that allocated it—so consumers can hold onto results safely even after closing the `Session` or `Database` ([Ch. 8: Memory](./memory.md#process-allocator)).

Full symbol contract: [C11 ABI Reference](../reference/clients/c-abi.md).

## Zero-Dependency Python (`pygoose`) & Remote SDKs

- **`pygoose` (`python/`):** declares **`dependencies = []`**—not even `pyarrow` is required to install or query. It loads `libgoose_dataframe` directly through Python's standard-library `ctypes` and exchanges Arrow streams with PyArrow, Polars, DuckDB-compatible consumers, or pandas via standard **`PyCapsule`s named `"arrow_array_stream"`**. Prebuilt wheels cover `manylinux_2_28_*`, `macosx_14_0_arm64`, and `win_amd64`, alongside a clean sdist. On remote connections, `pygoose` also supports `result_mode="stream_arrow"` live cursors ([Ch. 13: Coordinator](./coordinator.md#results)).
- **TypeScript & Go SDKs (`sdks/`):** talk to any coordinator over plain HTTP (`POST /api/v1/jobs` + `/results`), decoding lossless NDJSON results against the job's declared schema with zero native compilation required.

## Code Entry Points & Next Steps

- `crates/goose-session/src/context.rs`, `stream.rs`: shared `SessionContext`, catalog/mount runtime, and pull-based `RecordBatchStream`.
- `crates/goose-dataframe/src/database.rs`: Rust `Database`, copy-on-write `Session`, and `QueryStream`.
- `crates/goose-dataframe/src/ffi.rs` and `crates/goose-dataframe/include/goose.h`: 16-symbol C11 ABI and `goose_session_last_error_json`.
- `python/`: zero-dependency `pygoose` bindings and Arrow `PyCapsule` bridge.
- `sdks/`: TypeScript and Go HTTP clients.
- **Previous:** [← 13. Coordinator & CLI](./coordinator.md) · **Next:** [15. Security & Multi-Tenancy →](./security.md)
