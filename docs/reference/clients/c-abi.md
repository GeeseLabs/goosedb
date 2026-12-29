---
title: C11 ABI (goose.h)
description: Complete 16-symbol C11 ABI specification (goose.h) — opaque handles, struct_size prefix negotiation, statement-local Arrow table bindings, structured JSON error reports, and Arrow C Stream ownership contracts.
---

# C11 ABI (`goose.h`)

`goose-dataframe` exports a stable **16-symbol** C11 ABI defined in `crates/goose-dataframe/include/goose.h`, built directly on the standard Apache Arrow C Data (`ArrowSchema`, `ArrowArray`) and Arrow C Stream (`ArrowArrayStream`) interfaces. Applications link `libgoose_dataframe` (`.so`, `.dylib`, `.dll`) to execute vectorized analytical SQL in-process without serialization copies.

## Header Macros & Opaque Handles

`goose.h` wraps declarations in `extern "C"` for C++ callers and guards `ArrowSchema`, `ArrowArray`, and `ArrowArrayStream` under `ARROW_C_DATA_INTERFACE` and `ARROW_C_STREAM_INTERFACE`:

- **Version constants**: `GOOSE_ABI_VERSION` (`1`), `GOOSE_VERSION_MAJOR` (`0`), `GOOSE_VERSION_MINOR` (`1`), `GOOSE_VERSION_PATCH` (`0`), `GOOSE_VERSION_STRING` (`"0.1.0"`).
- **`GooseDatabase`**: Thread-safe shared database instance owning the root `MemoryPool`, morsel thread pool, L1/L2 object cache, and baseline catalogs.
- **`GooseSession`**: Isolated Copy-on-Write SQL session owning temporary tables, active workspace overlay, WFQ tenant label, cancel epoch, and per-session diagnostic state.

## `struct_size` ABI Compatibility Contract

Every options and progress struct begins with `size_t struct_size` (or an embedded `GooseProgress` whose first field is `struct_size`). Zero-initialize the struct and set `struct_size = sizeof(...)` before every call:

```c
GooseDbOptions db_opts = {0};
db_opts.struct_size = sizeof(GooseDbOptions);
db_opts.memory_limit_bytes = 512ULL * 1024 * 1024;
db_opts.num_threads = 4;
```

- **Smaller `struct_size` than `v1.0` baseline**: Rejected cleanly (`NULL` from `goose_*_open`, `-1` from query/progress calls).
- **Forward & backward `1.x` minor evolution**: Newer libraries zero-extend older `1.0` caller prefixes; older libraries accept larger caller structs when all trailing bytes past `sizeof(T)` are zero and fail explicitly if any unknown trailing byte is non-zero.
- **Progress output structs**: `goose_session_progress` and `goose_session_job_progress` write `min(caller_size, known_size)` bytes, update `struct_size` to the populated byte length, and zero any remaining caller tail bytes.
- **`NULL` options**: Passing `NULL` for `options` in `goose_db_open`, `goose_session_open`, or `goose_session_query_arrow_stream_with_options` selects engine defaults.

## C Struct Definitions

### `GooseDbOptions`

| Field | C Type | Zero / `NULL` Default | Description |
| --- | --- | --- | --- |
| `struct_size` | `size_t` | `sizeof(GooseDbOptions)` | ABI struct size check. |
| `memory_limit_bytes` | `uint64_t` | `0` (`80%` host/cgroup RAM) | Database-wide execution `MemoryPool` limit in bytes. |
| `num_threads` | `size_t` | `0` (host/cgroup CPUs) | Morsel execution driver thread count. |
| `scratch_dir` | `const char*` | `NULL` (zero disk writes) | UTF-8 directory enabling `<dir>/spill` and `<dir>/cache`. |
| `workspace_dsl` | `const char*` | `NULL` | Inline [`Goosefile.toml`](../workspace-dsl.md) TOML, JSON workspace object, or `{"dsl":"...","base_dir":"/abs/dir"}`. |
| `disallow_local_paths` | `int` | `0` (local paths allowed) | Non-zero confines SQL and workspace catalogs against ad-hoc local filesystem access (`allow_local_paths = false`). |

### `GooseSessionOptions`

| Field | C Type | Zero / `NULL` Default | Description |
| --- | --- | --- | --- |
| `struct_size` | `size_t` | `sizeof(GooseSessionOptions)` | ABI struct size check. |
| `memory_limit_bytes` | `uint64_t` | `0` (inherit database limit) | Per-session memory cap clamped to the database pool. |
| `num_threads` | `size_t` | `0` (inherit database threads) | Per-session concurrency cap. |
| `read_only` | `int` | `0` (read-write) | Non-zero blocks DDL/DML writes and enforces `RemoteUntrusted` workspace rules. |
| `tenant_id` | `const char*` | `NULL` (`"default"`) | NUL-terminated ASCII tenant label (`1..=128` chars in `[A-Za-z0-9-_.:@/]`). |
| `timeout_ms` | `uint64_t` | `0` (inherit workspace limit) | Per-query deadline in milliseconds (clamped by workspace limits). |

### `GooseTableBinding` & `GooseQueryOptions`

| Struct / Field | C Type | Zero / `NULL` Default | Description |
| --- | --- | --- | --- |
| `GooseTableBinding.name` | `const char*` | Required | Statement-local SQL table name. |
| `GooseTableBinding.schema` | `const struct ArrowSchema*` | Required | Borrowed Arrow schema (caller retains ownership). |
| `GooseTableBinding.batches` | `const struct ArrowArray*` | `NULL` when `num_batches == 0` | Borrowed array of Arrow record batches. |
| `GooseTableBinding.num_batches` | `size_t` | `0` | Batch count in `batches`. |
| `GooseQueryOptions.struct_size` | `size_t` | `sizeof(GooseQueryOptions)` | ABI struct size check. |
| `GooseQueryOptions.timeout_ms` | `uint64_t` | `0` (inherit) | Per-query timeout in milliseconds (clamped by session and workspace limits). |
| `GooseQueryOptions.has_cancel_epoch` | `int` | `0` | Non-zero requires the session's cancel epoch at submission to match `cancel_epoch`. |
| `GooseQueryOptions.cancel_epoch` | `uint64_t` | `0` | Expected cancel epoch (must be `0` when `has_cancel_epoch == 0`). |
| `GooseQueryOptions.table_bindings` | `const GooseTableBinding*` | `NULL` | Borrowed statement-local Arrow table array. |
| `GooseQueryOptions.num_table_bindings` | `size_t` | `0` | Number of entries in `table_bindings`. |

### `GooseProgress` & `GooseJobProgress`

| Field | C Type | Description |
| --- | --- | --- |
| `GooseProgress.struct_size` | `size_t` | Set to `sizeof(GooseProgress)` (or `sizeof(GooseJobProgress)` for `goose_session_job_progress`). |
| `phase` | `uint32_t` | `0` idle, `1` planning, `2` running, `3` succeeded, `4` failed, `5` cancelled. |
| `current_stage`, `total_stages` | `uint64_t` | Current and discovered stage counts. |
| `splits_done`, `splits_total` | `uint64_t` | Completed and total scan splits. |
| `rows_scanned`, `bytes_scanned`, `spilled_bytes` | `uint64_t` | Cumulative scan row/byte and disk-spill byte counters. |
| `remaining_table_bytes` | `uint64_t` | Remaining scan byte budget (`UINT64_MAX` when unbounded). |
| `GooseJobProgress.progress` | `GooseProgress` | Embedded `GooseProgress` prefix. |
| `GooseJobProgress.abi_version` | `uint64_t` | Runtime ABI version (`GOOSE_ABI_VERSION`). |
| `GooseJobProgress.cancel_epoch` | `uint64_t` | Current monotonic session cancel epoch. |

## Exported Functions (16 `GOOSE_API` Symbols)

Integer-returning functions return `0` on success and `-1` on error. Rust panics are caught at the FFI boundary and converted into structured internal errors.

| Signature | Return | Contract |
| --- | --- | --- |
| `const char* goose_version(void)` | Static UTF-8 | Library version string (`"0.1.0"`). Never `NULL`; never free. |
| `uint32_t goose_abi_version(void)` | `uint32_t` | Runtime ABI version (`1`). |
| `GooseDatabase* goose_db_open(const char* uri_or_path, const GooseDbOptions* options, const char** out_error)` | Handle or `NULL` | Opens `:memory:` (`NULL`/`""`), local directory, object-store prefix, Iceberg REST URL, or `sample://`. Failure sets URI-redacted `*out_error` and `goose_last_error_json()`. |
| `void goose_db_close(GooseDatabase* db)` | `void` | Releases `db` (`NULL` is a no-op; open sessions and streams retain internal references). |
| `GooseSession* goose_session_open(GooseDatabase* db, const GooseSessionOptions* options, const char** out_error)` | Handle or `NULL` | Opens a session on `db` (`NULL` `db` creates a private in-memory database). Failure sets `*out_error` and `goose_last_error_json()`. |
| `void goose_session_close(GooseSession* session)` | `void` | Releases `session` (`NULL` is a no-op; call only after all concurrent calls on `session` return). |
| `int goose_session_apply_workspace(GooseSession* session, const char* dsl_text)` | `0` or `-1` | Replaces the session workspace from `Goosefile.toml` text, JSON object, or `{"dsl":...,"base_dir":...}`. |
| `int goose_session_import_arrow_stream(GooseSession* session, const char* table_name, struct ArrowArrayStream* stream)` | `0` or `-1` | Imports `stream` as session table `table_name`. **Consumes `stream` ownership on both success and failure.** |
| `int goose_session_query_arrow_stream(GooseSession* session, const char* sql, const struct ArrowSchema* params_schema, const struct ArrowArray* params_row, struct ArrowArrayStream* out_stream)` | `0` or `-1` | Plans `sql` with optional borrowed parameters and writes an owned lazy `ArrowArrayStream` to `*out_stream`. |
| `int goose_session_query_arrow_stream_with_options(GooseSession* session, const char* sql, const struct ArrowSchema* params_schema, const struct ArrowArray* params_row, const GooseQueryOptions* options, struct ArrowArrayStream* out_stream)` | `0` or `-1` | Like `goose_session_query_arrow_stream` with per-query `timeout_ms`, `cancel_epoch`, and borrowed `table_bindings`. |
| `int goose_session_cancel(GooseSession* session)` | `0` or `-1` | Thread-safe lock-free cancellation of the active query and cancel-epoch increment (`-1` only if `session == NULL`). |
| `int goose_session_progress(const GooseSession* session, GooseProgress* out_progress)` | `0` or `-1` | Thread-safe atomic progress snapshot. |
| `int goose_session_job_progress(const GooseSession* session, GooseJobProgress* out_progress)` | `0` or `-1` | Thread-safe atomic progress snapshot including `abi_version` and `cancel_epoch`. |
| `const char* goose_session_last_error(const GooseSession* session)` | UTF-8 or `NULL` | URI-redacted plain-text error for the last failed operation on `session` (`NULL` after a successful operation). |
| `const char* goose_session_last_error_json(const GooseSession* session)` | UTF-8 JSON or `NULL` | URI-redacted structured JSON error report for the last failed operation on `session`. |
| `const char* goose_last_error_json(void)` | UTF-8 JSON or `NULL` | URI-redacted structured JSON for the last thread-local open or `NULL`-session failure. |

## Ownership, Concurrency & Structured Errors

- **Arrow ownership**: `goose_session_import_arrow_stream` always invokes `stream->release(stream)`. `params_schema`, `params_row` (a 1-row Arrow `+s` struct), and `table_bindings` are borrowed only until `goose_session_query_arrow_stream*` returns. On a `0` query return, the caller owns `*out_stream` and must release every pulled `ArrowArray` / `ArrowSchema` and `out_stream->release(out_stream)` (on `-1`, `out_stream->release` is cleared to `NULL`).
- **Stream & JSON error schema**: When `out_stream->get_schema` or `get_next` returns non-zero, `out_stream->get_last_error(out_stream)` returns `"GooseError:<json>"` (and updates `goose_session_last_error*`), where `<json>` contains `error` (`string`), `error_code` (`string`), `category` (`string`), `retryable` (`bool`), optional `context` (`query_id`, `stage_id`, `attempt`, `worker_id`, `operator`), `causes` (`array`), and `truncated` (`bool`).
- **Thread-local string lifetime**: Pointers written to `*out_error` or returned by `goose_*_last_error*` live in library-owned thread-local buffers. Never pass them to `free()`; copy them before the next open or error lookup on the same OS thread.
- **Concurrency**: `goose_session_cancel`, `goose_session_progress`, and `goose_session_job_progress` may run concurrently from another thread while a query or `out_stream->get_next` is active, provided `goose_session_close` waits until all concurrent calls finish.
