# C11 ABI Reference (`goose.h`)

`goose-dataframe` exports a stable, **16-function** C11 ABI (`crates/goose-dataframe/include/goose.h`) paired with the standard Apache Arrow C Data (`ArrowSchema`, `ArrowArray`) and Arrow C Stream (`ArrowArrayStream`) interfaces. Embedders link against `libgoose_dataframe` (`.so`, `.dylib`, or `.dll`) to run vectorized SQL in-process without serialization copies.

## Header, Version Macros & Opaque Handles

Include `goose.h` in C11 or C++ callers (`extern "C"` guards and `ARROW_C_DATA_INTERFACE` / `ARROW_C_STREAM_INTERFACE` include guards are built in):

- **Version macros**: `GOOSE_ABI_VERSION` (`1`), `GOOSE_VERSION_MAJOR` (`0`), `GOOSE_VERSION_MINOR` (`1`), `GOOSE_VERSION_PATCH` (`0`), and `GOOSE_VERSION_STRING` (`"0.1.0"`).
- **`GooseDatabase`**: Thread-safe shared database instance owning the memory pool hierarchy, morsel thread pool, object cache, and durable catalog mounts.
- **`GooseSession`**: Isolated execution context with Copy-on-Write workspace state, temporary tables, WFQ tenant tag, and per-session error state.

## Options, Progress & `struct_size` Compatibility Rule

Every non-opaque C struct with a `struct_size` field must be zero-initialized with `struct_size = sizeof(...)` before every call so newer `libgoose_dataframe` builds can append trailing fields without breaking compiled binaries:

```c
GooseDbOptions db_opts = {0};
db_opts.struct_size = sizeof(GooseDbOptions);
db_opts.memory_limit_bytes = 512ULL * 1024 * 1024;
db_opts.num_threads = 4;
/* disallow_local_paths defaults to 0 (local filesystem paths permitted). */
```

Passing a non-`NULL` struct whose `struct_size` is smaller than the library's `v1.0` baseline size fails cleanly (`NULL` handle from `goose_*_open`, or `-1` from query/progress functions) instead of reading uninitialized memory. Newer `1.x` libraries accept older `1.0` prefixes and zero-extend missing trailing fields; older libraries reject a larger caller struct if any trailing byte past `sizeof(T)` is non-zero so unsupported options are never silently ignored. `goose_session_progress` and `goose_session_job_progress` write the supported prefix, set `struct_size` to the populated byte length, and zero any extra caller tail bytes. Passing `NULL` for `options` in `goose_db_open`, `goose_session_open`, or `goose_session_query_arrow_stream_with_options` uses engine defaults.

### `GooseDbOptions`

| Field | C Type | Default (`0` / `NULL`) | Description |
| --- | --- | --- | --- |
| `struct_size` | `size_t` | Required (`sizeof(GooseDbOptions)`) | ABI layout size check. |
| `memory_limit_bytes` | `uint64_t` | `0` (80% host/cgroup default) | Database-wide execution memory pool limit in bytes. |
| `num_threads` | `size_t` | `0` (host CPU count) | Morsel worker thread count. |
| `scratch_dir` | `const char*` | `NULL` (zero disk writes) | UTF-8 directory path enabling `<dir>/spill` and `<dir>/cache`. |
| `workspace_dsl` | `const char*` | `NULL` | Inline TOML, JSON object, or `{"dsl":"...","base_dir":"/abs/dir"}` [Goosefile](../workspace-dsl.md) applied at open time. |
| `disallow_local_paths` | `int` | `0` (permitted) | Non-zero confines SQL and workspace mounts so ad-hoc local filesystem paths are rejected. |

### `GooseSessionOptions`

| Field | C Type | Default (`0` / `NULL`) | Description |
| --- | --- | --- | --- |
| `struct_size` | `size_t` | Required (`sizeof(GooseSessionOptions)`) | ABI layout size check. |
| `memory_limit_bytes` | `uint64_t` | `0` (inherits database pool) | Optional per-session memory cap clamped under the database limit. |
| `num_threads` | `size_t` | `0` (inherits database threads) | Optional per-session concurrency cap. |
| `read_only` | `int` | `0` (writable) | Non-zero rejects DDL/DML writes and enforces `RemoteUntrusted` workspace rules. |
| `tenant_id` | `const char*` | `NULL` (`"default"`) | UTF-8 tenant identifier (`1..=128` ASCII `[A-Za-z0-9-_.:@/]`). |
| `timeout_ms` | `uint64_t` | `0` (inherit workspace limit) | Per-query timeout in milliseconds (`0` = no session override; capped by workspace limits). |

### `GooseTableBinding` & `GooseQueryOptions`

Pass `GooseQueryOptions` to `goose_session_query_arrow_stream_with_options` to set a per-query timeout, enforce a cancel-epoch race guard, or bind borrowed statement-local Arrow tables without mutating session state:

| Struct / Field | C Type | Default (`0` / `NULL`) | Description |
| --- | --- | --- | --- |
| `GooseTableBinding.name` | `const char*` | Required | UTF-8 table identifier bound for the duration of the query call. |
| `GooseTableBinding.schema` | `const struct ArrowSchema*` | Required | Borrowed Arrow schema (caller retains ownership and releases afterward). |
| `GooseTableBinding.batches` | `const struct ArrowArray*` | `NULL` if `num_batches == 0` | Borrowed array of Arrow record batches. |
| `GooseTableBinding.num_batches` | `size_t` | `0` | Number of batches in `batches`. |
| `GooseQueryOptions.struct_size` | `size_t` | Required (`sizeof(GooseQueryOptions)`) | ABI layout size check. |
| `GooseQueryOptions.timeout_ms` | `uint64_t` | `0` (inherit) | Per-query timeout in milliseconds (capped by session and workspace limits). |
| `GooseQueryOptions.has_cancel_epoch` | `int` | `0` | Non-zero requires the session's current cancel epoch to equal `cancel_epoch` at submission. |
| `GooseQueryOptions.cancel_epoch` | `uint64_t` | `0` | Expected cancel epoch (must be `0` when `has_cancel_epoch == 0`). |
| `GooseQueryOptions.table_bindings` | `const GooseTableBinding*` | `NULL` | Borrowed array of statement-local Arrow table bindings. |
| `GooseQueryOptions.num_table_bindings` | `size_t` | `0` | Number of entries in `table_bindings`. |

### `GooseProgress` & `GooseJobProgress`

| Field | C Type | Description |
| --- | --- | --- |
| `GooseProgress.struct_size` | `size_t` | Caller initializes to `sizeof(GooseProgress)` (or `sizeof(GooseJobProgress)` when nested in `GooseJobProgress`). |
| `phase` | `uint32_t` | `0` idle, `1` planning, `2` running, `3` succeeded, `4` failed, `5` cancelled. |
| `current_stage`, `total_stages` | `uint64_t` | Active and discovered stage counters. |
| `splits_done`, `splits_total` | `uint64_t` | Completed and scheduled scan splits. |
| `rows_scanned`, `bytes_scanned` | `uint64_t` | Cumulative rows and bytes read by scan operators. |
| `spilled_bytes` | `uint64_t` | Cumulative bytes written to `<scratch_dir>/spill`. |
| `remaining_table_bytes` | `uint64_t` | Remaining scan budget in bytes, or `UINT64_MAX` when no byte budget applies. |
| `GooseJobProgress.progress` | `GooseProgress` | Embedded progress snapshot (`progress.struct_size` initialized to `sizeof(GooseJobProgress)`). |
| `GooseJobProgress.abi_version` | `uint64_t` | Runtime ABI version reported alongside the snapshot. |
| `GooseJobProgress.cancel_epoch` | `uint64_t` | Monotonic session cancellation epoch usable with `GooseQueryOptions.cancel_epoch`. |

## Exported Functions (16 `GOOSE_API` Symbols)

All string arguments must be valid NUL-terminated UTF-8 (or `NULL` where optional). Integer status functions return `0` on success and `-1` on error (recording diagnostics retrievable via `goose_session_last_error`, `goose_session_last_error_json`, or `goose_last_error_json`). Panics across the FFI boundary are caught and converted into typed internal errors.

| Function Signature | Return Value | Contract |
| --- | --- | --- |
| `const char* goose_version(void)` | Static UTF-8 string | Returns the static NUL-terminated library version (`"0.1.0"`). Never `NULL`; never free. |
| `uint32_t goose_abi_version(void)` | `uint32_t` | Returns the runtime C ABI version (matches `GOOSE_ABI_VERSION`). |
| `GooseDatabase* goose_db_open(const char* uri_or_path, const GooseDbOptions* options, const char** out_error)` | `GooseDatabase*` or `NULL` | Opens `:memory:` (`NULL` / `""`), a `.goose` file, a directory, or `sample://`. Sets `*out_error` to `NULL` on success or a URI-redacted thread-local message on failure; also populates `goose_last_error_json()`. |
| `void goose_db_close(GooseDatabase* db)` | `void` | Releases `db` (`NULL` is a no-op). Child sessions and open Arrow streams retain internal references safely. |
| `GooseSession* goose_session_open(GooseDatabase* db, const GooseSessionOptions* options, const char** out_error)` | `GooseSession*` or `NULL` | Opens a session on `db` (`NULL` `db` creates a private in-memory database retained by the session and its streams). Failure populates `*out_error` and `goose_last_error_json()`. |
| `void goose_session_close(GooseSession* session)` | `void` | Releases `session` (`NULL` is a no-op). Call only after all concurrent operations on `session` have returned. |
| `int goose_session_apply_workspace(GooseSession* session, const char* dsl_text)` | `0` or `-1` | Replaces the session workspace by parsing and applying [Goosefile](../workspace-dsl.md) text or `{"dsl":...,"base_dir":...}` JSON. |
| `int goose_session_import_arrow_stream(GooseSession* session, const char* table_name, struct ArrowArrayStream* stream)` | `0` or `-1` | Imports `stream` as `table_name`. **Consumes ownership of `stream` on both success and failure.** |
| `int goose_session_query_arrow_stream(GooseSession* session, const char* sql, const struct ArrowSchema* params_schema, const struct ArrowArray* params_row, struct ArrowArrayStream* out_stream)` | `0` or `-1` | Executes `sql` with optional bound parameters and writes an owned `ArrowArrayStream` into `*out_stream`. |
| `int goose_session_query_arrow_stream_with_options(GooseSession* session, const char* sql, const struct ArrowSchema* params_schema, const struct ArrowArray* params_row, const GooseQueryOptions* options, struct ArrowArrayStream* out_stream)` | `0` or `-1` | Like `goose_session_query_arrow_stream`, with explicit `GooseQueryOptions` (`timeout_ms`, `cancel_epoch`, and borrowed statement-local `table_bindings`). `NULL` `options` uses defaults. |
| `int goose_session_cancel(GooseSession* session)` | `0` or `-1` | Requests lock-free cancellation of the active query on `session` and advances its cancel epoch (`-1` only if `session` is `NULL`). |
| `int goose_session_progress(const GooseSession* session, GooseProgress* out_progress)` | `0` or `-1` | Atomically snapshots execution counters into `*out_progress`. |
| `int goose_session_job_progress(const GooseSession* session, GooseJobProgress* out_progress)` | `0` or `-1` | Atomically snapshots execution counters plus `abi_version` and `cancel_epoch` into `*out_progress`. |
| `const char* goose_session_last_error(const GooseSession* session)` | UTF-8 string or `NULL` | Returns the URI-redacted plain-text message for the last failed operation on `session`, or `NULL` if the last operation succeeded. |
| `const char* goose_session_last_error_json(const GooseSession* session)` | UTF-8 JSON or `NULL` | Returns a URI-redacted structured JSON error report for the last failed operation on `session`, or `NULL` if none. |
| `const char* goose_last_error_json(void)` | UTF-8 JSON or `NULL` | Returns URI-redacted structured JSON for the last thread-local error (such as from `goose_db_open`, `goose_session_open`, or a `NULL`-session call), or `NULL` if the last call succeeded. |

## Structured Error JSON & Stream Error Format

When a session call returns `-1`, `goose_session_last_error_json(session)` serializes GooseDB's typed `ErrorReport` with automatic URI credential redaction (and `goose_last_error_json()` covers open-time or `NULL`-session errors on the current thread). A subsequent successful `goose_session_apply_workspace`, `goose_session_import_arrow_stream`, or `goose_session_query_arrow_stream*` call clears both `goose_session_last_error` and `goose_session_last_error_json` back to `NULL`.

When `out_stream->get_schema` or `out_stream->get_next` returns non-zero, `out_stream->get_last_error(out_stream)` returns a URI-redacted string formatted as:

```text
GooseError:{"error":"...","error_code":"...","category":"...","retryable":false}
```

The JSON payload after the `GooseError:` prefix follows the exact schema below. Mid-stream errors from `get_next` also update `goose_session_last_error` and `goose_session_last_error_json` on the originating session while it remains open.

| JSON Field | Type | Description |
| --- | --- | --- |
| `error` | `string` | Top-level human-readable diagnostic message (with sensitive URI tokens redacted). |
| `error_code` | `string` | Stable snake_case `goose_ir::ErrorCode` identifier (for example `"division_by_zero"`, `"invalid_sql"`, `"memory_limit_exceeded"`). |
| `category` | `string` | High-level error classification derived from `error_code`. |
| `retryable` | `boolean` | `true` only when retrying the same operation can succeed without modifying the query or inputs. |
| `context` | `object` (optional) | Execution origin metadata (`query_id`, `stage_id`, `attempt`, `worker_id`, `operator`) when available. |
| `causes` | `array<object>` | Chained cause frames (`code`, `message`, optional repo-relative `location`) from inner subsystems. |
| `truncated` | `boolean` | `true` if deep cause or context chains were capped during report construction. |

## Arrow C Data & Stream Ownership Rules

1. **`goose_session_import_arrow_stream` (caller → GooseDB transfer)**: Ownership of `*stream` transfers unconditionally to GooseDB on entry. GooseDB invokes `stream->release(stream)` whether the import succeeds or fails; the caller must not invoke `release` again.
2. **`goose_session_query_arrow_stream*` parameters & table bindings (borrowed)**: `params_schema` and `params_row` must either both be `NULL` (unparameterized SQL) or describe a one-row Arrow `Struct` array (`+s`) whose child field names match `$param` (or positional) placeholders. Both parameter pointers and any `GooseQueryOptions.table_bindings` are borrowed only for the duration of the query submission call; the caller retains ownership and releases them afterward.
3. **`goose_session_query_arrow_stream*` output (GooseDB → caller transfer)**: On a `0` return, `*out_stream` holds a live, lazy `ArrowArrayStream` initialized with the planned output schema without blocking on the first result batch. Call `out_stream->get_schema` immediately, or call `goose_session_cancel` before pulling. Pull batches on demand via `out_stream->get_next(out_stream, &batch)` until `batch.release == NULL` (end-of-stream), release each non-empty `ArrowArray` and `ArrowSchema`, and always call `out_stream->release(out_stream)` when finished. Pass an empty or uninitialized slot; on a `-1` return, GooseDB clears `*out_stream` and sets `release` to `NULL`.

## Thread-Local Error Lifetime & Concurrency

- **Thread-local diagnostic lifetime**: Strings written to `*out_error` and pointers returned by `goose_session_last_error`, `goose_session_last_error_json`, or `goose_last_error_json` reside in thread-local buffers managed by `libgoose_dataframe`. Never pass them to `free()`. Each pointer stays valid on the calling OS thread until the next open or error lookup on that same thread; copy the bytes immediately if you need to retain them longer.
- **Concurrent progress & cancellation**: `goose_session_cancel`, `goose_session_progress`, and `goose_session_job_progress` read and update atomic state without locking the session context. Another thread may call them safely while `goose_session_query_arrow_stream*` or `out_stream->get_next` is executing, provided `goose_session_close` is not called until all concurrent calls and streams using `session` have completed.
