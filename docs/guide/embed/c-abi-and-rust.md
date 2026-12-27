---
title: Rust & C11 ABI
description: Embed GooseDB natively in Rust with goosedb or in C, C++, Go, and Zig through the 16-symbol Arrow C Stream ABI (goose.h).
---

# Rust & C11 ABI

GooseDB embeds directly into host applications without IPC serialization or background processes. Rust programs call the minimal 7-type **`goosedb`** facade crate (`Database`, `DatabaseOptions`, `Session`, `SessionOptions`, `QueryStream`, `ExecutionProgressSnapshot`, `Error` / `Result`), while C, C++, Go, Zig, and Python bindings link against the **16-symbol** panic-safe C11 ABI exported by `goose-dataframe::ffi` and declared in `crates/goose-dataframe/include/goose.h`.

## 1. Rust Embedding (`goosedb`)

Add `goosedb` to `Cargo.toml` (from a local checkout or pinned git tag until published to crates.io):

```toml
[dependencies]
goosedb = { git = "https://github.com/GeeseLabs/GooseDB.git", package = "goosedb" }
```

`goosedb` exposes thread-safe `Arc<Database>` instances, isolated Copy-on-Write `Session` handles, and pull-based `QueryStream` iterators:

```rust
use goosedb::{Database, DatabaseOptions, SessionOptions};
use goosedb::types::ScalarValue;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let db = Database::open(":memory:", DatabaseOptions::default())?;

    // One-shot query against built-in or mounted Parquet/Iceberg tables
    let mut quick = db.query("CALL sample_query('tpch', 6)", &[])?;
    while let Some(batch) = quick.next_batch()? {
        println!("batch rows: {}", batch.active_rows());
    }

    // Open an isolated read-only session with a per-query memory ceiling
    let reader = db.session(
        SessionOptions::new()
            .with_read_only(true)
            .with_memory_limit_bytes(256 * 1024 * 1024)
            .with_tenant_id("analytics"),
    )?;

    let mut stream = reader.query(
        "SELECT o_orderpriority, SUM(o_totalprice) FROM sample.tpch.orders WHERE o_orderstatus = $status GROUP BY 1",
        &[("status", ScalarValue::Utf8("F".into()))],
    )?;
    let mut rows = 0;
    while let Some(batch) = stream.next_batch()? {
        rows += batch.active_rows();
    }

    println!(
        "rows={}, rows_scanned={}",
        rows,
        reader.progress().rows_scanned,
    );
    Ok(())
}
```

- **`Database` isolation**: Each `Database::open` handle isolates its own object cache and runtime extensions (closing warm on `Drop`) while sharing the process async I/O pool. Configure a baseline `Goosefile` at open time with `DatabaseOptions::new().with_workspace(dsl)`.
- **`Session` concurrency**: Multiple `Session` handles share the parent `Database` object cache and multi-tenant fair scheduler (`WfqClock`) while keeping workspace mounts (updated via `session.set_workspace(dsl)`), settings, and `TEMP` tables isolated.
- **Lifecycle & cancellation**: Dropping a `QueryStream` early cancels remaining execution; another thread can call `session.cancel()` or read `session.progress()` lock-free at any time.

## 2. C11 ABI (`libgoose_dataframe` & `goose.h`)

Build `libgoose_dataframe` from source or export Linux artifacts via Docker, then compile and link your C11 caller:

```sh
cargo build --locked --release -p goose-dataframe
cc -std=c11 main.c -Icrates/goose-dataframe/include -Ltarget/release -lgoose_dataframe -Wl,-rpath,"$PWD/target/release" -o goose_demo

# Or export Linux libgoose_dataframe.{so,a} + goose.h via Docker:
docker build --target cabi --output dist .
```

### Lifecycle & Arrow C Stream Contract

`goose.h` exports **16** C functions covering library & ABI version lookup (`goose_version`, `goose_abi_version`), database and session lifecycles, Goosefile configuration, zero-copy Arrow C Stream import and query execution (including per-query `GooseQueryOptions` with `timeout_ms`, `cancel_epoch`, and borrowed `GooseTableBinding`), lock-free cancellation and progress snapshots (`goose_session_progress`, `goose_session_job_progress`), and plain-text or structured JSON error inspection (`goose_session_last_error`, `goose_session_last_error_json`, `goose_last_error_json`):

1. **Open handles**: Initialize `GooseDbOptions.struct_size = sizeof(GooseDbOptions)` and call `goose_db_open`, then open one or more sessions with `goose_session_open` (`GooseSessionOptions.struct_size = sizeof(GooseSessionOptions)`). On open failure, inspect `*out_error` or `goose_last_error_json()`.
2. **Configure mounts & import Arrow inputs**: Apply a `Goosefile` with `goose_session_apply_workspace` (replaces the session workspace). Register external `ArrowArrayStream` inputs with `goose_session_import_arrow_stream` (transfers stream ownership on both success and failure).
3. **Execute queries**: Call `goose_session_query_arrow_stream` (or `goose_session_query_arrow_stream_with_options` for per-query `timeout_ms`, `cancel_epoch`, and borrowed statement-local `table_bindings`) with one pure SQL statement and an optional 1-row `"+s"` Arrow struct of named `$param` scalars, then pull batches from `out_stream->get_next` and call `out_stream->release`.
4. **Observe, cancel & inspect errors**: Poll `goose_session_progress` / `goose_session_job_progress` or call `goose_session_cancel` concurrently from another thread. When a session call returns `-1`, inspect human-readable text via `goose_session_last_error` or structured JSON via `goose_session_last_error_json`. When `out_stream->get_schema` or `out_stream->get_next` returns non-zero, `out_stream->get_last_error(out_stream)` returns a URI-redacted string of the form `GooseError:{json}` carrying the same structured report schema (`error`, `error_code`, `category`, `retryable`, optional `context`, `causes`, `truncated`) and updates session error state while the session remains open.
5. **Close cleanly**: After all concurrent calls and streams finish, release handles with `goose_session_close` and `goose_db_close`.

Pass an empty or uninitialized output slot to `goose_session_query_arrow_stream`. On failure, GooseDB clears the slot and sets `release` to null. On success, release the stream even if reading a batch fails. A nonzero return from `get_next` signals a read error. Read the message with `get_last_error` before releasing the stream.

### Workspace input

Both `DatabaseOptions::with_workspace` / `GooseDbOptions.workspace_dsl` and `Session::set_workspace` / `goose_session_apply_workspace` accept inline TOML or a JSON workspace object (`{...}`). For a file, pass a UTF-8 JSON object containing the original TOML source and the absolute directory containing the file, for example `{"dsl":"[catalogs.lake]\ntype=\"iceberg\"\nuri=\"./warehouse\"","base_dir":"/project"}`. File inputs follow the [Goosefile rules](../../reference/workspace-dsl.md). The caller's existing path restrictions still apply.

### Minimal C11 Example

```c
#include <stdio.h>
#include "goose.h"

int main(int argc, char** argv) {
  const char* err = NULL;
  GooseDbOptions db_opts = {
    .struct_size = sizeof(GooseDbOptions),
    .memory_limit_bytes = 256ULL * 1024 * 1024,
    .num_threads = 4,
  };
  GooseDatabase* db = goose_db_open(":memory:", &db_opts, &err);
  if (!db) {
    fprintf(stderr, "open failed: %s\n", err ? err : "unknown");
    return 1;
  }

  GooseSessionOptions s_opts = {
    .struct_size = sizeof(GooseSessionOptions),
    .read_only = 1,
    .tenant_id = "analytics",
  };
  GooseSession* sess = goose_session_open(db, &s_opts, &err);
  if (!sess) {
    fprintf(stderr, "session failed: %s\n", err ? err : "unknown");
    goose_db_close(db);
    return 1;
  }

  struct ArrowArrayStream stream = {0};
  const char* sql = argc > 1 ? argv[1] : "SELECT 42";
  if (goose_session_query_arrow_stream(sess, sql, NULL, NULL, &stream) != 0) {
    fprintf(stderr, "error: %s\njson: %s\n",
            goose_session_last_error(sess),
            goose_session_last_error_json(sess));
    goose_session_close(sess);
    goose_db_close(db);
    return 1;
  }

  struct ArrowArray batch = {0};
  int status = 0;
  for (;;) {
    if (stream.get_next(&stream, &batch) != 0) {
      const char* message = stream.get_last_error(&stream);
      fprintf(stderr, "stream error: %s\n", message ? message : "unknown");
      status = 1;
      break;
    }
    if (!batch.release) break;
    printf("batch rows: %lld\n", (long long)batch.length);
    batch.release(&batch);
  }
  if (stream.release) stream.release(&stream);

  GooseProgress p = { .struct_size = sizeof(GooseProgress) };
  if (goose_session_progress(sess, &p) == 0) {
    printf("phase=%u rows_scanned=%llu\n", p.phase, (unsigned long long)p.rows_scanned);
  }

  goose_session_close(sess);
  goose_db_close(db);
  return status;
}
```

## Full C11 Specification

See [C11 ABI (`goose.h`)](../../reference/clients/c-abi.md) for the complete 16-function signature table, struct field layouts (`GooseQueryOptions`, `GooseTableBinding`, `GooseJobProgress`), `GooseError:{json}` stream error schema, thread-safety rules, and Arrow C Data Interface ownership guarantees.
