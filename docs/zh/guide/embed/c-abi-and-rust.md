---
title: C ABI 与 Rust 嵌入
description: 通过 goosedb 门面在 Rust 进程内嵌入 GooseDB，或通过 16 个导出符号的 C11 ABI（goose.h）与 Arrow C Data/Stream 协议零拷贝集成。
---

# C ABI 与 Rust 嵌入

Rust 嵌入推荐使用极简的 7 类型门面 crate **`goosedb`**（`Database`、`DatabaseOptions`、`Session`、`SessionOptions`、`QueryStream`、`ExecutionProgressSnapshot`、`Error` / `Result`）；C、C++、Go（`cgo`）或 Zig 宿主程序可直接链接 `goose-dataframe` 通过 `goose-dataframe::ffi` 与 `crates/goose-dataframe/include/goose.h` 导出的 **16 个** Panic 安全的 C11 `extern "C"` 函数，通过标准 Arrow C Data 与 Arrow C Stream 接口零拷贝传入参数、注册内存流并拉取向量化结果批次。

## Rust 原生嵌入（`goosedb`）

在 `Cargo.toml` 中引入门面 crate：

```toml
[dependencies]
goosedb = { git = "https://github.com/GeeseLabs/GooseDB", package = "goosedb" }
```

在 Rust 工作区中，`Database::open` 会创建独立的 `Arc<Database>` 句柄（拥有隔离的 `GlobalContext` 扩展与 `cache2` 缓存作用域，并在 `Drop` 时平滑关闭缓存）。调用 `db.session(...)` 可派生任意数量的写时复制（Copy-on-Write）并发 `Session`，在共享底层缓存与 WFQ 调度时钟的同时隔离各自的临时表、租户配额与只读安全策略：

```rust
use goosedb::{Database, DatabaseOptions, SessionOptions};
use goosedb::types::ScalarValue;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let db = Database::open("./demo.goose", DatabaseOptions::default())?;

    // 1. 直接在 Database 上运行快速只读查询并按批拉取 RowVector
    let mut quick = db.query("CALL sample_query('tpch', 6)", &[])?;
    while let Some(batch) = quick.next_batch()? {
        println!("active rows: {}", batch.active_rows());
    }

    // 2. 通过可写会话初始化示例表
    let writer = db.session(SessionOptions::default())?;
    let mut init = writer.execute_sql_script("CALL load_sample('tpch', sf = 0.01)")?;
    while init.next_batch()?.is_some() {}

    // 3. 派生受内存上限与只读策略约束的多租户查询会话
    let reader = db.session(
        SessionOptions::new()
            .with_read_only(true)
            .with_memory_limit_bytes(256 * 1024 * 1024)
            .with_tenant_id("analytics"),
    )?;

    let mut stream = reader.query(
        "SELECT o_orderpriority, SUM(o_totalprice) FROM orders WHERE o_orderstatus = $status GROUP BY 1",
        &[("status", ScalarValue::Utf8("F".into()))],
    )?;
    let mut rows = 0;
    while let Some(batch) = stream.next_batch()? {
        rows += batch.active_rows();
    }

    println!(
        "rows={}, rows_scanned={}",
        rows,
        reader.progress().rows_scanned
    );
    Ok(())
}
```

- **`Session` 核心能力**：支持 `set_workspace`（配合建库时的 `DatabaseOptions::with_workspace`）、`unsafe import_arrow_stream`（即使 `read_only = true` 也可安全导入内存流，且受 `memory_limit_bytes` 约束）、单语句参数化 `query`、多语句 `execute_sql_script`，以及跨线程无锁调用的 `cancel()` 与 `progress()`。
- **拉取式 `QueryStream` 与配套类型**：提供 `schema()`、`next_batch()`、`into_arrow_c_stream()` 与 `explain_text()`；提前丢弃（Drop）未消费完的 `QueryStream` 会自动取消底层执行流水线。参数值与结果配套类型（`ScalarValue`、`RowVector`、`Schema`、`ErrorCode`、`ArrowArrayStream`、`Exn`）均由 `goosedb::types` 单包重导出。

## 16 个导出符号的 C11 ABI（`goose.h`）

构建动态库与静态库（头文件位于 `crates/goose-dataframe/include/goose.h`）：

```sh
cargo build --locked --release -p goose-dataframe
# 编译并链接 C11 示例程序（Linux；macOS 使用 -Wl,-rpath,@executable_path）
cc -std=c11 -I crates/goose-dataframe/include main.c \
  -L target/release -Wl,-rpath,target/release -lgoose_dataframe -o app
# 或在无本地 Rust 环境下使用 Docker 导出 Linux 库文件与头文件：
docker build --target cabi --output dist .
```

所有导出函数均在 FFI 边界拦截内部 Panic，绝不跨 C 栈帧展开。下表列出 `goose.h` 导出的全部 **16 个符号**（完整结构体与选项字段见 [C11 ABI 参考 (EN)](../../../reference/clients/c-abi.md)）：

| 序号 | C11 函数签名 | 契约说明 |
| ---: | --- | --- |
| 1 | `uint32_t goose_abi_version(void)` | 返回 C11 ABI 版本整数（`GOOSE_ABI_VERSION`），用于启动期校验头文件与动态库匹配 |
| 2 | `const char* goose_version(void)` | 返回进程生命周期有效的静态版本字符串（如 `"0.1.0"`） |
| 3 | `GooseDatabase* goose_db_open(const char* uri_or_path, const GooseDbOptions* options, const char** out_error)` | 打开 `:memory:`、`.goose` 文件、文件目录、Iceberg REST URL 或 `sample://`；`options` 传 `NULL` 使用默认值，失败时向 `*out_error` 写入线程局部 UTF-8 错误 |
| 4 | `void goose_db_close(GooseDatabase* db)` | 释放数据库句柄（传 `NULL` 为空操作）；活跃子会话与结果流通过内部引用计数保持底层资源存活 |
| 5 | `GooseSession* goose_session_open(GooseDatabase* db, const GooseSessionOptions* options, const char** out_error)` | 开启隔离的写时复制会话（`db == NULL` 时自动创建私有 `:memory:` 数据库；支持 `timeout_ms` 与 `memory_limit_bytes`） |
| 6 | `void goose_session_close(GooseSession* session)` | 释放会话句柄（传 `NULL` 为空操作；须在所有并发调用返回后关闭） |
| 7 | `int goose_session_apply_workspace(GooseSession* session, const char* dsl_text)` | 应用 Goosefile（可写会话使用 `TrustedHost` 策略，`read_only != 0` 强制使用 `RemoteUntrusted` 策略）；成功返回 `0`，失败返回 `-1` |
| 8 | `int goose_session_import_arrow_stream(GooseSession* session, const char* table_name, struct ArrowArrayStream* stream)` | 接管 `stream` 所有权并注册为内存表，计入 `memory_limit_bytes`；成功返回 `0`，失败返回 `-1` |
| 9 | `int goose_session_query_arrow_stream(GooseSession* session, const char* sql, const struct ArrowSchema* params_schema, const struct ArrowArray* params_row, struct ArrowArrayStream* out_stream)` | 执行单条纯 SQL 语句（可选传入单行 `"+s"` Struct 命名参数），将结果流写入调用方持有的 `*out_stream`；成功返回 `0`，失败返回 `-1` |
| 10 | `int goose_session_query_arrow_stream_with_options(GooseSession* session, const char* sql, const struct ArrowSchema* params_schema, const struct ArrowArray* params_row, const GooseQueryOptions* options, struct ArrowArrayStream* out_stream)` | 执行带单次 `GooseQueryOptions`（`timeout_ms`、`cancel_epoch` 与借用语句级 `table_bindings`）的参数化查询 |
| 11 | `int goose_session_cancel(GooseSession* session)` | 线程安全、无锁取消当前会话正在规划或执行的查询；成功返回 `0`，失败返回 `-1` |
| 12 | `int goose_session_progress(const GooseSession* session, GooseProgress* out_progress)` | 线程安全快照当前阶段、分片、扫描行列字节数、落盘字节与剩余表配额 `remaining_table_bytes` |
| 13 | `int goose_session_job_progress(const GooseSession* session, GooseJobProgress* out_progress)` | 线程安全快照扩展作业进度（含 `GooseProgress`、`abi_version` 与可配合 `GooseQueryOptions.cancel_epoch` 使用的 `cancel_epoch`） |
| 14 | `const char* goose_session_last_error(const GooseSession* session)` | 返回最近一次会话错误的线程局部 UTF-8 文本（无错误时返回 `NULL`） |
| 15 | `const char* goose_session_last_error_json(const GooseSession* session)` | 返回最近一次会话错误的线程局部**结构化 JSON** 字符串（无错误时返回 `NULL`） |
| 16 | `const char* goose_last_error_json(void)` | 返回不依赖具体 `session` 的线程局部结构化 JSON 错误（例如 `goose_db_open` 失败后调用） |

> [!TIP]
> 在遍历 `ArrowArrayStream` 期间若执行期出错，`stream->get_last_error(stream)` 会返回以 `GooseError:` 为前缀的 JSON 负载（`GooseError:{"error_code":...,"category":...,"retryable":...}`），可直接解析而无需正则匹配文本。

### 工作区输入

`DatabaseOptions::with_workspace` / `GooseDbOptions.workspace_dsl` 和 `Session::set_workspace` / `goose_session_apply_workspace` 都支持直接传入 TOML 格式的 Goosefile 文本或 JSON 工作区对象（`{...}`）。加载文件时，传入包含 TOML 原文和文件所在目录绝对路径的 UTF-8 JSON 对象，例如 `{"dsl":"[catalogs.lake]\ntype=\"iceberg\"\nuri=\"./warehouse\"","base_dir":"/project"}`。引擎按 [Goosefile 文件规则](../../reference/workspace-dsl.md) 解析，调用方原有的路径访问限制仍然生效。

### 结构化 JSON 错误（`goose_session_last_error_json`）

当调用返回 `-1` 时，宿主程序（例如语言绑定或网关服务）可调用 `goose_session_last_error_json(session)` 获取机器可解析的错误详情，无需依赖正则匹配错误消息文本。返回的 JSON 对象包含以下字段：

- `error`：人类可读的错误摘要字符串。
- `error_code`：稳定的 GooseDB 错误码标识符（对应 `goose_ir::ErrorCode`）。
- `category`：错误分类（如语法、类型、权限、资源限额或存储 I/O）。
- `retryable`：布尔值，指示该失败是否适合自动重试。
- `context` 与 `causes`：附加上下文帧与底层原因链数组。
- `truncated`：布尔值，指示超长诊断链是否已被安全截断。

## Arrow C Data / Stream 零拷贝生命周期契约

通过 C ABI 集成时，请严格遵守以下四条内存所有权与并发规则：

1. **`struct_size` ABI 前向兼容**：初始化 `GooseDbOptions`、`GooseSessionOptions` 与 `GooseProgress` 时，必须将首字段 `struct_size` 设为 `sizeof(...)`；其余数值字段填 `0`、指针填 `NULL` 即选用默认行为（例如 `scratch_dir = NULL` 保证零本地磁盘写入）。
2. **导入流无条件转移所有权**：调用 `goose_session_import_arrow_stream` 时，**无论返回 `0` 还是 `-1`**，GooseDB 都会接管传入的 `ArrowArrayStream` 并在内部调用 `stream->release`，调用方不得再次释放。
3. **参数只读借用与输出流调用方释放**：`goose_session_query_arrow_stream` 中的 `params_schema`（格式须为 `"+s"`）与长度为 `1` 的 `params_row` 仅在本次函数调用期间被只读借用（不带参数时两者均传 `NULL`）。函数成功后，调用方拥有 `out_stream` 的完整所有权：每次 `get_schema` 或 `get_next` 产出的非空 `ArrowSchema`/`ArrowArray`（`batch.release != NULL`）在消费完毕后都必须调用其 `release` 回调，最后调用 `out_stream.release(&out_stream)`。
4. **线程局部错误指针有效期**：`out_error`、`goose_session_last_error` 与 `goose_session_last_error_json` 返回的 `const char*` 存储在当前 OS 线程的线程局部缓冲区中，在**同一线程**下一次调用 `goose_db_open`、`goose_session_open` 或上述错误查询函数前保持有效；如需跨调用保留请立即复制字符串。

## C11 完整调用示例

以下 C11 示例演示了带内存上限打开会话、零拷贝消费 Arrow C Stream 结果批次，以及通过 `goose_session_last_error_json` 提取结构化错误：

```c
#include <stdio.h>
#include "goose.h"

int main(void) {
  const char* err = NULL;
  GooseDbOptions db_opts = {
    .struct_size = sizeof(GooseDbOptions),
    .memory_limit_bytes = 256ULL * 1024 * 1024,
    .num_threads = 4,
  };
  GooseDatabase* db = goose_db_open(":memory:", &db_opts, &err);
  if (!db) {
    fprintf(stderr, "db_open failed: %s\n", err ? err : "unknown");
    return 1;
  }

  GooseSessionOptions s_opts = {
    .struct_size = sizeof(GooseSessionOptions),
    .read_only = 1,
    .tenant_id = "c-embed",
  };
  GooseSession* sess = goose_session_open(db, &s_opts, &err);
  if (!sess) {
    fprintf(stderr, "session_open failed: %s\n", err ? err : "unknown");
    goose_db_close(db);
    return 1;
  }

  struct ArrowArrayStream stream = {0};
  const char* sql = "SELECT o_orderstatus, COUNT(*) AS cnt FROM sample.tpch.orders GROUP BY 1";
  if (goose_session_query_arrow_stream(sess, sql, NULL, NULL, &stream) != 0) {
    const char* err_json = goose_session_last_error_json(sess);
    fprintf(stderr, "query error json: %s\n", err_json ? err_json : goose_session_last_error(sess));
    goose_session_close(sess);
    goose_db_close(db);
    return 1;
  }

  struct ArrowSchema schema = {0};
  if (stream.get_schema(&stream, &schema) == 0 && schema.release) {
    printf("result columns: %lld\n", (long long)schema.n_children);
    schema.release(&schema);
  }

  struct ArrowArray batch = {0};
  while (stream.get_next(&stream, &batch) == 0 && batch.release != NULL) {
    printf("batch rows: %lld\n", (long long)batch.length);
    batch.release(&batch);
  }
  if (stream.release) {
    stream.release(&stream);
  }

  GooseProgress prog = { .struct_size = sizeof(GooseProgress) };
  if (goose_session_progress(sess, &prog) == 0) {
    printf("phase=%u rows_scanned=%llu\n", prog.phase, (unsigned long long)prog.rows_scanned);
  }

  goose_session_close(sess);
  goose_db_close(db);
  return 0;
}
```

各结构体字段偏移、Arrow 格式字符串映射与链接参数详表请参阅 [C11 ABI 参考 (EN)](../../../reference/clients/c-abi.md)。
