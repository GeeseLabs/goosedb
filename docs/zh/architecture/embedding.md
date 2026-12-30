---
title: "14. 嵌入面：Rust、C11 ABI 与 Python"
description: goose-dataframe 如何桥接零 I/O 核心与 goose-io、在单进程内隔离多个 Database、导出 16 符号 Arrow C Stream C11 ABI 并支撑零依赖 pygoose。
source: /architecture/embedding
---

# 14. 嵌入面：Rust、C11 ABI 与 Python

嵌入式分析库如果依赖进程级全局单例、跨 FFI 逐行拷贝或随小版本破坏二进制接口，就会让宿主语言苦不堪言。**`goose-session`** 统一承载零 I/O 引擎核心与 `goose-io` 之间的会话与 Catalog 编排，**`goose-dataframe`** 在其上提供嵌入式 `Database`/`Session` Rust API 与 16 符号 C11 动态库（支撑零依赖 `pygoose` 与 `goose` CLI），而 `goose-control` 则直接构建在 `goose-session` 之上、不再依赖 `goose-dataframe`。

## Rust `Database` 与写时复制 `Session`

- **`Arc<Database>`**：完全独立的引擎实例，独占自己的 `GlobalContext`、`MemoryPool`、`HostIoScheduler` 与两级对象缓存；同一进程内新建两个 `Database` 零共享可变状态。
- **`Session`**：轻量级写时复制（Copy-on-Write）视图，支持 `set_workspace`、`import_arrow_stream`（零拷贝注册内存 Arrow 流）、`query`（返回带超时/取消传导的 `QueryStream`）、`execute_sql_script` 以及无锁 `progress()` / `cancel()`。

## 16 符号稳定 C11 ABI（`goose.h`）

1. **极简稳定面**：仅导出 16 个 `extern "C"` 符号；句柄全部不透明，选项结构体首字段固定为 `struct_size` 以实现前向/后向兼容；`goose_session_last_error_json` 提供结构化错误诊断。
2. **零拷贝 Arrow C Data / Stream**：输入表、输出结果乃至参数化查询的绑定参数（`"+s"` Arrow Struct）全部经标准 Arrow C 接口零拷贝跨越 FFI。
3. **跨生命周期分配器安全**：每个导出 Arrow 缓冲区都自带绑定原分配器的释放回调，即便 `Session`/`Database` 先关闭，宿主语言后续释放结果依然绝对安全。

## 零依赖 Python（`pygoose`）与远端 SDK

- **`pygoose`（`python/`）**：`dependencies = []`，通过标准库 `ctypes` 调用动态库，经由 `"arrow_array_stream"` `PyCapsule` 零拷贝对接 PyArrow、Polars 与 pandas；预编译 Wheel 覆盖 `manylinux_2_28_*`、`macosx_14_0_arm64` 与 `win_amd64`，远端支持 `result_mode="stream_arrow"` 流式游标。
- **TypeScript & Go SDK（`sdks/`）**：纯 HTTP 调用 `/api/v1/jobs` 并按作业 Schema 解码无损 NDJSON，零原生编译依赖。

## 代码入口与导航

- `crates/goose-session/src/`（`context.rs`、`stream.rs`）、`crates/goose-dataframe/src/`（`database.rs`、`ffi.rs`）、`crates/goose-dataframe/include/goose.h`、`python/`、`sdks/`
- **上一章：** [← 13. Coordinator 与 CLI](./coordinator.md) · **下一章：** [15. 安全与多租户隔离 →](./security.md)
