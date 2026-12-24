---
title: "2. Crate 边界与依赖纪律"
description: GooseDB 如何用 cargo x lint 机械化强制执行零 I/O 核心围墙、精确依赖白名单、GlobalContext 宿主隔离与库代码纯净度规则。
source: /architecture/crates
---

# 2. Crate 边界与依赖纪律

只写在文档里的架构图很快就会腐烂。在大型 Rust 工作区里，只要某个算子随手引入一次 `tokio` 或调用一次 `std::env::var`，核心执行层就会悄无声息地耦合进宿主操作系统，确定性单测随即瓦解，编译依赖图也会雪崩。

GooseDB 把工作区 Crate 边界当成**可执行的工程不变量**：整个工作区拆分为 14 个 Crate 加 `xtask` 构建辅助工具，由 `cargo x lint`（`xtask/src/policy.rs`）在每次 CI 中机械化校验——任何越界依赖、宿主直调或库代码违规都会直接构建失败。最低支持 Rust 版本（MSRV）为 **1.98**。

<ArchDiagram id="crate-boundaries" />

## 核心设计赌注：一道不可逾越的零 I/O 围墙

图中红线以下的五个核心 Crate（`goose-ir`、`goose-vector`、`goose-function`、`goose-optimizer`、`goose-exec`）**严格同步、零 I/O**：

1. **无需 Mock 套接字的确定性测试**：核心层无法引入 `tokio`、`opendal` 或真实系统时钟，测试可直接喂入内存数据源、固定时钟与极小内存预算，在任意机器上百分百复现并发与落盘边界。
2. **一套内核驱动全部接入面**：无论调用来自 `pygoose`、C11 `goose.h`、`goose sql` 还是 HTTP Coordinator，运行的都是同一套核心代码。
3. **编译与二进制体积隔离**：修改 HTTP 路由或 Parquet 解码不会触发优化器与执行内核重编；`goose-cli` 也绝不直接拉入 Arrow/Parquet 依赖。

## 策略校验机制

- **版本统一继承**：所有成员 Crate 必须从根目录 `Cargo.toml` 继承依赖版本，避免同一依赖链接多个冲突版本。
- **精确白名单 vs. 禁止清单**：9 个核心与库 Crate（`goose-ir` 至 `goose-format`）采用**精确白名单**——增删任意普通依赖都必须显式更新 `xtask/src/policy.rs` 接受评审；边缘 Crate（`goose-parquet`、`goose-io`、`goose-cli`）采用禁止清单；测试与基准 Crate（`goose-test-utils`、`goose-bench`、`goose-test-s3`）不设限制。

## 依赖矩阵

| Crate | 允许的普通依赖 | 校验模式 |
| --- | --- | --- |
| `goose-ir` | `hashcrew`, `stacksafe` | 精确白名单 |
| `goose-vector` | `goose-ir`, `exn`, `macroweave` | 精确白名单 |
| `goose-function` | `goose-ir`, `goose-vector`, `exn`, `regex`, `stacksafe` | 精确白名单 |
| `goose-optimizer` | `goose-function`, `goose-ir`, `goose-vector`, `stacksafe` | 精确白名单 |
| `goose-sql` | `goose-function`, `goose-ir`, `exn`, `nom`, `nom-rule`, `stacksafe` | 精确白名单 |
| `goose-exec` | `goose-function`, `goose-ir`, `goose-vector`, `crossbeam-deque`, `datasketches`, `exn`, `fastant`, `parking_lot`, `stacksafe` | 精确白名单 |
| `goose-dataframe` | `goose-exec`, `goose-function`, `goose-io`, `goose-ir`, `goose-optimizer`, `goose-sql`, `goose-vector`, `exn`, `parking_lot`, `tikv-jemallocator` | 精确白名单 |
| `goose-control` | `asyncband`, `blake3`, `goose-dataframe`, `goose-exec`, `goose-io`, `goose-ir`, `goose-optimizer`, `goose-sql`, `goose-vector`, `bytes`, `exn`, `fastant`, `fastrace`, `libc`, `log`, `parking_lot`, `serde`, `serde_json`, `tokio` | 精确白名单 |
| `goose-format` | `bytes`, `crc32fast`, `exn`, `goose-function`, `goose-ir`, `goose-vector`, `lz4_flex`, `rkyv`, `zstd` | 精确白名单 |
| `goose-parquet` | 同步 Parquet/Arrow 解码、核心数据 Crate 与页编解码器 | 禁止清单 |
| `goose-io` | 除禁止清单外的任意依赖 | 禁止清单 |
| `goose-cli` | 除禁止清单外的任意依赖 | 禁止清单 |
| `goose-test-utils` / `goose-bench` / `goose-test-s3` | 测试与基准专用依赖 | 不校验 |

## 禁止依赖与各层边界

- **11 个 I/O 专属依赖（仅限 `goose-io`）**：`arrow-ipc`、`cache2`、`crc32fast`、`flate2`、`lz4_flex`、`opendal`、`opendal-http-transport-reqwest`、`roaring`、`snap`、`zstd`（窄豁免：`goose-format` 可用 `crc32fast`/`lz4_flex`/`zstd`；`goose-parquet` 可用 `snap`/`zstd`）。
- **五大核心 Crate 额外禁用**：`goose-io`、`goose-format`、`goose-parquet`、`tokio`、`serde`、`arrow-array`、`arrow-buffer`、`arrow-schema`、`parquet`。
- **`goose-io` 严禁反向依赖上层**：可使用 `goose-ir`/`goose-vector`/`goose-function`，但绝不可依赖 `goose-sql`、`goose-optimizer`、`goose-exec`、`goose-dataframe`、`goose-control` 或 `goose-cli`。
- **上层单向分层**：`goose-dataframe` 不可依赖 `goose-control`/`goose-cli`；`goose-control` 不可依赖 `goose-cli`；`goose-cli` 不可直接依赖 Arrow/Parquet/`goose-format`/`goose-parquet`。

## 唯一宿主入口：`GlobalContext`

所有环境变量、系统时钟、CPU 核数和 cgroup 路径读取一律收敛到 **`goose_ir::GlobalContext`**：`System` 模式读取真实宿主，`Hermetic` 模式返回确定性测试值。`cargo x lint` 在除 `crates/goose-ir/src/global.rs` 与 `crates/goose-dataframe/build.rs` 以外的全部文件中拒绝直接宿主调用。

## 库代码纯净度规则

针对 9 个库 Crate 的 `src/`（非纯测试代码），`cargo x lint` 与工作区 Clippy 联合强制四条纪律：
1. 禁止字符串错误（如 `Result<_, String>`），必须使用强类型错误；
2. 禁止 `println!` / `eprintln!`，统一走返回值或结构化日志；
3. 禁止在非测试模块出现 `#[tokio::test]`；
4. 禁止静默 `#[allow(...)]`（必须使用带理由的 `#[expect(..., reason = "...")]`），且禁止绕过 `clippy::disallowed_methods` / `disallowed_types`。

## 代码入口与导航

- `xtask/src/policy.rs`：依赖白名单与源码策略检查器。
- `Cargo.toml`：工作区成员与 Clippy 门禁配置。
- `crates/goose-ir/src/global.rs`：`GlobalContext` 宿主隔离实现。
- **上一章：** [← 1. 一条查询的生命周期](./index.md) · **下一章：** [3. SQL 前端 →](./sql.md)
