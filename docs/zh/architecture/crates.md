---
title: "2. Crate 边界与依赖纪律"
description: GooseDB 如何用 cargo x lint 机械化强制执行零 I/O 核心围墙、精确依赖白名单、纯宿主边界、显式四层状态树与 TLS/全局单例棘轮。
source: /architecture/crates
---

# 2. Crate 边界与依赖纪律

只写在文档里的架构图很快就会腐烂。在大型 Rust 工作区里，只要某个算子随手引入一次 `tokio` 或调用一次 `std::env::var`，核心执行层就会悄无声息地耦合进宿主操作系统，确定性单测随即瓦解，编译依赖图也会雪崩。

GooseDB 把工作区 Crate 边界当成**可执行的工程不变量**：工作区由 `crates/` 下的 26 个 Crate 加 `xtask` 构建辅助工具组成（共 27 个工作区包，另含独立的 `fuzz/` 工作区），由 `cargo x lint`（`xtask/src/policy/`）在每次 CI 中机械化校验——任何越界依赖、依赖环、特性泄漏、宿主直调、状态型 TLS 或新增全局单例都会直接导致构建失败。最低支持 Rust 版本（MSRV）为 **1.98**。

<ArchDiagram id="crate-boundaries" />

## 核心设计赌注：一道不可逾越的依赖隔离围墙

图中红线以下的十个核心 Crate 全部**隔离外部存储与异步 I/O 依赖**（禁用 `tokio`、`opendal`、`serde`、`arrow-*`、`parquet` 及 `IO_ONLY`）且**零文件系统与套接字调用**（`CORE_NET_ALLOWLIST = &[]`）：纯 CPU 核心 Crate（`goose-types`、`goose-variant`、`goose-value`、`goose-ir`、`goose-vector`、`goose-function`、`goose-optimizer`、`goose-parser`、`goose-exec`）严格零宿主文件/网络 I/O；`goose-common` 集中承载显式宿主 OS 边界（`System` vs `Hermetic` 时钟、环境变量与 cgroup 探测）；`goose-distributed` 在 `goose-exec` 之上单向承载分布式 `StageDag`、AQE、三级蓄水池 Shuffle 与帧化 TCP/隧道传输，同样不引入异步运行时或外部存储客户端。

1. **无需 Mock 套接字的确定性测试**：核心层无法引入 `tokio`、`opendal`、网络套接字或真实系统时钟，测试可直接喂入内存数据源、固定时钟与极小内存预算，在任意机器上百分百复现并发与落盘边界。
2. **一套内核驱动全部接入面**：无论调用来自 `pygoose`、C11 `goose.h`、`goose` CLI 还是 HTTP Coordinator，运行的都是同一套 `goose-parser → goose-sql → goose-optimizer → goose-exec` 内核。
3. **编译与二进制体积隔离**：修改 HTTP 路由、分布式 TCP 帧传输、Parquet 解码或 OpenDAL 传输不会触发优化器与本地执行内核重编；`goose-cli` 绝不直接拉入 Arrow、Parquet、`goose-format` 或示例数据 Crate。同时，纯内存无 I/O 的基础包保持合理开放（如 `goose-control`/`goose-cli → goose-parser` 以及直连 `goose-types`/`goose-value`/`goose-variant`），避免为了绕过围墙而复制词法器或注入运行期回调。

## 策略校验机制

`cargo x policy`（由 `cargo x lint` 调用）在全工作区强制执行六项机械化不变量：

- **版本统一继承与零死依赖**：所有成员 Crate 必须从根目录 `Cargo.toml` 的 `[workspace.dependencies]` 继承依赖版本，且每条根依赖都必须被至少一个成员使用。
- **100% 精确普通依赖白名单**：全部工作区包都在 `xtask/src/policy/deps.rs` 中维护精确直接依赖白名单，增删任意普通依赖都必须同步更新并经评审；禁止清单与 `IO_ONLY` 围墙提供第二道防线。
- **零工作区开发依赖环**：`DEV_DEP_CYCLE_ALLOWLIST` 锁定为空（`&[]`），共享底层测试原语集中在无环的 `goose-test-kit`。
- **特性纯净度**：直接校验 Cargo 解析后的发布构建树（`cargo tree -e features,normal --locked --target all`），禁止激活 `test-utils`、`bench-internals`、`credential-test-fixtures` 或 `goose-test-utils/fuzz`，且库与 `goose-cli` 禁止拉入 `goose-test-utils`。
- **单一宿主边界与运行时隔离**：直接读取 OS/环境变量/时钟/熵/线程派生的调用受 `HOST_BOUNDARIES` 与 `UNMANAGED_ALLOWLIST` 门禁约束。
- **线程局部与进程全局状态纪律**：`thread_local!` 仅限纯性能缓存（清空或禁用不得改变查询结果、租户/权限隔离、超时取消、Catalog 可见性或错误码），禁止使用 `tokio::task_local!` 携带运行时状态；进程级 `static` / `OnceLock` / `LazyLock` 仅限不可变硬件探测、内置静态表、分配器钩子或不可观测的单调 ID 计数器。`xtask/src/policy/globals.rs` 通过 `THREAD_LOCAL_ALLOWLIST`、`TASK_LOCAL_ALLOWLIST` 与 `PROCESS_SINGLETON_ALLOWLIST` 实施逐文件声明数单调递减棘轮以防止新增回退（而非对既有遗留豁免项做语义级证明）。

## 禁止依赖与各层边界

- **10 个 I/O 专属依赖（仅限 `goose-io`）**：`arrow-ipc`、`cache2`、`crc32fast`、`flate2`、`lz4_flex`、`opendal`、`opendal-http-transport-reqwest`、`roaring`、`snap`、`zstd`（窄豁免：`goose-distributed` 可用 `lz4_flex`；`goose-format` 可用 `crc32fast`/`lz4_flex`/`zstd`；`goose-parquet` 可用 `lz4_flex`/`snap`/`zstd`；`goose-lakehouse` 可用 `crc32fast`/`flate2`/`lz4_flex`/`roaring`/`zstd`）。
- **十个核心 Crate 额外禁用**：`goose-distributed`、`goose-format`、`goose-io`、`goose-lakehouse`、`goose-parquet`、`goose-sample`、`tokio`、`serde`、`arrow-array`、`arrow-buffer`、`arrow-schema`、`parquet`。
- **`goose-distributed` 单向承上启下**：依赖纯本地内核 `goose-exec`（及用于分布式线协议压缩的 `lz4_flex`），禁止依赖 `goose-format`、`goose-io`、`goose-lakehouse`、`goose-parquet`、`goose-sample`、`goose-session`、`goose-dataframe`、`goose-control`、`goose-cli`、`tokio`、`serde`、`arrow-*`、`parquet` 及其他 `IO_ONLY`。
- **`goose-format` 零引擎依赖独立 SDK 边界**：仅允许 `bytes`、`crc32fast`、`exn`、`hashcrew`、`lz4_flex`、`rkyv`、`zstd` 七个外部依赖，严格保持 **`0` 个内部 `goose-*` 依赖**，彻底隔离存储/网络客户端、异步运行时、Arrow/Parquet 与全部引擎内部包；引擎向量/谓词/统计适配层统一位于 `goose-lakehouse`。
- **`goose-io` 与 `goose-lakehouse` 两层单向分层**：`goose-io` 负责底层对象存储传输（OpenDAL）、`cache2`、Spill/Shuffle 存储、Parquet/CSV/JSON/Avro/Arrow I/O 与核心凭证/授权，严格禁止依赖 `goose-format`、`goose-iceberg-*`、`goose-lakehouse`、`roaring`、`datasketches`、`schemars`、`toml` 及全部上层 Crate；`goose-lakehouse` 严格位于 `goose-io` 之上，承载原生 `.goose` 表读写、Apache Iceberg v1–v3 Catalog/DML/Compaction、数据集 Sink、`FormatDriver` SPI 与 `Goosefile` 工作区/挂载治理，并禁止引入 `opendal`、`cache2`、`arrow-ipc`、`io-uring`、`tokio` 及全部上层 Crate（`goose-parser`、`goose-sql`、`goose-optimizer`、`goose-exec`、`goose-distributed`、`goose-session`、`goose-dataframe`、`goose-control`、`goose-cli`）。
- **上层单向分层**：
  - `goose-session` 不可依赖 `goose-dataframe`、`goose-control` 或 `goose-cli`；
  - `goose-dataframe` 不可依赖 `goose-control` 或 `goose-cli`；
  - `goose-control` 不可依赖 `goose-dataframe`、`goose-cli` 或 `IO_ONLY`（直接依赖 `goose-session`、`goose-parser` 与核心词汇包）；
  - `goose-cli` 不可依赖 `goose-format`、`goose-parquet`、`goose-sample`、`IO_ONLY`、`arrow-*` 或 `parquet`（可直接依赖 `goose-parser` 做 SQL 词法分析与分句）。

## 唯一宿主入口与全局状态纪律

`goose-common`（`GlobalContext`）是唯一宿主边界，提供 `System`（真实宿主环境/时钟/核数/cgroup）与 `Hermetic`（确定性测试注入）两种模式。

`cargo x lint` 机械化强制执行这些边界：在 `HOST_BOUNDARIES` 之外拒绝直接宿主调用，并在 `xtask/src/policy/globals.rs` 与 `allowlists.rs` 中通过 `THREAD_LOCAL_ALLOWLIST`、`TASK_LOCAL_ALLOWLIST` 与 `PROCESS_SINGLETON_ALLOWLIST` 实施逐文件声明数单调递减棘轮（防止新增回退、只允许存量向零收缩，而非对遗留声明做语义级证明）；新增查询、租户、deadline、Catalog、错误或活的运行时资源状态必须显式传参，不得塞进 TLS 或进程全局单例。

## 库代码纯净度规则

针对全部 21 个库 Crate（`LIBRARIES`）的 `src/`（非纯测试代码），`cargo x lint` 与工作区 Clippy 联合强制四条纪律：
1. 禁止字符串错误（如 `Result<_, String>`），必须使用带结构化错误码的强类型错误；
2. 禁止 `println!` / `eprintln!`，统一走返回值、流式结果或结构化日志；
3. 禁止在非测试模块出现 `#[tokio::test]`；
4. 禁止静默 `#[allow(...)]`（必须使用带理由的 `#[expect(..., reason = "...")]`），且禁止在宿主边界文件外绕过 `clippy::disallowed_methods` / `disallowed_types`。

## 代码入口与导航

- `xtask/src/policy/`：依赖白名单（`deps.rs`）、棘轮表（`allowlists.rs`）、TLS/全局单例检查（`globals.rs`）与源码策略检查器。
- `Cargo.toml`：工作区成员、共享依赖版本与 Clippy 门禁配置。
- `crates/goose-common/src/global.rs`：宿主隔离入口（`System` / `Hermetic`）。
- **上一章：** [← 1. 一条查询的生命周期](./index.md) · **下一章：** [3. SQL 前端 →](./sql.md)
