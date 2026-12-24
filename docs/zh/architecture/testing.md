---
title: "17. 验证体系、四模式等价与测试"
description: GooseDB 如何用三层 cargo x test、四模式 .slt 差分验证、逐行参考引擎、对抗损坏文件测试与 Lean 4 形式化证明守住正确性。
source: /architecture/testing
---

# 17. 验证体系、四模式等价与测试

向量化分布式引擎最隐蔽的 Bug 从不在简单单测里现身——它们只会在哈希关联在 4 MiB 预算下被迫落盘、相关 `NOT IN` 跨四台 Worker、`.goose` 文件中途截断或某条优化规则改坏 Decimal 标度时爆发。

GooseDB 的核心验证策略是**跨执行模式差分等价**：同一套 SQL 不仅对照静态期望，还对照极简的**逐行求值参考引擎（Oracle）**，并在**四种执行模式**（单驱动本地、4 驱动并行本地、紧内存强制落盘、TCP 分布式 Worker）下逐一比对，任何模式出现分歧即刻报警。

## 三层测试金字塔（`cargo x test`）

| 命令 | 覆盖范围与典型用例 |
| --- | --- |
| `cargo x test --layer unit` | 内部纯不变量：配额记账、值编码往返、调度状态转移、预取字节准入。 |
| `cargo x test --layer behavior` | 外部可观测契约：SQL 结果、错误码与 Span、计划与 API（含用 `Hermetic` 暂停时钟验证带宽隔离的模拟存储测试）。 |
| `cargo x test --layer integration` | 真实文件、对象存储、多 Worker 进程与协议取消（如丢弃剩余 Parquet Morsel 即取消在途读）。 |

## 四模式 `.slt` 与专项验证套件

- **`.slt` 与 `query_oracle`**：自动发现 `tests/sqllogictest/` 顶层套件，行为层跑 1/4 驱动本地，集成层跑紧内存落盘与 TCP Worker，并补充 2 行微批与进程内 Worker 用例。
- **对抗测试**：`sql_adversarial_diff.rs` 针对 `NULL`/`NaN`/相关子查询/窗口/`GROUPING SETS`/外连接做随机差分；`goose_db_corrupt_adversarial.rs` 验证截断、位翻转与重封 `.goose` 文件在本地与对象存储均稳定返回 `DataCorruption`。
- **跨格式 TPC-H（264 组）**、**C11 16 符号与 Python 测试**（`./scripts/verify-release.sh` 与 `unittest`）、**S3 互操作（`goose-test-s3`）**、**基准与 Divan 微基准**（`cargo x bench`）以及 **Lean 4 形式化证明**（`formal/memory-protocol/` 机械验证三级 Shuffle 内存安全与零泄漏清理）。

## 标准门禁命令

```sh
cargo x check
cargo x lint
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --workspace
RUSTFLAGS="-D warnings" cargo x test
RUSTUP_TOOLCHAIN=1.98.0 RUSTFLAGS="-D warnings" cargo x check
cargo x bench --quick
npm --prefix docs ci && npm --prefix docs run build
```

## 代码入口与延伸阅读

- `crates/goose-test-utils/`、`tests/sqllogictest/`、`crates/goose-bench/`、`crates/goose-test-s3/`、`formal/memory-protocol/`
- 工程博客：[我们怎么确定它真的变快了？](../blog/2026/benchmark-faster.md)
- **上一章：** [← 16. 可观测性与剖析](./observability.md) · **回到开篇：** [1. 一条查询的生命周期 →](./index.md)
