---
title: "4. 类型、列式向量与函数"
description: GooseDB 的 64 字节对齐列存内存布局——Flat/Dictionary/Constant 三编码、16 字节 StringView、惰性 SelectivityVector、零拷贝 GooseFrame 与统一函数注册表。
source: /architecture/types
---

# 4. 类型、列式向量与函数

分析引擎的速度往往在跑哈希关联之前就已经决定了：核心取决于**字节在 L1/L2 缓存中的排布方式**，以及数据在扫描、过滤、落盘和网络 Shuffle 之间**需要拷贝多少次**。行存会用无用列挤爆缓存行；朴素列存则在每个 `WHERE` 后急着搬运数组，或在跨进程传输时反复编解码。

GooseDB 将内存数据表示拆分在三个零 I/O 核心 Crate 中：**`goose-ir`** 定义类型系统，**`goose-vector`** 负责 64 字节对齐列向量与零拷贝帧格式，**`goose-function`** 持有绑定器与执行器共用的唯一函数注册表。

<ArchDiagram id="vector-memory-layout" />

## 类型系统与受检算术

支持有符号/无符号整数（`Int8`–`Int64`、`UInt8`–`UInt64`）、`Boolean`、`Float32`/`Float64`、`Decimal128`、`Date32`、`TimestampMicros`、`Utf8`、`Binary` 与半结构化 `Variant`：

- **受检整数溢出**：整数算术溢出直接返回强类型错误而非静默回绕；`UInt64` 与有符号整数混算自动提升至 `Decimal(20, 0)`，无损容纳双方全值域。
- **`Binary` 与 `Utf8` 严格分离**：二进制字面量写作 `X'...'`，提供专属 `OCTET_LENGTH`、`HEX`、`UNHEX`。
- **`Variant` 二进制容器**：尾部带 **8 字节 Trailer** 定位根节点，嵌套 JSON/Parquet/Iceberg 字段无需重新解析文本即可直接寻址。

## 64 字节对齐列向量与引用计数共享

批次 `RowVector` 按列存储于 **`AlignedBuffer<T>`** / **`AlignedSlab`**，全部 **64 字节对齐**以适配缓存行与 SIMD：

- **共享缓冲区只记账一次**：多个视图共享同一底层缓冲区时，`MemoryPool` 仅计费一次。
- **三种物理编码**：`Flat`（每行一值）、`Dictionary`（指向去重字典的索引，保留存储压缩直通算子）与 `Constant`（全批共享单标量）。算子通过 `macroweave` 生成的 `ConcreteType` / `ConcreteVector` 单态化分发，兼顾内层循环性能与代码整洁。

## 16 字节 `StringView` / `BinaryView` 与惰性过滤掩码

- **短串内联 + 前缀快筛**：`Utf8` 与 `Binary` 均采用 C 兼容的 **16 字节视图**。`<= 12` 字节的值完全内联在视图中，零指针跳转；更长的值内联前导字节前缀并附 Arena 句柄，绝大多数等值/比较在碰 Arena 前就已被前缀直接淘汰。
- **惰性选择掩码（`SelectivityVector`）**：过滤算子只更新每行 1 bit 的位图，避免连续过滤反复拷贝存活列，直到哈希表构建或写出 Shuffle 块等真正需要致密内存的边界才压缩。

## `GooseFrame`（`GSF1`）：跨落盘与 Shuffle 零拷贝

批次离开引擎（写 `--scratch-dir` 落盘文件或跨节点 Shuffle）时统一封装为 **`GooseFrame`**（4 字节魔数 `GSF1`），并**原样保留所有列缓冲区的 64 字节对齐**。对端 Worker 收到网络帧或从磁盘读回后可直接原地构造列向量，零缓冲区拷贝。

## 唯一函数注册表（`goose-function`）

所有标量、聚合与窗口函数集中注册于 `goose-function/src/registry.rs`：绑定器查 `check.rs` 做重载与隐式转换，执行器跑同一签名对应的向量化内核，存储层查 `range.rs` 根据列 min/max 推导表达式安全值域，直接驱动 Zone Map 裁剪——三方永不漂移。

## 代码入口与导航

- `crates/goose-ir/src/types.rs`、`decimal.rs`、`variant/`
- `crates/goose-vector/src/buffer.rs`、`vector/`、`concrete.rs`、`bitmap.rs`、`frame.rs`
- `crates/goose-function/src/registry.rs`、`check.rs`、`range.rs`
- **上一章：** [← 3. SQL 前端](./sql.md) · **下一章：** [5. 两阶段优化器 →](./optimizer.md)
