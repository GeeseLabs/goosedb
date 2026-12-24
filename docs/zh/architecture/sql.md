---
title: "3. SQL 前端：解析、绑定与诊断"
description: goose-sql 如何把原始 SQL 编译为带精确 UTF-8 字节跨度的强类型逻辑计划——零分配快速路径解析、两阶段绑定与词法 CTE 作用域。
source: /architecture/sql
---

# 3. SQL 前端：解析、绑定与诊断

SQL 前端处在数据库最容易被用户“拷打”的边界：拼错列名、混用有符号与无符号整数、粘贴包含 `$param` 参数的多语句脚本。如果解析器或绑定器在改写过程中丢掉了原始字节偏移，用户只会看到一句莫名其妙的 `"type mismatch"`；如果前端在解析时私自读盘或连网，语法校验就无法离线或在不可信 Coordinator 预检中运行。

`goose-sql` 坚守两条不变量：**纯同步零 I/O 编译**，以及从词法分析一路贯通到参数替换、绑定和远端 HTTP 报错的 **端到端 UTF-8 字节跨度（Span）**。

## 职责边界：收什么，不收什么

`goose-sql` 负责所有纯 SQL 语句：查询与 DDL（含带列级 `ENCODING`/`COMPRESSION` 修饰的 `CREATE TABLE AS`、`CREATE TEMP TABLE`、`REGISTER TABLE`、`ALTER TABLE`）、维护与自省（`OPTIMIZE`、`SHOW`、`SUMMARIZE`、`CALL`、`COPY`）、现代分析语法（CTE、窗口、`QUALIFY`、`ROLLUP`/`CUBE`/`GROUPING SETS`、`LATERAL`、`ASOF JOIN`、`PIVOT`/`UNPIVOT`、`UNNEST`、过滤聚合与 HLL 聚合、`VALUES`、`range()`/`generate_series()`、URI 扫描、`$name` 命名参数）以及多语句切分器（`split.rs`）。

两类相邻语法刻意保持在 `goose-sql` 之外：交互会话命令（`USE`/`SET`/`UNSET`）归 CLI/会话层处理；声明式 [`Goosefile`](../reference/workspace-dsl.md) 由 `goose-io` 独立解析校验。

## 演练：从原始 SQL 到强类型逻辑计划

1. **词法与 Span 保留**：每个 Token 携带半开 UTF-8 字节区间（`goose_ir::span`）。即使在绑定阶段发现某列类型不匹配，诊断依然精准指向原始 SQL 中的确切 Token——本地由 `crates/goose-cli/src/diagnostic.rs` 渲染源码下划线片段，远端由 Coordinator 将同一跨度传回客户端与 Web Console。
2. **预测式快速路径 + 失败重放诊断**：朴素组合子解析器会在每次回溯尝试中分配报错字符串。`goose-sql` 在同一 Token 流上采用双模式：
   - **正常路径**：根据前导 Token 预测产生式，标量运算符由表驱动 **Pratt 解析器**处理（集合运算中 `INTERSECT` 优先级高于 `UNION` 与 `EXCEPT`），回溯失败零分配丢弃。
   - **报错路径**：仅当整条语句被拒时，才在同一 Token 流上开启错误记录重放一次，收集最远失败位置的精确期望 Token 与子句名。
   - 三个入口共用同一套语法：`syntax::parser::parse`、`validate_sql_syntax`（离线无 Catalog 校验）、`parse_context_sql`（共享目录产生式）以及完整的 `sql_to_statement`。
3. **两阶段绑定与重载决议**：
   - 先生成无类型表达式 `UntypedExpr`，由 `BindScope` 解析 1–3 段名称（`col` / `table.col` / `schema.table.col`），**加引号标识符严格保留大小写**（例如 `encoding."EventID"` 不会折叠成小写）。
   - 再调用 `goose-function` 统一类型检查器挑选函数重载、插入显式转换并把所有列名替换为 `ColumnId`。
   - **语法 vs. 语义边界**：解析器只校验语法并原样保留选项键值，语义与参数合法性统一在绑定器裁决（例如 `CALL sample_query('tpch', 0)` 语法合法，绑定器会在 `0` 处精准报出无效查询号；只读提交在准入前也会运行此检查）。

## CTE 的词法作用域

为避免未引用 CTE 触发无效扫描或丢失词法环境，绑定器**在 CTE 首次被引用时才按其声明处的词法作用域延迟绑定**；未被任何地方引用的 CTE 零读取。已引用 CTE 究竟内联还是共享物化，交给 [第 5 章：两阶段优化器](./optimizer.md) 裁决。

## 扩展 SQL 语法的纪律

新增语法统一落在 `crates/goose-sql/src/syntax/parser/`（标量运算符入 Pratt 表），保持引号大小写、选项原值与字节 Span；选项语义落在 `crates/goose-sql/src/binder/`；并补齐解析器 Span 单测与 `tests/sqllogictest/` 多模式用例（见 [第 17 章：测试与验证](./testing.md)）。

## 代码入口与延伸阅读

- `crates/goose-sql/src/syntax/parser/`、`parser.rs`、`split.rs`、`parameters.rs`
- `crates/goose-sql/src/binder/`
- `crates/goose-ir/src/span.rs`、`crates/goose-cli/src/diagnostic.rs`
- 工程博客：[做减法比做加法难：瘦身我们的查询编译器栈](../blog/2026/compiler-subtraction.md)
- **上一章：** [← 2. Crate 边界](./crates.md) · **下一章：** [4. 类型、列式向量与函数 →](./types.md)
