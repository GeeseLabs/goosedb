---
title: 系统架构总览
description: GooseDB 的查询执行生命周期、零 I/O 核心层与边缘层 Crate 边界划分、横切机制及全部架构专题导览。
source: /architecture/index
---

# 系统架构总览

GooseDB 是使用 Rust 编写的分析型 SQL 引擎。同一套核心执行引擎既可嵌入进程内运行（`goose` CLI、`pygoose` Python 包、C11 动态库），也可跨越 Coordinator 与无状态 Worker 分布式运行。本页介绍一条 SQL 查询流经系统的完整生命周期、工作区 Crate 边界的划分理由，以及通往全部架构专题页的导航索引（仓库根目录同源摘要见 [`ARCHITECTURE.md`](https://github.com/GeeseLabs/GooseDB/blob/main/ARCHITECTURE.md)，核心术语定义见 [术语表 (EN)](../../reference/glossary.md)）。

## 查询是如何执行的（8 步生命周期）

<ArchDiagram id="query-lifecycle" />

1. **解析（Parse）**：解析器将 SQL 文本转换为抽象语法树（AST），并精确记录每个语法节点的源码位置偏移，使语法与类型诊断能够直接标出原始行列区间。→ [SQL 前端 (EN)](../../architecture/sql.md)
2. **绑定与类型检查（Bind）**：绑定器在目录中解析表名与列名，匹配函数重载并插入必要的隐式类型转换；此步完成后，计划中的每个表达式都具备确定的静态类型。→ [类型、向量与函数注册表 (EN)](../../architecture/types.md)
3. **逻辑重写（Rewrite）**：优化器执行恒有收益的代数重写规则，包括常量折叠、谓词下推、无用列裁剪以及相关子查询去关联化（转换为关联算子）。→ [查询优化器 (EN)](../../architecture/optimizer.md)
4. **选择执行拓扑（Choose the topology）**：GooseDB 根据输入规模与可用节点决定查询是在当前进程内执行还是分发到多少台无状态 Worker 上执行；关联顺序（Join Order）在此之后才根据目标拓扑与节点数进行代价搜索。
5. **物理规划（Physical plan）**：物理规划器选定具体算子算法（如哈希关联、排序策略、两阶段或单阶段聚合），并插入跨线程或跨 Worker 的数据交换（Exchange）边界。→ [物理执行计划 (EN)](../../architecture/physical-plan.md)
6. **向量化执行（Execute）**：输入数据被切分为细粒度的 *morsel*（一次调度的行切片，通常对应 Parquet 行组的一部分），由共享线程池按协作式时间片调度执行以避免慢查询阻塞短查询；内存预算不足时算子自动落盘。→ [向量化执行引擎 (EN)](../../architecture/execution.md)
7. **分布式阶段调度（Distribute，可选）**：对于分布式查询，Coordinator 将物理计划按交换边界切分为多个阶段（Stages）下发给 Worker；Worker 在查询之间不保留任何本地目录状态或凭据。→ [分布式执行 (EN)](../../architecture/distributed.md)
8. **数据读写与缓存（Read and write data）**：所有本地文件与对象存储访问、多级块缓存、凭据刷新及 Iceberg 元数据快照解析均收敛在单一存储边缘 Crate 中完成。→ [存储层与开放格式 (EN)](../../architecture/storage.md)

## Crate 划分与边界理由

工作区架构遵循一条核心铁律：**引擎核心层绝不触碰外部世界**。解析、优化与向量化执行对文件系统、网络套接字、异步运行时和序列化格式一无所知；所有外部 I/O 均位于边缘层并通过存储 Trait 注入。这一设计保证了核心层的确定性与可测试性，使同一套算子可无缝运行于嵌入式或分布式模式，并由 `cargo x policy`（`xtask/src/policy.rs`）在编译与 CI 门禁中机械化强制执行。

### 核心层（Core —— 零 I/O、纯同步）

- **`goose-ir`**：全工作区共享的中间表示词典——逻辑计划、表达式、Schema、统一错误码（`ErrorCode`）、半结构化 `Variant`、统计信息与宿主边界 `GlobalContext`。由于所有上层模块都依赖它，它仅保留极简基础依赖。
- **`goose-vector`**：内存列存表示——64 字节对齐缓冲区（`AlignedBuffer`）、字符串视图、选择掩码（`SelectivityVector`）、`GooseFrame` 以及引擎读写存储所用的抽象 Trait（Trait 定义在此处，使核心执行层无需依赖存储实现即可调用数据源）。
- **`goose-function`**：全部标量、聚合与窗口函数的类型规则与向量化内核注册表；独立成包以保证 SQL 绑定器与执行器共用唯一的函数真值源。
- **`goose-optimizer`**：逻辑代数重写与拓扑感知的关联顺序搜索，仅消费逻辑计划与统计信息。
- **`goose-exec`**：物理规划器、Morsel 调度器、内存池记账（`MemoryPool`）、磁盘落盘运行时以及分布式阶段执行器。

### 边缘与接入层（Edge —— 负责语法、存储与网络交互）

- **`goose-sql`**：SQL 词法/语法解析器与目录绑定器。本身保持纯内存确定性，但因持有语法解析器依赖而与执行核心分离。
- **`goose-io`**：Parquet、Apache Iceberg、CSV/JSON 与原生 `.goose` 格式读写、基于 OpenDAL 的对象存储客户端、多级缓存、云凭据链以及声明式 `Goosefile` 解析。它是全工作区唯一允许依赖 OpenDAL、缓存库、Arrow/Parquet 与压缩编解码器的 Crate，且严禁反向依赖规划器或执行器。
- **`goose-dataframe`**：进程内嵌入层——提供 `Database` / `Session` 流式 API、共享内存分配器以及稳定的 16 符号 C11 ABI（`goose.h`），负责将核心层与 `goose-io` 组装在一起。→ [进程内嵌入与 C11 ABI (EN)](../../architecture/embedding.md)
- **`goose-control`**：无状态集群控制面——提供 HTTP `/api/v1/jobs` 服务、Worker 成员管理与弹性扩缩容、Prometheus 指标以及单文件离线 Web Console。→ [Coordinator 服务与 CLI (EN)](../../architecture/coordinator.md)
- **`goose-cli`**：单一 `goose` 命令行可执行文件及其全部子命令（`inspect`、`sql`、`ui`、`serve`、`worker`、`perf`、`job`、`flock`、`workspace`、`config`）。

### 测试与基准套件

- **`goose-test-utils`**：独立逐行求值参考引擎、`.slt` 运行器以及跨单线程/多线程/落盘/分布式的多模式差分一致性测试。→ [多模式测试与差分验证 (EN)](../../architecture/testing.md)
- **`goose-bench`**：单引擎回归与微基准套件（通过 `cargo x bench` 驱动）。
- **`goose-test-s3`**：针对固定版本对象存储服务的请求预算与互操作集成测试。

## 横切机制速查表

| 机制主题 | 一句话设计摘要 | 架构专题页 |
| --- | --- | --- |
| **内存与落盘** | 每条查询受分级 `MemoryPool` 预算约束；算子分配前必须先预留配额，被拒绝时触发最大可落盘消费者溢写磁盘。 | [内存池与磁盘落盘 (EN)](../../architecture/memory.md) |
| **依赖与宿主门禁** | `cargo x policy` 机械化校验全部 13 个工作区 Crate 的直接依赖白名单与唯一宿主访问边界。 | [Crate 依赖边界 (EN)](../../architecture/crates.md) |
| **多租户公平调度** | 全局共享线程池以短时间片与三层加权公平队列（WFQ）在并发查询之间公平分配 CPU 与槽位。 | [向量化执行引擎 (EN)](../../architecture/execution.md) |
| **分布式数据交换** | Worker 之间通过点对点 Direct TCP（按链路带宽自适应 LZ4 压缩）或对象存储交换 Shuffle 分区。 | [分布式执行 (EN)](../../architecture/distributed.md) |
| **容错与单次发布** | 区分 `interactive` 输出前整查询检查点重试与 `batch` 阶段物化分片重放，确保结果只对外发布一次。 | [分布式执行 (EN)](../../architecture/distributed.md) |
| **I/O 准入控制** | 对象存储与本地磁盘请求按设备与租户虚拟时间排队，防止单条大扫描打满带宽拖慢短查询。 | [存储层与开放格式 (EN)](../../architecture/storage.md) |
| **安全与路径围栏** | 无状态 Bearer 鉴权、多租户配额隔离、本地路径围栏以及不可信工作区的严格 SSRF 拦截。 | [安全与多租户隔离 (EN)](../../architecture/security.md) |
| **白盒可观测性** | `EXPLAIN ANALYZE`、离线 `goose perf` 时间轴与火焰图、`goose-flow-v0` 实时流采样及 Prometheus `/metrics`。 | [可观测性与性能剖析 (EN)](../../architecture/observability.md) |

## 按需计算

[Flock 算力控制面](./compute-control-plane.md) 介绍具名计算组的按需启动、Worker 扩缩，以及作业引用何时失效。

## 架构专题页全集（15 篇，英文）

| 专题页面 | 核心内容 |
| --- | --- |
| [Crate 依赖边界 (EN)](../../architecture/crates.md) | 允许的依赖白名单、`IO_ONLY` 隔离墙、宿主访问边界与库代码纯净度规则 |
| [SQL 前端 (EN)](../../architecture/sql.md) | 词法与语法解析器、源码跨度追踪、目录绑定器与新增 SQL 语法流程 |
| [类型、向量与函数注册表 (EN)](../../architecture/types.md) | 逻辑数据类型、64 字节对齐内存布局、`GooseFrame` 与统一函数内核注册表 |
| [查询优化器 (EN)](../../architecture/optimizer.md) | 逻辑重写规则、CTE 物化/内联决策、不确定性风险定价与拓扑感知的关联顺序搜索 |
| [物理执行计划 (EN)](../../architecture/physical-plan.md) | 物理属性推导、本地流水线切分与分布式阶段策略选择 |
| [向量化执行引擎 (EN)](../../architecture/execution.md) | Morsel 调度器、核心向量化算子、运行时布隆/区间过滤器与本地流式输出 |
| [内存池与磁盘落盘 (EN)](../../architecture/memory.md) | 分级 `MemoryPool` 配额预留、Grace 分区与归并落盘运行时及平台内存分配器 |
| [分布式执行 (EN)](../../architecture/distributed.md) | 阶段图编排、`interactive` / `batch` 执行模式、容错重放、节点放置、双模 Shuffle 与阶段间 AQE |
| [存储层与开放格式 (EN)](../../architecture/storage.md) | 工作区与凭据隔离、Parquet / Iceberg 读取裁剪、多级块缓存与 I/O 准入调度 |
| [原生 `.goose` 格式规范 (EN)](../../architecture/goose-format-spec.md) | `.goose` 单文件列存容器的二进制布局、Stripe 索引、列编码、校验和与原子提交规范 |
| [进程内嵌入与 C11 ABI (EN)](../../architecture/embedding.md) | Rust `Database` / `Session` API、16 符号稳定 C11 ABI（`goose.h`）与 Python `pygoose` 零拷贝桥接 |
| [Coordinator 服务与 CLI (EN)](../../architecture/coordinator.md) | `goose` 子命令路由、异步作业状态机、结果集缓存与 HTTP `/api/v1/*` 协议实现 |
| [安全与多租户隔离 (EN)](../../architecture/security.md) | Bearer / OIDC 验签、租户配额、路径围栏与不可信工作区出站 SSRF 防护实现 |
| [可观测性与性能剖析 (EN)](../../architecture/observability.md) | `EXPLAIN ANALYZE` 算子树、`goose perf` 硬件采样、分布式关键路径反事实估算与监控指标 |
| [多模式测试与差分验证 (EN)](../../architecture/testing.md) | 独立参考求值器、多执行模式等价性校验、随机种子 SQL 搜索、损坏文件对抗测试与 Fuzzing |
