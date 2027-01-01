---
title: "9. 存储引擎、两级缓存与 I/O 调度"
description: goose-io 如何统一管控 TrustPosture 凭据隔离、Iceberg CAS 并发提交、Parquet/.goose/自定义格式读取、两级对象缓存与设备级 WFQ I/O 准入。
source: /architecture/storage
---

# 9. 存储引擎、两级缓存与 I/O 调度

云上分析查询的瓶颈很少在 CPU，往往在**失控的 I/O**：盲目预取把网络打满却读来一堆要被过滤掉的数据；隐式云凭据（IMDS）在多租户下泄露；大扫描把温热元数据挤出本地 NVMe 缓存；对象存储重试、落盘与 Shuffle 抢同一块盘和网卡。

GooseDB 把全部文件、对象存储、Catalog、缓存、凭据与 I/O 准入收敛在单一边缘 Crate **`goose-io`** 中，对上实现 `goose-vector` 的存储 Trait，使引擎内核零 I/O，而边缘只由一道总闸管好每一字节。

<ArchDiagram id="storage-io-pipeline" />

## 工作区信任姿态与显式凭据

[`Goosefile`](../reference/workspace-dsl.md) 解析为带 BLAKE3 `canonical_digest()` 的 `WorkspaceSpec`，并在运行前绑定三种 **`TrustPosture`**：`TrustedHost`（本机用户，允许读环境变量与本地文件）、`UntrustedProject`（将本地路径围栏在项目根目录内）与 `RemoteUntrusted`（Coordinator 远端作业，硬禁宿主环境变量/本地文件并对出站 URL 做 SSRF 校验）。

**`SecretRegistry`** 按 `scope` 最长前缀匹配凭据，**彻底禁用 OpenDAL 隐式环境/IMDS 加载**；多租户场景支持将已验签 JWT 通过 `auth.passthrough`（RFC 8693）或 `auth.oidc_sts` 换取表级授权。

## Mounts 与 Iceberg 乐观并发提交

`MountRegistry` 按需懒加载四类挂载：`Directory`、`Iceberg`（含 `cas`）、`IcebergRest` 与 `Sample`（`SplitMix64` 以 O(1) 内存实时生成）。

- **目录型 Iceberg Catalog（本地盘 & S3 统一协议）**：命名空间、表指针与视图存于 `_catalog/{namespaces,tables,views}`。规划阶段将表名解析为单个不可变元数据快照，读写互不阻塞。写入发布在本地盘通过伴生文件锁 + SHA-256 校验 + 原子 `rename`，在 S3 通过 `ETag` 条件写；追加写发生并发冲突时自动重载新指针、**复用已写出数据文件**重建清单与快照（最多重试 5 次，否则报 `CasConflict`；覆盖写/指定快照追加遇冲突立即失败；无法证明读者可见版本时不贸然删文件）。
- **Iceberg REST Catalog**：由 Coordinator 持有提交会话（Worker 仅拿受限存储凭据），`RestCommit` 校验 UUID/Schema/分区/排序/快照引用后原子提交；AWS 上由 `SigV4Auth` 签名并在过期时自动续签一次，报错不回显原始响应体以防签名泄漏。

## 格式读取器与自定义 `FormatDriver` SPI

- **Parquet（`goose-parquet` + `goose-io`）**：共享 `PageIndexCache`、复用 Worker 本地快照、小对象原地解 Footer、页窗口合并连续范围读、UTF-8 保留为 `StringView`、嵌套列过滤后延迟物化。
- **Iceberg（读 v1–v3，写 v2–v3 默认 v3）**：逻辑嵌套字段投影、删除向量、压缩与时间旅行；规划前从内存加载 Puffin Theta 去重草图与 `<= 256 KiB` 清单区间供 `JoinReorder` 使用。
- **原生 `.goose`（`FILE_VERSION = 1`，魔数 `GOOSEDB1`）**：64 KiB 单次尾部读打开并顺带命中尾部连续 `PGI1` 页索引区、版本化零拷贝 `FooterEnvelope`、统一 `StreamSpan`（含 `REQUIRED/ADVISORY` 标志与 `GOF1` `VarlenOffsets` 拆流/子行跨度块）、64 MiB 条带 + Zone Map + XXH3-64 布隆过滤器、13 种活跃页编码（含 `DictRle` 与 `DICT_ENTRIES_FSST`）、原生前序嵌套列树、`ScanByteBudget` 与 `SinkTargetLock`（完整二进制规范见 [第 10 章](./goose-format-spec.md)）。
- **文本与扩展 SPI**：CSV/TSV/JSONL（`.gz`/`.zst`）并行解码直出 `Variant`；嵌入方可注册自定义 `FormatDriver`（自动打通 `read_<driver>`、`USING <driver>` 与 `COPY`）。

## 两级对象缓存与受控预取

`OpenDalObjectStore` 前端挂 `cache2` 两文件缓存（`metadata.cache` + `blocks.cache`），通过 `asyncband` 对并发冷块请求做 Singleflight 合并。三条护栏防止缓存/预取适得其反：大扫描不驱逐本节点属主块；非属主重放设 `allow_scan_fill = false`；Parquet 预取（`arm_morsels`）仅在扫描范围分配到 Worker 之后再按有界批次武装。

## 设备级 WFQ I/O 调度（`HostIoScheduler`）

`HostIoScheduler` 在五个独立资源池上实施字节加权公平准入：**对象存储请求**（按次 HTTP 尝试获许可、退避期释放、遵从 `Retry-After` 与查询截止时间、校验 `Content-Range`、传输层内取消未完成分片上传、不重试效果不确定的写）、**Catalog/凭据 HTTP**、**每块本地磁盘**（缓存/直读/写入/落盘共享同盘队列）、**Shuffle 发送**与**Shuffle 接收**（与控制面隔离，防止慢接收拖死心跳和取消）。全部排队与吞吐指标实时暴露于 `/metrics`。

## 代码入口与延伸阅读

`crates/goose-io/src/` 按职责划分为六大子系统（另含顶层 `lib.rs` 与 `global.rs`）：

- `crates/goose-io/src/workspace/`（`workspace.rs`、`auth.rs`、`secrets.rs`、`credentials.rs`、`aws_credentials.rs`、`delegation.rs`、`mounts.rs`、`policy.rs`、`grant.rs`、`governance.rs`）：Goosefile、信任姿态、懒加载挂载与凭据管理。
- `crates/goose-io/src/store/`（`object_store.rs`、`opendal_store.rs`、`http_client.rs`、`local_io.rs`、`pread.rs`、`uring.rs`、`location.rs`、`io_scheduler.rs`）：对象存储传输、本地直读/`io_uring` 与 `HostIoScheduler`。
- `crates/goose-io/src/cache/`（`caching.rs`、`cached_reader.rs`、`decoded_cache.rs`）：两级 `cache2` 对象缓存与已解码元数据/字典缓存。
- `crates/goose-io/src/format/`（`table_source.rs`、`format_spi.rs`、`dataset_layout.rs`、`glob_hive.rs`、`parquet_reader.rs`、`parquet_writer.rs`、`avro_source.rs`、`text_source.rs`、`arrow_ffi.rs`、`arrow_ipc.rs`）：多格式读写器、Arrow 互操作与自定义 `FormatDriver` SPI。
- `crates/goose-io/src/lakehouse/`（`goose_db.rs`、`iceberg/`、`sink.rs`）：原生 `.goose` 存储集成、Iceberg v1–v3 读写/目录/压缩与原子 Sink 提交。
- `crates/goose-io/src/exchange_spill/`（`spill.rs`、`shuffle_store.rs`、`storage_provider.rs`）：本地盘与分层对象存储落盘、分布式 Shuffle 存储与 `IoStorageProvider`。
- 工程博客：[为什么预取反而让我们的查询变慢了](../blog/2026/prefetch.md)
- **上一章：** [← 8. 内存与外部落盘](./memory.md) · **下一章：** [10. `.goose` 线协议规范 →](./goose-format-spec.md) · [11. 分布式执行 →](./distributed.md)
