---
title: "8. 内存预算、准入与外部落盘"
description: GooseDB 如何用三级 RAII MemoryPool、容器 cgroup 感知、4 MiB LZ4+CRC32 落盘块、Grace Hash Join 协作接管与 jemalloc 后台归还杜绝进程级 OOM。
source: /architecture/memory
---

# 8. 内存预算、准入与外部落盘

分析型查询最危险的故障是内存悬崖：一条倾斜 Join 或高基数 `GROUP BY` 触发 Linux OOM Killer，把整台 Worker 连同上面所有健康查询一起干掉。

GooseDB 的核心纪律极其简单：**先预留再分配，把预留被拒当成正常落盘控制流**。所有有状态算子都在由 cgroup 限额支撑的分层 `MemoryPool` 内运作，内存吃紧时自动把中间态压缩落盘到 `--scratch-dir`，平滑完成查询。

<ArchDiagram id="memory-and-spill" />

## 三级 RAII 内存池树

`MemoryPool` 按所有权形成三层树：**Worker Root Pool**（由 `ContainerMemory` 读取 cgroup 限额并跨全进程共享，覆盖运行阶段、Shuffle 收件箱、Shuffle 写工作区与重放保留帧）→ **Query Pool** → **Stage Pool**：

- **RAII 守卫**：每次预留返回 `MemoryReservation` 对象，无论正常结束、报错还是取消，对象 `Drop` 即刻归还所有祖先池配额。
- **全链路感知**：`available_bytes()` 沿祖先链向上取最紧约束，确保落盘决策同时看到单阶段上限与整机压力。
- **共享只计一次**：多个向量共享的引用计数缓冲区仅在 `MemoryPool` 中计费一次。

## 外部落盘与 `flock` 崩溃清理

配置 `--scratch-dir` 后自动启用 `DiskSpillRuntime`（`goose-io/src/spill.rs`）：
- **4 MiB LZ4+CRC32 块**：算子预留被拒时由 `SpillArbiter` 接管，按对齐 `GooseFrame` 写出 4 MiB LZ4 压缩块并附 CRC32 校验，读回即时发现静默坏盘。
- **Unix `flock` 防残留**：每个落盘文件持文件锁，进程被强杀或重启后可精准识别并回收孤儿文件。
- **五大可落盘算子**：Sort（外部 k 路归并）、Hash Aggregation（4–64 路哈希分区）、Hash Join（Grace Hash Join）、Window 以及集合运算 / `DISTINCT`。

## Grace Hash Join 演练

构建侧放不下内存时自动切入 Grace Hash Join（`operators/hash_join/spill.rs`），每次只让**一个分区**常驻内存：
1. 构建与探测双侧直接按哈希分区落盘；
2. 每个封盘的构建分区记录键范围 `SpillKeyRange`，若能装下精确位图则探测侧未命中行直接跳过、免读盘；
3. 探测分区前先向 `MemoryPool` 预留工作内存；
4. 空闲驱动可通过 **`GracePull`** 协作接管剩余分区，落盘期间依然吃满多核。

## 分配器与“三个不等的内存数字”

- **分配器**：Linux glibc（x86-64/arm64）使用带前缀与后台页归还的 **jemalloc**（可通过 `_RJEM_MALLOC_CONF` 覆盖），其他平台使用系统分配器；跨 FFI 导出给 Python/C 的 Arrow 缓冲区自带绑定原分配器的释放回调，即便 `Session` 先关闭也安全释放。
- **三个内存数字为何不等**：**`MemoryPool` 预留字节**（逻辑算子预算）、**分配器驻留内存**（jemalloc 尚未归还 OS 的 Arena）与 **操作系统 RSS**（含代码段/栈/mmap）度量的是三个不同层次，彼此不等属于正常现象；`goose-profile-v1` 会并排记录以便精准区分算子压力与分配器缓存。

## 代码入口与导航

- `crates/goose-exec/src/memory_pool.rs`、`memory_pool/spill_arbiter.rs`、`memory_pool/spill_buffer.rs`、`operators/hash_join/spill.rs`
- `crates/goose-vector/src/container_memory.rs`、`crates/goose-io/src/memory.rs`、`spill.rs`、`crates/goose-dataframe/src/allocator.rs`
- **上一章：** [← 7. Morsel 执行引擎](./execution.md) · **下一章：** [9. 存储引擎、两级缓存与 I/O 调度 →](./storage.md)
