---
title: 缓存、内存预算与外部落盘
description: 在 CLI、Python pygoose 与无状态集群节点中配置查询内存上限、外部落盘目录与 L1/L2 双层稀疏对象缓存。
---

# 缓存、内存预算与外部落盘

`goose sql` 与嵌入式数据库默认不写本地磁盘；只有显式传入 `--scratch-dir` 或 `--cache-dir` 时，才会启用算子外部落盘与本地对象缓存。`goose serve` 与 `goose worker` 还会在检测到[云实例本地存储](#缓存目录的选择顺序)时把对象缓存放在上面。通过统一的内存池（`MemoryPool`）配额、容器包络核算与双层缓存隔离，单机嵌入与多租户集群均可在严格受控的内存上限内完成大规模连接、聚合与排序。

## 实操配置示例

在了解底层机制前，你可以直接在 CLI、`pygoose` 或集群节点上按需启用内存上限、落盘空间与对象缓存。

### 1. CLI（`goose sql`）

通过 `--memory-limit` 设定单查询内存上限，通过 `--scratch-dir` 同时启用 `<DIR>/spill` 算子落盘与 `<DIR>/cache` 对象缓存（在 Linux `tmpfs`/`ramfs` 内存盘上会自动跳过默认对象缓存，除非显式指定 `--cache-dir`）：

```sh
# 限制单条查询最多使用 1 GiB 内存，超出时落盘至 /var/tmp/goose/spill，
# 并使用 /var/tmp/goose/cache/sql 缓存远端元数据与列块
goose sql \
  --memory-limit 1GiB \
  --scratch-dir /var/tmp/goose \
  --cache-memory 256MiB \
  --cache-disk 4GiB \
  -c "CALL sample_query('tpch', 9)"
```

如需单独将对象缓存放到高速 NVMe 分区而将落盘放到大容量磁盘，可分别传入 `--scratch-dir /mnt/data/goose-scratch` 与 `--cache-dir /mnt/nvme/goose-cache`。字节容量支持整数搭配 `K`/`KB`、`M`/`MB`、`G`/`GB`、`T`/`TB` 或二进制单位 `KiB`、`MiB`、`GiB`、`TiB`。

### 2. Python 嵌入（`pygoose`）

每次调用 `pygoose.connect(...)` 均可配置独立的 `memory_limit_bytes` 与 `scratch_dir`（自动隔离 `<scratch_dir>/spill` 与 `<scratch_dir>/cache`）；不传 `scratch_dir` 时保持零磁盘写入。子会话还可进一步收紧内存上限：

```python
import pygoose

with pygoose.connect(
    workspace="./Goosefile.toml",
    memory_limit_bytes=1024 * 1024 * 1024,  # 数据库级默认单查询上限 1 GiB
    num_threads=4,
    scratch_dir="/var/tmp/pygoose-scratch",
) as db:
    # 为只读交互租户开启更小的 256 MiB 会话级内存上限
    with db.session(read_only=True, memory_limit_bytes=256 * 1024 * 1024) as reader:
        reader.sql("CALL sample_query('tpch', 9)").show()
```

### 3. 无状态集群节点（`goose serve` 与 `goose worker`）

Coordinator 与 Worker 共享相同的 `--memory-limit`、`--scratch-dir` 与 `--cache-*` 参数；`goose serve` 还会利用 `<scratch-dir>/results` 暂存超大结果集并在启动时自动清理历史残留：

```sh
goose serve \
  --http 0.0.0.0:8080 \
  --token-file /run/secrets/client.token \
  --cluster-token-file /run/secrets/cluster.token \
  -w /etc/goose/Goosefile \
  --memory-limit 2GiB \
  --scratch-dir /var/lib/goose/scratch \
  --default-max-scan 50GiB

goose worker \
  --join http://coordinator:8080 \
  --cluster-token-file /run/secrets/cluster.token \
  --memory-limit 4GiB \
  --scratch-dir /mnt/nvme/worker-scratch \
  --cache-disk 20GiB
```

当未显式覆盖参数时，GooseDB 会自动按检测到的可用内存容量 `M`（在 Linux `cgroup` 容器中取容器内存上限 `L`，裸机/宿主机取物理内存）推导安全默认值：

| 参数（环境变量） | 默认值（按可用内存 `M` 推导） |
| --- | --- |
| `--memory-limit`（`GOOSE_MEMORY_LIMIT`） | 算子内存池默认为 **`M` 的 80%**（`goose sql` 为单查询 `80%`；`serve` 与 `worker` 共享 `80%`，默认 4 并发槽位下每槽 `20%`） |
| `--cache-memory`（`GOOSE_CACHE_MEMORY`） | `M / 16`，限定在 `256MiB`–`2GiB`（`M` ≤ `1GiB` 时为 `M / 4`；无法探测时为 `256MiB`；其中 `L1` 元数据内存占 `cache_memory / 8`） |
| `--cache-disk`（`GOOSE_CACHE_DISK`） | `M / 8`，最多 `8GiB`（无法探测时为 `1GiB`） |

## 查询级内存预留与容器包络

GooseDB 中每一个有状态算子（哈希连接、哈希聚合、排序、窗口、`DISTINCT`/集合运算）、Shuffle 交换缓冲区（上限为 `M` 的 `15%`，最高 `2 GiB`）与落盘写缓冲区都必须在查询的 `MemoryPool` 中预先申请额度，共享的底层切片仅计费一次，并在查询结束、报错或取消时立即释放。

- **未配置 `--scratch-dir` 时**：引擎不触碰本地磁盘；一旦查询申请超过 `--memory-limit`，立即返回类型化错误 `MemoryLimitExceeded`（HTTP `507`）并提示配置 `--scratch-dir`（`goose serve` 在健康 Worker 池余量允许时会自动将只读查询扩容至 `2×` Worker 重试一次）。
- **容器 `tmpfs` 与物理磁盘区分**：在有限 `cgroup`（上限 `L`）内，活跃查询内存预留、对象缓存内存层、列块预取缓冲区以及挂载在内存盘（`tmpfs`/`ramfs`）上的落盘或缓存文件共同受容器 80% 内存包络约束，从而在内存盘写满前返回受控的 `MemoryLimitExceeded` 而非触发内核 OOM Kill；挂载在真实磁盘上的 `--scratch-dir` 则独立于该 RAM 包络之外。

## 外部归并与 Grace 分区落盘

启用 `--scratch-dir` 后，当内存池压力达到阈值时，引擎会优先挑选当前占用最大的可落盘算子，在 `<scratch_dir>/spill/.goose-spill-<run-id>/` 下按需创建临时文件（采用 `4 MiB` LZ4 压缩块与 CRC32 校验）：

- **外部归并排序与分区窗口**：排序算子将有序段（Run）刷入磁盘并以最高 `32` 路扇入（Fan-in）做外部归并；窗口算子按分区键切分为 `8` 个分区（递归深度上限 `6`）分段处理。
- **分区哈希聚合与 Grace 哈希连接**：哈希聚合动态切分为 `4..=64` 个 Radix 分区；哈希连接（覆盖 `Inner`、`Left`、`Right`、`Full`、`LeftSemi` 与 `LeftAnti`）自动转入对称分区的 Grace Hash Join（最大递归分区深度 `6`）。
- **即时释放与孤儿回收**：每个有序段或分区文件在最后一个读取器关闭时立即 `unlink` 释放磁盘空间；每个活跃查询目录持有 Unix 文件目录锁（`flock`），即使进程遭遇 `SIGKILL` 强行终止，下一次启动也能自动识别并清理无锁残留目录。

## 缓存目录的选择顺序

按以下顺序取第一条匹配的规则：

1. `--cache-disk 0`（`GOOSE_CACHE_DISK=0`）关闭对象缓存，即使配置了缓存目录或 scratch 目录。测量对象存储冷读时使用。
2. `--cache-dir <DIR>` 使用该目录。`--cache-dir auto` 查找实例本地存储，找不到时继续匹配规则 3。
3. `--scratch-dir <DIR>` 使用 `<DIR>/cache`。
4. `goose serve` 与 `goose worker` 查找实例本地存储；其他命令不使用磁盘缓存。

实例本地存储指随云实例提供并已挂载的本地 NVMe 设备。在 Linux 上按 AWS、Google Cloud 与 Azure 的设备型号识别，也支持完全由这类设备组成的软件 RAID。缓存位于其中最大一卷根目录下的 `goose-cache`。该卷至少 32 GiB、当前进程可写，且不与根文件系统同卷。网络盘、其他本地磁盘、`tmpfs` 与绑定挂载不会被自动选用，需用 `--cache-dir` 指定。

未设置 `--cache-disk` 时，自动检测到的卷最多使用总容量的四分之一，且不超过扣除落盘预留后剩余空间的一半。节点启动时会输出所选目录；缓存无法打开时，节点不使用缓存继续运行。

## L1/L2 双层对象缓存机制

为防止大表全列扫描冲刷高频访问的表级元数据，GooseDB 在 `<cache_dir>/<scope>/` 下将对象缓存物理拆分为两个独立的稀疏文件：

| 缓存文件 | 缓存内容 | 内存份额（L1） | 磁盘份额（L2） | 块大小 |
| --- | --- | --- | --- | --- |
| `metadata.cache` | Parquet Footer、PageIndex、Iceberg Manifest 清单与 Puffin 删除向量 | `cache_memory / 8`（默认 `32 MiB`） | `max(cache_disk / 8, 3 MiB)` | `128 KiB` |
| `blocks.cache` | 列式数据块（Column Chunks） | `0 B`（纯磁盘层） | `cache_disk - metadata_disk` | `256 KiB` |

缓存键对 `(namespace, object_key, block_size, version)` 求哈希（无版本标识的对象自动绕过缓存以保证一致性）。同一数据块的并发未命中会通过 Singleflight 合并为单次远端读取；若读取中途检测到远端对象版本变更则立即中止。此外，远端对象存储最多缓存 `4,096` 条对象元数据租约（有效期 `2 秒`，写入或 CAS 冲突时立即失效），而本地路径、`.goose` 文件与普通 HTTP(S) 资源始终实时探测最新状态。

内部实现细节可进一步参阅 [系统架构](../architecture/index.md)。
