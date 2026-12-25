---
title: "内存安全靠证明，不靠基数猜测"
date: 2026-12-25
order: 12
author: [goosedb-team]
hideAuthor: true
editorial: true
readingTime: "4 分钟阅读"
tags: [distributed, memory, execution, engineering]
summary: "用 65%→45% 三级物理蓄水池与工作守恒槽位替代行数猜测，配合零 sorry 的 Lean 4 证明与 512 MiB 混沌验证。"
translation: /blog/2026/memory-safety-by-proof
outline: [2, 3]
aside: true
sidebar: false
prev:
  text: "减法比加法难：我们把查询编译栈往小了重写了一遍"
  link: /zh/blog/2026/compiler-subtraction
next:
  text: "1 美元跑赢满配 Athena"
  link: /zh/blog/2026/one-terabyte-athena-and-hot-nvme
---

在分布式 SQL 引擎里，一条带数据倾斜的连接或黑盒过滤谓词，随手就能让优化器的行数估算偏出 100 倍——我们在[《join order 里烦人的基数估算》](./cardinality-estimation.md)里甚至量到过同一批文件相差 4,000 倍。**内存安全不能押在行数猜测上。**

## 为什么基数猜测守不住内存边界

分布式查询在跨 Stage 重分布数据时，通常摆着两条路：走内存加直连 TCP 图个低延迟，或者把 Shuffle 分片写进 S3 换取无限容量与廉价容错。不少引擎把这道选择题交给规划器，在执行还没开始前就按预估行数拍板。

一旦基数估算少猜了两个数量级，原本以为能塞进内存的热分区会瞬间冲垮小规格容器，直接触发 `OOMKill` 或把本地临时盘写到 `ENOSPC`。反过来，如果运维为了保命把所有 Shuffle 一律强制绕道 S3，那些本该在内存里跑完的快查询又得白白吞下 1.5 到 3.7 倍的序列化与远端往返延迟惩罚。估算适合拿去给连接顺序排个先后——猜错了最多跑慢一点；拿它当物理资源的护栏，迟早要交学费。

## 纯物理管线：三级蓄水池与工作守恒槽位

在 GooseDB 的 `ShuffleMode::Auto` 里，我们把基数启发式从内存安全回路里彻底摘掉，改用三个有界物理池加自然反压来管住每一字节的 Shuffle 数据。

第一层是带 `65% → 45%` 双水位迟滞的 Worker 内存池。只要 Shuffle 内存占用低于池上限的 65%，生产者吐出的数据块就百分之百留在内存里，同机消费者零拷贝直读，跨机节点通过直连 TCP 拉取，不碰一下磁盘或对象存储。一旦水位跨过 65%，排空闸门打开，系统从尚未消费的最大分区起，按最大 5 MiB（紧内存池下按比例缩小）切块往外排，直到内存回落到 45% 才关闸。这 20% 的死区保证了每次开闸至少排出一整段有效空间，不会在单一阈值附近反复开关抖动。

<ShuffleReservoirWidget>

图 1　GooseDB 三级物理 Shuffle 蓄水池。内存低于 65% 时完全走内存直连；跨过 65% 开启排空直至回落到 45%。排空块优先进入有界本地 NVMe 槽位（磁盘低于 80%），本地满载或受阻时自动溢流至 S3 上传槽位；两级槽位全部占满时对上游生产者施加协同反压。

</ShuffleReservoirWidget>

第二层是有界的本地 NVMe 写入槽位（`C_local`）与 S3 上传槽位（`C_s3`），槽位数根据宿主机或 cgroup 的 CPU 核数、内存容量与对象 I/O 并发度自动缩放。谁有余量，数据块就去谁那里：只要拓扑允许直连、本地盘使用率低于 80% 且有空闲本地槽位，排空块优先落本地 NVMe；一旦本地盘触及 80% 红线、撞上 `ENOSPC`，或者慢盘争用把本地写入槽全部占满，后续排空块不再原地干等，而是立刻溢流进空闲的 S3 上传槽位。本地盘够快时自然 100% 留在本地；遇到极端倾斜洪峰时，本地 NVMe 和 S3 带宽会被同时吃满；当两级槽位全部占满且内存触顶时，生产者挂起等待在途写入完成，从构造上杜绝 OOM。

第三层是单 Stage 内的 `Local + Remote` 混合切面。同一个 Stage 可以把常规分区留在内存或本地盘，只把溢流块写成远端对象片段，统一收进同一张紧凑路由表，同时拒绝仅走 `--transport tunnel` 的消费者接入含本地分片的上游。故障恢复也顺着这条切面收敛：某个 Worker 被 `SIGKILL` 杀掉时，协调器推进单调递增的 `attempt` 围栏，只重算该节点丢失的 `Local` 分片；已经落到远端 S3 的上游 Stage 重算次数严格为 0。

## 用 Lean 4 证明状态机，再用混沌测试砸一遍

双水位闸门、两路并发写入槽、动态 `tunnel` 节点准入再加上 S3 异常清理，叠在一起是一台相当容易藏 bug 的并发状态机。我们在压测里真抓到过这样一条边界故障：当 10% 的 S3 `HTTP 503` 错误撞上并发取消风暴时，取消在途分片上传会触发 `AbortMultipartUpload`；如果这次中止请求本身也撞上 `503` 被拒，直接丢弃句柄就会在对象存储里留下永远没人认领的孤儿分片。把失败的中止与前缀清理转入单飞幂等的后台对账队列，定期执行 `ListMultipartUploads` 加 `AbortMultipartUpload` 指数退避重试后，这条泄漏路径才彻底封死。

单靠手写测试很难穷尽所有水位交错与异常重试，我们把这套 10 类事件的蓄水池状态机完整写进了 Lean 4，在零 `sorry`、零自定义公理的前提下机械证明了五条核心性质：内存与磁盘及双路槽位永不越界、双水位绝不振荡、工作守恒的 S3 自动溢流、`tunnel` 可达性与远端零重算切面，以及异常后的最终零泄漏回收。

```lean4
def poolsBounded (s : ShuffleState) : Prop :=
  memUsed s ≤ s.cfg.memLimit ∧
    diskFootprint s ≤ s.cfg.diskCap ∧
    s.qLocal ≤ s.cfg.localSlots ∧
    s.qS3 ≤ s.cfg.s3Slots

theorem bounded_pools_never_overflow (s : ShuffleState) (es : List ShuffleEvent)
    (h : shuffleInv s) : poolsBounded (run s es) := by
  induction es generalizing s with
  | nil => exact h.2.1
  | cons e es ih =>
    exact ih (step s e).1 (shuffle_inv_preserved s e h)
```

为了让证明管住真正发版的 Rust 代码，引擎在 `#[cfg(feature = "test-utils")]` 特性开关下导出状态变迁的 JSONL 轨迹（release 构建中为 0 字节、0 分支开销）。CI 每次都会调用 `lake exe trace-verifier` 把 Rust 跑出的真实轨迹逐拍回放到 `ShuffleProtocol.step` 上对账，任何一步偏离形式化转移函数、或者结束时残留半点内存、本地盘、S3 字节与待清理队列，构建都会直接挂掉。

最后我们把 Worker 锁进完全关闭 swap 的 512 MiB Docker cgroup v2 容器（`--memory=512m --memory-swap=512m`）里做了一轮破坏性验收：同时注入 10% 的 S3 `503` 故障（共触发 165 次注入错误）、随机 Worker `SIGKILL` 与并发查询取消风暴，全程 0 次 OOMKill，容器峰值 RSS 停在 480.1 MiB（距 512 MiB 硬红线还留有 31.9 MiB 余量），对账收敛后本地溢写残留与孤儿 S3 分片上传均为 0。而在正常负载下，这套优先留驻内存与本地 NVMe 的管线把 P50 延迟压到了 290.9 ms，相比纯对象存储 Shuffle 的 1,090.3 ms 快了 3.7 倍——正好消掉了开头那笔绕道 S3 的延迟税；同一套有界内存治理也在单台 128 GiB 节点上跑通了 1 TB TPC-DS 全部 99/99 道查询，全程 0 OOM。完整的 Lean 4 形式化规约与轨迹校验器已开源在 [`formal/memory-protocol`](https://github.com/GeeseLabs/goosedb/tree/main/formal/memory-protocol)，1 TB 单机与集群的完整复现数据见[基准测试](/zh/benchmarks/)页面。

<p class="blog-foot">验证与测试环境：形式化证明基于 Lean 4.37.1（<code>0 sorry</code>，仅依赖标准公理，由 <code>formal/memory-protocol/verify.sh</code> 与 <code>lake exe trace-verifier</code> 校验）。容器混沌压测运行在零交换区的 Docker cgroup v2 容器（<code>--memory=512m --memory-swap=512m</code>）内，通过 S3 故障注入代理对数据写入、删除与 <code>ListMultipartUploads</code> 按 10% 比例返回 HTTP 503，并叠加随机 Worker <code>SIGKILL</code> 与并发取消。单机 1 TB TPC-DS 紧内存测试基于 128 GiB 内存上限与冷缓存 Zstandard Parquet 数据集。</p>
