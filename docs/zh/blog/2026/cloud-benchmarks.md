---
title: "云上基准测试与移动的瓶颈"
date: 2026-12-28
order: 14
author: [goosedb-team]
hideAuthor: true
editorial: true
readingTime: "4 分钟阅读"
tags: [benchmarks, performance, storage, execution]
summary: "三款 4 vCPU 冷 S3 机型与 22 道 TPC-H SF20 查询：拆解 Parquet 往返熔断、有界并发物理功守恒与跨机型屋顶线。"
translation: /blog/2026/cloud-benchmarks
outline: [2, 3]
aside: true
sidebar: false
prev:
  text: "1 美元跑赢满配 Athena"
  link: /zh/blog/2026/one-terabyte-athena-and-hot-nvme
---

最近我们在给 GooseDB 梳理基准可复现性与物理功对账——除了墙钟耗时，每次运行同时固定记录内核网卡实收字节、进程 CPU 核秒与内存水位。原因很简单：云上只看总耗时太容易看错瓶颈。比如在三款同为 4 vCPU、32 GiB 内存的 AWS EC2 主机（`i4i.xlarge`、`i7i.xlarge`、`i8g.xlarge`）上，零缓存直读 S3 跑完 22 条 `TPC-H SF20` 查询，总 CPU 时间从 112.08 core-s 降到 78.86 core-s 再降到 64.71 core-s（累计省掉 42.3%），但总墙钟耗时从 47.42 s 降到 40.79 s 后，在 `i8g.xlarge` 上停在了 40.94 s。**瓶颈换了位置，更快的核就不再算数。**

正好这两天刷时间线，看到 `@BohuTANG` 发了一条复测推文，翻出了慕尼黑工业大学（TUM）Viktor Leis 团队今年在 DBTest '26 发表的论文 *Cloud Analytics Benchmarking: Where We Are, What Is Missing, and Where We Should Go*<sup class="cite"><a href="#ref-1">[1]</a></sup>：

> TUM (Viktor Leis's group) published a DBTest '26 paper comparing open-source @DatabendLabs with Snowflake, Redshift, and Firebolt on TPC-H SF20 (4 vCPUs).
>
> We noticed a big long tail in their early-2026 Databend numbers, so we tested March's v1.2.888 vs today's v1.2.980 on the same 4-vCPU / 32 GiB / cold-S3 setup:
> - 22/22 queries faster (median 2.15s, 20/22 <= 3.1s)
> - Slowest query (Q21): 10.8s -> 5.4s (-50% CPU)
> - Q11 -83% CPU, Q19 -60% CPU
> - The scan spike was uncompressed scan_bytes; actual S3 read median is 0.94 GiB
>
> Paper: doi.org/10.1145/3810991.3811634
> — `@BohuTANG` on X

推文最后那条“未压缩逻辑扫描量 vs 0.94 GiB 实际 S3 读取”，恰好踩中了 TUM 论文的核心论点：云数仓观测轨迹（`Snowset`<sup class="cite"><a href="#ref-2">[2]</a></sup> / `Redset`<sup class="cite"><a href="#ref-3">[3]</a></sup>）高度依赖引擎、云主机代际、并发争抢、冷热缓存与持续 `ELT + BI` 管道（占 `Redset` 运行时间的 54.7%），单靠表层耗时与粗粒度扫描量无法还原真实负载。我们顺手按论文的 `4 vCPU / 32 GiB` 冷 S3 矩阵跑了一遍完整复现，借这组数据聊两件事：GooseDB 怎么应对这几类云上负载，以及不同机型之间的差异到底来自哪里——顺带给原论文补上三点实证观察。

## 1. 冷 S3 直读：受控微分区与不受控的外部单大文件 Parquet

在冷对象存储上，一次 S3 `GET` 首字节延迟就要几十毫秒，而 `xlarge` 虚拟网卡能跑 5–10 Gbps，串行往返（RTT）比顺序多读几个字节贵得多。对引擎受控的原生表（`.goose` / Apache Iceberg 微分区，总大小 4.883 GiB），统计信息与列块布局在规划期就能一次剪完，有效区间交由全节点共享的 64 路合并预取器大块并发流式拉取，`TPC-H SF20` 零缓存单题中位网卡实收仅 0.824 GiB。

原论文 §3.1 只测了各引擎受控原生表，但数据湖里到处是上游直接丢进 S3 的外部文件——比如一张 4.08 GiB、未排序、切成约 1,100 个小 RowGroup 的 `lineitem.parquet`。本地 SSD 常用的延迟物化（先读过滤列，再逐组查页偏移、拉稀疏页）在冷 S3 上遇到高命中率过滤时，会退化成数百轮串行 S3 RTT。GooseDB 对此做了两步收敛（图 1）：扫描前单批并发拉回 `PageIndex` 目录，并在线监测前 4 组探测的实际省流比——若按页跳读省下的线字节不足 25%，立即熔断细粒度跳页，将载荷列晋升回 64 路合并预取。熔断后，`i8g.xlarge` 上单大文件 Parquet 中位耗时从 19.44 s 降至 3.77 s（提速 5.16 倍，`Q06` 从 18.31 s 降至 1.89 s）。这也给原论文 §4.1 呼吁的可迁移 Trace 格式补了一个必要维度：必须把逻辑扫描字节、物理网卡字节和对象存储请求波次数拆开，否则合成器分不清慢查询是卡在锁等待还是细粒度 S3 往返。

<ColdS3BailoutWidget>

图 1　在 4.08 GiB 未排序外部单文件 Parquet（约 1,100 个小 RowGroup）上，25% 线字节节省熔断将 <code>i8g.xlarge</code> 冷 S3 中位耗时从 19.44 s 降至 3.77 s（5.16×），消除了掩盖硬件算力差异的串行 RTT。拖动省流滑块跨过 <code>25%</code> 阈值或切换 <code>原生 .goose 微分区</code> 可直接观察门控翻转。

</ColdS3BailoutWidget>

## 2. 小节点多并发、物理功守恒与持续读写隔离

针对原论文 §3.2 的多并发争抢，GooseDB 在启动时读取容器或宿主的 `cgroup v2/v1` 配额，让所有并发查询共享同一个固定大小的 morsel 线程池、同一个 64 路 S3 预取预算以及同一本节点级内存账本（接近上限时按分区渐进流式落盘，例如 32 vCPU 节点跑完 `TPC-DS SF100` 全部 99 题峰值 RSS 仅 9.38 GiB；锁死 2 GiB 内存跑 `TPC-H SF100 Q21` 也能在 2.17 GiB RSS 内落盘跑完）。

把这套单账本引擎放进论文 §3.2 的 `i4i.xlarge` 同查询并发实验（`N = 1 → 2 → 4`），能看到一个对原论文 Insight 2 很关键的补充（图 2）：4 并发下墙钟中位数确实因共享 2 个物理核上升了 2.30 倍（1.97 s → 4.53 s，最慢长尾 13.22 s），但单份查询的平均 CPU 核秒（5.09 → 5.06 → 5.04 core-s，漂移 < 1.1%）与物理网卡流量（0.800 → 0.796 GiB，漂移 < 0.5%）几乎严格守恒。只要引擎消除了线程超卖与 swap 抖动，物理功指标本身就是跨并发可迁移的。

<ConcurrencyInvarianceWidget>

图 2　在共享 morsel 线程池与单账本内存控制下，<code>i4i.xlarge</code> 4 并发将最慢长尾控制在 13.22 s，且单份查询的 CPU 核秒与物理流量漂移均小于 1.1%。切换 <code>N = 1 → 2 → 4</code> 或点击 <code>⚡ 锁死 2 GiB 跑 SF100 Q21</code> 可观察分片落盘水位。

</ConcurrencyInvarianceWidget>

而在论文 §4.2 关注的持续 `ELT + BI` 混合场景里，真实负载不是“先导完数据再查”，而是流式写入、后台压实与交互查询全天重叠。GooseDB 在本地盘用 `posix_fallocate` 预分配定长子文件块缓存（避免整文件缓存被新增冷列冲刷或写爆 `ENOSPC`），多节点通过有界负载一致性哈希保持缓存亲和；行级更新走 Apache Iceberg v3 Deletion Vectors 并在提交层与并发压实做乐观位图重映射，后台压实（`GooseFlow`）则限制在物理上只允许等价行集替换的 `MAINTAIN` 权限与独立资源组内旁路执行，切开读写干扰。

## 3. 跨机型实测：不同机器的性能差异到底来自哪里？

原论文 §3.1 图 2 对比了同为 `4 vCPU / 32 GiB` 的 `i4i.xlarge`（Ice Lake）、`i7i.xlarge`（Sapphire Rapids）和 `i8g.xlarge`（Graviton4），看到 `i8g` 耗时接近 `i4i` 的一半，据此将差距主要归因于 `i8g` 的 4 个真物理核对比 x86 的 2 物理核 4 超线程。但这里藏着一个常被忽略的硬件参数：`i4i` 与 `i7i` 的 AWS Nitro 网卡上限是 Up to 12.5 Gbps，而 `i8g` 是 Up to 10 Gbps。

<CrossMachineRooflineWidget>

图 3　22 条 <code>TPC-H SF20</code> 查询在三代机型上的真实逐题数据。悬停或点击 <code>Q01</code>（算力受限）、<code>Q06</code>（12.5G vs 10G 虚拟网卡受限）与 <code>Q16</code>（S3 RTT 地板），或切换 <code>⚡ Parquet (串行 RTT)</code>，可直接验证三档瓶颈分化。

</CrossMachineRooflineWidget>

| 机型 (`4 vCPU / 32 GiB`) | 核拓扑 / 网卡上限 | 冷 S3 零缓存访问形态 | 中位数 (s) | 22 题总墙钟 (s) | 最慢单题 / `Q21` (s) | 中位 / 总网卡 RX (GiB) | 22 题总 CPU (core-s) |
|---|---|---|---:|---:|---:|---:|---:|
| `i4i.xlarge` (Ice Lake) | 2C/4T · 12.5G | 原生 `.goose` | 1.972 | 47.42 | 4.192 (`Q09`) / 4.031 | 0.824 / 17.61 | 112.08 |
| `i7i.xlarge` (Sapphire Rapids) | 2C/4T · 12.5G | 原生 `.goose` | 1.598 | 40.79 | 3.478 (`Q09`) / 3.356 | 0.817 / 17.46 | 78.86 |
| **`i8g.xlarge` (Graviton4)** | **4P · 10G** | **原生 `.goose`** | **1.563** | **40.94** | **3.544 (`Q09`) / 3.153** | **0.820 / 17.54** | **64.71** |
| `i4i.xlarge` (Ice Lake) | 2C/4T · 12.5G | 单大文件 Parquet (25% 熔断) | 4.633 | 131.30 | 21.68 (`Q20`) / 9.552 | 1.323 / 26.95 | 219.77 |
| `i8g.xlarge` (Graviton4) | 4P · 10G | 单大文件 Parquet (25% 熔断) | 3.768 | 104.07 | 19.99 (`Q19`) / 7.919 | 1.329 / 27.01 | 132.18 |
| `i4i / i7i / i8g` | 同上 | 单大文件 Parquet (未熔断 RTT) | 19.69 / 19.07 / 19.44 | 387.0 / 379.9 / 381.1 | `Q21`: 55.4 / 53.6 / 54.1 | 1.298 / 26.30 | 191.2 / 141.8 / 142.7 |
| *公开参照：Databend `v1.2.980` (原推)* | *`i4i.xlarge`* | *引擎原生格式 Cold-S3* | *2.15* | *—* | *5.40 (`Q21`) / 5.40* | *0.940 / —* | *—* |
| *论文参照：Firebolt<sup class="cite"><a href="#ref-1">[1]</a></sup>* | *`i4i / i8g`* | *引擎原生格式 Cold-S3* | *3.30 / ~1.60* | *—* | *~20 / ~10* | *—* | *单题中位 ~8* |

把上表与图 3 对齐，跨机型差异的物理来源就全部水落石出了。三台机器读取的 `.goose` 流量完全一致（总计 17.46–17.61 GiB），不存在计划漂移。单看纯 CPU 核秒，微架构换代（`i4i → i7i` 省 29.6%）的贡献其实大于去超线程（`i7i → i8g` 再省 17.9%，累计比 `i4i` 省 42.3%）。之所以总墙钟在 `i7i` 之后停在约 40.8 s，是因为 22 条查询分裂成了三档：算力受限的 `Q01`（CPU 核秒从 7.42 减半到 3.73）和 `Q21` 一路加速到 `i8g`（`Q01`：2.48 → 1.82 → 1.55 s）；解码极轻的扫描题 `Q06` 在 `i8g` 上只花 1.69 core-s（4 核平均利用率约 41%），已经越过屋顶线（Roofline）撞上网卡顶棚，`i7i` 凭借 12.5 Gbps 网卡跑出 6.59 Gbps 实测吞吐（0.86 s），反而略快于 10 Gbps 网卡的 `i8g`（5.44 Gbps，1.03 s）；而只读 70 MiB 的 `Q16` 则固定在 ~1.0 s 的冷 S3 RTT 地板上。

反过来看两组外部单大文件 Parquet，恰好构成反向验证：未熔断时，串行 S3 RTT 把三代机器全钉在 19.1–19.7 s（价差 < 3.2%，网络等待完全掩盖算力差）；熔断消除串行 RTT 后，Parquet 更重的 ZSTD 与页面解码（`i4i` 219.77 vs `i8g` 132.18 core-s）把负载推回算力一侧，`i8g` 4 个真物理核立刻重新拉开 18.7% 的中位数优势（4.63 s → 3.77 s；余下 `Q19/Q20` 因多阶段谓词落在预取门限附近仍约 20 s，也是下一步待收口的边界）。这也修正了跨硬件 Trace 归一化（`Cloudspecs`<sup class="cite"><a href="#ref-4">[4]</a></sup>）的前提：同一对云主机的换算倍率并不是常数，而是随负载的计算—网络字节比动态移动。

---

## References

<ol class="blog-refs">
<li id="ref-1">Michail Georgoulakis Misegiannis, Till Steinert, Viktor Leis, and Muhammad El-Hindi. 2026. <i>Cloud Analytics Benchmarking: Where We Are, What Is Missing, and Where We Should Go</i>. In DBTest '26. <a href="https://doi.org/10.1145/3810991.3811634">doi.org/10.1145/3810991.3811634</a></li>
<li id="ref-2">Midhul Vuppalapati et al. 2020. <i>Building An Elastic Query Engine on Disaggregated Storage</i>. In USENIX NSDI '20, 449–462.</li>
<li id="ref-3">Alexander van Renen et al. 2024. <i>Why TPC Is Not Enough: An Analysis of the Amazon Redshift Fleet</i>. Proc. VLDB Endow. 17, 11 (2024), 3694–3706.</li>
<li id="ref-4">Till Steinert, Maximilian Kuschewski, and Viktor Leis. 2026. <i>Cloudspecs: Cloud Hardware Evolution Through the Looking Glass</i>. In CIDR '26.</li>
</ol>

<p class="blog-foot">实验环境：AWS <code>us-east-1</code> 同可用区 <code>i4i.xlarge</code>、<code>i7i.xlarge</code>、<code>i8g.xlarge</code>（均为 4 vCPU / 32 GiB）。数据集为 <code>tpchgen-cli</code> 生成的标准 <code>TPC-H SF20</code>（ZSTD Parquet 5.645 GiB，含 4.08 GiB 未排序 <code>lineitem</code> 单大文件；原生 <code>.goose</code> 4.883 GiB）。常驻服务关闭全部内存、磁盘与结果集缓存并在每题前清理内核页缓存，流量取自内核网卡 RX 计数。全部结果经无损强类型逐行校验。</p>
