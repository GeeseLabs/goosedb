---
title: "关于 benchmark，我们该关注什么"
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

最近我们在给 GooseDB 梳理基准可复现性与物理功对账——除了墙钟耗时，每次运行同时固定记录内核网卡实收字节、进程 CPU 核秒与内存峰值水位。原因很简单：在云上只看一张单点总耗时表，太容易对着错误的瓶颈下结论。比如在三款同为 4 vCPU、32 GiB 内存的 AWS EC2 主机（`i4i.xlarge`、`i7i.xlarge`、`i8g.xlarge`）上，零缓存直读 S3 跑完同一套 22 条 `TPC-H SF20` 查询，总 CPU 时间从 112.08 core-s 降到 78.86 core-s 再降到 64.71 core-s（累计省掉 42.3%），但总墙钟耗时从 47.42 s 降到 40.79 s 后，在 `i8g.xlarge` 上停在了 40.94 s。**瓶颈换了位置，更快的核就不再算数。**

正好这两天刷时间线，看到 [@BohuTANG](https://x.com/BohuTANG) 发了一条复测推文，翻出了慕尼黑工业大学（TUM）Viktor Leis 团队今年在 DBTest '26 发表的论文 *Cloud Analytics Benchmarking: Where We Are, What Is Missing, and Where We Should Go*<sup class="cite"><a href="#ref-1">[1]</a></sup>：

> TUM (Viktor Leis's group) published a DBTest '26 paper comparing open-source @DatabendLabs with Snowflake, Redshift, and Firebolt on TPC-H SF20 (4 vCPUs).
>
> We noticed a big long tail in their early-2026 Databend numbers, so we tested March's v1.2.888 vs today's v1.2.980 on the same 4-vCPU / 32 GiB / cold-S3 setup:
> - 22/22 queries faster (median 2.15s, 20/22 <= 3.1s)
> - Slowest query (Q21): 10.8s -> 5.4s (-50% CPU)
> - Q11 -83% CPU, Q19 -60% CPU
> - The scan spike was uncompressed scan_bytes; actual S3 read median is 0.94 GiB
>
> Paper: [doi.org/10.1145/3810991.3811634](https://doi.org/10.1145/3810991.3811634)
> — [@BohuTANG](https://x.com/BohuTANG) on X

推文最后那条备注——“峰值来自未压缩逻辑扫描量，实际 S3 中位读取是 0.94 GiB”——恰好踩中了 TUM 论文的核心论点：各家云数仓暴露出来的表层指标高度依赖引擎实现、硬件代际、并发争抢、缓存状态，以及真实的 `ELT + BI` 管道（`Snowset`<sup class="cite"><a href="#ref-2">[2]</a></sup> 中扫描过滤仅占约一半时间，`Redset`<sup class="cite"><a href="#ref-3">[3]</a></sup> 中数据转换管道占到 54.7% 运行时间）。按论文这套 `4 vCPU / 32 GiB` 冷 S3 矩阵把跨机型、多并发和不同存储布局完整复现完之后，我们觉得在看一份云数据库 benchmark（或者自己动手跑复现）时，除了总耗时，有四件事最值得盯住。

## 1. 流过网卡的是多少字节，又往返了多少轮？

看云上跑分的第一步，是把引擎自己上报的“逻辑未压缩扫描量”和真正流过内核网卡的物理字节分开。以 `TPC-H SF20` 为例，受控原生表（`.goose` / Apache Iceberg 微分区，总大小 4.883 GiB；同数据 ZSTD Parquet 为 5.645 GiB）在规划期一次剪完元数据，有效列块交由全局 64 路合并预取器大块并发拉取，零缓存单题中位物理网卡流量只有 0.824 GiB。

但光看物理字节还不够，还得看这些字节分了多少轮网络往返（RTT）才拿回来。原论文 §3.1 只测了各引擎受控原生表，而数据湖里到处是上游直接丢进 S3 的外部文件——比如一张 4.08 GiB、未排序、切成约 1,100 个小 RowGroup 的单文件 `lineitem.parquet`。本地 SSD 常用的延迟物化（先读过滤列，再逐组查页偏移、拉稀疏页）在冷 S3 上遇到高命中率过滤时，22 题总物理流量虽然只有 26.30 GiB，却会退化成数百轮串行 S3 RTT，在 `i8g.xlarge` 上把中位耗时拖到 19.44 s。我们在读取路径上把 `PageIndex` 目录改成单批并发预拉，并加了一道在线 25% 线字节节省熔断：若前 4 组探测按页跳读省下的网络字节不足 25%，立即熔断细粒度跳页、切回 64 路合并预取。物理流量几乎没变（27.01 GiB），中位耗时却从 19.44 s 降到了 3.77 s（提速 5.16 倍，`Q06` 从 18.31 s 降到 1.89 s）。这也给论文 §4.1 讨论的可迁移 Trace 格式补了一个必要字段：不把逻辑扫描字节、物理网卡字节和对象存储请求波次数拆开，看跑分的人根本分不清慢在算力还是卡在细粒度 I/O 往返。

试着在下方点击 `⚡ 低选择性陷阱 (省流 12%)` 或拖动按页省流滑块跨过 `25%` 阈值，对比逐组串行往返与自适应熔断后的请求波次差异：

<ColdS3BailoutWidget>

图 1　在 4.08 GiB 未排序外部单文件 Parquet（约 1,100 个小 RowGroup）上，物理流量几乎不变（26.30 vs. 27.01 GiB），但 25% 线字节节省熔断消除了数百轮串行 S3 RTT，将 <code>i8g.xlarge</code> 冷 S3 中位耗时从 19.44 s 降至 3.77 s（5.16×）。

</ColdS3BailoutWidget>

## 2. 并发与紧内存下，单条查询多干冤枉活了吗？

单线程跑分好看，不代表多条查询撞在一起时还能稳住。原论文 §3.2 在 `i4i.xlarge`（2 物理核 4 超线程）上把同一条查询复制 `N = 1 → 2 → 4` 份同时提交，看到被测引擎中位耗时从 3.30 s 升至 10.68 s、长尾超过 60 s，由此指出并发争抢会让监控指标失真。不过这里值得追问一句：4 条查询分抢 2 个物理核和同一块网卡，墙钟耗时变长本来就是物理必然；真正用来判断调度健不健康的标尺应该是什么？

答案是看**单份查询消耗的物理功守不守恒**，以及贴着内存上限跑时会不会失控。GooseDB 在启动时读取 `cgroup v2/v1` 配额，所有并发查询共享同一个固定大小的 morsel 线程池、同一个 64 路 S3 预取预算和同一本节点内存账本（接近水位时按分区流式落盘：32 vCPU 节点跑完 `TPC-DS SF100` 全部 99 题峰值 RSS 仅 9.38 GiB；锁死 2 GiB 内存上限跑 `TPC-H SF100 Q21` 也能在 2.17 GiB RSS 内落盘 786 MiB 平稳跑完，耗时 5.12 s）。放进 `i4i.xlarge` 4 并发测试里，墙钟中位数拉长了 2.30 倍（1.97 s → 4.53 s，最慢副本 13.22 s），但单份查询的平均 CPU 核秒（5.09 → 5.06 → 5.04 core-s，漂移 < 1.1%）与单份物理网卡流量（0.800 → 0.796 GiB，漂移 < 0.5%）几乎纹丝不动。这也顺手细化了论文的 Insight 2：只要没有线程超卖和 swap 抖动，物理功指标（CPU 核秒与物理流量）在并发争抢下依然是稳定的可迁移基准。

在下方切换 `N = 1 → 2 → 4` 观察墙钟拉伸与单查询物理功守恒线的对比，或点击 `⚡ 锁死 2 GiB 跑 SF100 Q21` 检查内存硬边界下的落盘水位：

<ConcurrencyInvarianceWidget>

图 2　在 <code>i4i.xlarge</code> 同查询并发冲击下，墙钟耗时随共享 2 个物理核合理拉长 2.30×（长尾 13.22 s），而单份查询的 CPU 核秒与物理网卡流量漂移均小于 1.1%。

</ConcurrencyInvarianceWidget>

## 3. 跨机器对比时，负载落在屋顶线的哪一侧？

看跨硬件 benchmark 最容易踩的坑，是把某一款引擎测出来的“ARM 比 x86 快 X 倍”当成机器本身的固定倍率。原论文 §3.1 图 2 对比了同为 `4 vCPU / 32 GiB` 的 `i4i.xlarge`（Ice Lake 2C/4T）、`i7i.xlarge`（Sapphire Rapids 2C/4T）和 `i8g.xlarge`（Graviton4 4 真物理核），看到 `i8g` 墙钟耗时比 `i4i` 短一半，便将其归因于 4 个真物理核无超线程。但如果同时摆上三台机器的虚拟网卡上限——`i4i` 与 `i7i` 的 AWS Nitro 网卡标定为 Up to 12.5 Gbps，而 `i8g` 为 Up to 10 Gbps——结论就会丰富得多。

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

在下方切换三种访问形态（试试点击 `⚡ Parquet (串行 RTT)` 看网络等待如何抹平三代 CPU），或直接点击任意一条 `Q01`–`Q22` 查询柱子检验它的瓶颈归属：

<CrossMachineRooflineWidget>

图 3　22 条 <code>TPC-H SF20</code> 查询在三代机型上的真实逐题数据。点击 <code>Q01</code>（算力受限）、<code>Q06</code>（12.5G vs 10G 虚拟网卡受限）与 <code>Q16</code>（S3 RTT 地板）可直接对比三档物理瓶颈。

</CrossMachineRooflineWidget>

三台机器读取的 `.goose` 流量完全相同（17.46–17.61 GiB），单看纯 CPU 核秒，微架构换代（`i4i → i7i` 省 29.6%）的贡献其实大于去超线程（`i7i → i8g` 再省 17.9%）。总墙钟之所以在 `i7i` 停在约 40.8 s，是因为 22 条查询按“算力—网卡带宽”屋顶线（Roofline）裂成了三档：算力密集的 `Q01`（核秒从 7.42 减半到 3.73）一路加速到 `i8g`（2.48 → 1.82 → 1.55 s）；解码很轻的 `Q06` 在 `i8g` 上只花 1.69 core-s（4 核利用率约 41%），已经撞上网卡上限，12.5 Gbps 网卡的 `i7i`（实测 6.59 Gbps，0.855 s）反而略快于 10 Gbps 的 `i8g`（5.44 Gbps，1.033 s）；只读 70 MiB 的 `Q16` 则固定在 ~1.0 s 的冷 S3 RTT 地板上。反观外部单文件 Parquet：未熔断时，串行 S3 RTT 把三代 CPU 全部钉在 19.1–19.7 s（价差 < 3.2%）；熔断消除串行 RTT 后，更重的 ZSTD 与页面解码（`i4i` 219.77 vs `i8g` 132.18 core-s）重新把负载推回算力侧，`i8g` 4 个真物理核立刻拉开 18.7% 的中位数优势（4.63 s → 3.77 s，仅余 `Q19/Q20` 因多阶段谓词落在预取门限附近仍约 20 s）。脱离负载的计算—网络字节比，跨云主机的硬件换算（`Cloudspecs`<sup class="cite"><a href="#ref-4">[4]</a></sup>）就不存在固定常数。

## 4. 静态只读表之外漏掉的那一半

即便把字节、往返轮数、并发守恒和硬件屋顶线全都对齐了，绝大多数公开 benchmark 依然默认了一个在生产环境里很少成立的前提：数据昨天就导完压实好了，今天一整天没有任何写入。正如 TUM 论文 §4.2 指出的那样，真实云数仓有一半时间在持续入湖、跑增量 `CTAS` 转换与行级更新，同时还要承接下游看板和 AI Agent 的并发探查——这也是为什么我们在设计本地存储与维护链路时，要用 `posix_fallocate` 定长子文件块缓存替代整文件缓存（防止持续新增的冷列冲刷热集或写爆 `ENOSPC`），并把 Iceberg v3 Deletion Vectors 乐观位图重映射与限制在 `MAINTAIN` 等价替换权限内的旁路压实拆开。把这套“持续写入 + 后台压实 + 并发查询”的动态过程连同上面的物理功账单一起做成跨引擎中立的开源基准，大概才是云分析 benchmark 下一步最值得补上的一课。

---

## References

<ol class="blog-refs">
<li id="ref-1">Michail Georgoulakis Misegiannis, Till Steinert, Viktor Leis, and Muhammad El-Hindi. 2026. <i>Cloud Analytics Benchmarking: Where We Are, What Is Missing, and Where We Should Go</i>. In DBTest '26. <a href="https://doi.org/10.1145/3810991.3811634">doi.org/10.1145/3810991.3811634</a></li>
<li id="ref-2">Midhul Vuppalapati et al. 2020. <i>Building An Elastic Query Engine on Disaggregated Storage</i>. In USENIX NSDI '20, 449–462.</li>
<li id="ref-3">Alexander van Renen et al. 2024. <i>Why TPC Is Not Enough: An Analysis of the Amazon Redshift Fleet</i>. Proc. VLDB Endow. 17, 11 (2024), 3694–3706.</li>
<li id="ref-4">Till Steinert, Maximilian Kuschewski, and Viktor Leis. 2026. <i>Cloudspecs: Cloud Hardware Evolution Through the Looking Glass</i>. In CIDR '26.</li>
</ol>

<p class="blog-foot">实验环境：AWS <code>us-east-1</code> 同可用区 <code>i4i.xlarge</code>、<code>i7i.xlarge</code>、<code>i8g.xlarge</code>（均为 4 vCPU / 32 GiB）。数据集为 <code>tpchgen-cli</code> 生成的标准 <code>TPC-H SF20</code>（ZSTD Parquet 5.645 GiB，含 4.08 GiB 未排序 <code>lineitem</code> 单大文件；原生 <code>.goose</code> 4.883 GiB）。常驻服务关闭全部内存、磁盘与结果集缓存并在每题前清理内核页缓存，流量取自内核网卡 RX 计数。全部结果经无损强类型逐行校验。</p>
