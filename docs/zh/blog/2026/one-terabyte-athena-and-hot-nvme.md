---
title: "1 美元跑赢满配 Athena"
date: 2026-12-25
order: 13
author: [goosedb-team]
hideAuthor: true
editorial: true
readingTime: "5 分钟阅读"
tags: [benchmarks, distributed, performance, storage]
summary: "1 TB S3 直读与本地 NVMe 缓存实测：GooseDB 对比 Athena Trino 与 DuckDB"
translation: /blog/2026/one-terabyte-athena-and-hot-nvme
outline: [2, 3]
aside: true
sidebar: false
prev:
  text: "内存安全靠证明，不靠基数猜测"
  link: /zh/blog/2026/memory-safety-by-proof
next:
  text: "云分析负载没有“标准环境”：GooseDB 的多负载设计与跨机型性能拆解"
  link: /zh/blog/2026/cloud-workloads-and-cross-machine-roofline
---

在 AWS `us-east-1` 的同一份 1 TB（SF1000）S3 数据上，跑完全套 121 道 TPC-H 与 TPC-DS 查询，经典版 Amazon Athena Engine v3（Trino，按扫描 `$5/TB`）用了 35.4 分钟、扫描 2,714.8 GiB，账单 $13.26；换成满配 120 DPU（最高 480 vCPU）的 Athena DuckDB Scales，总耗时缩到 22.3 分钟，账单 $10.23。我们用 20 台 `m8gd.2xlarge` 搭了一套 160 Worker vCPU 的 GooseDB 集群，显式关掉查询结果缓存（`--result-cache-bytes 0`），只靠本地 NVMe 块缓存就把同一套 121 题压进了 413.9 秒 / $1.09（全 Parquet），把 TPC-H 换成 `.goose` 后落到 373.1 秒 / $0.98。**无状态拉满核数，不如让本地盘记住热字节。**

这轮所有 GooseDB 成绩都来自单一提交 `03e7a275`，全部 121 题 100% 通过校验和比对，按需单价统一计入独立 Coordinator 节点。为了不把“换机型”和“开缓存”搅成一笔糊涂账，我们把评测严格拆成两条单一机型轨道：轨道 1 全程锁定带本地 NVMe 的 `m8gd.2xlarge`（从 1 台 8 核一路扩到 20 台 160 核），专门看水平扩展与本地块缓存的净收益；轨道 2 独立拉起不带本地 NVMe 的 `m8g.8xlarge`（从 1 台 32 核扩到 15 台 480 核），把内存与磁盘缓存全部归零，跟 480 核 Athena 做 1:1 同核纯冷 S3 对决。

| 引擎与配置（SF1000 = 1 TB，121 题合计） | 算力配置（含 Coord） | TPC-H 22Q | TPC-DS 99Q | 121 题总耗时 | 按需费用 | 对比 Athena DuckDB / Trino |
|---|---|---:|---:|---:|---:|---|
| Amazon Athena Engine v3（Trino） | Serverless（`$5/TB`） | 578.9 s（$4.51） | 1,545.7 s（$8.74） | 2,124.6 s（35.4m） | $13.26 | 0.63× / 1.00× |
| Amazon Athena DuckDB Scales | 120 DPU（480c） | 314.1 s（$2.73） | 1,025.9 s（$7.50） | 1,340.0 s（22.3m） | $10.23 | 1.00× / 1.59× |
| GooseDB 480c 纯冷 S3（Parquet） | 15× `m8g.8xl`（496c） | 148.5 s（$0.92） | 341.8 s（$2.12） | 490.3 s（8.2m） | $3.03 | 快 2.73× · 省 3.37× / 快 4.33× · 省 4.37× |
| GooseDB 480c 纯冷 S3（`.goose`+PQ） | 15× `m8g.8xl`（496c） | 121.0 s（$0.75） | 341.8 s（$2.12） | 462.8 s（7.7m） | $2.86 | 快 2.90× · 省 3.58× / 快 4.59× · 省 4.64× |
| GooseDB 160c 冷填充 NVMe（Parquet） | 20× `m8gd.2xl`（164c） | 158.2 s（$0.42） | 317.6 s（$0.83） | 475.8 s（7.9m） | $1.25 | 快 2.82× · 省 8.18× / 快 4.47× · 省 10.61× |
| GooseDB 160c 热 NVMe（Parquet，`rc=0`） | 20× `m8gd.2xl`（164c） | 133.1 s（$0.35） | 280.8 s（$0.74） | 413.9 s（6.9m） | $1.09 | 快 3.24× · 省 9.41× / 快 5.13× · 省 12.20× |
| **GooseDB 160c 热 NVMe（`.goose`+PQ）** | **20× `m8gd.2xl`（164c）** | **92.3 s（$0.24）** | **280.8 s（$0.74）** | **373.1 s（6.2m）** | **$0.98** | **快 3.59× · 省 10.44× / 快 5.69× · 省 13.53×** |

逐题胜负也直接放在明面上：全 Parquet 口径下，无论是 480 核纯冷 S3 还是 160 核热 NVMe，GooseDB 对 Athena DuckDB 都是 119/121 胜，对 Athena Trino 都是 120/121 胜。全部 121 题的逐题实测耗时已经收录在[性能基准矩阵](/zh/benchmarks/scale-out)里，读者可以直接按套件与题号筛选核对。

<ScaleoutAthenaCompareWidget>

图 1　SF1000（1 TB）全套 121 题总耗时、按需算力费用与 S3 网卡入流量降幅对比。全部 GooseDB 数据均来自单提交 <code>03e7a275</code>，热 NVMe 显式关闭结果缓存（<code>--result-cache-bytes 0</code>）。

</ScaleoutAthenaCompareWidget>

## 轨道 1：单一机型 `m8gd.2xlarge` 从 1 台扩到 20 台

做分布式扩展测试最怕中途偷偷换大机器，所以轨道 1 从头到尾只用一种小规格实例：8 核 32 GiB 内存、自带 474 GB 本地 NVMe 的 `m8gd.2xlarge`（按需 `$0.4613/hr`）。我们依次铺出 `1× → 5× → 10× → 20×` 四档，多机档位统一配一台 `m8gd.xlarge` Coordinator（`$0.2306/hr`）。为了交代清楚口径：`1× / 5× / 10×` 测的是纯冷 S3 水平扩展基线（关闭块缓存），`20×` 则是同一机型在单提交 `03e7a275` 上的首轮冷填充与次轮热 NVMe 实测。

从单机 `1×` 起跑就能看出内存约束下两套引擎的脾气。面对 S3 上的 1 TB 数据与仅有的 32 GiB 物理内存，DuckDB 2.0.1 在 TPC-H Q21 与 TPC-DS DS09、DS67 上撞上了 600 秒超时，并在 DS78 上直接 OOM 退出；GooseDB 单机零 OOM 跑完 22/22 TPC-H（总耗时 2,777.8 秒，在双方共同完成的 21 题上快 1.97 倍），TPC-DS 上除 DS67 触发优雅的内存上限拒绝外稳稳跑完 98/99（4,819.4 秒），靠自动算子落盘守住了进程稳定性。

节点扩到 `5×`（40 核 / 160 GiB）时，曲线几乎贴着理想线性走：TPC-H Parquet 缩到 567.0 秒（相对单机快 4.90 倍），TPC-DS 缩到 923.0 秒（快 5.22 倍，因为总内存翻了五倍，大量重连接与聚合不再反复落盘，顺带跑出一点超线性收益）。扩到 `10×`（80 核 / 320 GiB），TPC-DS 首次 99/99 全量通过（636.7 秒），TPC-H 落到 299.3 秒 / $0.40——此时核数只有满配 Athena DuckDB 的六分之一，总耗时已经先一步压过了 Athena 的 314.1 秒，而单次算力费用相比 5 台几乎没怎么涨。

继续翻倍到 `20×`（160 核 / 640 GiB，`03e7a275`），首轮冷填充进一步压到 TPC-H 158.2 秒（零落盘）、TPC-DS 317.6 秒，相对单机分别加速 17.56 倍与 15.17 倍；紧接着在同一套集群上跑第二轮热 NVMe，又分别降到 133.1 秒与 280.8 秒。单机型一条线画下来，从单机省钱到百核集群提速没有断层。

<ScaleoutCurve2026Widget>

图 2　两条单一机型轨道的 1 TB Parquet 水平扩展曲线（对数纵轴），叠加理想 <code>1/N</code> 线与 Athena DuckDB（120 DPU）、Athena Trino 参考线。点击任意档位查看加速比与费用。

</ScaleoutCurve2026Widget>

## 轨道 2：480 核纯冷 S3 同核对决，以及为什么本地 NVMe 比堆核更划算

看到热缓存成绩，读者很自然会追问一句：Athena 是无状态的，每条查询都老老实实冷读 S3；如果把本地 NVMe 和内存块缓存全部拔掉，再把 Worker 核数 1:1 对齐到 480 vCPU，GooseDB 还能赢吗？

轨道 2 就是为了正面回答这个问题。我们另起了一批不带本地 NVMe 的 `m8g.8xlarge`（32 核 / 128 GiB / 15 Gbps 网卡），凑出 `15× m8g.8xlarge` + `1× m8g.4xlarge` Coordinator（正好 480 Worker vCPU、1.92 TiB 内存、225 Gbps 聚合网卡，按需 `$22.2720/hr`），启动参数写死 `--cache-disk 0 --cache-memory 0`。在这个彻底剥离任何本地缓存的环境里，GooseDB 依然在 490.3 秒（8.2 分钟）跑完 121 道 Parquet 查询，费用 $3.03——比同核 Athena DuckDB 快 2.73 倍、便宜 3.37 倍，比经典 Athena Trino 快 4.33 倍、便宜 4.37 倍。把 TPC-H 换成原生 `.goose` 格式后，纯冷读耗时从 148.5 秒降到 121.0 秒（快了 18.5%），121 题合计落到 462.8 秒 / $2.86。

不过更有意思的结论，得把轨道 1 和轨道 2 摆在同一张桌子上才看得见：160 核热 NVMe（413.9 秒 / $1.09）不仅把 480 核纯冷 S3（490.3 秒 / $3.03）的账单砍掉了将近三分之二，连绝对耗时也反超了 76 秒。背后的物理账一点也不玄乎——纯冷 S3 查询往往先撞在每核网卡带宽上，而不是算力上。`m8g.8xlarge` 每 32 核只给 15 Gbps 网卡（每核 0.47 Gbps），`m8gd.2xlarge` 每 8 核却能拿到 12.5 Gbps 突发网卡（每核 1.56 Gbps）；更重要的是，纯冷架构每跑一遍查询都得把几百 GiB 已经读过的列块重新从对象存储拖过一遍网络，哪怕 CPU 堆到 480 核，也只是让更多核心一起等网卡。

把 `20× m8gd.2xlarge` 上本来就附带的 9.48 TB 本地 NVMe 接进块缓存之后，整条路径的瓶颈瞬间挪了位。为了堵死“结果缓存作弊”的嫌疑，我们在同一套 21 节点集群、同一份二进制上连续跑完 Pass 1（冷填充）和 Pass 2（热 NVMe），并在 Coordinator 上显式写死 `--result-cache-bytes 0`，保证 Pass 2 的每条 SQL 照常编译、分发和执行完整分布式计划。随后我们在全部 20 台 Worker 上读取 `/proc/net/dev` 网卡总接收字节，扣除节点间 Shuffle 发送字节，直接核验真实的 S3 入流量：TPC-H Parquet 从 186.5 降到 21.2 GiB（−88.6%），TPC-H `.goose` 从 185.8 降到 14.8 GiB（−92.0%），TPC-DS Parquet 从 233.8 降到 50.7 GiB（−78.3%）。热列块稳稳留在本地 NVMe 之后，99 道 TPC-DS 的几何平均耗时掉进了 1.84 秒；而原生 `.goose` 格式配合本地 NVMe 进一步省去了 Parquet 解码开销，把 22 道 TPC-H 从 133.1 秒压到 92.3 秒（又省下 30.6%），让 121 题总账单定格在 $0.98，正式跌破 1 美元。

至于云上账单之外的工程细节：单提交 `03e7a275` 已经把跨阶段运行时过滤与元数据调度开销压平，全套 121 题在 160 核与 480 核两条轨道上都跑出了零 OOM、零超时与 100% 摘要一致。

## 账单边界与复现口径

聊云上性价比，最怕只算自己占便宜的那半张账单。本文所有 GooseDB 费用都按 AWS `us-east-1` 公开 Linux 按需单价（明确计入独立 Coordinator：`15× m8g.8xl + m8g.4xl` 为 `$22.2720/hr`，`20× m8gd.2xl + m8gd.xl` 为 `$9.4566/hr`）乘以实测查询墙钟计算，没有叠任何 Spot 折扣，也没有计入集群空转等待时间和源数据扫描的 S3 GET 请求费。作为对照，Athena DuckDB 按实际计费 29.22 DPU-h × `$0.35` 结算为 $10.23，Athena Trino 按扫描 2,714.8 GiB × `$5/TB` 结算为 $13.26，两者的优势都在于零运维以及查询间隙一分钱不花。

这也把两条经济曲线的交叉点画得很明白。如果你的团队每天只在下午三点跑一两条即席大查询，其余二十三小时系统完全闲着，Athena 这种按次计费的无服务器模型照样更省事也更省钱——一套 `$9.46/hr` 的 20 节点集群只要空转一小时，就差不多吃掉了整轮 Athena DuckDB 的 121 题账单。反过来，一旦业务是持续运转的 BI 看板、高频定时 ETL，或者十几位分析师整天围着同一批热点表做交互探索，常驻 NVMe 集群就能同时把延迟压到三分之一，并把单次算力成本拉低一个数量级。

绕了一大圈云原生架构争论，最后落回来的其实还是硬件分工的老道理：对象存储擅长便宜和持久，本地 NVMe 擅长把刚读过的字节顺手留在 CPU 旁边，两层各干各的活，账单自然就往下掉了。全部 121 题的复现命令与逐题实测明细已经整理在[复现指南](/zh/benchmarks/reproduce)和[性能基准页](/zh/benchmarks/scale-out)，欢迎直接拉同提交复测。

<p class="blog-foot">全部实测运行于 AWS <code>us-east-1</code> Graviton4 Linux 按需等价口径，GooseDB 全部 480c 与 160c 结果来自单提交 <code>03e7a275</code>（关闭 swap、默认 80% 内存预算、零逐题调优），121 题输出 100% 通过校验和一致性核验。数据集存放于 S3 Standard：TPC-H SF1000（22 题，Zstandard Parquet 231.0 GiB 与 <code>.goose</code> v3 256.3 GiB）及 TPC-DS SF1000（99 题，Zstandard Parquet）。轨道 1 热缓存对照在同一 21 节点 <code>m8gd.2xlarge</code> 集群上显式设置 <code>--result-cache-bytes 0</code>，并以 <code>/proc/net/dev</code> RX 减 Shuffle TX 实测 S3 入流量；轨道 2 在无 NVMe 的 <code>15× m8g.8xlarge</code> 上锁定 <code>--cache-disk 0 --cache-memory 0</code>，完整脚本见<a href="/zh/benchmarks/reproduce">复现指南</a>。</p>
