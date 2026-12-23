---
title: 查询剖析与执行流回放
description: 使用 EXPLAIN、EXPLAIN ANALYZE、goose perf 离线火焰图报告与 goose-flow-v0 执行流轨迹定位查询性能瓶颈。
---

# 查询剖析与执行流回放

GooseDB 内置从静态计划检视到毫秒级逐线程数据流回放的四层诊断工具。所有剖析能力均集成在 SQL 与 `goose` CLI 中，无需修改业务查询或部署外部追踪服务即可定位基数估计偏差、算子等待、CPU 热点与分布式数据倾斜。

| 诊断方式 | 运行开销 | 适用场景 |
| --- | --- | --- |
| `EXPLAIN` | 仅编译与优化（不执行） | 检查谓词与投影下推、连接顺序、已证明基数上界与点估计 |
| `EXPLAIN ANALYZE [VERBOSE]` | 极低（算子级原子计数与抽样计时） | 对比每个物理算子的真实输入/输出行数、累计耗时与估计误差 |
| `goose sql --perf` / `goose perf` | 低至中（支持 199 Hz CPU 栈与内存采样） | 导出单文件离线交互式 HTML 报告、Perfetto 时间线、火焰图与分布式关键路径 |
| `GOOSE_FLOW_SAMPLE_MS` + `GOOSE_FLOW_SAMPLE_OUT` | 低（默认 20–100 ms 周期快照） | 录制 `goose-flow-v0` JSONL 轨迹，在浏览器中交互回放算子 DAG 流速与逐线程热度 |

## 1. `EXPLAIN` 与 `EXPLAIN ANALYZE`

`EXPLAIN` 在不读取实际数据的前提下输出逻辑计划、优化后计划与物理计划。GooseDB 优化器严格区分**已证明上界**（例如两个表行数的笛卡尔积上界）与**点估计**，两者及其统计信息来源均直接标注在计划节点上：

```sql
EXPLAIN CALL sample_query('tpch', 6);
```

`EXPLAIN ANALYZE` 会真实执行查询并输出带编号的物理执行树，展示每个算子的输入行数、输出行数、累计墙钟耗时以及与优化器估计值的对照（`INSERT`、`COPY` 与 `CREATE TABLE ... AS` 同样支持）：

```sql
EXPLAIN ANALYZE
SELECT o_orderpriority, COUNT(*) AS cnt
FROM sample.tpch.orders
WHERE o_orderdate >= DATE '1995-01-01'
GROUP BY 1;
```

当需要排查复杂多表连接顺序或存储层扫描瓶颈时，使用 `EXPLAIN ANALYZE VERBOSE` 可额外输出完整基数推导来源、连接子集搜索详情以及本地扫描节点的抽样 CPU 占比（引擎每约 32 个 Morsel 区间旋转抽样一次，可用 `sampled_source_cpu_ms / sampled_source_wall_ms` 衡量解压与解码的 CPU 密集度，并用 `claim_ms` 观察获取分片游标的耗时）：

```sql
EXPLAIN ANALYZE VERBOSE CALL sample_query('market', 1);
```

## 2. 离线算子报告与 `goose perf` 采样剖析

### 导出常规查询的算子树与分布式关键路径

对于任意本地或远程查询，可以使用 `goose perf` 采集并将算子指标树导出为自包含的离线 HTML 报告（或在交互式 REPL 中执行 `.perf export operators.html`）：

```sh
goose perf --out ./capture "SELECT COUNT(*) FROM sample.tpch.lineitem"
goose perf export ./capture --out operators.html
```

如果查询在远程 Worker 集群上执行（`goose perf --connect http://127.0.0.1:8080 --out ./capture ...`），双击打开生成的 HTML 文件并切换到 **Critical path** 视图，即可查看跨 Stage 的关键路径以及 **Saved at 2×** 估算（预测若将某一 Stage 组提速一倍，整体最终响应可提前多少毫秒返回，同时通过 **Show all groups** 识别限制收益的并行分支）。原理详见 [可观测性架构 (EN)](../../architecture/observability.md)。

### `goose perf` 进程级时间线与 CPU 调用栈采集

当需要深入分析单机线程调度、锁等待、内存曲线与函数级 CPU 火焰图时，使用 `goose perf` 子命令。在 Linux 上若安装了 `perf` 且具备权限，会自动采集 199 Hz CPU 调用栈；当环境缺少 Linux `perf` 时，`goose perf` 会输出提示并优雅降级为纯算子时间线报告（不会直接失败退出）：

```sh
# 可选：构建保留函数符号的 release 二进制，使火焰图显示完整 Rust 函数名
cargo rustc --release --locked -p goose-cli --bin goose -- -C strip=none

# 在全新的输出文件目录 capture 中运行剖析，同时记录内存曲线与静态 SVG 预览
target/release/goose perf \
  --file query.sql \
  --threads 4 \
  --memory \
  --svg \
  --out capture
```

每次采样都会在新建的 `capture/` 文件目录中生成离线诊断产物：

- `capture/profile.html` 与 `capture/profile.svg`：零网络依赖的单文件交互式报告与静态矢量图（上限 `16 MiB`，包含算子树、等待原因、OS 线程与逻辑 Driver 时间轴以及 CPU 样本）。
- `capture/trace.json` 与 `capture/profile.json`：可在 Perfetto 中直接打开的排他时间线，以及包含线程 CPU 纳秒、Linux 上下文切换、主缺页中断与宿主机 `host_vcpu_steal` 的结构化指标。
- `capture/cpu.json`：供 `samply load capture/cpu.json` 交互查看的 199 Hz 调用栈样本。

无需重新运行 SQL，也可随时从已有采样目录重新导出报告（添加 `--no-sql` 可脱敏移除 SQL 文本与计划字面量以便对外分享）：

```sh
goose perf export capture --out shared.html --no-sql
goose perf export capture --out preview.svg
```

## 3. 录制执行流轨迹并在 `/zh/benchmarks/flow` 回放

GooseDB 执行引擎内置了按需开启的 `goose-flow-v0` 数据流采样器。该功能默认完全关闭（算子热路径零额外内存分配，仅做一次原子布尔读取）；**必须同时设置** `GOOSE_FLOW_SAMPLE_MS`（正整数采样间隔，单位毫秒）与 `GOOSE_FLOW_SAMPLE_OUT`（输出 JSONL 文件路径）两个环境变量才会激活。若仅设置其中一个，引擎会输出警告并保持关闭，绝不在当前文件目录中隐式生成文件。

在运行本地查询（或启动集群节点）时注入这两个环境变量，以 20 毫秒一帧的精度录制完整执行轨迹：

```sh
GOOSE_FLOW_SAMPLE_MS=20 GOOSE_FLOW_SAMPLE_OUT=trace.jsonl \
  goose sql -c "CALL sample_query('tpch', 9)"
```

生成的 `trace.jsonl` 采用逐行 JSON（`goose-flow-v0`）记录两类时间序列帧：

- **算子累计流量帧（`op: "n0"..`）**：记录每个物理算子节点的累计 `rows_in`、`rows_out`、`bytes_in` 与 `bytes_out`（其中 `ParquetScan` 的 `bytes_in` 为实际扫描的压缩字节数，其余非扫描算子满足输入等于子节点输出之和）。
- **Worker 资源与逐线程热度帧（`op: null`）**：记录实时 `MemoryPool` 预留内存 `mem_bytes`、实时磁盘落盘量 `disk_bytes`、累计对象存储读取量 `s3_bytes_read`、预取队列驻留字节 `prefetch_bytes`、整体 CPU 繁忙度 `cpu_busy`，以及每个 OS 线程在当前采样窗口内的繁忙度与正在执行的算子 ID（`threads`）。

录制完成后，在浏览器中打开 **[执行数据流回放](../benchmarks/flow.md)** 页面，将本地的 `trace.jsonl` 直接拖入页面（或点击文件选择器加载），即可离线同步回放算子数据流 DAG 的瞬时边宽吞吐率、存储与内存池水位时间轴以及逐线程算子热度分布。
