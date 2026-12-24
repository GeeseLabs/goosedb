---
title: 复现基准测试
description: 复现 GooseDB 948434d7 对比 DuckDB 2.0.1 的 AWS Graviton4 m8gd 四档公开基准测试（S-64 / S-32 / D-64 / D-128）及本地 SF100 冷启动配对测试的完整步骤与脚本。
source: /benchmarks/reproduce
---

# 复现基准测试

复现 GooseDB [单机性能](./index.md)、[弹性扩展](./scale-out.md)与[云成本对比](./cost.md)公开基准套件（`GooseDB 948434d7` & `03e7a275` 对比 `DuckDB 2.0.1` 与 `Amazon Athena`）以及历史 `SF100` 配对测试所需的全部脚本均位于仓库的 `benchmarks/` 与 `scripts/bench/` 目录下。

## 1. 公开基准基线（`2026-12-23`）

- **测试日期**：`2026-12-23`
- **GooseDB 提交**：[`948434d74f697e7eab907adadb915d486a14552d`](https://github.com/GeeseLabs/GooseDB/commit/948434d74f697e7eab907adadb915d486a14552d)（`aarch64` `--release`，四档共用同一预编译二进制）
- **对比引擎**：`DuckDB 2.0.1`（`aarch64`）
- **云环境与机型**：AWS `us-east-1`，Graviton4 `m8gd` 系列本地 NVMe（XFS；`S-64` 两块 NVMe 组 `mdadm` RAID-0）
- **零手调公平契约**：开箱默认参数（自动探测全部 CPU 线程与 `80%` 宿主机/cgroup 内存预算，无逐题调优或手动内存覆盖）
- **测试套件**：ClickBench（`hits.parquet`，1 亿行，43/43 题）、TPC-H SF1000（22/22 题，Parquet ZSTD 与原生 `.goose` v3）、TPC-DS SF1000（99/99 题，Parquet ZSTD）

| 档位 | 拓扑规格 | Worker 算力 / 内存 | 本地 NVMe | `us-east-1` 按需单价 | 定位 |
|---|---|---:|---|---:|---|
| **`S-64`** | `1× m8gd.16xlarge` | 64 vCPU / 256 GiB | `2× 1.9 TB`（RAID-0） | `$3.6902/hr` | 旗舰单机 SF1000 + `S-64-Flock` 控制面开销对照 |
| **`S-32`** | `1× m8gd.8xlarge` | 32 vCPU / 128 GiB | `1× 1.9 TB` | `$1.8451/hr` | 受限内存落盘档（TPC-DS 99/99 零 OOM） |
| **`D-64`** | `4× m8gd.4xlarge` + `1× m8gd.xlarge` coord | 64 vCPU / 256 GiB | `4× 950 GB` 落盘盘 | `$3.8492/hr` | 同预算分布式锚点（冷 S3 直读 Parquet 与 `.goose` v3） |
| **`D-128`** | `8× m8gd.4xlarge` + `1× m8gd.xlarge` coord | 128 vCPU / 512 GiB | `8× 950 GB` 落盘盘 | `$7.5396/hr` | 8 节点分布式扩展档（冷 S3、热缓存与多租户 P5） |

## 2. 检出实测版本并构建依赖

运行要求：Linux `aarch64` 或 `x86_64`（用于 `drop_caches` + `mincore()` 冷缓存校验）、Rust 工具链（MSRV 1.98.0 或 stable）以及 Python 3.10+。

```sh
git clone https://github.com/GeeseLabs/GooseDB.git
cd GooseDB
# 2026-12-23 AWS Graviton4 m8gd 四档公开基准对应的精确提交：
git checkout 948434d74f697e7eab907adadb915d486a14552d

# 以 release 模式构建 GooseDB CLI 二进制与 Python 扩展（pygoose）
cargo build --release --bin goose -p goose-dataframe
pip install -e ./python

# 安装完全一致的 DuckDB 对比版本
pip install duckdb==2.0.1

# 离线自检基准框架（无需云资源）
python3 -m unittest discover -s benchmarks/tests -v
```

## 3. 复现单机档位（`S-64` 与 `S-32`）

单机测试编排位于 `benchmarks/runners/single_node.py`：双方读取完全相同的输入文件，冷读模式（`P1` / `P4`）每题执行前强制 `sync && echo 3 > /proc/sys/vm/drop_caches` 并用 `mincore() == 0` 校验页缓存清空，执行后校验输出摘要一致性。

```sh
# S-64（m8gd.16xlarge）冷读 P1：ClickBench 43Q、TPC-H SF1000 22Q、TPC-DS SF1000 99Q
python3 benchmarks/runners/single_node.py \
  --tier S-64 --profile P1 --suite clickbench --scale 1 \
  --data-dir /mnt/nvme/data/clickbench --scratch-dir /mnt/nvme/scratch \
  --goose-bin ./target/release/goose --engines goose,duckdb \
  --out ./results/S-64-clickbench-P1.json

python3 benchmarks/runners/single_node.py \
  --tier S-64 --profile P1 --suite tpch --scale 1000 \
  --data-dir /mnt/nvme/data/tpch-sf1000 --scratch-dir /mnt/nvme/scratch \
  --goose-bin ./target/release/goose --engines goose,duckdb \
  --out ./results/S-64-tpch-sf1000-P1.json

python3 benchmarks/runners/single_node.py \
  --tier S-64 --profile P1 --suite tpcds --scale 1000 \
  --data-dir /mnt/nvme/data/tpcds-sf1000 --scratch-dir /mnt/nvme/scratch \
  --goose-bin ./target/release/goose --engines goose,duckdb \
  --out ./results/S-64-tpcds-sf1000-P1.json

# 热读 P2 与原生 .goose v3 P4（切换 --profile 为 P2 或 P4）
python3 benchmarks/runners/single_node.py \
  --tier S-64 --profile P2 --suite tpch --scale 1000 \
  --data-dir /mnt/nvme/data/tpch-sf1000 --scratch-dir /mnt/nvme/scratch \
  --goose-bin ./target/release/goose --engines goose,duckdb \
  --out ./results/S-64-tpch-sf1000-P2.json

# S-64-Flock 控制面开销对照（验证相对嵌入式 P2 <= 3%，实测 +0.565%）
python3 benchmarks/runners/single_node.py \
  --tier S-64 --profile S64-Flock --suite tpch --scale 1000 \
  --data-dir /mnt/nvme/data/tpch-sf1000 --scratch-dir /mnt/nvme/scratch \
  --goose-bin ./target/release/goose \
  --embedded-baseline ./results/S-64-tpch-sf1000-P2.json \
  --out ./results/S-64-tpch-sf1000-S64-Flock.json

# S-32（m8gd.8xlarge，128 GiB）受限内存落盘验证（GooseDB 99/99 零 OOM vs DuckDB 98/99 DS78 OOM）
python3 benchmarks/runners/single_node.py \
  --tier S-32 --profile P1 --suite tpcds --scale 1000 \
  --data-dir /mnt/nvme/data/tpcds-sf1000 --scratch-dir /mnt/nvme/scratch \
  --goose-bin ./target/release/goose --engines goose,duckdb \
  --out ./results/S-32-tpcds-sf1000-P1.json
```

## 4. 复现分布式 Flock 档位（`D-64` 与 `D-128`）

GooseDB 采用**静态集群池** CLI（`goose serve` + `goose worker`），启动时无需手调线程数或内存上限。

### 启动 Coordinator 与静态 Worker 池

在 Coordinator 节点（`m8gd.xlarge`，如 `10.0.0.10`）先校验工作区配置，再启动 `goose serve`：

```sh
export GOOSE_BENCH_DATA_URI="s3://<your-bucket>/datasets/sf1000/tpch"
goose workspace check -w benchmarks/workspaces/tpch_sf1000.Goosefile.toml

goose serve \
  -w benchmarks/workspaces/tpch_sf1000.Goosefile.toml \
  --http 0.0.0.0:8080 \
  --cluster-token-file /etc/goose-auth/cluster-token \
  --token-file /etc/goose-auth/client-token \
  --scratch-dir /mnt/nvme/scratch
```

在每个 Worker 节点（`D-64` 为 `4× m8gd.4xlarge`，`D-128` 为 `8× m8gd.4xlarge`）加入静态池，沿用默认自动探测的线程数与 `80%` 内存预算：

```sh
goose worker \
  --join http://10.0.0.10:8080 \
  --cluster-token-file /etc/goose-auth/cluster-token \
  --scratch-dir /mnt/nvme/scratch
```

检查全部 Worker 已健康注册且自动内存预算为 `~80%`：

```sh
curl -fsS -H "Authorization: Bearer $(cat /etc/goose-auth/client-token)" \
  http://10.0.0.10:8080/api/v1/cluster
```

### 运行冷 S3（`P3`）、热缓存（`P2`）、`.goose` v3 与多租户并发（`P5`）

```sh
# D-128 冷 S3 直读 Parquet（TPC-H SF1000 22Q）
python3 benchmarks/runners/distributed_flock.py \
  --tier D-128 --profile P3 --suite tpch --scale 1000 \
  --origin http://10.0.0.10:8080 \
  --s3-uri "s3://<your-bucket>/datasets/sf1000/tpch" \
  --goose-bin ./target/release/goose \
  --out ./results/D-128-tpch-sf1000-P3-parquet.json

# D-128 冷 S3 直读原生 .goose v3（TPC-H SF1000 22Q）
python3 benchmarks/runners/distributed_flock.py \
  --tier D-128 --profile P3 --suite tpch --scale 1000 --format goose \
  --origin http://10.0.0.10:8080 \
  --s3-uri "s3://<your-bucket>/datasets/sf1000/tpch-goose" \
  --goose-bin ./target/release/goose \
  --out ./results/D-128-tpch-sf1000-P3-goose.json

# D-128 冷 S3 直读与热缓存 Parquet（TPC-DS SF1000 99Q；按需切换 --profile P3 / P2）
python3 benchmarks/runners/distributed_flock.py \
  --tier D-128 --profile P3 --suite tpcds --scale 1000 \
  --origin http://10.0.0.10:8080 \
  --s3-uri "s3://<your-bucket>/datasets/sf1000/tpcds" \
  --goose-bin ./target/release/goose \
  --out ./results/D-128-tpcds-sf1000-P3-parquet.json

# D-128 多租户并发压测（P5：1 / 4 / 8 租户）
python3 benchmarks/runners/distributed_flock.py \
  --tier D-128 --profile P5 --suite tpch --scale 1000 \
  --origin http://10.0.0.10:8080 \
  --s3-uri "s3://<your-bucket>/datasets/sf1000/tpch" \
  --goose-bin ./target/release/goose \
  --out ./results/D-128-tpch-sf1000-P5-parquet.json
```

在 4 节点集群上将 `--tier` 设为 `D-64` 即可复现 `D-64` 锚点测试。

## 5. 复现 1 TB 云端扩展对决 Amazon Athena（Trino 与 `120 DPU` DuckDB）与热 NVMe

2026 年 12 月的 1 TB 云端扩展与云账单评测（单提交 [`03e7a275`](https://github.com/GeeseLabs/GooseDB/commit/03e7a275)，展示于[弹性扩展](./scale-out.md)与[云成本对比](./cost.md)）在 AWS `us-east-1` 上严格拆分为两条单一机型轨道：

- **轨道 1（`m8gd.2xlarge`，`1× → 5× → 10× → 20×`，`8 → 160` Worker vCPU，单机 `474 GB` 本地 NVMe）**：水平扩展阶梯，以及同套 `20× m8gd.2xlarge` + `1× m8gd.xlarge` Coordinator（`164c`，按需 `$9.4566/hr`）同构建上的 Pass 1 首轮冷填充 → Pass 2 热 NVMe 对比（显式关闭结果缓存 `--result-cache-bytes 0`）。
- **轨道 2（`m8g.8xlarge`，`1× → 4× → 8× → 15×`，`32 → 480` Worker vCPU，无本地 NVMe）**：严格纯冷 S3 直读（`--cache-disk 0 --cache-memory 0`），在 `15× m8g.8xlarge` + `1× m8g.4xlarge` Coordinator（`496c`，按需 `$22.2720/hr`）上与 Amazon Athena DuckDB Scales 自动扩缩（`120 DPU` = `480 vCPU`，`$0.35/DPU-hr`）及 Athena Engine v3 Trino（`$5/TB`，扫描 `2,714.8 GiB`）做 1:1 同核对决。

### 轨道 1：本地 NVMe 块缓存（显式关闭查询结果缓存）

在 Coordinator 启动参数中显式传入 `--result-cache-bytes 0`，确保 Pass 2 每条查询都完整执行分布式 SQL 计划，只受益于本地 NVMe 与内存块缓存而非结果缓存复用：

```sh
# Coordinator（1× m8gd.xlarge）
goose serve \
  -w benchmarks/workspaces/tpch_sf1000.Goosefile.toml \
  --http 0.0.0.0:8080 \
  --cluster-token-file /etc/goose-auth/cluster-token \
  --token-file /etc/goose-auth/client-token \
  --scratch-dir /mnt/nvme/scratch \
  --result-cache-bytes 0

# Worker（20× m8gd.2xlarge —— 自动探测 --scratch-dir 下的本地 NVMe 块缓存）
goose worker \
  --join http://<coord-ip>:8080 \
  --cluster-token-file /etc/goose-auth/cluster-token \
  --scratch-dir /mnt/nvme/scratch
```

在同一套集群与同一构建上连续执行 Pass 1（冷填充）与 Pass 2（热 NVMe），并在全部 20 台 Worker 上采集 `/proc/net/dev` 接收字节减去节点间 Shuffle 发送字节，核验 S3 入流量降幅（TPC-H Parquet `-88.6%`、TPC-H `.goose` `-92.0%`、TPC-DS Parquet `-78.3%`）。

### 轨道 2：480 vCPU 1:1 纯冷 S3 直读（`cache=0`）

在 `m8g.8xlarge`（`1× / 4× / 8× / 15×`）上执行无缓存纯冷 S3 测试时，为每台 Worker 显式传入 `--cache-disk 0 --cache-memory 0`，并搭配独立 `m8g.4xlarge` Coordinator：

```sh
# Worker（15× m8g.8xlarge —— 纯冷 S3 直读，关闭全部本地块缓存）
goose worker \
  --join http://<coord-ip>:8080 \
  --cluster-token-file /etc/goose-auth/cluster-token \
  --scratch-dir /mnt/ebs/scratch \
  --cache-disk 0 \
  --cache-memory 0
```

## 6. 本地 SF100 冷启动配对测试（`scripts/bench/`）

如需在无 S3 / 无多机环境下本地复现历史 `SF100`（`i8g.4xlarge`）单机配对测试：

```sh
# 生成本地 Zstandard Parquet TPC-H 数据（SF1 约 300 MB；SF100 约 30 GB）
cargo x tpchgen --sf 1 --out ./data/tpch-sf1
cargo x tpchgen --sf 100 --out ./data/tpch-sf100

# 运行 3 组交替冷启动配对（posix_fadvise + mincore()==0 校验）
python3 scripts/bench/paired_cold.py \
  --parquet-dir ./data/tpch-sf100 \
  --queries ./queries-tpch.json \
  --threads 16 \
  --memory-gib 96 \
  --pairs 3 \
  --duckdb-version 2.0.1 \
  --out ./sf100-tpch-paired.json
```

> 在 macOS 或较小规格笔记本上复现时，可调整 `--threads` 与 `--memory-gib`，并在无法使用 Linux `mincore()` 驱逐缓存时传入 `--allow-warm-cache`。

## 7. GooseDB 单引擎回归套件（`cargo x bench`）

用于提交间的快速单引擎性能回归检测：

```sh
# 本地 8 工作负载快速冒烟（约 5 万行，1 次预热，3 次迭代）
cargo x bench --quick

# Nightly CI 回归命令（.github/workflows/sf100.yml：8 线程，5 次迭代）
cargo x bench \
  --query-suite /path/to/sf100-manifest.json \
  --threads 8 \
  --warmup 1 \
  --iterations 5 \
  --save-baseline ./sf100-current.json \
  --compare-baseline ./sf100-baseline.json
```
