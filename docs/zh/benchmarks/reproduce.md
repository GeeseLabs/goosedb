---
title: 复现基准测试
description: 使用仓库内 scripts/bench/ 脚本在本地复现 GooseDB 对比 DuckDB 2.0.1 的 SF100 冷启动配对基准测试。
source: /benchmarks/reproduce
---

# 复现基准测试

复现 [SF100 对比图表](./index.md)（GooseDB 对比 DuckDB `2.0.1`）所需的全部脚本均位于仓库的 `scripts/bench/` 目录下，无需任何外部服务即可在本地运行。

## 1. 检出实测版本并安装两个引擎

运行要求：Linux x86-64/arm64（用于 `posix_fadvise` + `mincore` 冷缓存校验）、Rust 工具链（MSRV 1.98.0 或 stable）以及 Python 3.10+。

```sh
git clone https://github.com/GeeseLabs/GooseDB.git
cd GooseDB
# 2026-12-10 AWS i8g.4xlarge 基准图表对应的精确提交：
git checkout 3ed2aecf29a2da4d90f41dfe898012e665b0ffa1

# 以 release 模式构建 GooseDB Python 扩展（pygoose）
cargo build --release -p goose-dataframe
pip install -e ./python

# 安装完全一致的 DuckDB 对比版本
pip install duckdb==2.0.1
```

## 2. 生成本地 Zstandard Parquet 数据集

两个引擎读取完全相同的本地 Zstandard 压缩 Parquet 文件。

对于 TPC-H（8 张表、22 条查询），使用仓库内置的数据生成器：

```sh
# SF1 快速冒烟（约 300 MB）
cargo x tpchgen --sf 1 --out ./data/tpch-sf1

# 完整 SF100（磁盘占用约 30 GB）
cargo x tpchgen --sf 100 --out ./data/tpch-sf100
```

对于 TPC-DS（24 张表、99 条查询），可使用标准 `dsdgen` 生成数据并转换为 Zstandard Parquet 文件（`<table>.parquet` 或 `<table>/*.parquet`）放于 `./data/tpcds-sf100`，并将查询 SQL 映射（`{"Q01": "SELECT ...", ...}` 或 `{"DS01": "SELECT ...", ...}`）保存为 JSON 文件。

## 3. 运行冷启动配对对比脚本

仓库内置的配对测试工具包含三个脚本：

- `scripts/bench/paired_cold.py` — 在独立子进程中编排交替冷启动配对执行。
- `scripts/bench/cache_state.py` — 通过 `posix_fadvise(POSIX_FADV_DONTNEED)` 驱逐输入 Parquet 页缓存，并用 `mincore()` 断言常驻页为 `0`（无需 root 权限）。
- `scripts/bench/check.py` — 在采纳计时前逐行校验输出一致性（浮点容差 `abs_tol=1e-9, rel_tol=1e-10`）。

### 两个引擎的运行配置

每次查询重复都会启动全新的 Python 子进程，并在相同的资源边界下执行：

- **GooseDB（`pygoose`）**：
  ```python
  db = pygoose.connect(
      workspace=f'[catalogs.data]\nuri="{parquet_dir}"\n[defaults]\ncatalog="data"',
      num_threads=16,
      memory_limit_bytes=96 << 30,
  )
  ```
  执行完成后断言 `db.progress()["spilled_bytes"] == 0`。
- **DuckDB `2.0.1`**：
  ```python
  db = duckdb.connect(config={
      "threads": 16,
      "memory_limit": "96GiB",
      "temp_directory": "",
      "max_temp_directory_size": "0B",
  })
  for f in parquet_files:
      db.read_parquet(str(f)).create_view(f.stem)
  ```
  开启 DuckDB profiling 并断言 `system.total_bytes_spilled == 0`。

### 运行 16 线程、3 组冷启动配对协议

在 16 物理核 Linux 主机上运行（与 AWS `i8g.4xlarge` Graviton4 / 128 GiB 内存 / 96 GiB 引擎内存上限 / 0 swap 配置一致；若在开启超线程的机器上运行，可前置 `taskset -c 0-30:2` 绑定 16 个物理核）：

```sh
python3 scripts/bench/paired_cold.py \
  --parquet-dir ./data/tpch-sf100 \
  --queries ./queries-tpch.json \
  --threads 16 \
  --memory-gib 96 \
  --pairs 3 \
  --duckdb-version 2.0.1 \
  --out ./sf100-tpch-paired.json
```

将参数替换为 `--parquet-dir ./data/tpcds-sf100 --queries ./queries-tpcds.json` 即可跑 TPC-DS。每条查询交替执行 3 组冷启动配对（`goose → duck`、`duck → goose`、`goose → duck`），每次运行前校验 `resident_input_bytes == 0`，运行后校验双方 `spill_bytes == 0` 且输出逐行一致。每条查询耗时取 3 次冷运行中位数，总耗时为中位数之和，总体耗时比与峰值内存比为跨查询几何平均。

已发布图表中 `DS67` 与 `DS97` 跑了 5 组配对而非 3 组（共 `367` 组配对）。如需单独复现其中某条查询，在 TPC-DS 命令中加上 `--filter DS97 --pairs 5`。

> 在 macOS 或较小规格笔记本上复现时，可调整 `--threads` 与 `--memory-gib`，并在无法使用 Linux `mincore()` 驱逐缓存时传入 `--allow-warm-cache`。

## 4. 将本次运行加入站点历史

站点把每次发布的运行保存在 `docs/.vitepress/data/sf100-history/` 下：每次运行一个精简的 `<revision>.json`，另有 `index.json` 按 GooseDB 提交顺序列出各次运行的总耗时、比值、计数与结果校验情况。首页图表与 `/zh/benchmarks/` 默认显示最新一次运行；`/zh/benchmarks/` 上的历史图表显示全部运行。

一条命令即可转换原始配对 JSON、写入 `sf100-history/<revision>.json` 并重建 `index.json`：

```sh
python3 scripts/bench/export_site_json.py \
  --input ./sf100-paired.json \
  --date 2026-12-10
```

脚本通过 `git log` 读取 GooseDB 提交日期，因此需要在包含被测修订版的检出目录中运行。未标记为完整、存在任一组结果不一致或发生落盘的运行会被拒绝。仅在测试日期未知时省略 `--date`，此时页面显示提交日期并注明。对同一修订版重复执行会替换该次运行。删除某个运行文件后，可用 `--reindex` 重建 `index.json`。

## 5. GooseDB 单引擎回归套件（`cargo x bench`）

除上述 16 线程、3 组配对跨引擎测试外，仓库还提供 `cargo x bench` 用于日常单引擎回归检测：

```sh
# 本地 8 工作负载快速冒烟（约 5 万行，1 次预热，3 次迭代）
cargo x bench --quick

# Nightly CI 回归命令（来自 .github/workflows/sf100.yml：8 线程，5 次迭代）
cargo x bench \
  --query-suite /path/to/sf100-manifest.json \
  --threads 8 \
  --warmup 1 \
  --iterations 5 \
  --save-baseline ./sf100-current.json \
  --compare-baseline ./sf100-baseline.json
```

复现首页跨引擎对比图请使用 `scripts/bench/paired_cold.py`（16 线程、3 组冷启动配对），检测提交间单引擎性能回归请使用 `cargo x bench`。
