---
title: Reproduce Benchmarks
description: Step-by-step instructions and repository scripts to reproduce the 4-tier AWS Graviton4 m8gd public benchmark suite (GooseDB 948434d7 vs DuckDB 2.0.1) and the local SF100 paired cold-cache suite.
---

# Reproduce Benchmarks

Everything needed to reproduce the GooseDB [Performance](./index.md), [Scale-Out](./scale-out.md), and [Cloud Cost](./cost.md) public benchmark suites (`GooseDB 948434d7` & `03e7a275` vs `DuckDB 2.0.1` and `Amazon Athena`) plus the historical `SF100` comparison lives in `benchmarks/` and `scripts/bench/`.

## 1. Published Benchmark Baseline (`2026-12-23`)

- **Benchmark Date**: `2026-12-23`
- **GooseDB Commit**: [`948434d74f697e7eab907adadb915d486a14552d`](https://github.com/GeeseLabs/GooseDB/commit/948434d74f697e7eab907adadb915d486a14552d) (`aarch64` `--release`, single prebuilt binary reused across all 4 tiers)
- **Baseline Engine**: `DuckDB 2.0.1` (`aarch64`)
- **Cloud & Region**: AWS `us-east-1`, Graviton4 (`m8gd`, local NVMe XFS; `2×` NVMe in `mdadm` RAID-0 on `S-64`)
- **Zero-Tuning Contract**: Out-of-the-box defaults (`available_parallelism()` threads and automatic `80%` host/cgroup memory budget — no per-query hints or manual memory overrides)
- **Suites**: ClickBench (`hits.parquet`, 100M rows, 43/43 queries), TPC-H SF1000 (22/22 queries, Parquet ZSTD & native `.goose` v3), TPC-DS SF1000 (99/99 queries, Parquet ZSTD)

| Tier | Topology | Worker vCPU / RAM | Local NVMe | Hourly On-Demand (`us-east-1`) | Role |
|---|---|---:|---|---:|---|
| **`S-64`** | `1× m8gd.16xlarge` | 64 vCPU / 256 GiB | `2× 1.9 TB` (RAID-0) | `$3.6902/hr` | Flagship single-node SF1000 + `S-64-Flock` control arm |
| **`S-32`** | `1× m8gd.8xlarge` | 32 vCPU / 128 GiB | `1× 1.9 TB` | `$1.8451/hr` | Constrained-memory spill tier (99/99 TPC-DS 0 OOM) |
| **`D-64`** | `4× m8gd.4xlarge` + `1× m8gd.xlarge` coord | 64 vCPU / 256 GiB | `4× 950 GB` scratch | `$3.8492/hr` | Equal-budget distributed anchor (Cold-S3 Parquet & `.goose` v3) |
| **`D-128`** | `8× m8gd.4xlarge` + `1× m8gd.xlarge` coord | 128 vCPU / 512 GiB | `8× 950 GB` scratch | `$7.5396/hr` | 8-worker distributed scale-out (Cold-S3, Hot-Cache, Multi-Tenant P5) |

## 2. Build the Measured Revision and Install Dependencies

Requirements: Linux `aarch64` or `x86_64` (for `drop_caches` + `mincore()` cold-cache verification), Rust toolchain (MSRV 1.98.0 or stable), and Python 3.10+.

```sh
git clone https://github.com/GeeseLabs/GooseDB.git
cd GooseDB
# Exact commit measured in the 2026-12-23 AWS Graviton4 m8gd suite:
git checkout 948434d74f697e7eab907adadb915d486a14552d

# Build the GooseDB CLI binary and Python extension (pygoose) in release mode
cargo build --release --bin goose -p goose-dataframe
pip install -e ./python

# Install the exact DuckDB baseline version
pip install duckdb==2.0.1

# Verify the benchmark harness offline (no cloud resources required)
python3 -m unittest discover -s benchmarks/tests -v
```

## 3. Reproduce Single-Node Tiers (`S-64` & `S-32`)

All single-node runners live under `benchmarks/runners/single_node.py` and enforce identical input files, `sync && echo 3 > /proc/sys/vm/drop_caches` + `mincore() == 0` verification on cold runs (`P1` / `P4`), and exact output verification against reference digests.

```sh
# S-64 (m8gd.16xlarge) Cold-NVMe P1: ClickBench 43Q, TPC-H SF1000 22Q, TPC-DS SF1000 99Q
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

# Hot-Memory P2 and Native .goose v3 P4 (switch --profile to P2 or P4)
python3 benchmarks/runners/single_node.py \
  --tier S-64 --profile P2 --suite tpch --scale 1000 \
  --data-dir /mnt/nvme/data/tpch-sf1000 --scratch-dir /mnt/nvme/scratch \
  --goose-bin ./target/release/goose --engines goose,duckdb \
  --out ./results/S-64-tpch-sf1000-P2.json

# S-64-Flock control arm verifying <= 3% control-plane overhead vs embedded P2 (+0.565% measured)
python3 benchmarks/runners/single_node.py \
  --tier S-64 --profile S64-Flock --suite tpch --scale 1000 \
  --data-dir /mnt/nvme/data/tpch-sf1000 --scratch-dir /mnt/nvme/scratch \
  --goose-bin ./target/release/goose \
  --embedded-baseline ./results/S-64-tpch-sf1000-P2.json \
  --out ./results/S-64-tpch-sf1000-S64-Flock.json

# S-32 (m8gd.8xlarge, 128 GiB) constrained-memory spill validation (99/99 GooseDB vs 98/99 DuckDB DS78 OOM)
python3 benchmarks/runners/single_node.py \
  --tier S-32 --profile P1 --suite tpcds --scale 1000 \
  --data-dir /mnt/nvme/data/tpcds-sf1000 --scratch-dir /mnt/nvme/scratch \
  --goose-bin ./target/release/goose --engines goose,duckdb \
  --out ./results/S-32-tpcds-sf1000-P1.json
```

## 4. Reproduce Distributed Flock Tiers (`D-64` & `D-128`)

GooseDB uses a **static cluster pool** CLI (`goose serve` + `goose worker`) with zero manual memory or thread flags.

### Start the coordinator and static workers

On the coordinator node (`m8gd.xlarge`, e.g. `10.0.0.10`), validate the workspace and start `goose serve`:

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

On each worker node (`4× m8gd.4xlarge` for `D-64`, `8× m8gd.4xlarge` for `D-128`), join the static pool with default auto-detected CPU threads and `80%` memory budget:

```sh
goose worker \
  --join http://10.0.0.10:8080 \
  --cluster-token-file /etc/goose-auth/cluster-token \
  --scratch-dir /mnt/nvme/scratch
```

Verify that all workers registered cleanly and report `~80%` memory budgets:

```sh
curl -fsS -H "Authorization: Bearer $(cat /etc/goose-auth/client-token)" \
  http://10.0.0.10:8080/api/v1/cluster
```

### Run Cold-S3 (`P3`), Hot-Cache (`P2`), `.goose` v3, and Multi-Tenant (`P5`)

```sh
# D-128 Cold-S3-Direct Parquet (TPC-H SF1000 22Q)
python3 benchmarks/runners/distributed_flock.py \
  --tier D-128 --profile P3 --suite tpch --scale 1000 \
  --origin http://10.0.0.10:8080 \
  --s3-uri "s3://<your-bucket>/datasets/sf1000/tpch" \
  --goose-bin ./target/release/goose \
  --out ./results/D-128-tpch-sf1000-P3-parquet.json

# D-128 Cold-S3-Direct Native .goose v3 (TPC-H SF1000 22Q)
python3 benchmarks/runners/distributed_flock.py \
  --tier D-128 --profile P3 --suite tpch --scale 1000 --format goose \
  --origin http://10.0.0.10:8080 \
  --s3-uri "s3://<your-bucket>/datasets/sf1000/tpch-goose" \
  --goose-bin ./target/release/goose \
  --out ./results/D-128-tpch-sf1000-P3-goose.json

# D-128 Cold-S3-Direct & Hot-Cache Parquet (TPC-DS SF1000 99Q; swap --profile P3 / P2)
python3 benchmarks/runners/distributed_flock.py \
  --tier D-128 --profile P3 --suite tpcds --scale 1000 \
  --origin http://10.0.0.10:8080 \
  --s3-uri "s3://<your-bucket>/datasets/sf1000/tpcds" \
  --goose-bin ./target/release/goose \
  --out ./results/D-128-tpcds-sf1000-P3-parquet.json

# D-128 Multi-Tenant Concurrency Sweep (P5: 1 / 4 / 8 tenants)
python3 benchmarks/runners/distributed_flock.py \
  --tier D-128 --profile P5 --suite tpch --scale 1000 \
  --origin http://10.0.0.10:8080 \
  --s3-uri "s3://<your-bucket>/datasets/sf1000/tpch" \
  --goose-bin ./target/release/goose \
  --out ./results/D-128-tpch-sf1000-P5-parquet.json
```

Use `--tier D-64` on a 4-worker cluster to reproduce the `D-64` anchor runs.

## 5. Reproduce 1 TB Cloud Scale-Out vs. Amazon Athena (Trino & `120 DPU` DuckDB) & Hot NVMe

The December 2026 1 TB cloud scale-out and cloud cost suite (single commit [`03e7a275`](https://github.com/GeeseLabs/GooseDB/commit/03e7a275), shown on [Scale-Out](./scale-out.md) and [Cloud Cost](./cost.md)) separates two single-instance-family tracks on AWS `us-east-1`:

- **Track 1 (`m8gd.2xlarge`, `1× → 5× → 10× → 20×`, `8 → 160` worker vCPU, `474 GB` local NVMe/node)**: Elastic scale-out plus same-cluster Pass 1 Cold Fill → Pass 2 Hot NVMe (`--result-cache-bytes 0`) on `20× m8gd.2xlarge` + `1× m8gd.xlarge` coordinator (`164c`, `$9.4566/hr` On-Demand).
- **Track 2 (`m8g.8xlarge`, `1× → 4× → 8× → 15×`, `32 → 480` worker vCPU, no local NVMe)**: Strict pure Cold-S3 Direct (`--cache-disk 0 --cache-memory 0`) 1:1 matched-vCPU comparison against Amazon Athena DuckDB Scales Auto (`120 DPU` = `480 vCPU`, `$0.35/DPU-hr`) and Athena Engine v3 Trino (`$5/TB` scanned, `2,714.8 GiB`) on `15× m8g.8xlarge` + `1× m8g.4xlarge` coordinator (`496c`, `$22.2720/hr` On-Demand).

### Track 1: Hot NVMe block cache with query result cache disabled

Start the coordinator with `--result-cache-bytes 0` so Pass 2 executes every full distributed SQL plan against local NVMe and RAM block cache without returning cached query results:

```sh
# Coordinator (1× m8gd.xlarge)
goose serve \
  -w benchmarks/workspaces/tpch_sf1000.Goosefile.toml \
  --http 0.0.0.0:8080 \
  --cluster-token-file /etc/goose-auth/cluster-token \
  --token-file /etc/goose-auth/client-token \
  --scratch-dir /mnt/nvme/scratch \
  --result-cache-bytes 0

# Workers (20× m8gd.2xlarge — auto-detects local NVMe disk cache under --scratch-dir)
goose worker \
  --join http://<coord-ip>:8080 \
  --cluster-token-file /etc/goose-auth/cluster-token \
  --scratch-dir /mnt/nvme/scratch
```

Run Pass 1 (Cold Fill) immediately followed by Pass 2 (Hot NVMe) on the exact same cluster and build, capturing `/proc/net/dev` RX minus inter-node shuffle TX across all 20 workers to verify S3 ingress reduction (`-88.6%` TPC-H Parquet, `-92.0%` TPC-H `.goose`, `-78.3%` TPC-DS Parquet).

### Track 2: 480 vCPU 1:1 Pure Cold-S3 Direct (`cache=0`)

To disable both local disk cache and RAM object cache for pure Cold-S3 runs on `m8g.8xlarge` (`1× / 4× / 8× / 15×`), pass `--cache-disk 0 --cache-memory 0` to every worker alongside a dedicated `m8g.4xlarge` coordinator:

```sh
# Workers (15× m8g.8xlarge — pure cold S3, zero local block cache)
goose worker \
  --join http://<coord-ip>:8080 \
  --cluster-token-file /etc/goose-auth/cluster-token \
  --scratch-dir /mnt/ebs/scratch \
  --cache-disk 0 \
  --cache-memory 0
```

## 6. Local SF100 Paired Cold-Cache Comparison (`scripts/bench/`)

To reproduce the smaller single-node `SF100` (`i8g.4xlarge`) history locally without S3 or multi-node infrastructure:

```sh
# Generate local Zstandard Parquet TPC-H data (SF1 smoke ~300 MB; SF100 ~30 GB)
cargo x tpchgen --sf 1 --out ./data/tpch-sf1
cargo x tpchgen --sf 100 --out ./data/tpch-sf100

# Run 3 alternating cold pairs with posix_fadvise + mincore()==0 verification
python3 scripts/bench/paired_cold.py \
  --parquet-dir ./data/tpch-sf100 \
  --queries ./queries-tpch.json \
  --threads 16 \
  --memory-gib 96 \
  --pairs 3 \
  --duckdb-version 2.0.1 \
  --out ./sf100-tpch-paired.json
```

> On macOS or smaller laptops, adjust `--threads` and `--memory-gib` and pass `--allow-warm-cache` when Linux `mincore()` eviction is unavailable.

## 7. GooseDB-Only Regression Suite (`cargo x bench`)

For fast single-engine regression checks between commits:

```sh
# Fast 8-workload local smoke check (~50k rows, 1 warmup, 3 iterations)
cargo x bench --quick

# Nightly CI regression command (.github/workflows/sf100.yml: 8 threads, 5 iterations)
cargo x bench \
  --query-suite /path/to/sf100-manifest.json \
  --threads 8 \
  --warmup 1 \
  --iterations 5 \
  --save-baseline ./sf100-current.json \
  --compare-baseline ./sf100-baseline.json
```
