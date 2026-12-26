# GooseDB Public Reproducible Benchmark Suite

Standardized, zero-tuning benchmark suite for reproducing GooseDB performance across single-node (`S-32`, `S-64`) and distributed Flock (`D-64`, `D-128`, `D-256`) AWS Graviton4 `m8gd` topologies.

## 1. Standard Hardware Matrix (`us-east-1`, `BandwidthWeighting=network-1`)

All single-node and distributed worker tiers use uniform AWS `m8gd` instances (Graviton4 Neoverse-V2, 1:4 vCPU:GiB RAM ratio, local NVMe SSD; multi-NVMe tiers formatted with `mdadm` RAID-0 + XFS). Distributed tiers add a dedicated `1 × c8g.xlarge` (`4 vCPU / 8 GiB`, `$0.1588/hr`) coordinator node whose cost is transparently included in all `$/suite` calculations.

| Tier | Topology | Total vCPU | Total RAM | Local NVMe | Network | `us-east-1` On-Demand | Role |
|---|---|---:|---:|---:|---:|---:|---|
| `S-32` | `1 × m8gd.8xlarge` | 32 | 128 GiB | `1 × 1.9 TB` | 15 Gbps | `$1.8451/hr` | Single-node standard / constrained-memory SF1000 spill validation |
| `S-64` | `1 × m8gd.16xlarge` | 64 | 256 GiB | `2 × 1.9 TB` (RAID-0) | 30 Gbps | `$3.6902/hr` | Flagship single-node SF1000 |
| `D-64` | `4 × m8gd.4xlarge` + `1 × c8g.xlarge` | 64 (+4) | 256 GiB (+8) | `4 × 950 GB` | `4 × up to 15 Gbps` | `$3.8492/hr` (`$3.6904` workers + `$0.1588` coord) | Equal-budget distributed anchor vs `S-64` |
| `D-128` | `8 × m8gd.4xlarge` + `1 × c8g.xlarge` | 128 (+4) | 512 GiB (+8) | `8 × 950 GB` | `8 × up to 15 Gbps` | `$7.5396/hr` (`$7.3808` workers + `$0.1588` coord) | Primary SF1000 distributed tier |
| `D-256` | `16 × m8gd.4xlarge` + `1 × c8g.xlarge` | 256 (+4) | 1,024 GiB (+8) | `16 × 950 GB` | `16 × up to 15 Gbps` | `$14.9204/hr` (`$14.7616` workers + `$0.1588` coord) | SF10000 (10 TB) lakehouse tier |

## 2. Five Orthogonal Execution Profiles

- **`P1 Cold-NVMe`**: Source Parquet files on `/mnt/nvme/data`; every query starts from a fresh process after cross-node `sync && echo 3 > /proc/sys/vm/drop_caches` and `mincore == 0` verification. Two full passes; median per query (3rd pass if variance `> 5%`).
- **`P2 Hot-Memory`**: Persistent process (`goose serve` or persistent embedded session), OS page cache & engine metadata warm; `1` warmup + `3` timed iterations (median), plus separate `EXPLAIN` compile-time measurement.
- **`P3 Cold-S3-Direct`**: Zero source data on local NVMe (NVMe used strictly for `/mnt/nvme/scratch` spill); fresh uncached session reads `S3 Standard` directly, recording S3 GET counts and bytes read.
- **`P4 Native-Goose`**: Equivalent `.goose` v3 tables alongside open Parquet, measured under both `P1` and `P2` contracts, reporting one-time `Parquet -> .goose` conversion time and on-disk size ratio.
- **`P5 Flock-Concurrency`**: Mixed point-lookup + analytical workload at `Concurrency = 1, 8, 16, 32` for 300 s, reporting QPS and `p50 / p95 / p99` latency.

## 3. Full Standard Suites (Zero Cherry-Picking)

1. **TPC-DS (`SF100` / `SF1000` / `SF10000`)**: Complete **99/99** queries (`DS01..DS99`, with multi-statement `DS39` split cleanly into `DS39a` + `DS39b`).
2. **TPC-H (`SF100` / `SF1000`)**: Complete **22/22** queries (`Q01..Q22`).
3. **ClickBench (`hits`, 100M rows)**: Complete **43/43** queries (`Q00..Q42`, following the official 3-run cold + hot reporting protocol).
4. **Iceberg Lakehouse**: 6 standard lifecycle workloads (`CTAS/COPY`, partitioned append + pruning, `1%`/`5%` Merge-on-Read deletes, time travel / `iceberg_diff`, and `OPTIMIZE TABLE`).

## 4. Zero-Tuning Fair Contract & 7 Standard Metrics

- **Out-of-the-box defaults**: GooseDB automatically sets its default memory budget to `min(cgroup_memory_max, host_MemTotal) * 80%` and uses `available_parallelism()` threads. Benchmark runners pass only the data catalog path and local NVMe scratch directory (`GOOSE_SCRATCH_DIR`) — no per-query overrides, join hints, or manual memory tuning.
- **Byte-identical inputs & oracle verification**: All engines read the exact same SHA-256-verified Parquet files. Published totals include only queries verified against reference outputs. Decimal, integer and string cells compare exactly. Float pairs have a relative tolerance of `1e-4` and an absolute tolerance of `1e-6`. Ordering respects suite-specific ties. Row counts alone do not verify an answer. Use `require_verified=False` only for exploratory timings. Failed, mismatched, OOM, or timed-out (`> 1800s`) queries are recorded as `FAIL` and excluded from totals/geomean.
- **7 Reported Metrics**:
  1. `Completed` (`N / Total`)
  2. `Geomean` (s)
  3. `Total Wall` (s)
  4. `p50 / p90 / Max` (s)
  5. `Peak RSS / Total Spill` (GiB)
  6. `Disk / S3 Read` (GiB)
  7. `On-Demand Cost ($ / Full Suite)` = `(Total Wall / 3600) * Tier Hourly On-Demand Rate`

## 5. Flock Dogfooding Surfaces & Health Gate

Every benchmark run exercises the real GooseDB product stack end-to-end:

1. **Declarative Workspaces (`benchmarks/workspaces/*.Goosefile.toml`)**: `tpcds_sf1000.Goosefile.toml`, `tpch_sf1000.Goosefile.toml`, `tpch_sf1000_goose.Goosefile.toml`, and `clickbench.Goosefile.toml` resolve `${GOOSE_BENCH_DATA_URI}` for local NVMe or S3 (`aws_chain`) and run `goose workspace check -w <Goosefile.toml>` before execution.
2. **Official Flock Client (`pygoose.RemoteSession`)**: `distributed_flock.py` submits queries via `pygoose.RemoteSession` (with `token`, `workspace`, and per-client `tenant_id` in `P5`), runs a one-shot `goose sql --connect` smoke check, and verifies remote uploads via `RemoteSession.register` before timing.
3. **Standard Lifecycle (`benchmarks/runners/flock_cluster.py`)**: Starts real `goose serve` and `goose worker` processes with zero manual `--memory-limit` / `--threads` flags, verifies `/healthz` + `GET /api/v1/cluster` (`memory_budget_bytes` within `78%–82%` of usable RAM), shuts down cleanly with `SIGTERM`, and asserts `0` orphan spill files under NVMe scratch directories.
4. **`S-64-Flock` Control Arm**: Runs TPC-H 22Q / ClickBench 43Q through local `goose serve` + `RemoteSession` and verifies control-plane overhead `<= 3%` relative to embedded `S-64`.
5. **Observability `/metrics` & Health Gate**: Scrapes `GET /metrics` before/after each suite, verifies core metrics referenced by `deploy/observability/{grafana-dashboard.json,prometheus-alerts.yaml}`, and outputs a structured `dogfooding_health_gate` verdict (`0` HTTP 5xx, `0` worker disconnects, `0` orphan spill files, `78%–82%` worker memory budget, `<= 3%` `S-64-Flock` overhead).

## 6. Quick Start

```bash
# Verify harness tests offline (no cloud resources required)
python3 -m unittest discover -s benchmarks/tests -v

# Single-node P1 Cold-NVMe (zero-tuning defaults; data already hydrated on /mnt/nvme/data)
python3 benchmarks/runners/single_node.py \
  --tier S-32 --profile P1 --suite tpch --scale 1000 \
  --data-dir /mnt/nvme/data/tpch-sf1000 --scratch-dir /mnt/nvme/scratch \
  --goose-bin /usr/local/bin/goose \
  --engines goose,duckdb --out results/s32-tpch-sf1000-p1.json

# S-64-Flock control arm verifying <= 3% control-plane overhead vs embedded S-64
python3 benchmarks/runners/single_node.py \
  --tier S-64 --profile S64-Flock --suite tpch --scale 1000 \
  --data-dir /mnt/nvme/data/tpch-sf1000 --scratch-dir /mnt/nvme/scratch \
  --goose-bin /usr/local/bin/goose \
  --embedded-baseline results/s64-tpch-sf1000-p2.json \
  --out results/s64-flock-tpch-sf1000.json

# Distributed Flock P3 Cold-S3-Direct on D-128 (c8g.xlarge coordinator at 10.0.0.10:8080)
export GOOSE_BENCH_S3_BUCKET="your-benchmark-bucket"
python3 benchmarks/runners/distributed_flock.py \
  --tier D-128 --profile P3 --suite tpcds --scale 1000 \
  --origin http://10.0.0.10:8080 \
  --s3-uri "s3://${GOOSE_BENCH_S3_BUCKET}/datasets/sf1000/tpcds" \
  --goose-bin /usr/local/bin/goose \
  --out results/d128-tpcds-sf1000-p3.json

# Provision AWS us-east-1 m8gd tier with BandwidthWeighting=network-1, RAID-0 XFS, and strict TTL cleanup
python3 benchmarks/runners/cloud_provisioner.py --tier S-32 --run-id demo-s32 --ttl-min 90 --dry-run
```
