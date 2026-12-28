---
title: "Beating 120-DPU Athena for a Dollar"
date: 2026-12-25
order: 13
author: [goosedb-team]
hideAuthor: true
editorial: true
readingTime: "5 min read"
tags: [benchmarks, distributed, performance, storage]
summary: "1 TB of TPC-H and TPC-DS on S3: GooseDB vs. Amazon Athena Trino and DuckDB."
translation: /zh/blog/2026/one-terabyte-athena-and-hot-nvme
outline: [2, 3]
aside: true
sidebar: false
prev:
  text: "Memory safety by proof, not cardinality guesses"
  link: /blog/2026/memory-safety-by-proof
next:
  text: "Cloud Analytics Never Runs in One Context: Workload Design and Cross-Machine Breakdown in GooseDB"
  link: /blog/2026/cloud-workloads-and-cross-machine-roofline
---

On the same 1 TB (SF1000) dataset in AWS `us-east-1` S3 Standard, running all 121 TPC-H and TPC-DS queries on Amazon Athena Engine v3 (Trino, `$5/TB`) took 35.4 minutes and scanned 2,714.8 GiB for $13.26. Amazon Athena DuckDB Scales at its 120-DPU cap (480 vCPU) cut that to 22.3 minutes for $10.23. On 20× `m8gd.2xlarge` (160 worker vCPU) with query result caching turned off (`--result-cache-bytes 0`), GooseDB's local NVMe block cache cleared the same 121 queries in 413.9 s for $1.09 on Parquet, and 373.1 s for $0.98 with `.goose` TPC-H plus Parquet TPC-DS. **Stateless core count loses to local NVMe remembering hot bytes.**

Every GooseDB result below runs single commit `03e7a275`, passes 100% checksum verification across all 121 queries, and includes the dedicated coordinator at public AWS On-Demand pricing. To separate hardware choices from caching, we ran two isolated single-instance tracks: Track 1 stays on NVMe-backed `m8gd.2xlarge` (8 to 160 worker vCPU), and Track 2 uses non-NVMe `m8g.8xlarge` (32 to 480 worker vCPU) with all caching off.

| Configuration (SF1000 = 1 TB, 121Q) | Compute (incl. Coord) | TPC-H 22Q | TPC-DS 99Q | 121Q Wall | Cost | vs. DuckDB / Trino |
|---|---|---:|---:|---:|---:|---|
| Athena Engine v3 (Trino) | Serverless (`$5/TB`) | 578.9 s ($4.51) | 1,545.7 s ($8.74) | 2,124.6 s (35.4m) | $13.26 | 0.63× / 1.00× |
| Athena DuckDB Scales | 120 DPU (480c) | 314.1 s ($2.73) | 1,025.9 s ($7.50) | 1,340.0 s (22.3m) | $10.23 | 1.00× / 1.59× |
| GooseDB 480c Cold S3 (PQ) | 15× `m8g.8xl` (496c) | 148.5 s ($0.92) | 341.8 s ($2.12) | 490.3 s (8.2m) | $3.03 | 2.73× · 3.37×$ / 4.33× · 4.37×$ |
| GooseDB 480c Cold S3 (`.goose`+PQ) | 15× `m8g.8xl` (496c) | 121.0 s ($0.75) | 341.8 s ($2.12) | 462.8 s (7.7m) | $2.86 | 2.90× · 3.58×$ / 4.59× · 4.64×$ |
| GooseDB 160c Cold Fill (PQ) | 20× `m8gd.2xl` (164c) | 158.2 s ($0.42) | 317.6 s ($0.83) | 475.8 s (7.9m) | $1.25 | 2.82× · 8.18×$ / 4.47× · 10.61×$ |
| GooseDB 160c Hot NVMe (PQ, `rc=0`) | 20× `m8gd.2xl` (164c) | 133.1 s ($0.35) | 280.8 s ($0.74) | 413.9 s (6.9m) | $1.09 | 3.24× · 9.41×$ / 5.13× · 12.20×$ |
| **GooseDB 160c Hot NVMe (`.goose`+PQ)** | **20× `m8gd.2xl` (164c)** | **92.3 s ($0.24)** | **280.8 s ($0.74)** | **373.1 s (6.2m)** | **$0.98** | **3.59× · 10.44×$ / 5.69× · 13.53×$** |

On Parquet, both 480-vCPU Pure Cold S3 and 160-vCPU Hot NVMe win 119/121 queries against Athena DuckDB and 120/121 against Athena Trino. Every individual query timing is searchable on the [Benchmarks page](/benchmarks/scale-out).

<ScaleoutAthenaCompareWidget>

Figure 1. Combined 121-query SF1000 wall time, On-Demand compute cost, and NIC-verified S3 ingress reduction on commit <code>03e7a275</code> (<code>--result-cache-bytes 0</code> on Hot NVMe).

</ScaleoutAthenaCompareWidget>

## Track 1: linear scale-out on one instance family (`m8gd.2xlarge`)

We locked Track 1 to one small instance type—`m8gd.2xlarge` (8 vCPU, 32 GiB RAM, 474 GB local NVMe, `$0.4613/hr`)—scaling `1× → 5× → 10× → 20×` with one `m8gd.xlarge` coordinator (`$0.2306/hr`) on multi-node tiers. The `1×`, `5×`, and `10×` points ran pure cold S3 (`cache=0`), while `20×` ran `03e7a275` Pass 1 Cold Fill and Pass 2 Hot NVMe.

Memory discipline shows up at `1×`. Reading 1 TB into 32 GiB of RAM, DuckDB 2.0.1 hit the 600 s timeout on Q21, DS09, and DS67 and OOM-killed on DS78. GooseDB finished 22/22 TPC-H queries with zero OOMs (2,777.8 s; 1.97× faster across the 21 common queries) and 98/99 TPC-DS queries (4,819.4 s), stopping only on DS67 at its memory cap.

At `5×` (40 vCPU / 160 GiB), scaling stays near ideal: TPC-H drops to 567.0 s (4.90× faster) and TPC-DS to 923.0 s (5.22× superlinear as aggregate memory cuts disk spill). At `10×` (80 vCPU / 320 GiB), TPC-DS hits 99/99 completion (636.7 s) while TPC-H reaches 299.3 s for $0.40—already ahead of 480-vCPU Athena's 314.1 s at one-sixth the cores. At `20×` (160 vCPU / 640 GiB, `03e7a275`), Pass 1 Cold Fill hits 158.2 s on TPC-H and 317.6 s on TPC-DS (17.56× and 15.17× vs. `1×`), and Pass 2 Hot NVMe brings them down to 133.1 s and 280.8 s.

<ScaleoutCurve2026Widget>

Figure 2. Single-instance 1 TB Parquet scaling curves (log scale) alongside ideal <code>1/N</code> scaling and Amazon Athena DuckDB (120 DPU) / Trino reference lines.

</ScaleoutCurve2026Widget>

## Track 2: 480-vCPU cold S3 and why local NVMe beats more cores

Athena is stateless and reads S3 cold every time. Strip local NVMe away, disable all block caches, and match Athena 1:1 at 480 worker vCPU—does GooseDB still win?

Track 2 tests that on `15× m8g.8xlarge` plus one `m8g.4xlarge` coordinator (480 worker vCPU, 1.92 TiB RAM, 225 Gbps aggregate NIC, `$22.2720/hr`) with `--cache-disk 0 --cache-memory 0`. With zero caching, GooseDB still clears all 121 Parquet queries in 490.3 s (8.2 min) for $3.03—2.73× faster and 3.37× cheaper than Athena DuckDB, and 4.33× faster and 4.37× cheaper than Athena Trino. Using `.goose` on TPC-H trims cold TPC-H from 148.5 s to 121.0 s (462.8 s / $2.86 total).

Setting Track 1 beside Track 2 surfaces the deeper lesson: 160-vCPU Hot NVMe (413.9 s / $1.09) cuts the 480-vCPU cold-S3 bill ($3.03) by nearly two-thirds and beats it on wall clock by 76 seconds. Pure cold S3 usually hits NIC bandwidth per vCPU before it runs out of compute: `m8g.8xlarge` gives 32 cores a 15 Gbps NIC (0.47 Gbps/vCPU), while `m8gd.2xlarge` gives 8 cores a 12.5 Gbps burst NIC (1.56 Gbps/vCPU), and stateless scans keep re-fetching the same hundreds of gibibytes over S3.

Turning on the 9.48 TB of local NVMe inside `20× m8gd.2xlarge` flips that bottleneck. We ran Pass 1 and Pass 2 back-to-back on the exact same cluster and binary with `--result-cache-bytes 0`, so every Pass 2 query compiles, schedules, and executes its full distributed plan. Across all 20 workers, `/proc/net/dev` RX minus shuffle TX confirms the S3 drop at the NIC: TPC-H Parquet falls from 186.5 to 21.2 GiB (−88.6%), TPC-H `.goose` from 185.8 to 14.8 GiB (−92.0%), and TPC-DS Parquet from 233.8 to 50.7 GiB (−78.3%). TPC-DS geomean drops to 1.84 s, and adding `.goose` on TPC-H (92.3 s) pushes all 121 queries under a dollar at $0.98 (373.1 s).

## Billing boundaries and reproducibility

Every GooseDB cost multiplies public AWS `us-east-1` On-Demand rates—including the coordinator (`$22.2720/hr` for `15× m8g.8xl + m8g.4xl`; `$9.4566/hr` for `20× m8gd.2xl + m8gd.xl`)—by measured wall time, excluding Spot discounts, idle uptime, and S3 GET fees. Athena DuckDB bills 29.22 DPU-h × `$0.35` ($10.23) and Athena Trino bills 2,714.8 GiB × `$5/TB` ($13.26), with zero ops and zero idle cost.

That draws a clear line. If you run two ad-hoc queries at 3 p.m. and leave everything idle for 23 hours, serverless Athena still wins—one idle hour on a `$9.46/hr` cluster nearly matches Athena DuckDB's entire 121-query bill. For steady BI dashboards, scheduled ETL, or analysts sharing a warm working set, a standing NVMe-backed cluster delivers roughly a third of the latency at an order-of-magnitude lower compute cost.

Object storage is built for cheap durability; local NVMe is built to keep recent bytes next to the CPU. Let each layer do its job, and the bill drops on its own. Full commands and all 121 query timings live in the [Reproduce guide](/benchmarks/reproduce) and [Benchmarks page](/benchmarks/scale-out).

<p class="blog-foot">All runs used AWS <code>us-east-1</code> Graviton4 Linux On-Demand rates (swap off, default 80% memory budget, zero per-query tuning) with 100% checksum verification on commit <code>03e7a275</code>. Datasets in S3 Standard: TPC-H SF1000 (22Q, ZSTD Parquet 231.0 GiB and <code>.goose</code> v3 256.3 GiB) and TPC-DS SF1000 (99Q, ZSTD Parquet). Track 1 Hot NVMe used <code>--result-cache-bytes 0</code> and <code>/proc/net/dev</code> RX minus shuffle TX; Track 2 used non-NVMe <code>15× m8g.8xlarge</code> with <code>--cache-disk 0 --cache-memory 0</code>. Commands in the <a href="/benchmarks/reproduce">Reproduce guide</a>.</p>
