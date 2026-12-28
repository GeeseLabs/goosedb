---
title: "Cloud Analytics Never Runs in One Context: Workload Design and Cross-Machine Breakdown in GooseDB"
date: 2026-12-28
order: 14
author: [goosedb-team]
hideAuthor: true
editorial: true
readingTime: "4 min read"
tags: [benchmarks, performance, storage, execution]
summary: "Three 4-vCPU cold-S3 hosts, 22 TPC-H SF20 queries: Parquet RTT bailout, bounded concurrency, and the CPU-to-NIC roofline."
translation: /zh/blog/2026/cloud-workloads-and-cross-machine-roofline
outline: [2, 3]
aside: true
sidebar: false
prev:
  text: "Beating 120-DPU Athena for a Dollar"
  link: /blog/2026/one-terabyte-athena-and-hot-nvme
---

Lately we've been tightening benchmark reproducibility and physical-work accounting in GooseDB — recording kernel NIC wire bytes, process CPU core-seconds, and memory watermarks alongside wall-clock latency on every run. The reason is simple: in the cloud, wall-clock numbers alone easily point at the wrong bottleneck. Across three `4 vCPU / 32 GiB` AWS EC2 instances (`i4i.xlarge`, `i7i.xlarge`, and `i8g.xlarge`) running the same 22 cold-S3 `TPC-H SF20` queries with zero cache, total CPU time drops by 42.3% (112.08 → 78.86 → 64.71 core-s), yet total wall-clock time drops from 47.42 s to 40.79 s on `i7i` and stops at 40.94 s on `i8g`. **Once the bottleneck moves, faster cores stop paying off.**

Right in the middle of that work, a post from `@BohuTANG` crossed our timeline revisiting a DBTest '26 paper published earlier this year by Viktor Leis's group at TU Munich, *Cloud Analytics Benchmarking: Where We Are, What Is Missing, and Where We Should Go*<sup class="cite"><a href="#ref-1">[1]</a></sup>:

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

That fourth note — logical uncompressed scan bytes versus 0.94 GiB of physical S3 reads — lands right on the central thesis of the TUM paper: cloud telemetry shifts with engine internals, hardware generation, concurrency, cache state, and `ELT + BI` pipelines (54.7% of `Redset`<sup class="cite"><a href="#ref-3">[3]</a></sup> runtime), so surface metrics alone cannot reconstruct real workloads. Using the paper's `4 vCPU / 32 GiB` cold-S3 setup, we ran the full matrix across instances, concurrency levels, and storage formats to share how GooseDB handles these cloud regimes, prove where cross-machine gaps come from, and add three empirical nuances to the paper.

## 1. Cold Object Storage: Managed Micro-Partitions vs. External Single-File Parquet

On cold S3, a `GET` pays tens of milliseconds to first byte while an `xlarge` virtual NIC streams 5–10 Gbps, making serial round-trips far costlier than sequential bytes. On engine-managed tables (native `.goose` / Apache Iceberg micro-partitions, 4.883 GiB at `SF20`), metadata pruning resolves upfront and surviving column ranges stream through a shared 64-way coalesced prefetcher, keeping zero-cache median wire traffic at 0.824 GiB per query.

Section 3.1 of the paper tested only curated engine-native tables, whereas real data lakes routinely query raw external Parquet files — such as an unsorted 4.08 GiB `lineitem.parquet` with ~1,100 small RowGroups. SSD-style late materialization (reading filter columns first, then probing page offsets and sparse payload pages per RowGroup) degenerates into hundreds of serial S3 RTT waves whenever a filter touches most RowGroups. GooseDB closes this trap in two steps (Figure 1): batching `PageIndex` reads upfront and running an online 25% wire-byte-savings circuit breaker over the first four probed RowGroups. If page skipping saves under 25% of wire bytes, payload columns immediately promote to the 64-way coalesced prefetcher — cutting cold-S3 single-file Parquet median latency on `i8g.xlarge` from 19.44 s to 3.77 s (5.16× faster; `Q06` drops from 18.31 s to 1.89 s). For the transferable trace format proposed in Section 4.1 of the paper, this shows why logical scan bytes, physical wire bytes, and object-storage request waves must be recorded separately.

<ColdS3BailoutWidget>

Figure 1. Over an unsorted 4.08 GiB single-file Parquet table (~1,100 small RowGroups), the 25% wire-savings circuit breaker cuts <code>i8g.xlarge</code> cold-S3 median latency from 19.44 s to 3.77 s (5.16×), removing serial RTT stalls. Drag the 4-RG savings slider across <code>25%</code> or switch to <code>Native .goose</code> to watch the gate flip.

</ColdS3BailoutWidget>

## 2. Small-Node Concurrency, Physical-Work Invariance, and Continuous Read/Write Isolation

To handle multi-query contention (§3.2), GooseDB auto-detects `cgroup v2/v1` limits at startup and multiplexes all active queries across one fixed morsel worker pool, one shared 64-way S3 prefetch budget, and one node-wide memory ledger with partitioned streaming spill (holding all 99 queries of `TPC-DS SF100` to 9.38 GiB peak RSS on a 32-vCPU node, and completing `TPC-H SF100 Q21` within 2.17 GiB RSS under a hard 2 GiB cap).

Running the paper's `i4i.xlarge` concurrency sweep (`N = 1 → 2 → 4`) adds a useful refinement to Insight 2 (Figure 2): four-way sharing across 2 physical cores stretches median wall-clock latency by 2.30× (1.97 s → 4.53 s, max tail 13.22 s), yet per-copy CPU work (5.09 → 5.06 → 5.04 core-s, < 1.1% drift) and per-copy wire traffic (0.800 → 0.796 GiB, < 0.5% drift) stay virtually invariant. Without thread oversubscription or swap thrashing, physical work counters transfer cleanly across concurrency levels even when wall time does not.

<ConcurrencyInvarianceWidget>

Figure 2. Under shared morsel scheduling and single-ledger memory accounting on <code>i4i.xlarge</code>, 4× concurrency caps max tail at 13.22 s while holding per-copy CPU and wire drift under 1.1%. Toggle <code>N = 1 → 2 → 4</code> or click <code>⚡ Lock 2 GiB Cap (SF100 Q21)</code> to trigger partitioned spill.

</ConcurrencyInvarianceWidget>

Extending Section 4.2's `ELT + BI` blueprint from staged batch runs to overlapping 24/7 reads and writes requires isolating both cache and maintenance paths. GooseDB caches sub-file blocks inside fixed NVMe regions pre-allocated via `posix_fallocate` (avoiding whole-file cold-column waste and `ENOSPC` under heavy ingestion) with bounded-load consistent hashing across workers; row-level DML writes Apache Iceberg v3 Deletion Vectors with optimistic bitmap rebasing against concurrent compaction, while background compaction (`GooseFlow`) runs off-path under a restricted `MAINTAIN` permission that enforces logical row-set equivalence at commit time.

## 3. Cross-Machine Breakdown: Where Hardware Differences Come From

In Section 3.1 (Figure 2), the TUM paper compared `i4i.xlarge` (Ice Lake), `i7i.xlarge` (Sapphire Rapids), and `i8g.xlarge` (Graviton4) — all `4 vCPU / 32 GiB` — and attributed `i8g`'s ~2× latency lead over `i4i` mainly to 4 true physical cores versus 2 physical cores with hyperthreading. One overlooked hardware detail shapes our results: `i4i` and `i7i` carry AWS Nitro networking rated up to 12.5 Gbps, whereas `i8g` is rated up to 10 Gbps.

<CrossMachineRooflineWidget>

Figure 3. Real per-query data across all 22 <code>TPC-H SF20</code> queries. Click <code>Q01</code> (compute-bound), <code>Q06</code> (12.5G vs. 10G NIC-bound), and <code>Q16</code> (S3 RTT floor) — or switch to <code>⚡ Parquet (Serial RTT)</code> — to verify the three bottleneck regimes.

</CrossMachineRooflineWidget>

| Instance (`4 vCPU / 32 GiB`) | Topology / NIC Cap | Zero-Cache Cold-S3 Mode | Median (s) | Total Wall (s) | Slowest / `Q21` (s) | Median / Total RX (GiB) | Total CPU (core-s) |
|---|---|---|---:|---:|---:|---:|---:|
| `i4i.xlarge` (Ice Lake) | 2C/4T · 12.5G | Native `.goose` | 1.972 | 47.42 | 4.192 (`Q09`) / 4.031 | 0.824 / 17.61 | 112.08 |
| `i7i.xlarge` (Sapphire Rapids) | 2C/4T · 12.5G | Native `.goose` | 1.598 | 40.79 | 3.478 (`Q09`) / 3.356 | 0.817 / 17.46 | 78.86 |
| **`i8g.xlarge` (Graviton4)** | **4P · 10G** | **Native `.goose`** | **1.563** | **40.94** | **3.544 (`Q09`) / 3.153** | **0.820 / 17.54** | **64.71** |
| `i4i.xlarge` (Ice Lake) | 2C/4T · 12.5G | Single-file Parquet (25% bailout) | 4.633 | 131.30 | 21.68 (`Q20`) / 9.552 | 1.323 / 26.95 | 219.77 |
| `i8g.xlarge` (Graviton4) | 4P · 10G | Single-file Parquet (25% bailout) | 3.768 | 104.07 | 19.99 (`Q19`) / 7.919 | 1.329 / 27.01 | 132.18 |
| `i4i / i7i / i8g` | As above | Single-file Parquet (serial RTT) | 19.69 / 19.07 / 19.44 | 387.0 / 379.9 / 381.1 | `Q21`: 55.4 / 53.6 / 54.1 | 1.298 / 26.30 | 191.2 / 141.8 / 142.7 |
| *Public ref.: Databend `v1.2.980` (X)* | *`i4i.xlarge`* | *Engine native Cold-S3* | *2.15* | *—* | *5.40 (`Q21`) / 5.40* | *0.940 / —* | *—* |
| *Paper ref.: Firebolt<sup class="cite"><a href="#ref-1">[1]</a></sup>* | *`i4i / i8g`* | *Engine native Cold-S3* | *3.30 / ~1.60* | *—* | *~20 / ~10* | *—* | *~8 median* |

Aligning the summary table with Figure 3 pinpoints each hardware effect. Physical wire traffic on `.goose` is identical across hosts (17.46–17.61 GiB total), ruling out plan drift. In pure CPU core-seconds, x86 microarchitectural gains (`i4i → i7i`, -29.6%) actually save more work than removing hyperthreading (`i7i → i8g`, -17.9%, 42.3% cumulative vs. `i4i`). Total wall time plateaus around 40.8 s after `i7i` because individual queries split into three regimes: compute-heavy queries like `Q01` (CPU halved from 7.42 to 3.73 core-s) and `Q21` accelerate all the way to `i8g` (`Q01`: 2.48 → 1.82 → 1.55 s); lightweight scans like `Q06` need only 1.69 core-s on `i8g` (~41% of 4 cores) and cross the roofline into the virtual NIC cap, where `i7i`'s 12.5 Gbps NIC sustains 6.59 Gbps (0.86 s) ahead of `i8g`'s 10 Gbps cap (5.44 Gbps, 1.03 s); and tiny reads like `Q16` (70 MiB) sit at the ~1.0 s cold S3 RTT floor on every CPU.

The two external Parquet modes confirm the inverse case: before the bailout, serial S3 RTTs pin all three CPUs to 19.1–19.7 s (< 3.2% spread, hiding a 1.7× CPU gap); once coalesced prefetch removes the RTT stall, heavier ZSTD and page decoding (219.77 vs. 132.18 core-s) push execution back onto the CPU side of the roofline, reopening `i8g`'s 18.7% median lead (4.63 s → 3.77 s, with only `Q19/Q20` still near ~20 s at the multi-stage filter prefetch boundary). Hardware normalization across cloud traces (`Cloudspecs`<sup class="cite"><a href="#ref-4">[4]</a></sup>) therefore depends directly on a workload's compute-to-wire ratio rather than a fixed per-instance multiplier.

---

## References

<ol class="blog-refs">
<li id="ref-1">Michail Georgoulakis Misegiannis, Till Steinert, Viktor Leis, and Muhammad El-Hindi. 2026. <i>Cloud Analytics Benchmarking: Where We Are, What Is Missing, and Where We Should Go</i>. In DBTest '26. <a href="https://doi.org/10.1145/3810991.3811634">doi.org/10.1145/3810991.3811634</a></li>
<li id="ref-2">Midhul Vuppalapati et al. 2020. <i>Building An Elastic Query Engine on Disaggregated Storage</i>. In USENIX NSDI '20, 449–462.</li>
<li id="ref-3">Alexander van Renen et al. 2024. <i>Why TPC Is Not Enough: An Analysis of the Amazon Redshift Fleet</i>. Proc. VLDB Endow. 17, 11 (2024), 3694–3706.</li>
<li id="ref-4">Till Steinert, Maximilian Kuschewski, and Viktor Leis. 2026. <i>Cloudspecs: Cloud Hardware Evolution Through the Looking Glass</i>. In CIDR '26.</li>
</ol>

<p class="blog-foot">Experimental setup: AWS <code>us-east-1</code> (<code>i4i.xlarge</code>, <code>i7i.xlarge</code>, <code>i8g.xlarge</code>, all <code>4 vCPU / 32 GiB</code>) over <code>tpchgen-cli</code> <code>TPC-H SF20</code> (5.645 GiB ZSTD Parquet including an unsorted 4.08 GiB <code>lineitem</code> file; 4.883 GiB native <code>.goose</code>). Zero-cache runs disabled all memory, disk, and result caches, cleared the kernel page cache before every query, read wire bytes from kernel NIC RX counters, and verified every output row against a lossless typed reference.</p>
