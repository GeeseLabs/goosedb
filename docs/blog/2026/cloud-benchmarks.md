---
title: "What We Should Look For in Benchmarks"
date: 2026-12-28
order: 14
author: [goosedb-team]
hideAuthor: true
editorial: true
readingTime: "4 min read"
tags: [benchmarks, performance, storage, execution]
summary: "Three 4-vCPU cold-S3 hosts, 22 TPC-H SF20 queries: Parquet RTT bailout, bounded concurrency, and the CPU-to-NIC roofline."
translation: /zh/blog/2026/cloud-benchmarks
outline: [2, 3]
aside: true
sidebar: false
prev:
  text: "Beating 120-DPU Athena for a Dollar"
  link: /blog/2026/one-terabyte-athena-and-hot-nvme
---

Lately we've been tightening benchmark reproducibility and physical-work accounting in GooseDB — recording kernel NIC wire bytes, process CPU core-seconds, and peak memory watermarks alongside wall-clock latency on every run. The reason is straightforward: in the cloud, staring at a single wall-clock table makes it remarkably easy to blame the wrong bottleneck. Across three `4 vCPU / 32 GiB` AWS EC2 instances (`i4i.xlarge`, `i7i.xlarge`, and `i8g.xlarge`) running the exact same 22 cold-S3 `TPC-H SF20` queries with zero cache, total CPU time drops by 42.3% (112.08 → 78.86 → 64.71 core-s), yet total wall-clock time drops from 47.42 s to 40.79 s on `i7i` and stops at 40.94 s on `i8g`. **Once the bottleneck moves, faster cores stop paying off.**

Right in the middle of that work, a post from [@BohuTANG](https://x.com/BohuTANG) crossed our timeline revisiting a DBTest '26 paper published earlier this year by Viktor Leis's group at TU Munich, *Cloud Analytics Benchmarking: Where We Are, What Is Missing, and Where We Should Go*<sup class="cite"><a href="#ref-1">[1]</a></sup>:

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

That fourth note — an apparent scan spike caused by uncompressed logical byte accounting while physical S3 traffic had a 0.94 GiB median — lands right on the central argument of the TUM paper: surface metrics shift across engines, hardware generations, concurrency levels, cache states, and `ELT + BI` pipelines (scans account for roughly half of runtime in `Snowset`<sup class="cite"><a href="#ref-2">[2]</a></sup>, while transformation pipelines account for 54.7% of runtime in `Redset`<sup class="cite"><a href="#ref-3">[3]</a></sup>). After running the paper's full `4 vCPU / 32 GiB` cold-S3 matrix across instances, concurrency levels, and storage layouts, four questions stood out whenever we read — or design — a cloud database benchmark.

## 1. How Many Bytes Crossed the Wire, and in How Many Round-Trips?

The first thing to check in any cloud benchmark is whether "bytes scanned" means uncompressed logical volume inside the engine or compressed physical bytes crossing the kernel NIC. On `TPC-H SF20`, managed micro-partitions (native `.goose` / Apache Iceberg, 4.883 GiB vs. 5.645 GiB for ZSTD Parquet) prune metadata upfront and stream surviving column ranges through a shared 64-way coalesced prefetcher, keeping zero-cache median wire traffic at 0.824 GiB per query.

Even physical wire bytes tell only half the story without request round-trip waves. Section 3.1 of the paper evaluated only curated engine-native tables, whereas data lakes routinely query raw external files dropped into S3 — such as an unsorted 4.08 GiB single-file `lineitem.parquet` split into ~1,100 small RowGroups. SSD-style late materialization (reading filter columns first, then probing page offsets and sparse payload pages per RowGroup) transfers 26.30 GiB across the 22 queries yet stalls at a 19.44 s median on `i8g.xlarge` because four execution threads get trapped in hundreds of serial S3 RTT waves. Batching `PageIndex` reads upfront and adding an online 25% wire-byte-savings circuit breaker over the first four probed RowGroups leaves total wire traffic nearly unchanged (27.01 GiB) while promoting unselective scans to 64-way coalesced prefetch — cutting median runtime from 19.44 s to 3.77 s (5.16× faster; `Q06` drops from 18.31 s to 1.89 s). Without separating logical scan bytes, physical wire bytes, and object-storage request waves (a useful addition to the transferable trace features in §4.1), a benchmark report cannot distinguish slow compute from fine-grained S3 round-trip stalls.

Click `⚡ Unselective Trap (12% saved)` below or drag the Wire-Savings slider across the `25%` threshold to see how collapsing serial RTT waves changes cold-S3 runtime without changing data volume:

<ColdS3BailoutWidget>

Figure 1. Over an unsorted 4.08 GiB single-file Parquet table (~1,100 small RowGroups), total wire traffic stays nearly flat (26.30 vs. 27.01 GiB), yet tripping the 25% wire-savings circuit breaker removes hundreds of serial S3 RTTs and cuts <code>i8g.xlarge</code> median latency from 19.44 s to 3.77 s (5.16×).

</ColdS3BailoutWidget>

## 2. Under Concurrency and Tight Memory, Does Per-Query Work Stay Constant?

Fast isolated queries say very little about how an engine behaves when four dashboard refreshes arrive together. Section 3.2 of the paper submitted `N = 1 → 2 → 4` concurrent copies of each query on `i4i.xlarge` (2 physical cores / 4 hyperthreads), observed median latency climb from 3.30 s to 10.68 s with tails past 60 s, and noted how contention distorts telemetry. Still, when four queries share two physical cores and one NIC, wall-clock stretching is unavoidable; the sharper benchmark question is whether each query ended up doing *extra* physical work along the way.

Two numbers expose that immediately: per-query physical work conservation under contention, and peak RSS under a hard memory cap. GooseDB reads `cgroup v2/v1` limits at startup so all active queries share one fixed morsel worker pool, one 64-way S3 prefetch budget, and one node-wide memory ledger with partitioned streaming spill (holding all 99 queries of `TPC-DS SF100` to 9.38 GiB peak RSS on a 32-vCPU host, and completing `TPC-H SF100 Q21` in 5.12 s within 2.17 GiB RSS when locked inside a 2 GiB cap with 786 MiB spilled). Across the `i4i.xlarge` four-way sweep, median wall time stretches 2.30× (1.97 s → 4.53 s, max copy 13.22 s), yet per-copy CPU work (5.09 → 5.06 → 5.04 core-s, < 1.1% drift) and per-copy wire traffic (0.800 → 0.796 GiB, < 0.5% drift) stay virtually flat — refining Insight 2 by showing that once thread oversubscription and swap thrashing are eliminated, physical work counters transfer cleanly across concurrency levels even when wall time does not.

Switch `N = 1 → 2 → 4` below to compare wall-clock stretching against the `1.00×` physical-work invariance line, or click `⚡ Lock 2 GiB Cap (SF100 Q21)` to inspect partitioned spill under a hard memory limit:

<ConcurrencyInvarianceWidget>

Figure 2. Under four-way query contention on <code>i4i.xlarge</code>, wall-clock latency stretches 2.30× across 2 shared physical cores (13.22 s max tail), while per-copy CPU core-seconds and wire bytes drift by less than 1.1%.

</ConcurrencyInvarianceWidget>

## 3. Across Machines, Which Side of the CPU-to-NIC Roofline Are You On?

Cross-hardware benchmarks often tempt readers into treating "ARM is X× faster than x86" as a fixed property of the instances. In Section 3.1 (Figure 2), the TUM paper compared `i4i.xlarge` (Ice Lake 2C/4T), `i7i.xlarge` (Sapphire Rapids 2C/4T), and `i8g.xlarge` (Graviton4 4 physical cores) — all `4 vCPU / 32 GiB` — and attributed `i8g`'s ~2× latency lead mainly to 4 physical cores without hyperthreading. Putting each instance's AWS Nitro networking cap on the table alongside CPU topology — up to 12.5 Gbps on `i4i` and `i7i`, versus up to 10 Gbps on `i8g` — tells a much clearer story.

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

Switch across the three storage modes below (click `⚡ Parquet (Serial RTT)` to watch network stalls flatten all three CPUs), or click any `Q01`–`Q22` bar to inspect its bottleneck regime:

<CrossMachineRooflineWidget>

Figure 3. Real per-query data across all 22 <code>TPC-H SF20</code> queries on three EC2 generations. Click <code>Q01</code> (compute-bound), <code>Q06</code> (12.5G vs. 10G virtual NIC-bound), and <code>Q16</code> (S3 RTT floor) to see how the governing bottleneck shifts.

</CrossMachineRooflineWidget>

Physical wire bytes on `.goose` match across all three hosts (17.46–17.61 GiB), and in pure CPU core-seconds x86 microarchitectural gains (`i4i → i7i`, -29.6%) actually save more work than removing hyperthreading (`i7i → i8g`, -17.9%). Wall time stops dropping around 40.8 s after `i7i` because individual queries sit on different sides of the CPU-to-NIC roofline: compute-heavy `Q01` (CPU halved from 7.42 to 3.73 core-s) accelerates monotonically to `i8g` (2.48 → 1.82 → 1.55 s); lightweight `Q06` needs only 1.69 core-s on `i8g` (~41% of 4 cores) and hits the virtual NIC ceiling, where `i7i`'s 12.5 Gbps NIC sustains 6.59 Gbps (0.855 s) ahead of `i8g`'s 10 Gbps cap (5.44 Gbps, 1.033 s); and tiny `Q16` (70 MiB) sits on the ~1.0 s cold S3 RTT floor on every CPU. The external Parquet rows prove the flip side: serial S3 RTTs pin all three CPUs to 19.1–19.7 s (< 3.2% spread, masking a 1.7× CPU gap), whereas adaptive Parquet's heavier ZSTD and page decoding (219.77 vs. 132.18 core-s) push execution back onto compute and reopen `i8g`'s 18.7% median lead (4.63 s → 3.77 s, leaving only `Q19/Q20` near ~20 s at the multi-stage filter boundary). Without a workload's compute-to-wire ratio, cross-instance hardware scaling (`Cloudspecs`<sup class="cite"><a href="#ref-4">[4]</a></sup>) has no single constant multiplier.

## 4. The Half That Static Read-Only Tables Leave Out

Even when a benchmark reports wire bytes, RTT waves, concurrency conservation, and hardware rooflines, almost every standard suite still rests on one quiet assumption: data was loaded and compacted yesterday, and nobody is writing today. As Section 4.2 of the DBTest '26 paper points out, production cloud warehouses spend roughly half their runtime ingesting fresh streams, running incremental `CTAS` pipelines, and applying row-level updates while BI dashboards and AI agents query the same tables concurrently — which is why our own storage and maintenance path pairs `posix_fallocate` sub-file NVMe block caching (preventing fresh cold columns from flushing hot blocks or triggering `ENOSPC`) with optimistically rebased Apache Iceberg v3 Deletion Vectors and off-path `MAINTAIN`-scoped compaction (`GooseFlow`). Turning that continuous read/write/compaction lifecycle — with the full physical-work bill attached — into an open, engine-neutral benchmark is probably the most useful next step for evaluating cloud analytical systems.

---

## References

<ol class="blog-refs">
<li id="ref-1">Michail Georgoulakis Misegiannis, Till Steinert, Viktor Leis, and Muhammad El-Hindi. 2026. <i>Cloud Analytics Benchmarking: Where We Are, What Is Missing, and Where We Should Go</i>. In DBTest '26. <a href="https://doi.org/10.1145/3810991.3811634">doi.org/10.1145/3810991.3811634</a></li>
<li id="ref-2">Midhul Vuppalapati et al. 2020. <i>Building An Elastic Query Engine on Disaggregated Storage</i>. In USENIX NSDI '20, 449–462.</li>
<li id="ref-3">Alexander van Renen et al. 2024. <i>Why TPC Is Not Enough: An Analysis of the Amazon Redshift Fleet</i>. Proc. VLDB Endow. 17, 11 (2024), 3694–3706.</li>
<li id="ref-4">Till Steinert, Maximilian Kuschewski, and Viktor Leis. 2026. <i>Cloudspecs: Cloud Hardware Evolution Through the Looking Glass</i>. In CIDR '26.</li>
</ol>

<p class="blog-foot">Experimental setup: AWS <code>us-east-1</code> (<code>i4i.xlarge</code>, <code>i7i.xlarge</code>, <code>i8g.xlarge</code>, all <code>4 vCPU / 32 GiB</code>) over <code>tpchgen-cli</code> <code>TPC-H SF20</code> (5.645 GiB ZSTD Parquet including an unsorted 4.08 GiB <code>lineitem</code> file; 4.883 GiB native <code>.goose</code>). Zero-cache runs disabled all memory, disk, and result caches, cleared the kernel page cache before every query, read wire bytes from kernel NIC RX counters, and verified every output row against a lossless typed reference.</p>
