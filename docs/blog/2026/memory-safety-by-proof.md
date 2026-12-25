---
title: "Memory safety by proof, not cardinality guesses"
date: 2026-12-25
order: 12
author: [goosedb-team]
hideAuthor: true
editorial: true
readingTime: "4 min read"
tags: [distributed, memory, execution, engineering]
summary: "A three-tier RAM, NVMe, and S3 shuffle reservoir proved in Lean 4 (0 sorry) and verified under 512 MiB zero-swap chaos."
translation: /zh/blog/2026/memory-safety-by-proof
outline: [2, 3]
aside: true
sidebar: false
prev:
  text: "Subtraction is harder than addition: shrinking our query compiler stack"
  link: /blog/2026/compiler-subtraction
next:
  text: "Beating 120-DPU Athena for a Dollar"
  link: /blog/2026/one-terabyte-athena-and-hot-nvme
---

In a distributed SQL engine, a single skewed join or opaque predicate can throw a planner's row-count estimate off by 100× — in our earlier [cardinality estimation post](./cardinality-estimation.md), estimates on the exact same files drifted 4,000× apart. **Memory safety can't depend on row-count guesses.**

## Why cardinality guesses fail memory safety

Distributed queries usually have two ways to shuffle rows between stages: keep partitions in memory and local disk over direct TCP for low latency, or write segments to S3 for elastic capacity and cheap recovery. Many engines ask the planner to pick between them before execution starts, using estimated row counts.

When an estimate misses low by 100× on the fast TCP path, an unexpected burst blows past a small container's ceiling into `OOMKill` or fills local scratch with `ENOSPC`. When operators play it safe and force every shuffle through S3 instead, fast queries pay a 1.5× to 3.7× latency penalty serializing and round-tripping batches that would have fit in RAM. Estimates are fine for ranking join orders, where a bad guess only slows a plan down; trusting them to guard hard physical limits crashes workers.

## Pure physical plumbing: a three-tier reservoir

Under `ShuffleMode::Auto`, GooseDB removes cardinality heuristics from the safety loop completely and models shuffle as three bounded physical pools with natural backpressure.

First is the worker RAM pool, governed by a `65% → 45%` dual-watermark hysteresis gate. Below 65%, incoming chunks stay 100% in memory — local consumers read them zero-copy, and remote peers pull them over direct TCP without touching disk or S3. Crossing 65% opens the drain gate and evicts blocks (up to 5 MiB, scaled down on tight pools) from the largest unconsumed partitions until RAM drops back to 45%, a 20% deadband that prevents threshold thrashing.

<ShuffleReservoirWidget>

Figure 1. GooseDB's three-tier shuffle reservoir. Below 65%, chunks stay in RAM over direct TCP; crossing 65% drains the largest unconsumed partitions until RAM drops to 45%. Blocks fill bounded local NVMe slots first (disk below 80%), overflow immediately to S3 upload slots when local capacity or I/O saturates, and apply producer backpressure when every slot is busy.

</ShuffleReservoirWidget>

Second are bounded local NVMe write slots (`C_local`) and S3 upload slots (`C_s3`), scaled from host or cgroup CPU cores, memory, and object-store concurrency. Whichever tier has open capacity takes the block. Draining blocks prefer local NVMe while topology is direct TCP, local disk is below 80% full, and a local slot is open. The instant local disk hits 80% or `ENOSPC` — or slow, contended I/O saturates every local write slot — overflow blocks spill straight into free S3 upload slots instead of stalling. Fast NVMe naturally stays 100% local, while skew bursts saturate local NVMe and S3 bandwidth together. When all slots fill and RAM hits its ceiling, producers wait cooperatively on slot completion (`0` OOM by construction).

Third is a single-stage hybrid `Local + Remote` cut. One stage mixes RAM, local NVMe, and S3 overflow blocks in one compact exchange directory while rejecting `--transport tunnel` consumers whenever local shards exist. If a worker dies (`SIGKILL`), the coordinator advances a monotonic `attempt` fence and replays only its lost `Local` shards; upstream stages already on `Remote` S3 replay 0 times.

## Proving the state machine in Lean 4 and breaking it with chaos

Dual watermarks, concurrent local and S3 slot queues, dynamic `tunnel` worker discovery, and S3 error cleanup form a concurrent state machine where subtle bugs hide. Under 10% S3 `HTTP 503` injection plus cancellation storms, we caught a real leak: cancelling an in-flight multipart upload fires `AbortMultipartUpload`, and if that abort itself hits a `503`, dropping the writer handle quietly leaves orphaned multipart chunks in S3 forever. Queuing failed aborts and prefix sweeps into single-flight, idempotent background `ListMultipartUploads` + `AbortMultipartUpload` reconciliation closed that leak completely.

Because unit tests rarely cover every interleaving of watermarks, topology changes, and `503` retries, we modeled the 10-event state machine in Lean 4 (`0 sorry`, zero custom axioms) and proved five invariants: pool and slot bounds, dual-watermark non-oscillation, work-conserving S3 overflow, tunnel reachability with zero-replay remote cuts, and eventual zero-leak cleanup.

```lean4
def poolsBounded (s : ShuffleState) : Prop :=
  memUsed s ≤ s.cfg.memLimit ∧
    diskFootprint s ≤ s.cfg.diskCap ∧
    s.qLocal ≤ s.cfg.localSlots ∧
    s.qS3 ≤ s.cfg.s3Slots

theorem bounded_pools_never_overflow (s : ShuffleState) (es : List ShuffleEvent)
    (h : shuffleInv s) : poolsBounded (run s es) := by
  induction es generalizing s with
  | nil => exact h.2.1
  | cons e es ih =>
    exact ih (step s e).1 (shuffle_inv_preserved s e h)
```

To keep the shipping Rust implementation locked to that proof, test builds enable `#[cfg(feature = "test-utils")]` — compiling to zero bytes and zero branches in release binaries — to export state-transition traces as JSONL. On every CI run, `lake exe trace-verifier` replays those Rust traces step-by-step against `ShuffleProtocol.step`, failing the build if any transition diverges from the proved model or leaves non-zero memory, disk, S3, or pending-GC bytes at completion.

We then ran a chaos suite against workers locked inside zero-swap 512 MiB Docker cgroup v2 containers (`--memory=512m --memory-swap=512m`). Across a 10% injected S3 `503` fault rate (165 faults), random worker `SIGKILL`s, and concurrent query cancellation storms, the cluster recorded 0 OOMKills, held peak container RSS at 480.1 MiB (31.9 MiB below the 512 MiB kill line), and converged to 0 leaked local spill bytes and 0 orphaned S3 multipart uploads. On healthy runs, keeping fast exchanges in RAM and local NVMe brings P50 latency down to 290.9 ms versus 1,090.3 ms on pure object-store shuffle — eliminating that 3.7× object-store tax — while the same bounded memory governance finishes all 99/99 queries on 1 TB TPC-DS inside a single 128 GiB node with 0 OOMs. You can inspect the full Lean 4 specification and trace verifier in [`formal/memory-protocol`](https://github.com/GeeseLabs/goosedb/tree/main/formal/memory-protocol), and explore the reproducible 1 TB results on our [Benchmarks](/benchmarks/) page.

<p class="blog-foot">Verification & testbed: Lean 4.37.1 (<code>0 sorry</code>, standard axioms only, checked via <code>formal/memory-protocol/verify.sh</code> and <code>lake exe trace-verifier</code>). Container chaos runs used zero-swap Docker cgroup v2 workers (<code>--memory=512m --memory-swap=512m</code>) behind an S3 fault-injection proxy returning 10% HTTP 503 responses across upload, delete, and <code>ListMultipartUploads</code> calls alongside random worker <code>SIGKILL</code> and concurrent cancellations. Single-node 1 TB TPC-DS resilience was measured on cold Zstandard Parquet inside a 128 GiB memory ceiling.</p>
