---
title: "11. Distributed Stages, Three-Tier Shuffle & Fault Tolerance"
description: How GooseDB compiles physical plans into StageDags across stateless workers — rendezvous scan affinity, three-tier reservoir shuffle, cross-stage runtime filters, AQE, and straggler backup execution.
---

# 11. Distributed Stages, Three-Tier Shuffle & Fault Tolerance

Scaling an analytical SQL engine out to 10 or 100 machines usually runs into three operational cliffs: stateful workers that turn node replacement into a rebalancing nightmare, brittle in-memory shuffles that OOM on unexpected data skew, and static query plans that guess a 10× wrong cardinality before reading a single byte.

GooseDB's distributed runtime (`goose-exec/src/distributed/`, served by `goose-control` in [Ch. 13](./coordinator.md)) eliminates all three with one core rule: **workers are completely stateless between queries.** Every worker runs the identical binary, holds zero catalog or session state, and can execute any stage fragment—turning scan placement into a pure cache-locality optimization and turning worker failures into clean, isolated stage retries.

<ArchDiagram id="distributed-cluster" />

## Compiling Physical Plans Into a `StageDag`

When a query runs distributed, the coordinator cuts the physical plan at every exchange boundary into a **stage graph (`StageDag`)**. Inside a stage, rows never cross the network; between stages, edges encode data transfers, runtime-filter dependencies, or adaptive runtime decisions:

- **Materialized exchanges:** the producer completes and commits all output before consumers start, enabling deterministic replay and adaptive execution.
- **Direct-push exchanges:** the producer streams rows straight to a single consumer without retaining a copy, chosen only when the cost model says pipelining pays off. If observed volume exceeds **4× the estimate** or hits the memory budget, the exchange transparently switches to retaining rows and propagates that decision downstream.
- **Shared CTEs:** computed once and consumed by multiple downstream stages.
- **Cross-stage filter edges** and **overlap edges** (in `interactive` mode, disjoint interior stages may overlap; in `auto` mode, the root stage and barrier-backed stages may overlap while output stays unpublished).
- **Broadcast promotion** triggered dynamically by adaptive execution.

<a id="stage-execution-modes"></a>

### Choosing Latency vs. Recovery: `StageExecutionMode`

| Mode | Behavior |
| --- | --- |
| `auto` (default) | Uses direct push and stage overlap where cheap; materializes heavier exchanges. |
| `interactive` | Pipelines stages aggressively so all stages run concurrently and stream directly. |
| `batch` | Materializes every exchange so any failed stage replays cheaply from its upstream inputs; enables adaptive execution (AQE). |

Callers can set `stage_execution_mode` in `goose.toml` (`[execution]`), via SQL `SET stage_execution_mode`, per HTTP job request, or in Python/C configuration; `JobRecord.stage_execution_mode` always echoes the effective mode.

## Scan Placement: Keeping Stateless Worker Caches Hot

If workers hold no persistent ownership of data, how do consecutive queries avoid cold S3 reads?

GooseDB assigns scan ranges using **bounded-load rendezvous hashing** (`affinity.rs`). For each scan range, workers in the frozen `StageSplitPolicy.worker_ring` (identified by stable worker cache identities) are ranked by `hash(worker, range)` while capping any single worker at **1.25× average load (`c = 1.25`)**. Because rendezvous hashing shifts only ~1/N ranges when a node joins or leaves, each worker naturally sees the same Parquet/Iceberg/`.goose` blocks query after query.

Two subtleties protect locality:

- **Off-owner replays do not pollute caches:** if a fragment must retry on a non-owner worker, it scans with `replay_off_owner` (`allow_scan_fill = false`), leaving that worker's resident cache intact.
- **Loopback host optimization:** when all workers run on the same host reading local Parquet files (`all_loopback` and `host_page_cache()`), they already share the OS page cache, so placement switches to plain load balancing.

## Worker Wire Protocol (`PROTOCOL_VERSION = 1`)

Coordinator and workers speak a strictly versioned direct TCP protocol (`PROTOCOL_VERSION = 1`); mismatched versions fail immediately at handshake before work is dispatched. Over this link the coordinator sends once-encoded `EncodedStageScan` descriptors (identical bytes broadcast to every worker in the stage), the query `TenantTag`, sinks/compaction tasks, and pre-resolved `StorageCredentials`. Workers piggyback `ExecutionProgress` onto normal replies.

Scan descriptors stay compact even over massive tables:

- `.goose` descriptors list file length, footer offset/checksum, and at most **64** surviving stripe ranges—each worker reads and caches the footer itself and fails with `CasConflict` if the footer changed.
- Parquet descriptors carry at most **8 MiB** of footers; Iceberg descriptors list surviving data files with manifest metrics.

By default, `goose worker` picks an OS-assigned free port and auto-detects its outbound IP, binding `0.0.0.0:0` when cluster credentials exist or auth is disabled, and `127.0.0.1:0` otherwise.

## Three-Tier Reservoir Shuffle: Never OOM, Never Guess Cardinality

Shuffle is the classic breaking point at terabyte scale. GooseDB unifies in-memory, local NVMe, and object-store shuffles under one pull-based architecture (**`ShufflePartitionStore`** + compact **`ExchangeDirectory`** + object-store segments) defaulting to **64** hash buckets (`virtual_shuffle_buckets`) and selectable across `ShuffleMode::Auto`, `DirectTcp`, or `ObjectStore`.

### Walkthrough: How `ShuffleMode::Auto` Handles a 10× Skew Spike

1. **Stay hot below 65% (dual-watermark hysteresis):** producers emit framed chunks into `ShufflePartitionStore`. While shuffle pool usage stays under **65%**, chunks stay in RAM (`HotWire` for remote pulls, zero-copy `HotLocal` for same-worker consumers). Crossing **65%** opens the drain gate, draining blocks (up to `5 MiB`, scaled down on tight pools) from the largest unconsumed partitions until usage falls to **45%**—eliminating threshold oscillation.
2. **Spill to local NVMe first, overflow seamlessly to S3 (`C_local` & `C_s3`):** bounded write slots for local disk and object storage scale dynamically with host/cgroup cores, RAM, and I/O concurrency. Drained blocks prefer local disk while the topology is direct, disk is healthy, usage is `< 80%`, and `q_local < C_local`. The instant local disk crosses `80%`, hits `ENOSPC`/I/O error, or saturates local write slots, overflow blocks automatically take an open object-store upload slot (`q_s3 < C_s3`). If both queues fill and memory reaches ceiling, producers yield cooperatively until an in-flight write completes.
3. **Hybrid `Local + Remote` stage manifests:** a single stage can keep small partitions in memory/local NVMe while overflowing heavy blocks to object storage (`RemoteBlockExtent`). Each producer reports one tiny `CompactPartitionTable` (`P × 8B` plus remote extents), frozen by the coordinator into a shared `ExchangeDirectory`. Consumers pull local slices via `FetchShuffleChunk` / `FetchShuffleBatch` (or zero-copy `fetch_local`) and read overflow blocks directly from object storage—preserving exact byte-range skew slicing with zero duplicates and zero drops.
4. **Reachability & overlap gating:** `StageRoster` refuses to place `--transport tunnel` workers in any consumer stage whose upstream exchange holds `Local` partitions (any multi-worker stage with a tunnel worker writes `Remote` segments). Pipelined overlap opens only on direct-TCP clusters while memory is below the **45%** low watermark, falling back once to materialized execution if memory tightens before output begins.
5. **Local-only replay:** losing a worker replays only its missing `Local` deterministic fragments under a fresh monotonic attempt ID; upstream stages whose partitions are all `Remote` incur zero replays.

### Pure Object-Store Shuffle & Formal Verification

Under `ShuffleMode::ObjectStore` (or tunnel-worker stages), each attempt writes one immutable hash-prefixed packed data segment plus a manifest with bucket index and completion record:

- Interrupted multipart uploads abort cleanly via transport cancellation under a dedicated cleanup deadline.
- Large fan-out exchanges coalesce `N` producer segments into `ceil(sqrt(N))` groups (`CoalesceShuffleSegments`) with bounded retries.
- Readers fetch coalesced byte ranges through `HostIoScheduler` with hedged reads capped at **5%** after p95 latency and automatic cooldown after `429`/`503`.
- Completion, restart, or cancellation sweeps the job's remote prefix (`delete_iter`); any failed delete (such as HTTP `503`) enqueues into background `reconcile_cleanup` until remote objects reach zero.
- Both transports share a locked `codec_workspace` with bounded decode headroom under tight memory. Pool bounds, dual-watermark non-oscillation, work-conserving S3 overflow, hybrid cut safety, and eventual zero-leak cleanup are mechanically proved in Lean (`formal/memory-protocol/LeanMemoryProtocol/ShuffleProtocol.lean`).

<a id="cross-stage-filters"></a>

## Cross-Stage Runtime Filters (`KeyRange`)

A join in one stage can push a **`KeyRange`** filter to a scan in an upstream stage—either an exact window over the occupied key span or a power-of-two Bloom filter sized up to **128 MiB** from estimated distinct keys and memory headroom:

- Filters larger than **128 KiB** share one Bloom filter across all drivers of a producer (while few observed keys still report an exact window); smaller filters stay per-driver exact windows until the span outgrows them.
- Dates/timestamps use integer days/microseconds (sparse spans `<= 64` values yield an exact bitset). Decimal equality requires matching precision and scale; Decimal and UTF-8 keys combine typed storage bounds with blocked Bloom filters (falling back to full byte-hash tests for oversized strings, and omitting saturated Bloom filters while keeping bounds).
- Only selective equality keys on sides that can discard unmatched rows qualify; non-selective right-side builds fall back without filters; probe scans retain at most one key set per column (`key_sets`, picking the more selective one) and drop Bloom filters expected to cover most distinct column values while retaining their key range.

<a id="adaptive-execution"></a>

## Adaptive Query Execution (AQE)

Because materialized exchanges record exact observed row and byte counts before downstream stages launch, AQE (`aqe.rs`) repairs bad compile-time estimates mid-query across both shuffle transports:

- **Broadcast promotion:** switches a hash join to broadcast when one side turns out small.
- **Partition coalescing:** merges sparse shuffle buckets to avoid launching empty fragments.
- **Skew splitting:** splits a hot bucket across multiple workers, replicating the matching side within an explicit replication budget.
- **Opt-in build/probe swap (`aqe_swap_build_ratio` / `GOOSE_AQE_SWAP_BUILD=1`):** flips build and probe inputs of an inner, left, or left-semi hash join when both sides are committed hash exchanges with matching bucket counts and observed build bytes are at least `ratio×` probe bytes (default `3×`, `>= 1 MiB` build minimum) without adding a stage barrier.

`GOOSE_AQE_DISABLE=1` disables AQE globally; `ExecutionProfile::aqe` records every promotion, declined promotion, skew split, coalesced stage, single-fragment leaf, and build swap.

## Fault Tolerance, Cancellation & Backup Execution of Stragglers

### Failure, Checkpoint Retry & Cancellation

- **Unresponsive worker detection:** every **250 ms**, the coordinator checks that active workers still hold membership leases; a worker that loses its lease and fails a probe is marked lost, its fragments retry cleanly, and late replies are ignored. Undelivered `ClearJob` calls resend when the worker accepts its next job.
- **Checkpoint retry & credit fencing:** read-only streaming or direct-push jobs whose results have not yet been published can retry once from `ScanCheckpoint`, always transitioning to materialized `batch` mode. In-flight `CreditJob` debits are fenced before retry or early `LIMIT` cancellation. Overlapping stages pin seats via `PREPARED_STAGE`.
- **Clean drain:** `CancelJob` and `ClearJob` drain RAII stage handlers on each worker, releasing memory reservations immediately.

### Speculative Backup Execution for Stragglers

When a single straggler holds up a nearly finished stage, the coordinator launches a backup attempt on the fastest idle worker that already finished its own fragment and hosts no other backup. A fragment in an `n`-fragment stage qualifies when:

1. `c >= 2` fragments have completed and `c / n >= 0.75` (requiring at least 4 fragments by default).
2. The fragment has run longer than `max(500 ms, 2.5 × m)`, where `m` is the median completed fragment duration.
3. It has no backup yet and total stage backups are below `max(1, floor(0.10 × n))`.

The first copy to complete (or emit its first row in a streaming root) claims the fragment; the losing worker receives `CancelAttempt` so every fragment contributes rows **exactly once**. Sinks, pipelined single-consume stages, dynamically leased scans, and scan-byte-limited queries never speculate. Controlled by `ExecutionConfig::speculation` / `GOOSE_SPECULATION_DISABLE=1` and tracked in `ExecutionProfile::speculation` + Prometheus `goose_speculative_tasks_{launched,won}_total`.

## Credit-Paced Root Result Streaming

The root stage streams `RowVector` batches encoded as `GooseFrame`s to the coordinator via `StageResultBatch`, paced by `ResultCredit` messages and stoppable early via `StopResultStream`. Embedded sessions pull distributed streams through a bounded buffer while propagating deadlines and cancellation cleanly (continued in [Ch. 13: Coordinator & CLI](./coordinator.md#results)).

## Code Entry Points & Further Reading

- `crates/goose-exec/src/distributed/cluster/stage_dag.rs`, `stage_join.rs`, `coordinator.rs`, `worker.rs`: `StageDag` compilation and dispatch.
- `crates/goose-exec/src/distributed/protocol/`: TCP wire protocol v1.
- `crates/goose-exec/src/distributed/cluster/stage_recovery.rs`: lease checks, checkpoint retries, and speculation.
- `crates/goose-exec/src/engine/affinity.rs`: bounded-load rendezvous placement (`c = 1.25`).
- `crates/goose-exec/src/distributed/shuffle.rs`, `inbox.rs`, `transport.rs` and `crates/goose-io/src/shuffle_store.rs`: three-tier reservoir and object-store shuffle.
- `crates/goose-exec/src/distributed/cluster/aqe.rs`, `join_filter.rs`, `result_stream.rs`: AQE, `KeyRange` filters, and credit streaming.
- `formal/memory-protocol/LeanMemoryProtocol/ShuffleProtocol.lean`: formal Lean safety proofs for the shuffle protocol.
- Related engineering deep-dives:
  - [Performance, part 2: scaling 1 TB from one machine to an S3 cluster](../blog/2026/scaling-to-one-terabyte.md)
  - [Does shuffle compression still pay for itself?](../blog/2026/shuffle-compression.md)
- **Previous:** [← 10. `.goose` Wire Specification](./goose-format-spec.md) · **Next:** [12. Flock Control Plane →](./compute-control-plane.md)
