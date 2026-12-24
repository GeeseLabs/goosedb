# Distributed execution

A distributed query runs on a coordinator and a set of workers. The coordinator plans the query and splits the physical plan into *stages*: a stage is a part of the plan that runs on workers without moving rows between machines. Stages are connected by exchanges, which move rows between workers. Workers keep no state between queries, so any worker can run any stage and a failed stage can be retried elsewhere. The stage runtime lives in `goose-exec/src/distributed/`; the coordinator service is in `goose-control` (see [Coordinator service](coordinator.md)).

<ArchDiagram id="distributed-cluster" />

## Stage graph

The coordinator compiles the plan into a stage graph (`StageDag`). Each edge says what a stage waits for: its input data, a filter from another stage, or a decision made at run time.

The graph contains:

- **Materialized exchanges.** The producing stage writes all its output before the consumer starts.
- **Direct-push exchanges.** The producer pushes rows straight to a single consumer and keeps no copy. The planner uses them only where the cost model says they pay off.
- **Shared CTEs**, computed once and read by several stages.
- **Cross-stage filter edges**, described below.
- **Overlap edges**, which let a stage start before its input stage has finished. In `interactive` mode, disjoint interior stages may overlap. In `auto` mode, the root stage and stages behind a barrier may overlap while their output is still unpublished.
- **Broadcast promotion** by adaptive execution; see [Adaptive execution](#adaptive-execution).

A direct-push exchange keeps no rows for replay. If the observed volume reaches 4× the estimate, or exceeds the memory budget, the exchange starts retaining rows. The change propagates to downstream stages too.

## Stage execution modes

The stage execution mode (`StageExecutionMode`) chooses between low latency and cheap recovery:

| Mode | Behavior |
| --- | --- |
| `auto` (default) | Direct push and overlap where they are cheap; materialized exchanges elsewhere. |
| `interactive` | Pipelined: all stages run at once and stream to each other. |
| `batch` | Each stage's output is materialized, so a failed stage can be replayed from its inputs. Adaptive execution runs in this mode. |

The mode can be set in three places:

- in the workspace, with `set stage_execution_mode`;
- per job, in the `stage_execution_mode` field of the job request;
- in the C or Python configuration.

The job record echoes the mode that was used (`JobRecord.stage_execution_mode`).

## Worker protocol

The coordinator and workers talk over direct TCP with a strictly versioned protocol, currently version 1 (`PROTOCOL_VERSION`). A peer with an older or different version is rejected at the handshake, before any work is sent.

Over this protocol the coordinator sends:

- encoded scan descriptions for each stage (`EncodedStageScan`);
- the tenant tag of the query;
- sinks and compaction tasks;
- storage credentials, which the coordinator resolves before dispatch (`StorageCredentials`).

Workers report progress (`ExecutionProgress`) piggybacked on their normal replies.

A `.goose` scan description names each file's length, footer position and footer checksum, and at most 64 stripe ranges that survived pruning. Each worker reads the footer itself, once per file while the decoded footer stays cached, so the description does not grow with the number of stripes. A worker that finds another footer fails the stage with `CasConflict`. Parquet descriptions carry at most 8 MiB of footers, and Iceberg descriptions list the surviving data files with their manifest metrics. The coordinator encodes a description once per stage and sends the same buffer to every worker.

By default, `goose worker` picks a free port and detects its outbound IP address. It binds to all interfaces (`0.0.0.0:0`) when it has cluster credentials or runs with authentication disabled, and to loopback (`127.0.0.1:0`) otherwise.

## Failure, retry and cancellation

**Retry from a checkpoint.** A job whose results are not yet published can be retried once if it is read-only and runs as a streaming or direct-push job. The retry restarts from a scan checkpoint (`ScanCheckpoint`). The retry always runs in materialized `batch` mode and never goes back to streaming retry.

**Prepared stages.** Overlapping stages reserve their place on a worker in advance (`PREPARED_STAGE`). The seat is bound to one worker instance. Before the reservation, the stage's predecessors are replayed to it.

**Credit fencing.** Scan credit already debited for in-flight work (`CreditJob`) is fenced before a checkpoint retry. The same happens when a `LIMIT` is satisfied and the rest of the job is cancelled.

**Unresponsive workers.** While stages run, the coordinator checks every 250 ms that each worker it waits for still holds its lease in the cluster membership. A worker that lost its lease and does not answer a probe counts as lost, and its fragments are retried as above. A late reply from that worker is ignored. If `ClearJob` cannot reach a worker, the coordinator sends it again when the worker accepts its next job.

**Cancellation.** `CancelJob` and `ClearJob` drain the stage handlers on each worker. The handlers are RAII objects, so draining releases their resources.

## Scan placement

Scan ranges are assigned to workers so that each worker keeps reading the same objects and its cache stays warm.

Placement uses bounded-load rendezvous hashing. *Rendezvous hashing* ranks workers per range by a hash of (worker, range) and picks the best one. *Bounded load* caps any worker at 1.25 times the average load (`c = 1.25`).

The candidate workers are the ring in `StageSplitPolicy.worker_ring`. The ring holds frozen worker cache identities, so the placement is stable for the whole stage.

Every stage shares one inventory of filters and projections, which does not change during the stage. When a fragment is replayed on a worker that is not its owner, the replay reads through a view that does not fill that worker's cache (`replay_off_owner`).

Workers on the same host that read local Parquet files share the operating system's page cache. In that case (`all_loopback` and `host_page_cache()`), placement switches to plain load balancing.

## Shuffle

A shuffle partitions rows by hash into 64 buckets by default (the `virtual_shuffle_buckets` setting) and runs over a unified pull-based architecture (`ShufflePartitionStore` + compact `ExchangeDirectory` + object-store segments) governed by a three-tier reservoir controller (`ShuffleMode::Auto`, `DirectTcp`, or `ObjectStore`).

### Three-tier reservoir and pull shuffle

Under `ShuffleMode::Auto` on direct-TCP clusters (and `DirectTcp` without object storage), producers emit framed chunks into a per-worker `ShufflePartitionStore` with zero static cardinality guessing:

- **Dual-watermark memory hysteresis (`65%` high / `45%` low).** Hot chunks stay in worker memory while usage stays below `65%` of the shuffle pool (`HotWire` for remote peers and zero-copy `HotLocal` for same-worker consumers). Crossing `65%` opens the drain gate and drains blocks (up to `5 MiB`, scaled down on tight pools) from the largest unconsumed partitions until memory drops to `45%`, preventing threshold oscillation.
- **Work-conserving bounded write slots (`C_local` and `C_s3`).** Local disk write slots and object-store upload slots scale bidirectionally with host/cgroup CPU cores, memory capacity, and object I/O concurrency. Drained blocks prefer local spill disk while topology is direct, local disk is healthy and below `80%` capacity, and a local slot is free (`q_local < C_local`). Whenever local disk reaches `80%`, hits `ENOSPC`/I/O error, or all local write slots are saturated, overflow blocks immediately take an open object-store upload slot (`q_s3 < C_s3`). If both slot queues are full and memory reaches its ceiling, producers wait cooperatively until an in-flight write completes.
- **Hybrid `Local + Remote` per-stage manifest.** A single stage may keep some partitions or byte ranges locally (memory or local disk) while overflowing heavy blocks to object storage (`RemoteBlockExtent`). Each producer reports one compact `CompactPartitionTable` (`P x 8B` plus any remote block extents); the coordinator freezes it into a shared `ExchangeDirectory`. Consumers pull local slices via `FetchShuffleChunk` / `FetchShuffleBatch` (or zero-copy `fetch_local`) and read overflow blocks directly from object storage, preserving exact byte-range skew slicing with zero duplicates and zero drops.
- **Reachability and overlap gating.** `StageRoster` refuses to admit `--transport tunnel` workers into any consumer stage whose upstream exchange holds `Local` partitions; any multi-worker stage containing a tunnel worker writes `Remote` object-store segments. Pipelined overlap opens only on direct-TCP topologies while worker memory is below the `45%` low watermark, and falls back once to materialized execution if both sides hit memory limits before output starts.
- **Local-only replay.** When a worker is lost, only its missing `Local` deterministic fragments are replayed under a fresh monotonic attempt ID; upstream stages whose partitions are all `Remote` incur zero replays.

### Object-store shuffle

When `ShuffleMode::ObjectStore` is configured or a multi-worker stage includes tunnel-only workers, each attempt writes one immutable packed data segment (with a hash prefix in its name) and publishes one manifest containing the bucket index and completion record.

- An interrupted multipart upload is aborted by cancelling the transport. Cleanup runs under its own deadline.
- Large fan-out exchanges coalesce `N` producer segments into `ceil(sqrt(N))` groups (`CoalesceShuffleSegments`) with bounded per-group retries under transient worker or backend errors.
- Readers fetch coalesced byte ranges admitted by the I/O scheduler, with hedged reads capped at 5% after p95 latency and cooldown after `429`/`503`.
- Job completion, restart, or cancellation deletes the job's remote prefix (`delete_iter` + prefix sweep). If immediate deletion fails (for example on HTTP `503`), the job prefix moves to a background `reconcile_cleanup` queue that retries idempotently until remote objects reach zero.

### Common to both transports

- Under tight memory limits, encoding and decoding share a workspace guarded by a lock (`codec_workspace`).
- Decoding has bounded headroom, and `formal/memory-protocol/LeanMemoryProtocol/ShuffleProtocol.lean` mechanically proves pool bounds, dual-watermark non-oscillation, work-conserving S3 overflow, reachability/hybrid cut safety, and eventual zero-leak cleanup.

## Cross-stage filters

A join in one stage can send a key filter to a scan in another stage, in either direction. The filter is a `KeyRange`: either an exact window over the occupied key span, or a Bloom filter. Its size is a power of two, chosen from the estimated key count (capped by the key's distinct count) and the memory headroom, up to 128 MiB. A filter larger than 128 KiB is one Bloom filter shared by all drivers of a producer; a producer that observes only a few keys still reports them as an exact window. A smaller filter is kept by each driver as an exact window until the observed key span outgrows it.

Dates and timestamps use integer days and microseconds. A sparse span of up to 64 values gives the scan an exact bitset from the summary mask. Decimal equality requires matching precision and scale. Decimal and UTF-8 keys use typed bounds for storage pruning and a blocked Bloom filter for membership. If a string exceeds the bound budget, the scan can still test its full byte hash. A worker omits saturated typed Bloom filters and keeps any available bounds.

Only ordinary equality keys on sides that can discard unmatched rows qualify for membership filtering. The planner also checks the expected benefit.

- If observed filters turn out not to be selective, a right-side build falls back to running without them.
- Selective keys are traced across stages through grouped probes and merge projections.
- A completed semi-join filter is priced before it is used.
- A probe scan keeps at most one key set per column (`key_sets`), the more selective one when two filters target the same column. A Bloom filter expected to hold most of the scanned column's distinct values is not attached; its key range still applies.

## Adaptive execution

Adaptive execution changes the plan while it runs, using observed sizes. It works with both shuffle transports. It can:

- switch a join to broadcast when one side turns out small;
- coalesce small partitions;
- split a hot bucket across several workers. The split replicates the other side, and a replication budget limits how much.

An opt-in rule (`aqe_swap_build_ratio`, or `GOOSE_AQE_SWAP_BUILD=1` for the default configuration) swaps the build and probe inputs of an inner, left or left semi hash join when both inputs are committed hash exchanges with the same bucket count and the observed build bytes are at least that multiple of the probe bytes (default 3, with a 1 MiB build minimum). It reads only completed exchange statistics, so it adds no stage boundary. `GOOSE_AQE_DISABLE=1` turns adaptive execution off for the default configuration. Each query's `ExecutionProfile::aqe` counts the promotions, declined promotions, skew splits, coalesced stages, single-fragment leaf stages and build swaps it applied.

## Backup execution of stragglers

One slow worker can hold up a stage whose other fragments are done. The coordinator then runs a second copy of the slow fragment on another worker and uses whichever copy finishes first.

A fragment of a stage with `n` fragments qualifies when all of these hold:

- `c` fragments have completed, with `c >= 2` and `c / n >= 0.75`. By default a stage therefore needs at least four fragments.
- It has run for longer than `max(500 ms, 2.5 * m)`, where `m` is the median duration of the completed fragments.
- It has no backup yet, and the stage has started fewer than `max(1, floor(0.10 * n))` backups.

The backup goes to the fastest worker that has completed its own fragment of the stage and hosts no other backup.

The first copy to complete the fragment claims it. In a root stage that streams rows, delivering the first row claims it. The coordinator refuses everything from the other copy, so each fragment contributes its rows exactly once even if both copies finish. The losing worker receives `CancelAttempt`, which stops that execution and drops its output. The job and its other stages on that worker continue.

These stages never start a backup:

- stages that write a sink;
- stages with pipelined input or output, whose streams are consumed once. With direct TCP shuffle, `auto` stage mode often pipelines the last exchange of a query. `batch` mode and object store shuffle materialize every exchange;
- scans whose units are leased dynamically, because the two copies would read different units;
- queries with a scan byte limit, because both copies would be charged.

`ExecutionConfig::speculation` holds the thresholds, and `GOOSE_SPECULATION_DISABLE=1` turns backups off for the default configuration. `ExecutionProfile::speculation` counts `speculative_tasks_launched` and `speculative_tasks_won` for each query. The coordinator exports the totals as `goose_speculative_tasks_launched_total` and `goose_speculative_tasks_won_total`.

## Root result streaming

The root stage streams its result batches to the coordinator. Batches are `RowVector`s encoded as GooseFrames.

The stream is paced by credit. Batches travel as `StageResultBatch` messages and credit as `ResultCredit` messages. The coordinator can end the stream early with `StopResultStream`.

An embedded session pulls distributed results with a bounded buffer, and passes its deadline and cancellation through. What the coordinator does with the stream is in [Coordinator service](coordinator.md#results).

## Code entry points

- `crates/goose-exec/src/distributed/cluster/stage_dag.rs`, `stage_join.rs`: stage graph.
- `crates/goose-exec/src/distributed/cluster/coordinator.rs`, `worker.rs`: coordinator and worker runtime.
- `crates/goose-exec/src/distributed/protocol/`: wire protocol.
- `crates/goose-exec/src/distributed/cluster/stage_recovery.rs`: retry.
- `crates/goose-exec/src/engine/affinity.rs`: scan placement.
- `crates/goose-exec/src/distributed/shuffle.rs`, `inbox.rs`, `transport.rs`: direct TCP shuffle.
- `crates/goose-io/src/shuffle_store.rs`: object-store shuffle.
- `crates/goose-exec/src/distributed/cluster/aqe.rs`, `join_filter.rs`: adaptive execution, cross-stage filters.
- `crates/goose-exec/src/distributed/result_stream.rs`: result streaming.
