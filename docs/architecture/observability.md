# Observability

GooseDB explains what a query did across four surfaces: `EXPLAIN ANALYZE` joins plan estimates to measured operator costs, `goose profile` captures timelines and CPU samples, `goose-flow-v0` traces sample live edge throughput over time, and `/metrics` exposes service counters. Each surface attributes work to plan nodes, threads, or devices so bottlenecks trace directly to the operator or resource responsible.

## Analyzed plans

An analyzed plan joins the optimizer's estimates to the operator tree that actually ran. It matches them by operator kind and input relations.

A complete filter pushed into a scan that is uniquely identified keeps that scan's output domain, so estimates still match after the pushdown.

The text renderer numbers the executed nodes. Join-search output refers to leaves by these numbers. A repeated scan has no number unless the execution identifies it uniquely.

### Iceberg file pruning

On an Iceberg scan, `planned_pruned_files=2/3` means the pushed filters rule out two of the snapshot's three live data files. Calculating this count reads only snapshot and manifest metadata. `EXPLAIN` omits the count when the metadata is incomplete or the uncached manifests needed for the scan exceed 256 KiB. Planning itself never reads data files; correlated filter selectivity comes only from offline, version-checked samples cached before planning.

`EXPLAIN ANALYZE` captures the plan before execution. A join scan might show `planned_pruned_files=1/3   executed_pruned_files=2   executed_pruned_row_groups=3`. The two skipped files include the one ruled out at planning time and another excluded by a runtime filter. The scan also skipped three row groups in the remaining file.

Each scan reports aggregate counts for files and row groups across workers. The file total combines manifest, partition and file statistics pruning without a breakdown by stage. When workers share a file, only shared filters can count it as pruned. A worker's local filter counts only the row groups it skips in its assigned ranges. A file that passes file pruning can still emit no rows if the scan skips all its row groups.

Execution counts appear even when the planned count is unavailable. If a skipped manifest lacks a reliable count of live data files, the scan reports `executed_pruned_files=unknown` alongside the measured row group count. When repeated scans of the same table have different planned counts, the physical plan in `EXPLAIN ANALYZE VERBOSE` shows each scan separately.

In structured profiles and query history, `file_counts_incomplete=true` means `pruned_files` is a lower bound. The query total carries this flag if any scan reports incomplete counts.

A global TopN node carries a `topn` object in structured profiles and query history with its ingest and merge time (`ingest_ns`, `merge_ns`), key comparisons, replacements, payload copies and pruned scan splits. Nodes without TopN work omit it, and profiles recorded before it existed read as having none.

## Measured cost per node

A local capture records exclusive thread CPU time and waits for each physical operator instance. The renderer sums the instances behind each plan node. It divides CPU time by input rows, or by output rows for sources.

A cost stays unmeasured when the operator has no identity, when it ran remotely, or when no clock was available.

## Profiling a local query

`goose profile` runs one SQL statement in a separate process and samples its CPU stacks from outside.

The engine reports operator boundaries and scheduler transitions to an optional observer in `goose-ir::timeline`. Boundaries are synchronous, so they mark exactly when an operator starts and stops.

The recorder attributes nested spans exclusively: time in a child is not also counted in its parent. It keeps time waiting in a runnable driver queue apart from time waiting for a physical thread. It matches CPU samples to spans by OS thread ID and by clock anchors taken at query start.

File formats and units of the capture are in the [CLI guide](../guide/cli-and-repl.md#capture-a-local-query).

## Distributed shuffle

Run a query on a coordinator and save its worker measurements with
`goose perf --connect http://localhost:8080 --out capture 'SELECT …'`.
The capture contains the answer in `result.json`, the operator tree in
`profile.json`, and an offline operator report. The distributed capture uses
process-local counters and does not require a stack sampler.

The root's `shuffle.edges` array groups additive counters by exchange ID,
logical sending worker and logical receiving worker. A null endpoint means
shared work. A broadcast can encode once for several destinations, a packed
object can contain several destination buckets, and a consumer can wait for
any producer. Count those shared observations once. `EXPLAIN ANALYZE` shows
producer measurements at `ShuffleExchange` and consumer measurements at
`ExchangeSource`. A missing worker marks the collection as incomplete. A root retry which discards an earlier attempt also
invalidates the CPU percentage. Each worker and coordinator retains at most
eight detailed peers per exchange and 192 across the query. Excess records
contribute to `omitted_counters`; include these exactly once in query totals.
The omitted identity count is exact through 256 distinct hashes; beyond that
the smallest-256-hash estimate has about 6.3% relative standard error.
A partially retained edge can also contribute to the overflow totals.

| Counter | Unit and scope |
| --- | --- |
| `encoded_frames`, `raw_bytes`, `encoded_bytes` | Finalized chunks, bytes before compression and bytes after the compression decision. Local batches sent by reference skip encoding. |
| `sent_frames`, `received_frames` | Complete data messages in each direction. Count either side to obtain transferred frames. |
| `sent_bytes`, `received_bytes` | Encoded TCP payload. The corresponding `*_wire_bytes` also include the GooseDB message envelope and length prefix. Control messages and TCP/IP headers have separate scope. |
| `*_cpu_ns` | Thread CPU nanoseconds in encoding, attempted compression, decoding, mux data sends and receives, or retained-frame RPC sends and receives. Socket blocking and descheduled time consume no thread CPU. An unavailable clock increments `unavailable_cpu_samples`. |
| `credit_wait_ns`, `input_wait_ns` | Time a sender had a queued frame awaiting credit, and time a streaming consumer had unmet demand. Each stream or consumer records its own intervals. Concurrent intervals can overlap. |
| `pull_read_ns`, `object_read_wait_ns` | Elapsed time spent fetching committed frames through a worker RPC or reading a packed object window, inclusive of transport and local handling. |
| `inbox_spill_bytes`, `retained_spill_bytes` | Data written to receiver inbox spill or sender retention spill. Operator spill is also available on the individual plan nodes. |
| `object_get_*`, `object_put_*` | Physical GET/PUT attempts, elapsed nanoseconds after admission, bytes and six exclusive latency buckets bounded at 1, 5, 20, 100 and 500 ms. GET includes range reads and counts consumed bytes. PUT includes multipart parts and counts submitted payload. Incomplete attempts contribute to counts and latency. Multipart initiation and completion use POST. |

For a dedicated Linux benchmark, wrap the capture with
`python3 scripts/measure-shuffle-profile.py --pid COORD --pid WORKER1 --pid WORKER2 --capture capture -- goose profile …`.
It divides measured shuffle CPU by the combined user and system CPU consumed by
those processes during the command. Run one query at a time and keep the object
service in its own process. Validate the saved answer on each run. Compare with
the same coordinator binary started with `GOOSE_SHUFFLE_PROFILE=0` to measure
collection overhead. A disabled or incomplete capture has no CPU percentage.
A concurrent production workload needs independent query-level CPU attribution.

### Output scheduling

A materialized shuffle root reports `metrics.output_schedule` on its producing
operator. Ordinary streaming pipelines report just the work left after the
last probe, including pending writer buffers. In that case `finish_only_runs`
counts the phase and `batches` excludes batches already sent inside the pipeline.
A missing field means this boundary was not scheduled here. Rust callers can
inspect each worker's `WorkerStageSample.output_schedule` before tree merging.

- Compare `requested`, `admitted` and `active`. They count driver slots, admitted
  drivers and drivers that took at least one batch or standalone finish task.
  Active drivers can run at different times. Small inputs may have fewer units
  than requested. The order, exchange and memory counters count constrained runs.
- `wall_ns` sums elapsed time across worker phases. `finish_wall_ns` sums individual
  close calls, which may overlap. Neither value can be subtracted from query time.
- When `cpu_samples == admitted` and `wall_ns > 0`, dividing `cpu_ns` by `wall_ns`
  estimates mean busy cores per worker weighted by phase duration.
  `finish_cpu_ns` is included in `cpu_ns`. Missing thread clocks omit both readings
  for the affected driver. Use task waits to separate backpressure from CPU work.

Worker and coordinator builds must agree on the profile layout at job admission.

### Fragment long tails

The offline report shows fragment dispatch attempts by stage. Start and end are offsets from one monotonic coordinator clock. Input rows sum the rows emitted by the fragment's leaf operators. A failed attempt with no reply has unknown input rows. A replay counts as another dispatch. A whole-query restart marks the surviving capture as incomplete.

The report flags a stage when its maximum duration exceeds 1.5 times its median. Compare the slowest fragment's input rows with the stage median and its phase durations with its wall time. A skewed input and slow I/O can occur together. The report gives the observed difference and leaves the cause open when coverage is insufficient.

Each fragment follows the worker service thread and driver zero through synchronous parallel scopes. This samples one serial path through the work. The entries of `phase_ns` are execution CPU, upstream wait, send-credit wait, spill I/O, unobserved time and the time between driver zero finishing and the last driver finishing, in nanoseconds. Synchronous waits end when the sampled thread resumes. A parked quantum without a measured wake time stays unattributed. The entries sum to the coordinator's dispatch duration for each attempt. The residual includes dispatch and return, runnable queues, and intervals without a usable clock. For a complete parallel scope, `driver_skew_ns` measures the time from its first driver finishing to its last. Each saved attempt reports the widest observed scope and its `slowest_driver` number. This spread can overlap driver zero’s CPU and waits. Only the time after driver zero finishes enters the phase total. Single-driver and incomplete scopes supply no spread. Missing or inconsistent worker durations leave the entire attempt unobserved. Phase quantiles describe separate populations and need not add up.

Each stage keeps counts, p50, p90, maximum and five slowest attempts. Row and byte distributions cover all logical output buckets, including empty ones, and retain the five largest by bytes. Quantiles use exact nearest ranks for up to 32 observations. Larger populations use eight bins per power of two. The reported upper value is within 12.5% of the corresponding order statistic, so a max/p50 ratio is a conservative estimate. Counts, maxima and means use all measured values.

Set `GOOSE_PROFILE_TASK_DETAILS=1` on the coordinator to retain the first 24 completed attempts per stage as additional detail. Up to 64 stages are recorded. Stage and exchange detail share 16 KiB per stage. The serialized distributed capture has a 1 MiB budget. A truncated capture marks the omitted detail and keeps the SQL result available separately in `result.json`.

### Critical path and counterfactuals

The distributed report traces one chain of dependencies that determined the last reply.
Its measured window runs from the first fragment dispatch to the last reply on the
coordinator clock. Planning, opening workers and cleanup fall outside this window.
Look under `shuffle.critical_path` in `profile.json` for the same analysis.

Each group spans all its fragment calls. A producer and consumer with a successful
streaming reservation share a group identified by the consumer stage. A failed
reservation leaves two sequential groups. The coordinator records dependencies
as the scheduler releases them, including filter decisions and inlined builds.
The root waits for the scheduler to drain.

The path follows the last predecessor to finish at each barrier. Its group spans
and gaps sum to `span_ns`. A gap runs from the last prerequisite reply to the
group's first dispatch. For a group without predecessors it starts at the first
dispatch of the query. Gaps include coordinator work and scheduling delays.

Every replay recomputes the latest finish across fragments and at every barrier.
It keeps observed gaps unless the scenario removes them. An unaffected branch
can become the longest one. The estimates in `savings_ns` are independent and
cannot be added.

| Intervention | Replay rule |
| --- | --- |
| Halve one group | Shorten only its span by half. The group's `half_span_savings_ns` measures the change at the root. |
| Balance fragments | Keep launch offsets, give each fragment its stage's mean duration rounded up to a nanosecond, and keep the original finish if earlier. |
| Remove one sampled wait | Subtract that wait from each fragment before taking the maximum finish. Unmeasured time stays in place. |
| Remove dispatch gaps | Start every group as soon as its predecessors finish. |

The replay holds the dependency graph fixed. It does not simulate bandwidth,
changes in resource contention, new plans or the work needed to redistribute
rows. Use the estimates to choose an experiment and check it against a fresh run.

The coordinator accumulates maxima over all attempts before trimming task details.
This works with detailed sampling off. A missing worker, discarded attempt, fragment
failure or replay, incomplete graph or inconsistent timing yields `unavailable`
with a reason. Older captures without a graph retain their fragment statistics.

## Execution flow sampling

The `goose-flow-v0` trace sampler records periodic JSON Lines snapshots of live operator-edge throughput, memory reservations, and per-thread CPU activity for the [Execution flow replay](../benchmarks/flow.md) (see the [Profiling guide](../guide/profiling.md)). Sampling activates only when both `GOOSE_FLOW_SAMPLE_MS` (`> 0` interval in milliseconds) and `GOOSE_FLOW_SAMPLE_OUT` (output file path) are set in `GlobalContext`; when disabled, hot operator paths check one relaxed atomic counter (`ACTIVE_SAMPLERS`) without allocating or spawning a thread.

At query start, the sampler writes a header line with the physical plan DAG and an FNV-1a `query_hash` (omitting raw SQL text). Each subsequent frame emits cumulative operator counters (`rows_in`, `rows_out`, `bytes_in`, `bytes_out`) plus worker resource rows (`mem_bytes` reserved in `MemoryPool`, live spill `disk_bytes`, `s3_bytes_read`, `prefetch_bytes`, and `cpu_busy`), augmented on 64-bit Linux and macOS local runs with a per-thread `threads` breakdown (`id`, `cpu_busy`, and active plan node `op`).

## Metrics

Coordinators and workers expose Prometheus metrics at `/metrics`. Tenant metrics use the `goose_tenant_*` prefix. I/O scheduler metrics are listed in [Storage and formats](storage.md#io-scheduling).

## Code entry points

- `crates/goose-ir/src/timeline.rs`: timeline observer.
- `crates/goose-cli/src/profile/`: `goose profile`.
- `crates/goose-exec/src/metrics.rs`, `metrics/`: operator metrics.
- `crates/goose-exec/src/flow.rs`: `goose-flow-v0` execution flow sampler.
- `crates/goose-control/src/metrics.rs`: Prometheus endpoint.
