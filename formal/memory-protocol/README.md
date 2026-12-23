# GooseDB memory protocol

With elan, ripgrep and Bash available, run `./verify.sh` from this directory. The toolchain is pinned. Only Lean's bundled libraries are used. The default build compiles both transition functions, checks the proofs, prints their dependencies and links the verifier. The script checks the audit against the declared theorems and replays the fixtures. For CI run the script after checkout with this directory as the working directory.

## Spill permits

`SpillWorkspace.lean` keeps the active list in ascending ticket order. Uniqueness covers active and queued tickets together. Scratch, writer and slot limits hold after every event. Data pool activity is independent. Missing releases and cancellations return `stillWaiting`.

Writer reservations and envelope reductions can invalidate a queued request. Only the current holdings constrain those changes. A successful envelope change returns `totalUpdated`. An infeasible one returns `tooLarge` with unchanged state. Head polling pops an oversized waiter immediately. Otherwise the head can run after at most one release per active ticket. Induction over the queue prefix bounds predecessor resolutions even with an exhausted data pool.

## Pipeline scheduling

`ClusterProtocol.lean` assumes a finite workload and a consistent coordinator snapshot with a unique sequence number per query. The global election orders query sequence ascending and stage depth descending. The oldest query may reclaim memory on any worker for that worker's highest priority needy driver. A deeper admitted consumer elsewhere cannot block its producer's eviction request.

All drivers at greater depths in a query must be admitted or done before a driver advances or finishes. All shallower drivers must be done before it finishes. These depth barriers include remote shards. Work counts abstract batches. The model does not simulate individual shuffle packets.

Feasibility sums all driver floors for each query and worker, including completed placements. Same-query shrinking retains the floor and stage state. Only a younger query can be fully evicted. Both transfers cap the earmark at the recipient's shortfall. Remaining bytes become free. Local reserve and release preserve central accounting. Pressure forces a flush before the next batch.

The completion proof constructs a finite schedule from any safe feasible state with zero holdings for completed drivers. Preparation first handles outstanding pressure flushes, then funds needy drivers downstream first. Its lexicographic measure counts cached bytes and then the promoted query's missing bytes plus waiting drivers. The aggregate floor bound supplies a donor whenever free space is insufficient. After admission across workers, the schedule consumes shallowest stages first. Each batch or completion decreases the outer pair of unfinished drivers and remaining work. The proof assumes successful spill and execution. It does not guarantee fairness for arbitrary event streams or model atomic visibility.

## Replay

Run `lake exe trace-verifier traces/cluster.jsonl` or pipe JSONL into `.lake/build/bin/trace-verifier -`. Blank lines are ignored. The initial record has `protocol` (spill or cluster) and `initial`. Every subsequent record has `event` and the full observed `post`. Spill records also have `action`. The first event is step 1. The fixtures exercise cross-worker eviction, same-query shrink, FIFO rejection and cleanup.

For Rust simulator integration, record at each transition's serialization point into a test-only buffer. Export full observed snapshots in that order after execution. Include failed requests and separate release and head polling. Use ascending active ticket IDs, FIFO waiter order, stable zero-based driver indices, worker limits indexed by worker ID and consistent stage IDs. The checked-in traces are synthetic. An implementation refinement test needs actual Rust records.
