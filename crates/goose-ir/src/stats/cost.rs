// Copyright 2026 GooseDB Developers
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Shared logical and physical operator cost model (`CostProfile`, `PhysicalCost`,
//! `JoinCostModel`, and `ExchangeStrategy`).

use std::fmt;

use crate::stats::COST_SCALE_MILLI;
use crate::stats::ExchangeWeights;
use crate::stats::HASH_ENTRY_OVERHEAD_BYTES;
use crate::stats::reduction::ReductionWeights;
use crate::stats::scale_milli;

/// Unified scalar cost weight converting wire exchange bytes to baseline scan-work units.
///
/// Derived from empirical calibration (~800 us/MiB for 10 Gbps wire + IPC encode/decode vs
/// `262.7 / 8 ~= 33 us/MiB` for 8-core local scan throughput => `~24x`), while staying finite
/// so disk-spill penalties (`spill_state_penalty_milli`) and large compute differences can
/// still outweigh small exchanges.
const PHYSICAL_EXCHANGE_WEIGHT: u128 = 24;
/// Unified scalar cost weight for operator work bytes (baseline scan-equivalent units).
const PHYSICAL_WORK_WEIGHT: u128 = 1;
/// Unified scalar cost weight for retained operator state bytes (memory pressure tie-breaker).
const PHYSICAL_STATE_WEIGHT: u128 = 1;

/// Chosen distributed exchange strategy for one join step.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExchangeStrategy {
    Repartition,
    BroadcastRight,
    BroadcastLeft,
}

/// Pairwise byte sizes and alignment/policy flags for [`ExchangeWeights::choose_join_exchange`].
#[derive(Clone, Copy, Debug)]
pub struct JoinExchangeInputs {
    pub left_bytes: u64,
    pub right_bytes: u64,
    pub left_aligned: bool,
    pub right_aligned: bool,
    pub allow_left_broadcast: bool,
    pub prefer_broadcast_on_tie: bool,
}

impl ExchangeWeights {
    /// Unified distributed exchange cost decision shared by exact DP, hypergraph DP,
    /// and IDP join enumeration under the `goose_ir::stats` exchange cost contract.
    pub fn choose_join_exchange(
        self,
        inputs: JoinExchangeInputs,
        broadcast_threshold: u64,
        workers: usize,
    ) -> (ExchangeStrategy, u64) {
        let JoinExchangeInputs {
            left_bytes,
            right_bytes,
            left_aligned,
            right_aligned,
            allow_left_broadcast,
            prefer_broadcast_on_tie,
        } = inputs;
        let repart_in = (if left_aligned { 0 } else { left_bytes })
            .saturating_add(if right_aligned { 0 } else { right_bytes });
        let repart = self.repartition(repart_in, broadcast_threshold, workers);
        let right_bcast = self.broadcast_net(
            right_bytes,
            left_bytes,
            Some(repart),
            broadcast_threshold,
            workers,
        );
        let left_bcast = allow_left_broadcast
            .then(|| {
                self.broadcast_net(
                    left_bytes,
                    right_bytes,
                    Some(repart),
                    broadcast_threshold,
                    workers,
                )
            })
            .flatten();
        let beats = |cand: u64, best: u64| {
            if prefer_broadcast_on_tie {
                cand <= best
            } else {
                cand < best
            }
        };
        let mut strategy = ExchangeStrategy::Repartition;
        let mut cost = repart;
        if let Some(rb) = right_bcast
            && beats(rb, cost)
        {
            strategy = ExchangeStrategy::BroadcastRight;
            cost = rb;
        }
        if let Some(lb) = left_bcast
            && if strategy == ExchangeStrategy::BroadcastRight {
                lb < cost
            } else {
                beats(lb, cost)
            }
        {
            strategy = ExchangeStrategy::BroadcastLeft;
            cost = lb;
        }
        (strategy, cost)
    }
}

/// Unified weighted scalar accumulative physical cost.
///
/// Retains the three component dimensions (`exchange_bytes`, `work_bytes`, `state_bytes`)
/// for diagnostics and additive accumulation, while ordering plans by a single bandwidth-
/// weighted scalar total ([`Self::weighted_total`]) so disk-spill penalties and large
/// compute deltas properly trade off against network traffic. Exact scalar ties break
/// deterministically by `(exchange_bytes, work_bytes, state_bytes)` to stay consistent
/// with `Eq`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct PhysicalCost {
    /// Cross-worker network Shuffle / Broadcast bytes.
    pub exchange_bytes: u64,
    /// Operator processing bytes (hash build/probe, sort, agg, scan, spill-penalized work).
    pub work_bytes: u64,
    /// Peak memory state footprint (hash table / sort buffer).
    pub state_bytes: u64,
}

impl PhysicalCost {
    pub const ZERO: Self = Self {
        exchange_bytes: 0,
        work_bytes: 0,
        state_bytes: 0,
    };

    pub const MAX: Self = Self {
        exchange_bytes: u64::MAX,
        work_bytes: u64::MAX,
        state_bytes: u64::MAX,
    };

    pub const fn new(exchange_bytes: u64, work_bytes: u64, state_bytes: u64) -> Self {
        Self {
            exchange_bytes,
            work_bytes,
            state_bytes,
        }
    }

    pub const fn movement(exchange_bytes: u64, work_bytes: u64) -> Self {
        Self {
            exchange_bytes,
            work_bytes,
            state_bytes: 0,
        }
    }

    pub const fn exchange(bytes: u64) -> Self {
        Self::movement(bytes, 0)
    }

    pub const fn broadcast(exchange_cost: u64, build_bytes: u64, workers: usize) -> Self {
        let eff_workers = if workers == 0 { 1 } else { workers };
        let cluster_build = build_bytes.saturating_mul(eff_workers as u64);
        Self {
            exchange_bytes: exchange_cost,
            work_bytes: cluster_build,
            state_bytes: cluster_build,
        }
    }

    pub const fn repartition(exchange_cost: u64, build_bytes: u64) -> Self {
        Self {
            exchange_bytes: exchange_cost,
            work_bytes: build_bytes,
            state_bytes: build_bytes,
        }
    }

    pub const fn state(state_bytes: u64) -> Self {
        Self {
            exchange_bytes: 0,
            work_bytes: 0,
            state_bytes,
        }
    }

    /// Lexicographic comparison key (`exchange_bytes`, `work_bytes`, `state_bytes`)
    /// used by local single-operator strategy selectors.
    #[inline]
    pub const fn lex_key(self) -> (u64, u64, u64) {
        (self.exchange_bytes, self.work_bytes, self.state_bytes)
    }

    /// Bandwidth-weighted scalar total cost in baseline scan-work byte units.
    #[inline]
    pub const fn weighted_total(self) -> u128 {
        (self.exchange_bytes as u128)
            .saturating_mul(PHYSICAL_EXCHANGE_WEIGHT)
            .saturating_add((self.work_bytes as u128).saturating_mul(PHYSICAL_WORK_WEIGHT))
            .saturating_add((self.state_bytes as u128).saturating_mul(PHYSICAL_STATE_WEIGHT))
    }

    /// Accumulate child or enforcer cost without overflow.
    pub const fn saturating_add(self, other: Self) -> Self {
        Self {
            exchange_bytes: self.exchange_bytes.saturating_add(other.exchange_bytes),
            work_bytes: self.work_bytes.saturating_add(other.work_bytes),
            state_bytes: self.state_bytes.saturating_add(other.state_bytes),
        }
    }

    /// Returns `true` when `self` meets or exceeds a finite `upper_bound`.
    /// `PhysicalCost::MAX` is the unbounded sentinel and never prunes a candidate,
    /// even when an operator's estimated cost saturates `u64::MAX`.
    pub fn exceeds(self, upper_bound: Self) -> bool {
        upper_bound != Self::MAX && self >= upper_bound
    }

    /// Remaining scalar budget for child subtrees given `self` already spent against `upper_bound`.
    /// Returns `None` when `self` has already reached or exceeded `upper_bound`.
    pub fn remaining_budget(self, upper_bound: Self) -> Option<Self> {
        if upper_bound == Self::MAX {
            return Some(Self::MAX);
        }
        if self >= upper_bound {
            return None;
        }
        let rem_scalar = upper_bound
            .weighted_total()
            .saturating_sub(self.weighted_total());
        // Construct the minimal tie-break cost with `weighted_total == rem_scalar + 1` so
        // every child with `child.weighted_total() <= rem_scalar` stays strictly below the
        // budget (no false prunes) while any child exceeding `rem_scalar` is pruned early.
        let ceiling = rem_scalar.saturating_add(1);
        if ceiling >= Self::MAX.weighted_total() {
            return Some(Self::MAX);
        }
        let state_bytes = ceiling.min(u64::MAX as u128) as u64;
        let rem_after_state = ceiling - state_bytes as u128;
        let work_bytes = rem_after_state.min(u64::MAX as u128) as u64;
        let rem_after_work = rem_after_state - work_bytes as u128;
        let exchange_bytes = rem_after_work
            .div_ceil(PHYSICAL_EXCHANGE_WEIGHT)
            .min(u64::MAX as u128) as u64;
        Some(Self {
            exchange_bytes,
            work_bytes,
            state_bytes,
        })
    }
}

impl PartialOrd for PhysicalCost {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for PhysicalCost {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.weighted_total()
            .cmp(&other.weighted_total())
            .then_with(|| self.exchange_bytes.cmp(&other.exchange_bytes))
            .then_with(|| self.work_bytes.cmp(&other.work_bytes))
            .then_with(|| self.state_bytes.cmp(&other.state_bytes))
    }
}

/// Format byte sizes cleanly for trace & EXPLAIN readability (`B` / `KiB` / `MiB` / `GiB`).
fn format_bytes_human(bytes: u64) -> String {
    const KIB: f64 = 1024.0;
    const MIB: f64 = 1024.0 * 1024.0;
    const GIB: f64 = 1024.0 * 1024.0 * 1024.0;
    let b = bytes as f64;
    if bytes < 1024 {
        format!("{bytes} B")
    } else if b < MIB {
        format!("{:.1} KiB", b / KIB)
    } else if b < GIB {
        format!("{:.1} MiB", b / MIB)
    } else {
        format!("{:.2} GiB", b / GIB)
    }
}

impl fmt::Display for PhysicalCost {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "cost(net={}, work={}, state={})",
            format_bytes_human(self.exchange_bytes),
            format_bytes_human(self.work_bytes),
            format_bytes_human(self.state_bytes)
        )
    }
}

/// Empirically calibrated fixed-point operator cost weights.
///
/// All operator weights are expressed in **milli-units** (`1_000 = 1.000x` of the
/// baseline scan work per byte, or `1.000x` of a wire byte for network exchange
/// dimensions) using deterministic integer arithmetic (`u128` intermediates).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct CostProfile {
    /// Baseline scan work per byte (milli-units; `1_000 = 1.00x`).
    pub scan_per_byte_milli: u32,
    /// Incremental `FilterExec` evaluation work per input byte.
    pub filter_per_byte_milli: u32,
    /// Incremental `ProjectExec` expression evaluation work per input byte.
    pub project_per_byte_milli: u32,
    /// `HashJoinExec` hash-table build work per build byte.
    pub hash_build_per_byte_milli: u32,
    /// `HashJoinExec` streaming probe work per probe byte.
    pub hash_probe_per_byte_milli: u32,
    /// `HashAggExec` input hashing and accumulation work per input byte.
    pub hash_agg_input_per_byte_milli: u32,
    /// `HashAggExec` group-table state materialization work per output state byte.
    pub hash_agg_state_per_byte_milli: u32,
    /// Full `SortExec` work per byte.
    pub sort_per_byte_milli: u32,
    /// Bounded `TopNExec` heap-maintenance work per input byte.
    pub topn_per_byte_milli: u32,
    /// `WindowExec` partition/sort/frame evaluation work per byte.
    pub window_per_byte_milli: u32,
    /// Distributed hash/single exchange wire cost multiplier per moved byte (`1_000 = 1.00x`).
    pub hash_exchange_per_byte_milli: u32,
    /// Distributed broadcast wire fan-out multiplier per `(workers - 1)` replicated byte.
    pub broadcast_wire_per_byte_milli: u32,
    /// Extra cluster-wide CPU/memory build amplification per `(workers - 1)` replicated
    /// broadcast build byte, expressed in equivalent wire-byte milli-units.
    pub broadcast_build_amp_milli: u32,
    /// Fixed per-extra-worker stage framing and RPC coordination floor (equivalent bytes).
    pub exchange_fixed_overhead_bytes_per_worker: u64,
    /// Work multiplier applied when an operator's estimated state exceeds the worker
    /// memory budget and is expected to spill to disk.
    pub spill_state_penalty_milli: u32,
}

impl Default for CostProfile {
    fn default() -> Self {
        let exchange = ExchangeWeights::default();
        Self {
            scan_per_byte_milli: 1_000,
            filter_per_byte_milli: 200,
            project_per_byte_milli: 200,
            hash_build_per_byte_milli: 8_000,
            hash_probe_per_byte_milli: 400,
            hash_agg_input_per_byte_milli: 700,
            hash_agg_state_per_byte_milli: 12_000,
            sort_per_byte_milli: 13_000,
            topn_per_byte_milli: 1_250,
            window_per_byte_milli: 24_000,
            hash_exchange_per_byte_milli: exchange.hash_milli,
            broadcast_wire_per_byte_milli: exchange.wire_milli,
            broadcast_build_amp_milli: exchange.build_amp_milli,
            exchange_fixed_overhead_bytes_per_worker: exchange.overhead_per_worker,
            spill_state_penalty_milli: 3_500,
        }
    }
}

impl CostProfile {
    /// Streaming lookup work per probe row in the local orientation heuristic.
    pub const PROBE_ROW_BYTES: f64 = 16.0;

    /// Multiply `bytes` by a fixed-point milli-unit weight (`weight_milli / 1_000`) without
    /// overflow, preserving non-zero work for non-zero inputs with non-zero weight.
    #[inline]
    pub const fn scale_milli(bytes: u64, weight_milli: u32) -> u64 {
        scale_milli(bytes, weight_milli)
    }

    /// Express this calibrated cost profile in the relative units of [`ReductionWeights`].
    pub fn reduction_weights(&self) -> ReductionWeights {
        let relative = |milli: u32| f64::from(milli) / COST_SCALE_MILLI as f64;
        let state = relative(self.hash_agg_state_per_byte_milli);
        let retained = PHYSICAL_STATE_WEIGHT as f64;
        ReductionWeights {
            scan: relative(self.scan_per_byte_milli),
            probe: relative(self.hash_probe_per_byte_milli),
            group_input: relative(self.hash_agg_input_per_byte_milli),
            group_state: state + retained,
            compact_group_state: state / 4.0 + retained,
            spill: relative(self.spill_state_penalty_milli),
        }
    }

    /// Local hash-join orientation score combining build table footprint and per-row probe work.
    #[inline]
    pub fn local_join_orientation_cost(build_bytes: u64, build_rows: f64, probe_rows: f64) -> f64 {
        build_bytes as f64
            + build_rows * HASH_ENTRY_OVERHEAD_BYTES as f64
            + probe_rows * Self::PROBE_ROW_BYTES
    }

    pub fn exchange_weights(&self) -> ExchangeWeights {
        ExchangeWeights {
            hash_milli: self.hash_exchange_per_byte_milli,
            wire_milli: self.broadcast_wire_per_byte_milli,
            build_amp_milli: self.broadcast_build_amp_milli,
            overhead_per_worker: self.exchange_fixed_overhead_bytes_per_worker,
        }
    }

    #[inline]
    fn maybe_spill_work(&self, work: u64, state_bytes: u64, memory_limit: Option<usize>) -> u64 {
        if let Some(limit) = memory_limit
            && state_bytes > (limit as u64) / 2
        {
            Self::scale_milli(work, self.spill_state_penalty_milli)
        } else {
            work
        }
    }

    /// Cost of scanning `bytes` from a table or leaf source.
    pub const fn scan_cost(&self, bytes: u64) -> PhysicalCost {
        PhysicalCost::new(0, Self::scale_milli(bytes, self.scan_per_byte_milli), 0)
    }

    /// Incremental CPU cost of evaluating a `FilterExec` over `bytes`.
    pub const fn filter_cost(&self, bytes: u64) -> PhysicalCost {
        PhysicalCost::new(0, Self::scale_milli(bytes, self.filter_per_byte_milli), 0)
    }

    /// Incremental CPU cost of evaluating a `ProjectExec` over `bytes`.
    pub const fn project_cost(&self, bytes: u64) -> PhysicalCost {
        PhysicalCost::new(0, Self::scale_milli(bytes, self.project_per_byte_milli), 0)
    }

    /// Effective distributed network cost of hash-repartitioning `hash_bytes` across `workers`.
    pub fn repartition_net(&self, hash_bytes: u64, threshold: u64, workers: usize) -> u64 {
        self.exchange_weights()
            .repartition(hash_bytes, threshold, workers)
    }

    /// Effective distributed network + N-copy build amplification cost of broadcasting `build`
    /// across `workers`. Returns `None` when broadcast violates the threshold/ratio policy.
    pub fn broadcast_net(
        &self,
        build: u64,
        probe: u64,
        hash: Option<u64>,
        threshold: u64,
        workers: usize,
    ) -> Option<u64> {
        self.exchange_weights()
            .broadcast_net(build, probe, hash, threshold, workers)
    }

    /// Network-only exchange cost for a single-stream gather or hash shuffle.
    pub const fn exchange_cost(&self, bytes: u64) -> PhysicalCost {
        PhysicalCost::exchange(Self::scale_milli(bytes, self.hash_exchange_per_byte_milli))
    }

    /// Cost of a hash-repartitioned (or local co-partitioned) hash/ASOF join operator.
    pub fn hash_join_repartition_cost(
        &self,
        exchange_net: u64,
        build_bytes: u64,
        probe_bytes: u64,
        memory_limit: Option<usize>,
    ) -> PhysicalCost {
        self.hash_join_cost(
            exchange_net,
            build_bytes,
            build_bytes,
            probe_bytes,
            memory_limit,
        )
    }

    fn hash_join_cost(
        &self,
        exchange_net: u64,
        cluster_build: u64,
        worker_build: u64,
        probe_bytes: u64,
        memory_limit: Option<usize>,
    ) -> PhysicalCost {
        let work = Self::scale_milli(cluster_build, self.hash_build_per_byte_milli).saturating_add(
            Self::scale_milli(probe_bytes, self.hash_probe_per_byte_milli),
        );
        let work = self.maybe_spill_work(work, worker_build, memory_limit);
        PhysicalCost::new(exchange_net, work, cluster_build)
    }

    /// Cost of a broadcast hash/ASOF join operator (replicated build table on every worker).
    ///
    /// Cache-resident builds (`<= 4 MiB`) build in parallel inside each worker's L2/L3 cache,
    /// where `broadcast_net` already prices `(workers - 1)` replication overhead via
    /// `broadcast_build_amp_milli`. Larger builds that spill out of cache into DRAM (`4..=8 MiB`
    /// smooth ramp to full `workers` scaling at `>= 8 MiB`) incur full per-worker DRAM build
    /// bandwidth and cluster memory footprint (`work` and `state` scale up to `workers`), keeping
    /// small dimension/filtered builds as Broadcast while preventing large unfiltered tables
    /// from replicating across all workers.
    pub fn hash_join_broadcast_cost(
        &self,
        exchange_net: u64,
        build_bytes: u64,
        probe_bytes: u64,
        workers: usize,
        memory_limit: Option<usize>,
    ) -> PhysicalCost {
        const CACHE_RESIDENT_BYTES: u64 = 4 * 1024 * 1024;
        const DRAM_FULL_AMP_BYTES: u64 = 8 * 1024 * 1024;
        let eff_workers = workers.max(1) as u64;
        let extra_workers = eff_workers - 1;
        let ramp_span = DRAM_FULL_AMP_BYTES - CACHE_RESIDENT_BYTES;
        let dram_num = build_bytes
            .saturating_sub(CACHE_RESIDENT_BYTES)
            .min(ramp_span);
        let extra_bytes = ((build_bytes as u128)
            .saturating_mul(extra_workers as u128)
            .saturating_mul(dram_num as u128)
            / (ramp_span as u128))
            .min(u64::MAX as u128) as u64;
        let scaled_build = build_bytes.saturating_add(extra_bytes);
        self.hash_join_cost(
            exchange_net,
            scaled_build,
            build_bytes,
            probe_bytes,
            memory_limit,
        )
    }

    /// Cost of a single-stage or two-stage `HashAggExec` operator.
    pub fn hash_agg_cost(
        &self,
        exchange_net: u64,
        input_bytes: u64,
        state_bytes: u64,
        memory_limit: Option<usize>,
    ) -> PhysicalCost {
        let work =
            Self::scale_milli(input_bytes, self.hash_agg_input_per_byte_milli).saturating_add(
                Self::scale_milli(state_bytes, self.hash_agg_state_per_byte_milli),
            );
        let work = self.maybe_spill_work(work, state_bytes, memory_limit);
        PhysicalCost::new(exchange_net, work, state_bytes)
    }

    /// Cost of a full `SortExec` over `bytes`.
    pub fn sort_cost(&self, bytes: u64, memory_limit: Option<usize>) -> PhysicalCost {
        let work = Self::scale_milli(bytes, self.sort_per_byte_milli);
        let work = self.maybe_spill_work(work, bytes, memory_limit);
        PhysicalCost::new(0, work, bytes)
    }

    /// Cost of a bounded `TopNExec` scanning `input_bytes` while retaining `state_bytes`.
    pub fn topn_cost(
        &self,
        input_bytes: u64,
        state_bytes: u64,
        memory_limit: Option<usize>,
    ) -> PhysicalCost {
        let work = Self::scale_milli(input_bytes, self.topn_per_byte_milli);
        let work = self.maybe_spill_work(work, state_bytes, memory_limit);
        PhysicalCost::new(0, work, state_bytes)
    }

    /// Cost of a `WindowExec` over `bytes`.
    pub fn window_cost(&self, bytes: u64, memory_limit: Option<usize>) -> PhysicalCost {
        let work = Self::scale_milli(bytes, self.window_per_byte_milli);
        let work = self.maybe_spill_work(work, bytes, memory_limit);
        PhysicalCost::new(0, work, bytes)
    }
}

/// Cache-resident row-work model for logical join enumeration.
pub fn join_step_work(probe: f64, build: f64, pairs: f64) -> f64 {
    const BUILD_PROBE_UNITS: f64 = 2.75;
    probe + BUILD_PROBE_UNITS * build + pairs
}

/// Hash join work in units of one cache-resident probe. Widths are decoded
/// bytes from `Schema::nominal_row_bytes` (including 24 for Utf8, 32 for Variant).
#[derive(Clone, Copy, Debug)]
pub struct JoinCostModel {
    pub llc_bytes: usize,
    pub entry_overhead: usize,
    pub copy_per_byte: f64,
    pub network_per_byte: f64,
    pub miss_penalty: f64,
}

impl Default for JoinCostModel {
    fn default() -> Self {
        Self {
            llc_bytes: 32 * 1024 * 1024,
            entry_overhead: HASH_ENTRY_OVERHEAD_BYTES,
            // Budget one probe unit per cache line copied and up to five per random lookup.
            copy_per_byte: 1. / 64.,
            // Network shuffle across workers (serialize + transport + deserialize) is ~8x
            // heavier per byte than local RAM copy.
            network_per_byte: 1. / 8.,
            miss_penalty: 4.,
        }
    }
}

impl JoinCostModel {
    /// Converts distributed network exchange bytes into the same cache-line probe units
    /// used by [`Self::estimate_hash_join_cost`].
    #[inline]
    pub fn exchange_work(self, exchange_bytes: u64) -> f64 {
        if exchange_bytes == 0 {
            return 0.;
        }
        let network_per_byte = clamp_non_negative(self.network_per_byte);
        if network_per_byte == 0. {
            0.
        } else {
            network_per_byte * exchange_bytes as f64
        }
    }

    /// Price an equijoin step in unified cache-resident probe units, including real build-side
    /// memory footprint, output materialization bytes, and optional distributed exchange traffic.
    pub fn estimate_step_cost(
        self,
        probe_rows: f64,
        build_rows: f64,
        build_row_bytes: usize,
        output_rows: f64,
        output_row_bytes: usize,
        exchange_bytes: u64,
    ) -> f64 {
        self.estimate_hash_join_cost(
            build_rows,
            build_row_bytes,
            probe_rows,
            output_rows,
            output_row_bytes,
        ) + self.exchange_work(exchange_bytes)
    }

    /// Price an equijoin. Probe payload is streamed and charged only when emitted.
    pub fn estimate_hash_join_cost(
        self,
        build_rows: f64,
        build_row_bytes: usize,
        probe_rows: f64,
        output_rows: f64,
        output_row_bytes: usize,
    ) -> f64 {
        let build_rows = clamp_non_negative(build_rows);
        let probe_rows = clamp_non_negative(probe_rows);
        let output_rows = clamp_non_negative(output_rows);
        let output_bytes = if output_rows == 0. || output_row_bytes == 0 {
            0.
        } else {
            output_rows * output_row_bytes as f64
        };
        join_step_work(probe_rows, build_rows, output_rows)
            + self.memory_work(build_rows, build_row_bytes, probe_rows, output_bytes)
    }

    /// Memory-bandwidth and cache-miss component of one hash-join step.
    pub fn memory_work(
        self,
        build_rows: f64,
        build_row_bytes: usize,
        probe_rows: f64,
        output_bytes: f64,
    ) -> f64 {
        let build_rows = clamp_non_negative(build_rows);
        let probe_rows = clamp_non_negative(probe_rows);
        let output_bytes = clamp_non_negative(output_bytes);
        let copy_per_byte = clamp_non_negative(self.copy_per_byte);
        let miss_penalty = clamp_non_negative(self.miss_penalty);
        let payload = if build_rows == 0. || build_row_bytes == 0 {
            0.
        } else {
            build_rows * build_row_bytes as f64
        };
        let entry_bytes = if build_rows == 0. || self.entry_overhead == 0 {
            0.
        } else {
            build_rows * self.entry_overhead as f64
        };
        let footprint = payload + entry_bytes;
        let cache = self.llc_bytes.max(1) as f64;
        // Guard against `Inf / Inf = NaN` when an extreme cardinality estimate overflows `f64`.
        let miss = if footprint <= cache {
            0.
        } else if (footprint + cache).is_finite() {
            (footprint - cache) / (footprint + cache)
        } else {
            1.
        };
        let copy_work = if copy_per_byte == 0. || (payload == 0. && output_bytes == 0.) {
            0.
        } else {
            copy_per_byte * (payload + output_bytes)
        };
        // Inserting a build row is the same random access as looking one up,
        // so a table larger than the cache is not free to fill.
        let accesses = probe_rows + build_rows;
        let miss_work = if miss_penalty == 0. || accesses == 0. || miss == 0. {
            0.
        } else {
            miss_penalty * accesses * miss
        };
        copy_work + miss_work
    }
}

#[inline]
fn clamp_non_negative(value: f64) -> f64 {
    if value.is_nan() || value <= 0. {
        0.
    } else {
        value
    }
}
