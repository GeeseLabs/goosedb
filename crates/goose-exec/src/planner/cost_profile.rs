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

//! Empirically calibrated fixed-point operator cost weights ([`CostProfile`]).
//!
//! All operator weights are expressed in **milli-units** (`1_000 = 1.000x` of the
//! baseline scan work per byte, or `1.000x` of a wire byte for network exchange
//! dimensions) using deterministic integer arithmetic (`u128` intermediates).
//!
//! Default values were fitted against `--release` microbenchmarks of GooseDB's
//! native execution operators (`planner::cost_profile_tests::calibrate_cost_profile`):
//! - `MorselScanExec` (baseline): `262.7 us/MiB` -> `1_000` milli (`1.00x`)
//! - `FilterExec` / `ProjectExec` incremental: `49.6 us/MiB` -> `200` milli (`0.20x`)
//! - `HashJoinExec` probe vs build: `~0.40x` probe, `3882.9 us/MiB` build (damped for multi-driver
//!   parallel build to `8_000` milli = `8.00x`)
//! - `HashAggExec` low-NDV input (`179.4 us/MiB`) vs high-NDV state (`6445.7 us/MiB`): `700` milli
//!   (`0.70x`) input, `12_000` milli (`12.00x`) state
//! - `TopNExec(100)` (`325.7 us/MiB`) vs full `SortExec` (`3416.9 us/MiB`): `1_250` milli (`1.25x`)
//!   vs `13_000` milli (`13.00x`)
//! - `WindowExec` (`6493.9 us/MiB`): `24_000` milli (`24.00x`)
//! - Distributed exchange framing floor (`366 us/worker`): `65_536` bytes/worker (`64 KiB`)
//! - Broadcast extra-worker build amplification (`3883 / 8 cores` vs 10 Gbps wire): `500` milli
//!   (`0.50x`)
//! - Disk spill slowdown (`Sort` `2.74x`, `HashAgg` `4.22x` at 4 MiB pool): `3_500` milli (`3.50x`)

use super::prop_model::PhysicalCost;

/// Fixed-point denominator for [`CostProfile`] weights (`1_000 = 1.000x`).
pub const COST_SCALE_MILLI: u64 = 1_000;

/// Unified scalar cost weight converting wire exchange bytes to baseline scan-work units.
///
/// Derived from the empirical calibration above (~800 us/MiB for 10 Gbps wire + IPC
/// encode/decode vs `262.7 / 8 ≈ 33 us/MiB` for 8-core local scan throughput => `~24x`),
/// while staying finite so disk-spill penalties (`spill_state_penalty_milli`) and large
/// compute differences can still outweigh small exchanges.
pub const PHYSICAL_EXCHANGE_WEIGHT: u128 = 24;
/// Unified scalar cost weight for operator work bytes (baseline scan-equivalent units).
pub const PHYSICAL_WORK_WEIGHT: u128 = 1;
/// Unified scalar cost weight for retained operator state bytes (memory pressure tie-breaker).
pub const PHYSICAL_STATE_WEIGHT: u128 = 1;

/// Empirically calibrated physical cost model weights.
///
/// Exposed on [`crate::ExecutionConfig::cost_profile`] so workloads, benchmarks, or
/// hardware-specific deployments can override defaults without modifying planner code.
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
            hash_exchange_per_byte_milli: 1_000,
            broadcast_wire_per_byte_milli: 1_000,
            broadcast_build_amp_milli: 500,
            exchange_fixed_overhead_bytes_per_worker: 64 * 1024,
            spill_state_penalty_milli: 3_500,
        }
    }
}

impl CostProfile {
    /// Multiply `bytes` by a fixed-point milli-unit weight (`weight_milli / 1_000`) without
    /// overflow, preserving non-zero work for non-zero inputs with non-zero weight.
    #[inline]
    pub const fn scale_milli(bytes: u64, weight_milli: u32) -> u64 {
        if bytes == 0 || weight_milli == 0 {
            return 0;
        }
        let scaled =
            ((bytes as u128).saturating_mul(weight_milli as u128)) / (COST_SCALE_MILLI as u128);
        if scaled == 0 {
            1
        } else if scaled > u64::MAX as u128 {
            u64::MAX
        } else {
            scaled as u64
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
        if hash_bytes == 0 || workers <= 1 {
            return Self::scale_milli(hash_bytes, self.hash_exchange_per_byte_milli);
        }
        let per_worker = (threshold / 256).min(self.exchange_fixed_overhead_bytes_per_worker);
        let overhead = per_worker
            .saturating_mul(workers.saturating_sub(1) as u64)
            .min(threshold);
        Self::scale_milli(hash_bytes, self.hash_exchange_per_byte_milli).saturating_add(overhead)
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
        let extra_workers = workers.saturating_sub(1) as u64;
        let wire = Self::scale_milli(
            build.saturating_mul(extra_workers),
            self.broadcast_wire_per_byte_milli,
        );
        let amp = Self::scale_milli(
            build.saturating_mul(extra_workers),
            self.broadcast_build_amp_milli,
        );
        let cost = wire.saturating_add(amp);
        let allowed =
            build <= threshold && (build <= threshold / 8 || probe >= build.saturating_mul(2));
        let eligible_tie =
            hash != Some(cost) || (cost > 0 && build <= (threshold / 64).min(256 * 1024));
        (allowed && eligible_tie).then_some(cost)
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
        let work = Self::scale_milli(build_bytes, self.hash_build_per_byte_milli).saturating_add(
            Self::scale_milli(probe_bytes, self.hash_probe_per_byte_milli),
        );
        let work = self.maybe_spill_work(work, build_bytes, memory_limit);
        PhysicalCost::new(exchange_net, work, build_bytes)
    }

    /// Cost of a broadcast hash/ASOF join operator (replicated build table on every worker).
    ///
    /// Cache-resident builds (`<= 4 MiB`) build in parallel inside each worker's L2/L3 cache,
    /// where `broadcast_net` already prices `(workers - 1)` replication overhead via
    /// `broadcast_build_amp_milli`. Larger builds that spill out of cache into DRAM (`4..=8 MiB`
    /// smooth ramp to full `workers` scaling at `>= 8 MiB`) incur full per-worker DRAM build
    /// bandwidth and cluster memory footprint (`work` and `state` scale up to `workers`), keeping
    /// small dimension/filtered builds as Broadcast while preventing large unfiltered tables
    /// (such as 1.5M-row `orders`) from replicating across all workers.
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
        let work = Self::scale_milli(scaled_build, self.hash_build_per_byte_milli).saturating_add(
            Self::scale_milli(probe_bytes, self.hash_probe_per_byte_milli),
        );
        let work = self.maybe_spill_work(work, build_bytes, memory_limit);
        PhysicalCost::new(exchange_net, work, scaled_build)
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
