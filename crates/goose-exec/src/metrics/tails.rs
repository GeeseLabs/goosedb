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

//! Bounded task and bucket distributions on the coordinator's clock.

use std::collections::BTreeMap;

pub use super::tails_critical_path::CriticalPath;
pub use super::tails_critical_path::StageWindow;

pub(crate) const MAX_STAGES: usize = 64;
pub(crate) const KEEP: usize = 5;
pub(crate) const DETAIL: usize = 24;
const EXACT: usize = 32;

/// First 32 values are exact. Then 8 bins per power of two bound the
/// reported quantile from above by at most 12.5% (integers below 16 exact).
#[derive(Debug, Clone, Default)]
pub struct Distribution {
    small: Vec<u64>,
    bins: Option<Box<[u64; 512]>>,
    pub n: u64,
    pub max: u64,
    pub(super) sum: u128,
}
impl Distribution {
    fn bin(x: u64) -> usize {
        if x < 16 {
            return x as usize;
        }
        let shift = x.ilog2() - 3;
        8 * (shift as usize + 1) + ((x >> shift) as usize - 8)
    }
    fn upper(i: usize) -> u64 {
        if i < 16 {
            return i as u64;
        }
        let shift = i / 8 - 1;
        (((9 + i as u128 % 8) << shift) - 1).min(u128::from(u64::MAX)) as u64
    }
    pub(crate) fn add(&mut self, x: u64) {
        self.n += 1;
        self.max = self.max.max(x);
        self.sum += u128::from(x);
        if let Some(bins) = &mut self.bins {
            bins[Self::bin(x)] += 1;
        } else if self.small.len() < EXACT {
            self.small.push(x);
        } else {
            let mut bins = Box::new([0; 512]);
            for old in self.small.drain(..) {
                bins[Self::bin(old)] += 1;
            }
            bins[Self::bin(x)] += 1;
            self.bins = Some(bins);
        }
    }
    pub fn quantile(&self, percent: u64) -> Option<u64> {
        if self.n == 0 {
            return None;
        }
        let rank = (self.n * percent).div_ceil(100).max(1);
        if let Some(bins) = &self.bins {
            let mut seen = 0;
            for (i, n) in bins.iter().enumerate() {
                seen += n;
                if seen >= rank {
                    return Some(Self::upper(i).min(self.max));
                }
            }
            unreachable!("histogram counts match its population")
        }
        let mut values = self.small.clone();
        values.sort_unstable();
        Some(values[rank as usize - 1])
    }
    pub fn max_mean(&self) -> Option<f64> {
        self.mean().filter(|n| *n > 0.).map(|n| self.max as f64 / n)
    }
    pub fn approximate(&self) -> bool {
        self.bins.is_some()
    }
    pub fn mean(&self) -> Option<f64> {
        (self.n > 0).then_some(self.sum as f64 / self.n as f64)
    }
}

/// An absent or inconsistent worker sample leaves the entire dispatch unobserved.
///
/// The returned `RestBreakdown` fields sum strictly to `parts[4]` (`rest`).
pub(crate) fn partition(
    wall: u64,
    path: Option<goose_ir::task_path::Sample>,
) -> ([u64; 6], goose_ir::task_path::RestBreakdown) {
    let Some(path) = path else {
        return (
            [0, 0, 0, 0, wall, 0],
            goose_ir::task_path::RestBreakdown {
                residual_ns: wall,
                ..Default::default()
            },
        );
    };
    let [cpu, input, credit, spill] = path.phases;
    let tail = path.driver_tail_ns;
    let Some(rest) = [cpu, input, credit, spill, tail]
        .into_iter()
        .try_fold(0u64, u64::checked_add)
        .and_then(|sum| wall.checked_sub(sum))
    else {
        return (
            [0, 0, 0, 0, wall, 0],
            goose_ir::task_path::RestBreakdown {
                residual_ns: wall,
                ..Default::default()
            },
        );
    };
    let mut rem = rest;
    let mut take = |v: u64| {
        let clamped = v.min(rem);
        rem -= clamped;
        clamped
    };
    let rpc_overhead = wall.saturating_sub(path.worker_wall_ns);
    let breakdown = goose_ir::task_path::RestBreakdown {
        rpc_overhead_ns: take(rpc_overhead),
        stage_setup_ns: take(path.breakdown.stage_setup_ns),
        scan_io_ns: take(path.breakdown.scan_io_ns),
        pool_queue_wait_ns: take(path.breakdown.pool_queue_wait_ns),
        os_off_cpu_ns: take(path.breakdown.os_off_cpu_ns),
        exchange_finish_ns: take(path.breakdown.exchange_finish_ns),
        residual_ns: rem,
    };
    ([cpu, input, credit, spill, rest, tail], breakdown)
}

#[derive(Clone, Debug)]
pub struct Attempt {
    pub id: Option<u64>,
    pub replay: bool,
    pub shard: usize,
    pub worker: String,
    pub start_ns: u64,
    pub end_ns: u64,
    pub input_rows: Option<u64>,
    pub success: bool,
    pub parts: [u64; 6],
    pub rest_breakdown: goose_ir::task_path::RestBreakdown,
    pub first_frame_ns: Option<u64>,
    pub skew: Option<goose_ir::task_path::DriverSkew>,
}
impl Attempt {
    pub fn wall(&self) -> u64 {
        self.end_ns - self.start_ns
    }
}

#[derive(Debug, Default, Clone)]
pub struct TaskStage {
    pub window: StageWindow,
    pub exchange: Option<u64>,
    pub is_root: bool,
    pub elapsed: Distribution,
    pub inputs: Distribution,
    pub parts: [Distribution; 6],
    pub rest_breakdown: [Distribution; 7],
    pub first_frame: Distribution,
    pub slowest: Vec<Attempt>,
    pub detail: Vec<Attempt>,
    pub failures: u64,
    pub replays: u64,
    pub detail_limited: bool,
}
impl TaskStage {
    pub fn max_p50(&self) -> Option<f64> {
        self.elapsed
            .quantile(50)
            .filter(|n| *n > 0)
            .map(|p| self.elapsed.max as f64 / p as f64)
    }
    pub fn long_tail(&self) -> bool {
        self.elapsed
            .quantile(50)
            .is_some_and(|p| u128::from(self.elapsed.max) * 2 > u128::from(p) * 3)
    }
    pub fn unobserved_fraction(&self) -> Option<f64> {
        (self.elapsed.sum > 0).then(|| self.parts[4].sum as f64 / self.elapsed.sum as f64)
    }
    pub fn evidence(&self) -> &'static str {
        if !self.long_tail() {
            return "No confirmed long tail";
        }
        let slow = &self.slowest[0];
        if !slow.success || slow.replay {
            return "Failed or replayed fragment";
        }
        if self.inputs.n >= 2
            && slow
                .input_rows
                .zip(self.inputs.quantile(50))
                .is_some_and(|(n, p)| u128::from(n) * 2 > u128::from(p) * 3)
        {
            return "Slowest fragment processed more input rows";
        }
        if u128::from(slow.parts[4]) * 10 > u128::from(slow.wall()) {
            return "Insufficient serial-path coverage to assign a cause";
        }
        if u128::from(slow.parts[5]) * 2 > u128::from(slow.wall()) {
            return "Waiting for the last driver dominates the slowest fragment";
        }
        let labels = [
            "Execution CPU dominates the slowest fragment",
            "Upstream wait dominates the slowest fragment",
            "Credit wait dominates the slowest fragment",
            "Spill I/O dominates the slowest fragment",
        ];
        slow.parts[..4]
            .iter()
            .position(|&ns| u128::from(ns) * 2 > u128::from(slow.wall()))
            .map_or("No dominant measured phase", |i| labels[i])
    }
    pub(crate) fn record(&mut self, attempt: Attempt, detail: bool) {
        self.window.record(&attempt);
        self.elapsed.add(attempt.wall());
        self.failures += u64::from(!attempt.success);
        self.replays += u64::from(attempt.replay);
        if let Some(rows) = attempt.input_rows {
            self.inputs.add(rows);
        }
        for (dist, value) in self.parts.iter_mut().zip(attempt.parts) {
            dist.add(value);
        }
        for (dist, value) in self
            .rest_breakdown
            .iter_mut()
            .zip(attempt.rest_breakdown.as_array())
        {
            dist.add(value);
        }
        if let Some(ttff) = attempt.first_frame_ns {
            self.first_frame.add(ttff);
        }
        if detail {
            if self.detail.len() < DETAIL {
                self.detail.push(attempt.clone());
            } else {
                self.detail_limited = true;
            }
        }
        if self.slowest.len() < KEEP
            || self
                .slowest
                .last()
                .is_some_and(|v| v.wall() < attempt.wall())
        {
            self.slowest.push(attempt);
            self.slowest
                .sort_by_key(|v| (std::cmp::Reverse(v.wall()), v.shard, v.start_ns));
            self.slowest.truncate(KEEP);
        }
    }
}

#[derive(Debug, Default, Clone)]
pub struct BucketSummary {
    pub rows: Distribution,
    pub bytes: Distribution,
    pub largest_bytes: Vec<(usize, u64, u64)>,
}
impl BucketSummary {
    pub(crate) fn new(rows: &[u64], bytes: &[u64]) -> Self {
        let mut s = Self::default();
        for (id, (&r, &b)) in rows.iter().zip(bytes).enumerate() {
            s.rows.add(r);
            s.bytes.add(b);
            let entry = (id, r, b);
            let top = &mut s.largest_bytes;
            if top.len() < KEEP || top.last().is_some_and(|last| b > last.2) {
                top.push(entry);
                top.sort_by_key(|e| (std::cmp::Reverse(e.2), e.0));
                top.truncate(KEEP);
            }
        }
        s
    }
}

#[derive(Default, Debug, Clone)]
pub struct TaskTails {
    pub stages: BTreeMap<u64, TaskStage>,
    pub buckets: BTreeMap<u64, BucketSummary>,
    /// Executed exchange -> scheduler prerequisites, including filter-only dependencies.
    pub dependencies: BTreeMap<u64, Vec<u64>>,
    /// Reserved producer -> consumer stage IDs. Failed reservations run serially.
    pub pipelines: BTreeMap<u64, u64>,
    pub truncated: bool,
}
