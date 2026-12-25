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

//! Bounded task and bucket distributions and observed dispatch DAG critical-path replay on the
//! coordinator's clock.

use std::collections::BTreeMap;

pub(crate) const MAX_STAGES: usize = 64;
pub(crate) const KEEP: usize = 5;
pub(crate) const DETAIL: usize = 24;
const EXACT: usize = 32;

const PHASES: [&str; 6] = [
    "upstream_wait",
    "credit_wait",
    "spill_io",
    "driver_tail",
    "scan_io",
    "pool_queue_wait",
];

#[derive(Debug, Clone)]
enum DistStorage {
    Exact(Vec<u64>),
    Binned(Box<[u64; 512]>),
}

impl Default for DistStorage {
    fn default() -> Self {
        Self::Exact(Vec::new())
    }
}

/// First 32 values are exact. Then 8 bins per power of two bound the
/// reported quantile from above by at most 12.5% (integers below 16 exact).
#[derive(Debug, Clone, Default)]
pub struct Distribution {
    storage: DistStorage,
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
        match &mut self.storage {
            DistStorage::Binned(bins) => bins[Self::bin(x)] += 1,
            DistStorage::Exact(small) if small.len() < EXACT => small.push(x),
            DistStorage::Exact(small) => {
                let mut bins = Box::new([0; 512]);
                for old in small.drain(..) {
                    bins[Self::bin(old)] += 1;
                }
                bins[Self::bin(x)] += 1;
                self.storage = DistStorage::Binned(bins);
            }
        }
    }

    pub fn quantile(&self, percent: u64) -> Option<u64> {
        if self.n == 0 {
            return None;
        }
        let rank = (self.n * percent).div_ceil(100).max(1);
        match &self.storage {
            DistStorage::Binned(bins) => {
                let mut seen = 0;
                for (i, n) in bins.iter().enumerate() {
                    seen += n;
                    if seen >= rank {
                        return Some(Self::upper(i).min(self.max));
                    }
                }
                unreachable!("histogram counts match its population")
            }
            DistStorage::Exact(small) => {
                let mut values = small.clone();
                values.sort_unstable();
                Some(values[rank as usize - 1])
            }
        }
    }

    pub fn max_mean(&self) -> Option<f64> {
        self.mean().filter(|n| *n > 0.).map(|n| self.max as f64 / n)
    }

    pub fn approximate(&self) -> bool {
        matches!(self.storage, DistStorage::Binned(_))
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

/// A maximum over *all* replies, independent of the bounded slowest-attempt sample.
#[derive(Clone, Debug, Default)]
pub struct StageWindow {
    first: Option<u64>,
    last_start: u64,
    end: u64,
    without_phase: [u64; PHASES.len()],
}

impl StageWindow {
    pub fn record(&mut self, a: &Attempt) {
        self.first = Some(self.first.map_or(a.start_ns, |n| n.min(a.start_ns)));
        self.last_start = self.last_start.max(a.start_ns);
        self.end = self.end.max(a.end_ns);
        let waits = [
            a.parts[1],
            a.parts[2],
            a.parts[3],
            a.parts[5],
            a.rest_breakdown.scan_io_ns,
            a.rest_breakdown.pool_queue_wait_ns,
        ];
        for (end, wait) in self.without_phase.iter_mut().zip(waits) {
            *end = (*end).max(a.end_ns - wait);
        }
    }
}

/// Stages in a reserved streaming pair share a single interval. A consumer
/// can start first and the producer can be the last to finish.
#[derive(Debug, Default)]
pub struct DispatchGroup {
    pub stages: Vec<u64>,
    pub predecessors: Vec<u64>,
    pub start_ns: u64,
    pub end_ns: u64,
    pub gap_ns: u64,
    pub half_span_savings_ns: u64,
    phase_ends: [u64; PHASES.len()],
    balanced_end: u64,
    parents: Vec<usize>,
}

#[derive(Debug)]
pub struct CriticalPath {
    pub span_ns: u64,
    /// Consumer stage IDs in dependency order. Ties select one observed path.
    pub path: Vec<u64>,
    pub groups: BTreeMap<u64, DispatchGroup>,
    pub savings_ns: BTreeMap<&'static str, u64>,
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

impl TaskTails {
    /// The root is launched after the scheduler drains every outstanding
    /// exchange. Its live producer, if any, runs inside that final group.
    fn dispatch_groups(&self) -> Result<(u64, BTreeMap<u64, DispatchGroup>), &'static str> {
        if self.truncated || self.stages.len() > MAX_STAGES {
            return Err("Stage capture incomplete");
        }
        for (producer, consumer) in &self.pipelines {
            if !self.stages.contains_key(producer)
                || !self.stages.contains_key(consumer)
                || self.pipelines.contains_key(consumer)
            {
                return Err("Incomplete or nested streaming pair");
            }
        }
        let mut groups = BTreeMap::new();
        let mut owners = BTreeMap::new();
        let mut root = None;
        for (&id, stage) in &self.stages {
            if stage.failures != 0 || stage.replays != 0 {
                return Err("Failed or replayed fragments");
            }
            let key = self.pipelines.get(&id).copied().unwrap_or(id);
            let w = &stage.window;
            let start = w
                .first
                .filter(|_| stage.elapsed.n > 0)
                .ok_or("Missing fragment timing")?;
            let g = groups.entry(key).or_insert_with(|| DispatchGroup {
                start_ns: start,
                ..Default::default()
            });
            g.stages.push(id);
            g.start_ns = g.start_ns.min(start);
            g.end_ns = g.end_ns.max(w.end);
            for (end, stage_end) in g.phase_ends.iter_mut().zip(w.without_phase) {
                *end = (*end).max(stage_end);
            }
            // Equalize durations within each stage, keeping dispatch skew.
            // A late start can make equal durations slower, so retain the
            // observed schedule whenever equalization would hurt.
            let mean = stage.elapsed.sum.div_ceil(u128::from(stage.elapsed.n)) as u64;
            g.balanced_end = g
                .balanced_end
                .max(w.last_start.saturating_add(mean).min(w.end));
            match stage.exchange {
                Some(e) if owners.insert(e, key).is_none() => {}
                None if stage.is_root && root.replace(key).is_none() => {}
                _ => return Err("Ambiguous stage identity"),
            }
        }
        let root = root.ok_or("Missing root stage")?;
        if owners.len() != self.dependencies.len() {
            return Err("Incomplete exchange dependencies");
        }
        for (&exchange, inputs) in &self.dependencies {
            let key = *owners.get(&exchange).ok_or("Missing exchange stage")?;
            let g = groups.get_mut(&key).unwrap();
            for input in inputs {
                if *input == exchange {
                    return Err("Cyclic exchange dependencies");
                }
                let parent = *owners.get(input).ok_or("Missing predecessor stage")?;
                if parent != key {
                    g.predecessors.push(parent);
                }
            }
        }
        let all = groups.keys().copied().filter(|&id| id != root).collect();
        groups.get_mut(&root).unwrap().predecessors = all;
        Ok((root, groups))
    }

    /// Replay a complete schedule from the first dispatch to the final reply.
    pub fn critical_path(&self) -> Result<CriticalPath, &'static str> {
        let (root, mut groups) = self.dispatch_groups()?;
        let origin = groups.values().map(|g| g.start_ns).min().unwrap();
        let span_ns = groups[&root].end_ns - origin;
        let mut order = Vec::with_capacity(groups.len());
        let mut indices = BTreeMap::new();
        let mut chain = BTreeMap::new();
        while order.len() < groups.len() {
            let (&id, group) = groups
                .iter()
                .find(|(id, g)| {
                    !indices.contains_key(*id)
                        && g.predecessors.iter().all(|p| indices.contains_key(p))
                })
                .ok_or("Cyclic exchange dependencies")?;
            let parent = group
                .predecessors
                .iter()
                .copied()
                .max_by_key(|p| groups[p].end_ns);
            let ready = parent.map_or(origin, |p| groups[&p].end_ns);
            let group = groups.get_mut(&id).unwrap();
            group.gap_ns = group
                .start_ns
                .checked_sub(ready)
                .ok_or("Overlapping barrier stages")?;
            group.predecessors.sort_unstable();
            group.predecessors.dedup();
            group.parents = group.predecessors.iter().map(|p| indices[p]).collect();
            chain.insert(id, parent);
            indices.insert(id, order.len());
            order.push(id);
        }
        let mut path = Vec::new();
        let mut next = Some(root);
        while let Some(id) = next {
            path.push(id);
            next = chain[&id];
        }
        path.reverse();

        // Recompute the maximum at every fan-in. An unaffected sibling can
        // take over the critical path even if it was never the slowest.
        let replay = |without_gaps: bool, finish: &dyn Fn(u64, &DispatchGroup) -> u64| {
            let mut ends = [0u64; MAX_STAGES];
            for (i, &id) in order.iter().enumerate() {
                let g = &groups[&id];
                let ready = g.parents.iter().map(|&p| ends[p]).max().unwrap_or(0);
                let gap = if without_gaps { 0 } else { g.gap_ns };
                ends[i] = ready + gap + (finish(id, g) - g.start_ns);
            }
            span_ns - ends[indices[&root]]
        };
        debug_assert_eq!(replay(false, &|_, g| g.end_ns), 0);
        let mut savings_ns = BTreeMap::new();
        for (i, name) in PHASES.iter().enumerate() {
            savings_ns.insert(*name, replay(false, &|_, g| g.phase_ends[i]));
        }
        savings_ns.insert("balanced_fragments", replay(false, &|_, g| g.balanced_end));
        savings_ns.insert("dispatch_gaps", replay(true, &|_, g| g.end_ns));
        let halves: Vec<_> = path
            .iter()
            .map(|&target| {
                replay(false, &|id, g| {
                    if target == id {
                        g.end_ns - (g.end_ns - g.start_ns) / 2
                    } else {
                        g.end_ns
                    }
                })
            })
            .collect();
        for (&id, gain) in path.iter().zip(halves) {
            groups.get_mut(&id).unwrap().half_span_savings_ns = gain;
        }
        Ok(CriticalPath {
            span_ns,
            path,
            groups,
            savings_ns,
        })
    }
}
