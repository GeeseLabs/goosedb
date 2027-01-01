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

//! A tile loop has one exact time interval, independent of how many
//! physical operators run in it. Merge the raw span weights before rounding
//! per-operator shares, including when workers finish at different times.

use std::collections::HashMap;
use std::fmt::Write;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use goose_ir::PlanId;

use super::ExecutionProfile;
use super::OperatorMetrics;

/// Dense index in the completed query's pipeline list.
#[derive(
    Clone,
    Copy,
    Debug,
    Default,
    PartialEq,
    Eq,
    Hash,
    rkyv::Archive,
    rkyv::Serialize,
    rkyv::Deserialize,
)]
pub struct PipelineId(pub u16);

/// Measurements of a compiled stage, in execution order from source to sink.
/// Wall time is the sum of driver intervals excluding downstream callbacks.
#[derive(Debug, Clone, Default, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct PipelineProfile {
    pub id: PipelineId,
    pub operator_ids: Vec<PlanId>,
    pub num_blocks: u8,
    pub num_phys_regs: u8,
    pub driver_scratch_bytes: usize,
    pub compute_cpu_ns: u64,
    pub compute_wall_ns: u64,
    pub input_rows: u64,
    pub compress_bypass_tiles: u64,
    pub compress_packed_tiles: u64,
    pub tiles: u64,
    pub sampled_tiles: u64,
    /// False when the host did not supply a thread CPU clock for every interval.
    pub cpu_observed: bool,
    /// Unscaled monotonic span weights, in the same order as operator_ids.
    pub(crate) span_ns: Vec<u64>,
}

impl PipelineProfile {
    pub(super) fn merge_from(&mut self, other: &Self) {
        self.num_blocks = self.num_blocks.max(other.num_blocks);
        self.num_phys_regs = self.num_phys_regs.max(other.num_phys_regs);
        self.driver_scratch_bytes = self.driver_scratch_bytes.max(other.driver_scratch_bytes);
        self.compute_cpu_ns += other.compute_cpu_ns;
        self.compute_wall_ns += other.compute_wall_ns;
        if self.input_rows == 0 {
            self.cpu_observed = other.cpu_observed;
        } else if other.input_rows != 0 {
            self.cpu_observed &= other.cpu_observed;
        }
        self.input_rows += other.input_rows;
        self.compress_bypass_tiles += other.compress_bypass_tiles;
        self.compress_packed_tiles += other.compress_packed_tiles;
        self.tiles += other.tiles;
        self.sampled_tiles += other.sampled_tiles;
        // An empty worker can bind a shorter program. Only combine
        // weights belonging to the same physical occurrence.
        for (&id, &weight) in other.operator_ids.iter().zip(&other.span_ns) {
            if let Some(i) = self.operator_ids.iter().position(|&own| own == id) {
                self.span_ns[i] += weight;
            } else {
                self.operator_ids.push(id);
                self.span_ns.push(weight);
            }
        }
    }

    /// Assign the difference between two rounded cumulative totals. This
    /// conserves the measured CPU to the nanosecond without assigning time
    /// to a span which was never observed.
    fn shares(&self) -> impl Iterator<Item = (PlanId, Option<u64>)> + '_ {
        let total = self.span_ns.iter().map(|&ns| u128::from(ns)).sum::<u128>();
        let mut sum = 0u128;
        let mut paid = 0u64;
        self.operator_ids
            .iter()
            .copied()
            .zip(&self.span_ns)
            .map(move |(id, &weight)| {
                let share = (self.cpu_observed && weight != 0 && total != 0).then(|| {
                    sum += u128::from(weight);
                    let end = (sum * u128::from(self.compute_cpu_ns) / total) as u64;
                    let delta = end - paid;
                    paid = end;
                    delta
                });
                (id, share)
            })
    }
}

/// Shared by all drivers of one program. One reservation per morsel keeps
/// the sampling phase across short batches without a per-tile atomic.
#[derive(Debug)]
pub(crate) struct PipelineCounters {
    next_tile: AtomicU64,
    totals: parking_lot::Mutex<PipelineProfile>,
}

pub(crate) struct MorselTotals<'a> {
    pub(crate) rows: u64,
    pub(crate) tiles: u64,
    pub(crate) sampled: u64,
    pub(crate) bypass: u64,
    pub(crate) packed: u64,
    pub(crate) cpu: Option<u64>,
    pub(crate) wall: u64,
    pub(crate) weights: &'a [u64],
}

impl PipelineCounters {
    pub(crate) fn bind(owner: &OperatorMetrics, mut profile: PipelineProfile) -> Arc<Self> {
        owner
            .pipeline
            .get_or_init(|| {
                profile.cpu_observed = true;
                profile.span_ns.resize(profile.operator_ids.len(), 0);
                Arc::new(Self {
                    next_tile: AtomicU64::new(0),
                    totals: parking_lot::Mutex::new(profile),
                })
            })
            .clone()
    }

    pub(crate) fn reserve(&self, tiles: u64) -> u64 {
        self.next_tile.fetch_add(tiles, Ordering::Relaxed)
    }

    pub(crate) fn flush(&self, delta: MorselTotals<'_>) {
        let mut profile = self.totals.lock();
        profile.input_rows += delta.rows;
        profile.tiles += delta.tiles;
        profile.sampled_tiles += delta.sampled;
        profile.compress_bypass_tiles += delta.bypass;
        profile.compress_packed_tiles += delta.packed;
        profile.compute_wall_ns += delta.wall;
        if let Some(cpu) = delta.cpu {
            profile.compute_cpu_ns += cpu;
        } else {
            profile.cpu_observed = false;
        }
        for (dst, &weight) in profile.span_ns.iter_mut().zip(delta.weights) {
            *dst += weight;
        }
    }

    pub(super) fn snapshot(&self) -> Box<PipelineProfile> {
        let mut profile = self.totals.lock().clone();
        profile.cpu_observed &= profile.input_rows != 0;
        Box::new(profile)
    }
}

impl ExecutionProfile {
    pub(super) fn write_pipelines(&self, out: &mut String) {
        for p in &self.pipelines {
            let ids = p
                .operator_ids
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(" → ");
            let cpu = if p.cpu_observed {
                format!("{:.3} ms", p.compute_cpu_ns as f64 / 1e6)
            } else {
                "—".into()
            };
            let wall = if p.input_rows == 0 {
                "—".into()
            } else {
                format!("{:.3} ms", p.compute_wall_ns as f64 / 1e6)
            };
            writeln!(
                out,
                "Pipeline {}   operators {ids}   blocks {}   registers {}   scratch {} B/driver",
                p.id.0, p.num_blocks, p.num_phys_regs, p.driver_scratch_bytes
            )
            .unwrap();
            writeln!(out, "    input {}   CPU {cpu}   wall {wall}   sampled {}/{} tiles   compress bypass {}   packed {}",
                p.input_rows, p.sampled_tiles, p.tiles, p.compress_bypass_tiles, p.compress_packed_tiles).unwrap();
        }
    }

    /// Number segments by the physical occurrence of their terminal step.
    /// Transport keeps one copy on that node so a worker need not send a
    /// second tree or invent globally unique IDs before the exchanges merge.
    pub(crate) fn collect_pipelines(&mut self) {
        let mut roots = self
            .root
            .iter_mut()
            .chain(self.exchange_profiles.values_mut())
            .collect::<Vec<_>>();
        let mut owners = Vec::new();
        let mut nodes = Vec::new();
        while let Some(node) = roots.pop() {
            roots.extend(&mut node.children);
            if let Some(id) = node.metrics.plan_id {
                if let Some(profile) = &node.metrics.pipeline {
                    owners.push((id, profile.as_ref().clone()));
                }
                nodes.push((id, &mut node.metrics));
            }
        }
        owners.sort_unstable_by_key(|(id, _)| *id);
        self.pipelines.clear();
        let mut map = HashMap::new();
        for (_, mut profile) in owners {
            let Ok(id) = u16::try_from(self.pipelines.len()) else {
                // Never wrap an id onto an unrelated stage.
                break;
            };
            profile.id = PipelineId(id);
            for (operator, share) in profile.shares() {
                map.insert(operator, (profile.id, share));
            }
            self.pipelines.push(profile);
        }
        for (id, metrics) in nodes {
            let entry = map.get(&id);
            metrics.pipeline_id = entry.map(|&(id, _)| id);
            metrics.sampled_fused_cpu_ns = entry.and_then(|&(_, share)| share);
        }
    }
}
