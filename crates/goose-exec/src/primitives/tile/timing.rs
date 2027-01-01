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

//! Side tables preserve the physical owner of a coalesced instruction
//! range. Only a sampled tile looks up a span or reads a transition clock.

use std::sync::Arc;

use goose_ir::GlobalContext;
use goose_ir::PlanId;

use super::TileInst;
use super::TileProgram;
use super::runner::CompressRing;
use crate::metrics::OperatorMetrics;
use crate::metrics::PipelineProfile;
use crate::metrics::pipeline::MorselTotals;
use crate::metrics::pipeline::PipelineCounters;
use crate::pool::monotonic_ns;
use crate::primitives::lane_ir::TileFrame;

#[derive(Clone, Copy)]
struct Origin {
    origin: PlanId,
    slot: usize,
}

pub(super) struct Origins {
    totals: Arc<PipelineCounters>,
    steps: Box<[Origin]>,
    slots: usize,
}

impl TileProgram {
    pub(super) fn bind_profile(&mut self, sink: Option<&OperatorMetrics>) {
        let members = self
            .steps
            .iter()
            .map(|op| op.profile_label().1)
            .chain(sink)
            .collect::<Vec<_>>();
        let Some(owner) = members.iter().rev().find(|m| m.plan_id().is_some()) else {
            return;
        };
        // An injected runtime filter has no separate relational occurrence.
        // Charge its instructions to the stage member it guards.
        let mut operator_ids = Vec::new();
        let mut next = owner.plan_id().expect("identified operator");
        let mut ids = members
            .iter()
            .rev()
            .map(|metrics| {
                next = metrics.plan_id().unwrap_or(next);
                next
            })
            .collect::<Vec<_>>();
        ids.reverse();
        let steps = ids
            .into_iter()
            .enumerate()
            .map(|(index, origin)| {
                if operator_ids.last() != Some(&origin) {
                    operator_ids.push(origin);
                }
                let step = Origin {
                    origin,
                    slot: operator_ids.len() - 1,
                };
                // NULL-aware membership applies the mark and selection in
                // one lookup. The filter has no separate measurable span.
                if let Some(crate::engine::steps::StreamStep::NotIn(join)) = self.steps.get(index)
                    && let Some(filter) = join.filter_metrics.plan_id()
                {
                    operator_ids.push(filter);
                }
                step
            })
            .collect();
        let slots = operator_ids.len();
        let driver_scratch_bytes = size_of::<TileFrame>()
            + TileFrame::bytes_for_program(self.lanes())
            + size_of::<CompressRing>();
        let totals = PipelineCounters::bind(
            owner,
            PipelineProfile {
                operator_ids,
                num_blocks: 1 + u8::from(self.compress.is_some()),
                num_phys_regs: u8::try_from(self.lanes().num_regs()).unwrap_or(u8::MAX),
                driver_scratch_bytes,
                ..PipelineProfile::default()
            },
        );
        self.profile = Some(Arc::new(Origins {
            totals,
            steps,
            slots,
        }));
    }

    fn lane_step(&self, pc: usize) -> usize {
        self.lane_starts
            .partition_point(|&start| start <= pc)
            .saturating_sub(1)
    }
}

impl TileInst {
    pub(super) fn step(&self, plan: &TileProgram) -> usize {
        match *self {
            Self::ExpandMultiJoin { index } | Self::Probe { index } => plan.probes[index].step,
            Self::Evaluate { start, .. } => plan.lane_step(start),
            Self::EvalRuntimeFilter { step, .. }
            | Self::AssignRowNumber { step, .. }
            | Self::TruncateActivePrefix { step }
            | Self::CountActive { step } => step,
        }
    }
}

#[derive(Clone, Copy)]
struct Stamp {
    wall: u64,
    cpu: Option<u64>,
}

impl Stamp {
    fn now(host: Option<&GlobalContext>) -> Self {
        Self {
            wall: monotonic_ns(host),
            cpu: host.and_then(GlobalContext::thread_cpu_time_ns),
        }
    }

    fn since(self, other: Self) -> Self {
        Self {
            wall: self.wall.saturating_sub(other.wall),
            cpu: self.cpu.zip(other.cpu).map(|(a, b)| a.saturating_sub(b)),
        }
    }
}

const MAX_PIPELINE_OPS: usize = 64;

/// No clock call on an unsampled tile. The slow buffer is for unusually
/// long chains of register-free operators such as nested limits.
pub(super) struct TileClock<'a> {
    plan: &'a TileProgram,
    start: Stamp,
    sequence: u64,
    pub(super) tiles: u64,
    sampled: u64,
    pub(super) packed: u64,
    pub(super) bypass: u64,
    pub(super) sampling: bool,
    current: Option<(Origin, u64)>,
    local: [u64; MAX_PIPELINE_OPS],
    large: Vec<u64>,
}

impl<'a> TileClock<'a> {
    pub(super) fn new(plan: &'a TileProgram, tiles: usize) -> Self {
        let mut sequence = 0;
        let mut large = Vec::new();
        if let Some(p) = &plan.profile {
            sequence = p.totals.reserve(tiles as u64);
            if p.slots > MAX_PIPELINE_OPS {
                large.resize(p.slots, 0);
            }
        }
        Self {
            plan,
            start: Stamp::now(plan.host.as_deref()),
            sequence,
            tiles: 0,
            sampled: 0,
            packed: 0,
            bypass: 0,
            current: None,
            sampling: false,
            local: [0; MAX_PIPELINE_OPS],
            large,
        }
    }

    #[inline]
    pub(super) fn begin(&mut self) {
        self.sampling = (self.sequence + self.tiles) & 63 == 0 && self.plan.profile.is_some();
        self.tiles += 1;
        self.sampled += u64::from(self.sampling);
    }

    #[inline]
    pub(super) fn lane(&mut self, pc: usize) {
        self.enter(self.plan.lane_step(pc));
    }

    pub(super) fn enter(&mut self, step: usize) {
        let profile = self.plan.profile.as_ref().expect("sampled program");
        let next = profile.steps[self.plan.first + step];
        if self
            .current
            .is_some_and(|(prev, _)| prev.origin == next.origin)
        {
            return;
        }
        let now = monotonic_ns(self.plan.host.as_deref());
        self.close(now);
        self.current = Some((next, now));
    }

    fn close(&mut self, now: u64) {
        if let Some((prev, start)) = self.current.take() {
            let weights = if self.large.is_empty() {
                &mut self.local[..]
            } else {
                &mut self.large
            };
            weights[prev.slot] += now.saturating_sub(start);
        }
    }

    pub(super) fn end(&mut self) {
        if self.sampling {
            self.close(monotonic_ns(self.plan.host.as_deref()));
            self.sampling = false;
        }
    }

    /// A full output may run arbitrary downstream steps on the same
    /// thread. Exclude that interval from both the totals and the sample.
    pub(super) fn outside<T>(&mut self, f: impl FnOnce() -> T) -> T {
        let before = Stamp::now(self.plan.host.as_deref());
        let result = f();
        let delta = Stamp::now(self.plan.host.as_deref()).since(before);
        self.start.wall += delta.wall;
        self.start.cpu = self.start.cpu.zip(delta.cpu).map(|(t, n)| t + n);
        if let Some((_, start)) = &mut self.current {
            *start += delta.wall;
        }
        result
    }

    pub(super) fn flush(self, rows: u64) {
        let Some(p) = &self.plan.profile else { return };
        let elapsed = Stamp::now(self.plan.host.as_deref()).since(self.start);
        p.totals.flush(MorselTotals {
            rows,
            tiles: self.tiles,
            sampled: self.sampled,
            bypass: self.bypass,
            packed: self.packed,
            wall: elapsed.wall,
            cpu: elapsed.cpu,
            weights: if self.large.is_empty() {
                &self.local[..]
            } else {
                &self.large
            },
        });
    }
}
