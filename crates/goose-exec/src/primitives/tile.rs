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

//! Stage-local programs for streaming steps. Read [compiler] for lowering,
//! [runner] for the morsel lifetime and [materialize] for the output boundary.
//! Expression ranges share the lane interpreter and its checked input contract.

mod compiler;
mod expand;
mod join;
mod materialize;
mod probe;
mod replay;
mod runner;
mod timing;
pub(super) use runner::Reduction;
pub(super) use runner::TileSink;
pub(super) use runner::TileTrap;
pub(super) mod source;

use std::sync::Arc;

pub(crate) use compiler::TileCompiler;
pub(crate) use compiler::step_output_schema;
use goose_ir::GlobalContext;
use goose_ir::Schema;

use crate::engine::steps::StreamStep;
use crate::engine::steps::step_profile_node;
use crate::metrics::ExecutionProfileNode;
use crate::metrics::OperatorMetrics;
use crate::primitives::lane_ir::allocation::PhysReg;
use crate::primitives::lane_ir::allocation::ResidualLoad;
use crate::primitives::lane_ir::operators::LaneProjection;

/// All instructions in a block preserve lane identity. Mask changes are
/// monotone between steps, even when a scalar expression nests mask scopes.
#[derive(Debug)]
enum TileInst {
    ExpandMultiJoin {
        index: usize,
    },
    Probe {
        index: usize,
    },
    Evaluate {
        start: usize,
        end: usize,
    },
    EvalRuntimeFilter {
        step: usize,
        slots: Box<[Option<usize>]>,
    },
    AssignRowNumber {
        step: usize,
        dst: PhysReg,
    },
    TruncateActivePrefix {
        step: usize,
    },
    CountActive {
        step: usize,
    },
}

#[derive(Default)]
struct TileBlock {
    insts: Vec<TileInst>,
}

/// The only values live across this connector are source row handles.
/// Base columns are read on demand in the consumer's row domain.
struct Compress {
    consumer_step: usize,
    min_fill: usize,
    residuals: Box<[ResidualLoad]>,
    consumer: TileBlock,
}

pub struct TileProgram {
    // Cold side tables. The ordinary interpreter only sees the original
    // instruction stream, including coalesced Evaluate ranges.
    profile: Option<Arc<timing::Origins>>,
    lane_starts: Box<[usize]>,
    entry: TileBlock,
    output_cap: Option<usize>,
    number_slots: Vec<(usize, PhysReg)>,
    probes: Vec<join::ProbePlan>,
    tables: Vec<Arc<crate::operators::hash_join::HashJoinTable>>,
    build_outputs: Vec<(u16, PhysReg)>,
    compress: Option<Compress>,
    projection: LaneProjection,
    standalone_project: bool,
    wide: usize,
    extra_masks: usize,
    dict_prefix: Option<usize>,
    compaction_threshold: f64,
    output_schema: Arc<Schema>,
    steps: Arc<[StreamStep]>,
    first: usize,
    /// A build-side outer row starts immediately after the join. Each
    /// suffix shares the same counters and build tables with the main run.
    tails: Vec<(usize, Box<TileProgram>)>,
    host: Option<Arc<GlobalContext>>,
}

impl TileProgram {
    pub(super) fn lanes(&self) -> &crate::primitives::lane_ir::LaneProgram {
        &self.projection.program
    }

    pub(super) fn steps(&self) -> &[StreamStep] {
        &self.steps[self.first..]
    }

    pub(crate) fn outer_tails(&self) -> impl Iterator<Item = (&StreamStep, Option<&TileProgram>)> {
        self.steps().iter().enumerate().filter_map(|(i, step)| {
            let StreamStep::HashJoinProbe { table, .. } = step else {
                return None;
            };
            if !matches!(
                table.join_type,
                goose_ir::JoinType::Right | goose_ir::JoinType::Full
            ) {
                return None;
            }
            let suffix = self
                .tails
                .iter()
                .find(|(join, _)| *join == i)
                .map(|(_, p)| p.as_ref());
            Some((step, suffix))
        })
    }

    /// Split only a leading cross product. A preceding volatile expression
    /// or positional stage must never be evaluated by two fanout workers.
    pub(crate) fn cross_fanout(&self) -> Option<(usize, usize, usize)> {
        let probe = self.probes.first()?;
        let join::ProbeKey::Cross(rows) = probe.key else {
            return None;
        };
        let StreamStep::HashJoinProbe {
            table, batch_size, ..
        } = self.steps().first()?
        else {
            return None;
        };
        if !matches!(
            table.join_type,
            goose_ir::JoinType::Cross | goose_ir::JoinType::Inner
        ) {
            return None;
        }
        let factor = self.probes.iter().skip(1).fold(1usize, |n, p| match p.key {
            join::ProbeKey::Cross(rows) => n.saturating_mul(rows),
            _ => n,
        });
        Some((rows, (*batch_size).max(1), factor))
    }

    pub(crate) fn probe_chunk(&self, rows: usize) -> Option<usize> {
        if self.tables.is_empty() || self.expands() {
            return None;
        }
        self.steps().iter().rev().find_map(|step| match step {
            StreamStep::HashJoinProbe { batch_size, .. } if rows > (*batch_size).max(1) => {
                Some((*batch_size).max(1))
            }
            _ => None,
        })
    }

    pub(crate) fn input_metrics(&self) -> &OperatorMetrics {
        self.steps()[0].profile_label().1
    }

    pub(crate) fn metrics(&self) -> &OperatorMetrics {
        self.steps()
            .last()
            .expect("non-empty tile program")
            .profile_label()
            .1
    }

    pub(crate) fn has_row_numbers(&self) -> bool {
        !self.number_slots.is_empty()
    }

    fn changes_cardinality(&self) -> bool {
        self.steps().iter().any(|s| {
            matches!(
                s,
                StreamStep::Filter { .. }
                    | StreamStep::HashJoinProbe { .. }
                    | StreamStep::CandidateJoin(_)
                    | StreamStep::NotIn(_)
                    | StreamStep::RuntimeFilter { .. }
                    | StreamStep::Limit { .. }
            )
        })
    }

    pub(crate) fn has_limit(&self) -> bool {
        self.steps().iter().any(|s| {
            matches!(
                s,
                StreamStep::Limit { .. }
                    | StreamStep::HashJoinProbe {
                        early_stop: true,
                        ..
                    }
            )
        })
    }

    pub(crate) fn exhausted(&self) -> bool {
        self.exhausted_from(0)
    }

    fn exhausted_from(&self, first: usize) -> bool {
        self.steps()[first..]
            .iter()
            .any(|s| matches!(s, StreamStep::Limit { op, .. } if op.is_exhausted())
              || matches!(s,StreamStep::HashJoinProbe{table,early_stop:true,..} if table.is_right_semi_exhausted()))
    }

    #[cfg(feature = "test-utils")]
    pub(crate) fn program_stats(&self) -> (usize, usize) {
        (
            self.projection.program.insts.len(),
            self.projection.program.num_regs(),
        )
    }

    pub(crate) fn profile_node(&self, child: ExecutionProfileNode) -> ExecutionProfileNode {
        self.steps()
            .iter()
            .fold(child, |child, step| step_profile_node(step, child))
    }

    fn record(
        &self,
        mut input: u64,
        counts: &[u64],
        wall_ns: u64,
        avg_bytes: Option<u64>,
        split_cross: bool,
    ) {
        let mut batches = 1;
        let mut chunk = None;
        for (i, step) in self.steps().iter().enumerate() {
            // A fused NOT IN computes one mark per probe, then selects
            // survivors. Preserve both physical cardinalities without
            // writing the intervening boolean column.
            let metrics = if let StreamStep::NotIn(join) = step {
                join.metrics.add_rows_in(input);
                join.metrics.add_batches_in(batches);
                join.metrics.add_rows_out(input);
                join.metrics.add_batches_out(batches);
                &join.filter_metrics
            } else {
                step.profile_label().1
            };
            let output = match step {
                StreamStep::Filter { .. }
                | StreamStep::Limit { .. }
                | StreamStep::HashJoinProbe { .. }
                | StreamStep::CandidateJoin(_)
                | StreamStep::NotIn(_)
                | StreamStep::RuntimeFilter { .. } => counts[i],
                _ => input,
            };
            if i > 0 || !split_cross {
                metrics.add_rows_in(input);
                metrics.add_batches_in(batches);
            }
            if let StreamStep::HashJoinProbe { batch_size, .. } = step
                && self
                    .probes
                    .iter()
                    .any(|p| p.step == i && p.expand.is_some())
            {
                chunk = Some((*batch_size).max(1) as u64);
            }
            if output != 0 {
                if let Some(size) = chunk {
                    batches = output.div_ceil(size);
                }
                metrics.add_rows_out(output);
                metrics.add_batches_out(batches);
            }
            if let Some(width) = avg_bytes
                && i + 1 < self.steps().len()
            {
                let bytes = width.saturating_mul(output);
                metrics.add_output_bytes(bytes);
                self.steps()[i + 1].profile_label().1.add_bytes_in(bytes);
            }
            if output == 0 || i + 1 == self.steps().len() {
                if self.profile.is_none() {
                    metrics.add_wall_ns(wall_ns);
                }
                break;
            }
            input = output;
        }
    }
}
