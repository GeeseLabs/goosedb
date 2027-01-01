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

//! Lower one maximal compatible run at stage launch. The ordered and
//! positional scheduling decisions are made while the steps are still visible.

use std::sync::Arc;

use goose_ir::GlobalContext;
use goose_ir::Schema;

use super::Compress;
use super::TileBlock;
use super::TileInst;
use super::TileProgram;
use crate::engine::steps::PipelineSource;
use crate::engine::steps::StreamStep;
use crate::primitives::lane_ir::LaneLowerer;
use crate::primitives::lane_ir::allocation::PhysReg;
use crate::primitives::lane_ir::lower::EnvSlot;
use crate::primitives::lane_ir::operators::LaneProjection;
use crate::primitives::pipeline::pipeline_source_schema;

pub(crate) fn step_output_schema(cur: &Schema, step: &StreamStep) -> Option<Schema> {
    match step {
        StreamStep::RuntimeFilter { .. }
        | StreamStep::Filter { .. }
        | StreamStep::Limit { .. }
        | StreamStep::CandidateJoin(_) => Some(cur.clone()),
        StreamStep::NotIn(op) => Some(op.output_schema().clone()),
        StreamStep::Project { op, .. } => Some(op.output_schema.as_ref().clone()),
        StreamStep::AggregateInputs(op) => Some(op.output_schema.as_ref().clone()),
        StreamStep::Tile(program) => Some(program.output_schema.as_ref().clone()),
        StreamStep::ElidedJoinProject { output_schema, .. }
        | StreamStep::HashJoinProbe { output_schema, .. } => Some(output_schema.as_ref().clone()),
        StreamStep::RowNumbers { schema, .. } => Some(schema.as_ref().clone()),
        StreamStep::UniqueGroup { agg, .. } => Some(agg.output_schema.as_ref().clone()),
        StreamStep::Expand(op) => Some(op.schema.as_ref().clone()),
        StreamStep::Unnest(op) => Some(
            op.output_schema_for(&Arc::new(cur.clone()))
                .as_ref()
                .clone(),
        ),
        StreamStep::SetOpDedup(op) => Some(op.agg_schema.as_ref().clone()),
    }
}

pub(crate) struct TileCompiler;

impl TileCompiler {
    pub(crate) fn install(
        source: &PipelineSource<'_>,
        steps: &mut Vec<StreamStep>,
        host: Option<&Arc<GlobalContext>>,
        max_steps: usize,
    ) {
        if steps.is_empty() {
            return;
        }
        let Some(mut schema) = pipeline_source_schema(source) else {
            return;
        };
        let mut input = std::collections::VecDeque::from(std::mem::take(steps));
        while let Some(first) = input.pop_front() {
            let eligible = |step: &StreamStep| {
                matches!(
                    step,
                    StreamStep::RuntimeFilter { .. }
                        | StreamStep::Filter { .. }
                        | StreamStep::Project { .. }
                        | StreamStep::RowNumbers { .. }
                        | StreamStep::Limit { .. }
                )
            };
            let step = if eligible(&first) {
                let mut run = vec![first];
                while run.len() < max_steps && input.front().is_some_and(eligible) {
                    run.push(input.pop_front().unwrap());
                }
                loop {
                    match Self::compile(Arc::new(schema.clone()), run, host.cloned()) {
                        Ok(program) => break StreamStep::Tile(program),
                        Err(mut retry) if retry.len() == 1 => break retry.pop().unwrap(),
                        Err(mut retry) => {
                            // A descriptor or register limit affects this run only.
                            // Split on a step boundary and retry both sides.
                            let tail = retry.split_off(retry.len() / 2);
                            for step in tail.into_iter().rev() {
                                input.push_front(step);
                            }
                            run = retry;
                        }
                    }
                }
            } else {
                first
            };
            let next = step_output_schema(&schema, &step);
            steps.push(step);
            let Some(next) = next else {
                steps.extend(input);
                break;
            };
            schema = next;
        }
    }

    pub(crate) fn compile(
        input: Arc<Schema>,
        steps: Vec<StreamStep>,
        host: Option<Arc<GlobalContext>>,
    ) -> Result<Box<TileProgram>, Vec<StreamStep>> {
        let Some(mut program) = Self::lower(input, &steps, host) else {
            return Err(steps);
        };
        program.steps = steps.into_boxed_slice();
        Ok(Box::new(program))
    }

    fn lower(
        input: Arc<Schema>,
        steps: &[StreamStep],
        host: Option<Arc<GlobalContext>>,
    ) -> Option<TileProgram> {
        if steps.is_empty() {
            return None;
        }
        let mut lowerer = LaneLowerer::from_schema(input.clone()).with_host_calls();
        let mut schema = input;
        let mut block = TileBlock::default();
        let mut prefix = None;
        let mut cut = None;
        let mut threshold = 0.0_f64;
        let mut dict_prefix = None;
        let mut external = Vec::new();
        let mut single = None;
        let mut may_compress = false;

        for (step, op) in steps.iter().enumerate() {
            let start = lowerer.insts_len();
            let mut count = false;
            match op {
                StreamStep::RuntimeFilter { col_slots, .. } => {
                    let slots = col_slots
                        .iter()
                        .map(|slot| match slot {
                            Some(i) => match lowerer.env.get(*i)? {
                                EnvSlot::BaseCol { base_slot, .. } => Some(Some(*base_slot)),
                                _ => None,
                            },
                            None => Some(None),
                        })
                        .collect::<Option<Box<[_]>>>()?;
                    block
                        .insts
                        .push(TileInst::EvalRuntimeFilter { step, slots });
                    count = true;
                }
                StreamStep::Filter { op, .. } => {
                    let bound = op.compiled_program(&schema)?;
                    lowerer.lower_bound_filter(bound, &schema)?;
                    if step == 0 && !bound.block_for_schema(&schema)?.has_volatile() {
                        dict_prefix = lowerer.simple_filter_column();
                        if dict_prefix.is_some()
                            && !matches!(steps.get(1), Some(StreamStep::Project { .. }))
                        {
                            lowerer.reset_loads(false);
                        }
                    }
                    threshold = threshold.max(op.compaction_threshold);
                    lowerer.count_active(step)?;
                    may_compress = true;
                }
                StreamStep::Limit { .. } => {
                    block.insts.push(TileInst::TruncateActivePrefix { step });
                    count = true;
                }
                StreamStep::Project { op, .. } if steps.len() == 1 => {
                    let bound = op.compiled_program(&schema)?;
                    single = Some(LaneProjection::try_compile(
                        bound,
                        schema,
                        &op.output_schema,
                    )?);
                    schema = op.output_schema.clone();
                }
                StreamStep::Project { op, .. } => {
                    if may_compress
                        && prefix.is_none()
                        && lowerer.env.iter().all(|s| !matches!(s, EnvSlot::Value(_)))
                    {
                        // Fixed reads can bypass on dense input. Other cached
                        // values belong to the previous lane domain.
                        lowerer.reset_loads(true);
                        cut = Some(start);
                        prefix = Some(std::mem::take(&mut block));
                    }
                    let bound = op.compiled_program(&schema)?;
                    lowerer.lower_bound_project_with_schema(bound, &schema, &op.output_schema)?;
                    schema = op.output_schema.clone();
                }
                StreamStep::RowNumbers { schema: output, .. } => {
                    let reg = lowerer.append_row_number()?;
                    external.push((start, reg));
                    block.insts.push(TileInst::AssignRowNumber {
                        step,
                        dst: PhysReg(0),
                    });
                    schema = output.clone();
                }
                _ => return None,
            }
            let end = single
                .as_ref()
                .map_or_else(|| lowerer.insts_len(), |p| p.program.insts.len());
            if end > start {
                if !(step == 1 && dict_prefix.is_some())
                    && let Some(TileInst::Evaluate { end: prev, .. }) = block.insts.last_mut()
                {
                    *prev = end;
                } else {
                    block.insts.push(TileInst::Evaluate { start, end });
                }
            }
            if count {
                may_compress = true;
                block.insts.push(TileInst::CountActive { step });
            }
        }
        let mut projection = match single {
            Some(projection) => projection,
            None => LaneProjection::from_chain(lowerer, &schema)?,
        };
        let allocation =
            projection
                .program
                .allocate(&mut projection.lane_outputs, &external, cut)?;
        let wide = projection.program.wide_regs();
        let mut numbers = external.iter();
        for inst in prefix
            .iter_mut()
            .chain(std::iter::once(&mut block))
            .flat_map(|b| &mut b.insts)
        {
            if let TileInst::AssignRowNumber { dst, .. } = inst {
                *dst = allocation.map[numbers.next()?.1.0 as usize];
            }
        }
        let (entry, compress) = match prefix {
            Some(entry) if !block.insts.is_empty() => (
                entry,
                Some(Compress {
                    min_fill: 32,
                    residuals: allocation.residuals.into_boxed_slice(),
                    consumer: block,
                }),
            ),
            Some(entry) => (entry, None),
            None => (block, None),
        };
        Some(TileProgram {
            entry,
            compress,
            projection,
            wide,
            extra_masks: allocation.extra_masks,
            dict_prefix,
            compaction_threshold: threshold,
            output_schema: schema,
            steps: Box::default(),
            host,
        })
    }
}
