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
use super::join::ProbePlan;
use crate::engine::steps::PipelineSource;
use crate::engine::steps::StreamStep;
use crate::primitives::lane_ir::LaneLowerer;
use crate::primitives::lane_ir::allocation::PhysReg;
use crate::primitives::lane_ir::lower::EnvSlot;
use crate::primitives::lane_ir::operators::LaneProjection;
use crate::primitives::pipeline::FixedCapAggBinding;
use crate::primitives::pipeline::pipeline_source_schema;

pub(crate) fn step_output_schema(cur: &Schema, step: &StreamStep) -> Option<Schema> {
    match step {
        StreamStep::RuntimeFilter { .. } | StreamStep::Filter { .. } | StreamStep::Limit { .. } => {
            Some(cur.clone())
        }
        StreamStep::CandidateJoin(join) => Some(join.output_schema().as_ref().clone()),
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
    /// Preserve source scheduling and build-side tail emission at explicit
    /// stage boundaries. All other join steps can feed an aggregate directly.
    pub(crate) fn feeds_aggregate(step: &StreamStep) -> bool {
        match step {
            StreamStep::Filter { .. }
            | StreamStep::UniqueGroup { .. }
            | StreamStep::Project { .. }
            | StreamStep::RuntimeFilter { .. } => true,
            StreamStep::HashJoinProbe {
                table,
                probe_keys,
                early_stop,
                ..
            } => {
                !early_stop
                    && !probe_keys.is_empty()
                    && table.range.is_none()
                    && matches!(
                        table.join_type,
                        goose_ir::JoinType::Inner
                            | goose_ir::JoinType::Left
                            | goose_ir::JoinType::LeftSemi
                            | goose_ir::JoinType::LeftAnti
                    )
            }
            _ => ProbePlan::eligible(step),
        }
    }

    pub(crate) fn install(
        source: &PipelineSource<'_>,
        steps: &mut Vec<StreamStep>,
        host: Option<&Arc<GlobalContext>>,
        max_steps: usize,
        split_cross: bool,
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
                        | StreamStep::UniqueGroup { .. }
                        | StreamStep::RowNumbers { .. }
                        | StreamStep::Limit { .. }
                ) || ProbePlan::eligible(step)
            };
            let step = if eligible(&first) {
                // A split replays probe rows across several pair intervals.
                // Finish the prefix once before a parallel cross product.
                // Further products can stay in the same resumable program.
                let starts_cross = |step: &StreamStep| {
                    matches!(step, StreamStep::HashJoinProbe { table, probe_keys, .. }
                        if probe_keys.is_empty()
                            && matches!(table.join_type, goose_ir::JoinType::Cross | goose_ir::JoinType::Inner)
                            && table.build_batch.num_rows > 1)
                };
                let prefix = split_cross && !starts_cross(&first);
                let mut run = vec![first];
                while run.len() < max_steps && input.front().is_some_and(eligible) {
                    if prefix && input.front().is_some_and(starts_cross) {
                        break;
                    }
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
        for (i, op) in steps.iter().enumerate() {
            if let StreamStep::HashJoinProbe {
                table,
                output_schema,
                ..
            } = op
                && matches!(
                    table.join_type,
                    goose_ir::JoinType::Right | goose_ir::JoinType::Full
                )
                && i + 1 < steps.len()
            {
                let Some(mut suffix) = Self::lower(
                    Arc::clone(output_schema),
                    &steps[i + 1..],
                    program.host.clone(),
                ) else {
                    return Err(steps);
                };
                suffix.first = i + 1;
                program.tails.push((i, Box::new(suffix)));
            }
        }
        program.steps = steps.into();
        program.bind_profile(None);
        for (_, suffix) in &mut program.tails {
            suffix.steps = program.steps.clone();
            suffix.profile = program.profile.clone();
        }
        Ok(Box::new(program))
    }

    /// A source can replace an input schema at execution (for example
    /// during partition replay). Share stateful steps with the stage and
    /// bind the actual descriptor before the first counter or visit.
    pub(super) fn rebind(plan: &TileProgram, input: Arc<Schema>) -> Option<TileProgram> {
        let mut bound = Self::lower(input, plan.steps(), plan.host.clone())?;
        bound.steps = plan.steps.clone();
        bound.first = plan.first;
        bound.profile = plan.profile.clone();
        Some(bound)
    }

    fn lower(
        input: Arc<Schema>,
        steps: &[StreamStep],
        host: Option<Arc<GlobalContext>>,
    ) -> Option<TileProgram> {
        Self::lower_inner(input, steps, host, None)
    }

    pub(in crate::primitives) fn compile_aggregate(
        input: Arc<Schema>,
        steps: &mut Vec<StreamStep>,
        start: usize,
        host: Option<Arc<GlobalContext>>,
        binding: &mut FixedCapAggBinding<'_>,
    ) -> Option<Box<TileProgram>> {
        let mut program = Self::lower_inner(input, &steps[start..], host, Some(binding))?;
        program.steps = steps.split_off(start).into();
        program.bind_profile(Some(binding.metrics()));
        Some(Box::new(program))
    }

    fn lower_inner(
        input: Arc<Schema>,
        steps: &[StreamStep],
        host: Option<Arc<GlobalContext>>,
        mut sink: Option<&mut FixedCapAggBinding<'_>>,
    ) -> Option<TileProgram> {
        if steps.is_empty() && sink.is_none() {
            return None;
        }
        let mut lowerer = LaneLowerer::from_schema(input.clone()).with_host_calls();
        let mut schema = input;
        let mut block = TileBlock::default();
        let mut prefix = None;
        let mut cut = None;
        let mut consumer_step = 0;
        let mut lane_starts = Vec::with_capacity(steps.len() + 1);
        let mut threshold = 0.0_f64;
        let mut dict_prefix = None;
        let mut external = Vec::new();
        let mut row_number_regs = Vec::new();
        let mut probes = Vec::<ProbePlan>::new();
        let mut tables = Vec::new();
        let mut single = None;
        let mut may_compress = false;

        for (step, op) in steps.iter().enumerate() {
            let start = lowerer.insts_len();
            lane_starts.push(start);
            let mut count = false;
            match op {
                StreamStep::UniqueGroup { agg, .. } => {
                    if !agg.can_finalize_unique_partial(&schema) {
                        return None;
                    }
                    // A one-word state with the final representation is a
                    // symbolic projection. Other states reuse the typed
                    // finalizer over only the selected lanes.
                    let mut pos = agg.group_exprs.len();
                    let mut env = lowerer.env.get(..pos)?.to_vec();
                    for (index, spec) in agg.agg_specs.iter().enumerate() {
                        let width = spec.partial_col_count();
                        if width == 1 && !spec.func.uses_moments() && !spec.has_signed_sum_state() {
                            env.push(lowerer.env.get(pos)?.clone());
                        } else {
                            let args = (pos..pos + width)
                                .map(|i| lowerer.probe_column(i))
                                .collect::<Option<Vec<_>>>()?;
                            let op = crate::primitives::lane_ir::host_call::HostCallOp::FinalizePartial {
                                specs: Arc::clone(&agg.agg_specs), index,
                            };
                            env.push(EnvSlot::Value(lowerer.emit_host_call(
                                op,
                                args,
                                &spec.output_type,
                            )?));
                        }
                        pos += width;
                    }
                    lowerer.rebind(env);
                    schema = Arc::clone(&agg.output_schema);
                }
                StreamStep::ElidedJoinProject {
                    left_indices,
                    output_schema,
                    ..
                } => {
                    super::join::project(&mut lowerer, left_indices.as_deref())?;
                    schema = output_schema.clone();
                }
                StreamStep::HashJoinProbe { .. }
                | StreamStep::NotIn(_)
                | StreamStep::CandidateJoin(_)
                    if ProbePlan::eligible(op) =>
                {
                    let mut plan = ProbePlan::lower(
                        step,
                        op,
                        &mut lowerer,
                        &mut schema,
                        &mut tables,
                        &mut external,
                    )?;
                    let end = plan.residual.start;
                    if start < end {
                        block.insts.push(TileInst::Evaluate { start, end });
                    }
                    let index = probes.len();
                    if let Some(edge) = &mut plan.expand {
                        // Retain the entry handles used by cold diagnostic
                        // replay as well as live expression results.
                        for prev in &probes {
                            if prev.keeps_build(steps)
                                && let Some(reg) = prev.slot
                            {
                                edge.carried.push(reg);
                            }
                        }
                        edge.carried.extend(row_number_regs.iter().copied());
                        external.extend(edge.carried.iter().map(|&reg| (end, reg)));
                        block.insts.push(TileInst::ExpandMultiJoin { index });
                    } else {
                        block.insts.push(TileInst::Probe { index });
                    }
                    block.insts.push(TileInst::CountActive { step });
                    probes.push(plan);
                    may_compress = true;
                    continue;
                }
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
                StreamStep::Project { op, .. } if steps.len() == 1 && sink.is_none() => {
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
                        && row_number_regs.is_empty()
                        && !probes
                            .iter()
                            .any(|p| p.expand.is_some() || p.keeps_build(steps))
                        && lowerer
                            .env
                            .iter()
                            .all(|s| !matches!(s, EnvSlot::Value(_) | EnvSlot::Build { .. }))
                    {
                        // Fixed reads can bypass on dense input. Other cached
                        // values belong to the previous lane domain.
                        lowerer.reset_loads(true);
                        cut = Some(start);
                        consumer_step = step;
                        prefix = Some(std::mem::take(&mut block));
                    }
                    let bound = op.compiled_program(&schema)?;
                    lowerer.lower_bound_project_with_schema(bound, &schema, &op.output_schema)?;
                    schema = op.output_schema.clone();
                }
                StreamStep::RowNumbers { schema: output, .. } => {
                    let reg = lowerer.append_row_number()?;
                    external.push((start, reg));
                    row_number_regs.push(reg);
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
        if let Some(binding) = sink.as_deref_mut() {
            lane_starts.push(lowerer.insts_len());
            binding.lower(&mut lowerer, &schema, steps)?;
            external.extend(binding.registers().map(|r| (lowerer.insts_len(), *r)));
        }
        // A non-native diagnostic may have to reconstruct a single row
        // after the last use of a build expression. Keep only its handle
        // through the last fallible expression, never a gathered payload.
        if let Some(last) = steps.iter().rposition(|s| {
            matches!(
                s,
                StreamStep::Project { .. }
                    | StreamStep::Filter { .. }
                    | StreamStep::HashJoinProbe { .. }
                    | StreamStep::UniqueGroup { .. }
            )
        }) {
            for probe in &probes {
                if probe.step < last
                    && probe.keeps_build(steps)
                    && let Some(r) = probe.slot
                {
                    external.push((lowerer.insts_len(), r));
                }
            }
        }
        let mut outputs = Vec::new();
        for slot in &lowerer.env {
            if let EnvSlot::Build { table_id, slot, .. } = *slot
                && !outputs.contains(&(table_id, slot))
            {
                external.push((lowerer.insts_len(), slot));
                outputs.push((table_id, slot));
            }
        }
        external.extend(row_number_regs.iter().map(|&r| (lowerer.insts_len(), r)));
        let standalone_project = single.is_some();
        let mut projection = match single {
            Some(projection) => projection,
            None => LaneProjection::from_chain(lowerer, &schema)?,
        };
        let allocation =
            projection
                .program
                .allocate(&mut projection.lane_outputs, &external, cut)?;
        if let Some(binding) = sink {
            for reg in binding.registers() {
                *reg = allocation.map[reg.0 as usize].into();
            }
        }
        let wide = projection.program.wide_regs();
        for plan in &mut probes {
            plan.relocate(&allocation.map);
        }
        let build_outputs = outputs
            .into_iter()
            .map(|(table, slot)| (table, allocation.map[slot.0 as usize]))
            .collect();
        let mut numbers = row_number_regs.iter();
        let mut number_slots = Vec::new();
        for inst in prefix
            .iter_mut()
            .chain(std::iter::once(&mut block))
            .flat_map(|b| &mut b.insts)
        {
            if let TileInst::AssignRowNumber { step, dst } = inst {
                *dst = allocation.map[numbers.next()?.0 as usize];
                number_slots.push((*step, *dst));
            }
        }
        let (entry, compress) = match prefix {
            Some(entry) if !block.insts.is_empty() => (
                entry,
                Some(Compress {
                    consumer_step,
                    min_fill: 32,
                    residuals: allocation.residuals.into_boxed_slice(),
                    consumer: block,
                }),
            ),
            Some(entry) => (entry, None),
            None => (block, None),
        };
        Some(TileProgram {
            profile: None,
            lane_starts: lane_starts.into_boxed_slice(),
            entry,
            number_slots,
            output_cap: probes
                .iter()
                .rev()
                .find_map(|p| p.expand.as_ref().map(|edge| edge.batch_size)),
            probes,
            tables,
            build_outputs,
            compress,
            projection,
            standalone_project,
            wide,
            extra_masks: allocation.extra_masks,
            dict_prefix,
            compaction_threshold: threshold,
            output_schema: schema,
            steps: Arc::default(),
            first: 0,
            tails: Vec::new(),
            host,
        })
    }
}
