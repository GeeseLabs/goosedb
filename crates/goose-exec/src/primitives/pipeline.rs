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

//! Single-pipeline integration of the fused execution primitives (`Filter* -> Project* ->
//! Aggregate`) into `goose-exec`, preserving `MemoryPool`, `SpillArbiter`, `ExecutionProfile`,
//! and `HAVING` / disjoint-range ownership contracts with seamless fallback to `HashAggExec`.

use std::sync::Arc;

use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Schema;
use goose_vector::RowVector;
use parking_lot::Mutex;

use crate::engine::ExecutionContext;
use crate::engine::grouping::ranges::Ownership;
use crate::engine::grouping::sink::AggregateSink;
use crate::engine::grouping::standard::finalize_standard_grouping_states;
use crate::engine::steps::PipelineSource;
use crate::engine::steps::StreamStep;
use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::metrics::OperatorMetrics;
use crate::operators::filter::FilterOp;
use crate::operators::hash_agg::DriverAggState;
use crate::operators::hash_agg::HashAggExec;
use crate::operators::hash_agg::HashAggMode;
use crate::operators::hash_agg::spill::AggSpillCoordinator;
use crate::operators::project::ProjectOp;
use crate::pool::MorselThreadPool;
use crate::primitives::key_pack::KeyPackLayout;
use crate::primitives::key_pack::PackedKeyWidth;
use crate::primitives::lane_ir::KernelErrorKind;
use crate::primitives::lane_ir::LaneLowerer;
use crate::primitives::lane_ir::LaneProgram;
use crate::primitives::lane_ir::LaneType;
use crate::primitives::lane_ir::Reg;
use crate::primitives::lane_ir::TILE_LANES;
use crate::primitives::lane_ir::TileRegisterFile;
use crate::primitives::lane_ir::eval_tile;
use crate::primitives::open_addr::MIN_TABLE_SLOTS;
use crate::primitives::open_addr::OpenAddrTable64;
use crate::primitives::open_addr::OpenAddrTable128;
use crate::primitives::open_addr::max_groups_for_slots;
use crate::primitives::scatter_agg::PrimitiveAccSpec;
use crate::primitives::scatter_agg::PrimitiveAccTable;
use crate::primitives::scatter_agg::global_reduce;
use crate::primitives::scatter_agg::ingest_tile_grouped_64;
use crate::primitives::scatter_agg::ingest_tile_grouped_128;
use crate::primitives::scatter_agg::required_arg_lane_type;
use crate::primitives::span::ErrorBitmapBuf;
use crate::primitives::span::HostBatchView;
use crate::spill_arbiter::SpillConsumer;
use crate::spill_arbiter::SpillRegistration;
use crate::spill_arbiter::SpillWork;
use crate::spill_buffer::BatchStream;
use crate::spill_buffer::SpillableBatchBuffer;

/// Returns whether the fused primitives fast path is enabled (default `true`; disable via
/// `GOOSE_EXEC_PRIMITIVES=0` for diagnostic A/B comparisons).
pub(crate) fn primitives_enabled() -> bool {
    !matches!(
        goose_ir::GlobalContext::current()
            .env_var("GOOSE_EXEC_PRIMITIVES")
            .as_deref(),
        Some("0" | "false" | "FALSE" | "off" | "OFF")
    )
}

/// Fused trailing step retained for runtime fallback replay and profile metrics attribution.
pub(crate) enum FusedTailStep {
    Filter { op: FilterOp },
    Project { op: ProjectOp },
}

/// Maximum number of groups emitted per partial-state chunk during fallback or spill migration
/// so a tight `MemoryPool` never needs to materialize an entire hash table in one `RowVector`.
const PARTIAL_CHUNK_GROUPS: usize = 512;

/// Per-driver L2 cardinality watermark for handing high-cardinality multi-driver grouping
/// over to `HashAggExec`'s lock-free radix partitioner.
const RADIX_HANDOFF_MIN_GROUPS: usize = 32_768;

/// Compiled single-pipeline fused plan (`Filter* -> Project* -> Aggregate`).
pub struct FusedAggPlan {
    pub agg_exec: Arc<HashAggExec>,
    pub program: LaneProgram,
    pub key_layout: Option<KeyPackLayout>,
    pub key_reg: Option<Reg>,
    pub hash_reg: Option<Reg>,
    pub agg_specs: Vec<PrimitiveAccSpec>,
    pub agg_arg_regs: Vec<Option<Reg>>,
    pub allow_segmented: bool,
    pub radix_fallback_enabled: bool,
    pub est_acc_bytes_per_group: usize,
    pub(crate) tail_steps: Vec<FusedTailStep>,
}

impl FusedAggPlan {
    /// Attempts to compile `tail_steps` (pure `Filter`/`Project`) + `agg_exec` into a
    /// fused primitive execution plan. Returns `None` cleanly if any expression, key type,
    /// or aggregate falls outside the primitive subset.
    pub(crate) fn try_compile(
        agg_exec: &Arc<HashAggExec>,
        tail_input_schema: &Schema,
        tail_steps: &[StreamStep],
        num_drivers: usize,
    ) -> Option<Arc<Self>> {
        // Keep `FusedAggPlan` restricted to `HashAggMode::Single`: `HashAggExec(Partial)`
        // preserves its L2-bounded `Partitioned` promotion and high-cardinality protection while
        // avoiding dead-lane `Project`/`PackKey`/`HashMix` work on low-selectivity inputs.
        if !primitives_enabled()
            || agg_exec.mode != HashAggMode::Single
            || agg_exec.positional_groups
            || agg_exec.output_schema.len() != agg_exec.key_types.len() + agg_exec.agg_specs.len()
        {
            return None;
        }

        // Convert every aggregate spec into its POD primitive descriptor.
        let mut prim_specs = Vec::with_capacity(agg_exec.agg_specs.len());
        for spec in agg_exec.agg_specs.iter() {
            prim_specs.push(PrimitiveAccSpec::from_agg_spec(spec)?);
        }

        // Lower Filter* / Project* chain into one SSA LaneProgram.
        let mut lowerer = LaneLowerer::new(tail_input_schema);
        let mut cur_schema = tail_input_schema.clone();
        let mut saved_steps = Vec::with_capacity(tail_steps.len());
        for step in tail_steps {
            match step {
                StreamStep::Filter { op, .. } => {
                    lowerer.lower_filter(&op.predicate, &cur_schema)?;
                    saved_steps.push(FusedTailStep::Filter {
                        op: op.clone_with_metrics(Arc::clone(&op.metrics)),
                    });
                }
                StreamStep::Project { op, .. } => {
                    lowerer.lower_project(&op.exprs, &cur_schema)?;
                    let prev_schema = cur_schema;
                    cur_schema = op.output_schema.as_ref().clone();
                    saved_steps.push(FusedTailStep::Project {
                        op: ProjectOp::new_compiled(
                            op.exprs.clone(),
                            &prev_schema,
                            Arc::clone(&op.output_schema),
                            Arc::clone(&op.metrics),
                        ),
                    });
                }
                _ => return None,
            }
        }

        // Lower group keys (if grouped).
        let (key_layout, key_reg, hash_reg) = if agg_exec.group_exprs.is_empty() {
            (None, None, None)
        } else {
            let non_null: Vec<bool> = agg_exec
                .group_exprs
                .iter()
                .map(|e| match e {
                    goose_ir::Expr::Column {
                        id,
                        qualifier,
                        name,
                        ..
                    } => cur_schema
                        .resolve_column(*id, qualifier.as_deref(), name)
                        .is_some_and(|idx| !cur_schema.field(idx).nullable),
                    _ => false,
                })
                .collect();
            let layout = KeyPackLayout::plan(&agg_exec.key_types, &non_null)?;
            let mut key_vals = Vec::with_capacity(agg_exec.group_exprs.len());
            for (expr, field) in agg_exec.group_exprs.iter().zip(layout.fields.iter()) {
                let val = if field.inline_str_max_bytes > 0 {
                    lowerer.lower_str_key(expr, &cur_schema, field.inline_str_max_bytes)?
                } else {
                    lowerer.lower_expr(expr, &cur_schema)?
                };
                key_vals.push(val);
            }
            let (kr, hr) = lowerer.emit_key_pack_and_hash(&layout, &key_vals)?;
            (Some(layout), Some(kr), Some(hr))
        };

        // Lower aggregate argument expressions (sharing CSE subexpressions across aggs!).
        let mut agg_arg_regs = Vec::with_capacity(prim_specs.len());
        for (spec, prim) in agg_exec.agg_specs.iter().zip(prim_specs.iter()) {
            match &spec.arg_expr {
                None => agg_arg_regs.push(None),
                Some(arg_expr) => {
                    let mut val = lowerer.lower_expr(arg_expr, &cur_schema)?;
                    if matches!(prim, PrimitiveAccSpec::AvgF64) && val.lane_ty != LaneType::F64 {
                        // Coerce Float32 / UInt64 inputs to F64 for AvgF64.
                        let cast_expr = goose_ir::Expr::Cast {
                            expr: Box::new(arg_expr.clone()),
                            data_type: DataType::Float64,
                        };
                        val = lowerer.lower_expr(&cast_expr, &cur_schema)?;
                    }
                    if let Some(req_ty) = required_arg_lane_type(prim) {
                        let compatible = val.lane_ty == req_ty
                            || (matches!(prim, PrimitiveAccSpec::AvgI64)
                                && val.lane_ty == LaneType::U64);
                        if !compatible {
                            return None;
                        }
                    }
                    agg_arg_regs.push(Some(val.reg));
                }
            }
        }

        let program = lowerer.finish(0);
        let allow_segmented = key_layout
            .as_ref()
            .is_some_and(|l| l.width == PackedKeyWidth::U64)
            && prim_specs
                .iter()
                .all(PrimitiveAccSpec::supports_segmented_reduce);
        let est_acc_bytes_per_group: usize = prim_specs
            .iter()
            .map(PrimitiveAccSpec::bytes_per_group)
            .sum();

        let radix_fallback_enabled =
            key_layout.is_some() && num_drivers > 1 && agg_exec.radix_enabled();

        Some(Arc::new(Self {
            agg_exec: Arc::clone(agg_exec),
            program,
            key_layout,
            key_reg,
            hash_reg,
            agg_specs: prim_specs,
            agg_arg_regs,
            allow_segmented,
            radix_fallback_enabled,
            est_acc_bytes_per_group,
            tail_steps: saved_steps,
        }))
    }
}

/// Computes the output schema of `source`, returning `None` if unavailable.
pub(crate) fn pipeline_source_schema(source: &PipelineSource<'_>) -> Option<Schema> {
    match source {
        PipelineSource::Union(_, schema, _) => Some(schema.as_ref().clone()),
        PipelineSource::Grace { source, .. } => Some(source.output_schema.as_ref().clone()),
        PipelineSource::CoPartitionedAggJoin { .. } => None,
        PipelineSource::Table { output_schema, .. }
        | PipelineSource::ExchangeStream { output_schema, .. } => {
            Some(output_schema.as_ref().clone())
        }
        PipelineSource::Materialized { schema, .. } => Some(schema.clone()),
    }
}

/// Computes the output schema after executing `prefix_steps` on `base_schema`.
pub(crate) fn prefix_steps_schema(
    base_schema: &Schema,
    prefix_steps: &[StreamStep],
) -> Option<Schema> {
    let mut cur = base_schema.clone();
    for step in prefix_steps {
        match step {
            StreamStep::RuntimeFilter { .. }
            | StreamStep::UnionSemiFilter { .. }
            | StreamStep::Filter { .. }
            | StreamStep::Limit { .. } => {}
            StreamStep::Project { op, .. } => {
                cur = op.output_schema.as_ref().clone();
            }
            StreamStep::FusedFilterProject(op) => {
                cur = op.output_schema().as_ref().clone();
            }
            StreamStep::ElidedJoinProject { output_schema, .. }
            | StreamStep::HashJoinProbe { output_schema, .. } => {
                cur = output_schema.as_ref().clone();
            }
            StreamStep::RowNumbers { schema, .. } => {
                cur = schema.as_ref().clone();
            }
            _ => return None,
        }
    }
    Some(cur)
}

pub enum PrimitiveMode {
    Global {
        accs: PrimitiveAccTable,
        has_rows: bool,
    },
    Grouped64 {
        table: OpenAddrTable64,
        accs: PrimitiveAccTable,
    },
    Grouped128 {
        table: OpenAddrTable128,
        accs: PrimitiveAccTable,
    },
}

impl PrimitiveMode {
    fn has_groups(&self) -> bool {
        match self {
            Self::Global { has_rows, .. } => *has_rows,
            Self::Grouped64 { table, .. } => table.num_groups() > 0,
            Self::Grouped128 { table, .. } => table.num_groups() > 0,
        }
    }

    fn num_groups(&self) -> usize {
        match self {
            Self::Global { has_rows, .. } => usize::from(*has_rows),
            Self::Grouped64 { table, .. } => table.num_groups(),
            Self::Grouped128 { table, .. } => table.num_groups(),
        }
    }

    fn approx_memory_bytes(&self) -> usize {
        match self {
            Self::Global { accs, .. } => accs.approx_memory_bytes(),
            Self::Grouped64 { table, accs } => {
                table.approx_memory_bytes() + accs.approx_memory_bytes()
            }
            Self::Grouped128 { table, accs } => {
                table.approx_memory_bytes() + accs.approx_memory_bytes()
            }
        }
    }

    /// Streams accumulated state as bounded partial-state `RowVector` chunks (at most
    /// [`PARTIAL_CHUNK_GROUPS`] groups per chunk) into `on_chunk`, avoiding whole-table
    /// peak allocations during fallback or spill migration.
    fn for_each_partial_chunk(
        &self,
        plan: &FusedAggPlan,
        mut on_chunk: impl FnMut(RowVector) -> exn::Result<(), ExecError>,
    ) -> exn::Result<(), ExecError> {
        let partial_schema = plan.agg_exec.partial_state_schema();
        match self {
            Self::Global { accs, has_rows } => {
                if !*has_rows {
                    return Ok(());
                }
                let mut cols = Vec::with_capacity(partial_schema.len());
                for (col, spec) in accs.cols.iter().zip(plan.agg_exec.agg_specs.iter()) {
                    cols.extend(col.emit_slice(0, 1, spec, HashAggMode::Partial)?);
                }
                let batch = RowVector::new_with_rows(partial_schema, cols, 1)
                    .map_err(ExecError::from_vector)?;
                on_chunk(batch)
            }
            Self::Grouped64 { table, accs } => {
                emit_grouped_64_partial_chunks(table, accs, plan, &partial_schema, &mut on_chunk)
            }
            Self::Grouped128 { table, accs } => {
                emit_grouped_128_partial_chunks(table, accs, plan, &partial_schema, &mut on_chunk)
            }
        }
    }
}

fn emit_grouped_64_partial_chunks(
    table: &OpenAddrTable64,
    accs: &PrimitiveAccTable,
    plan: &FusedAggPlan,
    partial_schema: &Arc<Schema>,
    on_chunk: &mut impl FnMut(RowVector) -> exn::Result<(), ExecError>,
) -> exn::Result<(), ExecError> {
    let ng = table.num_groups();
    if ng == 0 {
        return Ok(());
    }
    let layout = plan.key_layout.as_ref().expect("grouped layout");
    let mut start = 0usize;
    while start < ng {
        let len = (ng - start).min(PARTIAL_CHUNK_GROUPS);
        let slice_null = table
            .null_group
            .filter(|&g| (start..start + len).contains(&(g as usize)))
            .map(|g| g - start as u32);
        let mut cols = layout.unpack_u64_keys(&table.keys[start..start + len], slice_null);
        for (col, spec) in accs.cols.iter().zip(plan.agg_exec.agg_specs.iter()) {
            cols.extend(col.emit_slice(start, len, spec, HashAggMode::Partial)?);
        }
        let batch = RowVector::new_with_rows(Arc::clone(partial_schema), cols, len)
            .map_err(ExecError::from_vector)?;
        on_chunk(batch)?;
        start += len;
    }
    Ok(())
}

fn emit_grouped_128_partial_chunks(
    table: &OpenAddrTable128,
    accs: &PrimitiveAccTable,
    plan: &FusedAggPlan,
    partial_schema: &Arc<Schema>,
    on_chunk: &mut impl FnMut(RowVector) -> exn::Result<(), ExecError>,
) -> exn::Result<(), ExecError> {
    let ng = table.num_groups();
    if ng == 0 {
        return Ok(());
    }
    let layout = plan.key_layout.as_ref().expect("grouped layout");
    let mut start = 0usize;
    while start < ng {
        let len = (ng - start).min(PARTIAL_CHUNK_GROUPS);
        let slice_null = table
            .null_group
            .filter(|&g| (start..start + len).contains(&(g as usize)))
            .map(|g| g - start as u32);
        let mut cols = layout.unpack_w128_keys(&table.keys[start..start + len], slice_null);
        for (col, spec) in accs.cols.iter().zip(plan.agg_exec.agg_specs.iter()) {
            cols.extend(col.emit_slice(start, len, spec, HashAggMode::Partial)?);
        }
        let batch = RowVector::new_with_rows(Arc::clone(partial_schema), cols, len)
            .map_err(ExecError::from_vector)?;
        on_chunk(batch)?;
        start += len;
    }
    Ok(())
}

pub struct PrimitiveDriverInner {
    pub mode: PrimitiveMode,
    regs: TileRegisterFile,
    err_buf: ErrorBitmapBuf,
}

impl PrimitiveDriverInner {
    fn new(plan: &FusedAggPlan) -> Self {
        let mode = match &plan.key_layout {
            None => {
                let mut accs = PrimitiveAccTable::new(&plan.agg_specs, 1);
                accs.resize_groups(1);
                PrimitiveMode::Global {
                    accs,
                    has_rows: false,
                }
            }
            Some(layout) => match layout.width {
                PackedKeyWidth::U64 => PrimitiveMode::Grouped64 {
                    table: OpenAddrTable64::with_slot_capacity(MIN_TABLE_SLOTS),
                    accs: PrimitiveAccTable::new(&plan.agg_specs, MIN_TABLE_SLOTS),
                },
                PackedKeyWidth::W128 => PrimitiveMode::Grouped128 {
                    table: OpenAddrTable128::with_slot_capacity(MIN_TABLE_SLOTS),
                    accs: PrimitiveAccTable::new(&plan.agg_specs, MIN_TABLE_SLOTS),
                },
            },
        };
        Self {
            mode,
            regs: TileRegisterFile::for_program(&plan.program),
            err_buf: ErrorBitmapBuf::with_capacity(TILE_LANES),
        }
    }
}

enum DriverStateKind {
    Primitive(Box<PrimitiveDriverInner>),
    Fallback(Box<AggregateSink>),
}

pub struct FusedAggDriver {
    plan: Arc<FusedAggPlan>,
    state: DriverStateKind,
    reservation: MemoryReservation,
    spill: Option<Arc<AggSpillCoordinator>>,
    pool: Option<Arc<MemoryPool>>,
    rows_seen: u64,
}

impl FusedAggDriver {
    fn new(
        plan: Arc<FusedAggPlan>,
        spill: Option<Arc<AggSpillCoordinator>>,
        pool: Option<Arc<MemoryPool>>,
    ) -> exn::Result<Self, ExecError> {
        let mut reservation = MemoryReservation::new(pool.clone(), "FusedPrimitivesAgg");
        let initial = match &plan.key_layout {
            None => plan.est_acc_bytes_per_group,
            Some(layout) => {
                let key_bytes = match layout.width {
                    PackedKeyWidth::U64 => size_of::<u64>(),
                    PackedKeyWidth::W128 => size_of::<u128>(),
                };
                MIN_TABLE_SLOTS * (size_of::<u32>() + plan.est_acc_bytes_per_group)
                    + max_groups_for_slots(MIN_TABLE_SLOTS) as usize
                        * (key_bytes + size_of::<u64>())
            }
        };
        if let Some(pool) = spill.as_ref().and(pool.as_ref()) {
            pool.spill_arbiter.retry(
                || reservation.try_resize(initial),
                || crate::operators::hash_agg::spill::check_cancelled(None, None),
            )?;
        } else {
            reservation.try_resize(initial)?;
        }
        let inner = PrimitiveDriverInner::new(&plan);
        debug_assert_eq!(initial, inner.mode.approx_memory_bytes());
        Ok(Self {
            plan,
            state: DriverStateKind::Primitive(Box::new(inner)),
            reservation,
            spill,
            pool,
            rows_seen: 0,
        })
    }

    fn ingest(&mut self, batch: RowVector, flow_bytes: Option<u64>) -> exn::Result<(), ExecError> {
        let in_rows = batch.active_rows() as u64;
        if batch.num_rows == 0 || in_rows == 0 {
            return Ok(());
        }

        if let DriverStateKind::Fallback(agg_sink) = &mut self.state {
            return replay_tail_steps_into_fallback(
                &self.plan.tail_steps,
                batch,
                flow_bytes,
                agg_sink,
            );
        }

        let flow_active = crate::flow::is_active();
        let batch_bytes = if flow_active {
            flow_bytes.unwrap_or_else(|| batch.decoded_bytes() as u64)
        } else {
            0
        };
        let global = goose_ir::GlobalContext::current();
        let t0_ns = global.monotonic_ns();
        if flow_active {
            self.plan.agg_exec.metrics.add_bytes_in(batch_bytes);
        }

        let Some(view) = HostBatchView::from_row_vector(&batch, Some(&self.plan.program.used_cols))
        else {
            self.transition_to_fallback()?;
            let DriverStateKind::Fallback(agg_sink) = &mut self.state else {
                unreachable!()
            };
            return replay_tail_steps_into_fallback(
                &self.plan.tail_steps,
                batch,
                flow_bytes,
                agg_sink,
            );
        };

        let DriverStateKind::Primitive(inner) = &mut self.state else {
            unreachable!()
        };

        let cols = view.cols_slice();
        let sel = view.sel_slice();
        let total = view.active_len() as usize;
        let nullable_direct = self.plan.key_layout.as_ref().is_some_and(|l| {
            (l.direct_single_64 || l.direct_single_128) && l.fields[0].has_null_bit
        });

        inner.err_buf.reset(TILE_LANES);
        let mut surviving_rows = 0u64;
        let mut empty_outs: [crate::primitives::span::MutColumnSpan; 0] = [];
        let mut base = 0usize;
        let mut need_fallback_from_tile: Option<usize> = None;

        while base < total {
            let tile_len = (total - base).min(TILE_LANES);
            // SAFETY: `view` stays alive across the loop and covers `0..total`.
            let outcome = unsafe {
                eval_tile(
                    &self.plan.program,
                    cols,
                    &mut empty_outs,
                    sel,
                    base,
                    tile_len,
                    &mut inner.regs,
                )
            };
            if outcome.error_mask != 0 {
                if outcome.error_kind == KernelErrorKind::InlineStringTooLong {
                    need_fallback_from_tile = Some(base);
                    break;
                }
                return Err(exn::Exn::new(outcome.error_kind.into_exec_error()));
            }
            let active = outcome.active_mask;
            if active != 0 {
                surviving_rows += active.count_ones() as u64;
                match &mut inner.mode {
                    PrimitiveMode::Global { accs, has_rows } => {
                        *has_rows = true;
                        global_reduce(accs, &self.plan.agg_arg_regs, &inner.regs, active, tile_len);
                    }
                    PrimitiveMode::Grouped64 { table, accs } => {
                        let key_reg = self.plan.key_reg.expect("grouped key_reg");
                        let hash_reg = self.plan.hash_reg.expect("grouped hash_reg");
                        let est_acc = self.plan.est_acc_bytes_per_group;
                        let res = &mut self.reservation;
                        let grow_res = ingest_tile_grouped_64(
                            table,
                            accs,
                            &self.plan.agg_arg_regs,
                            &inner.regs,
                            key_reg,
                            hash_reg,
                            active,
                            tile_len,
                            nullable_direct,
                            self.plan.allow_segmented,
                            |tbl, cur_accs| {
                                let delta = tbl.next_grow_delta_bytes().saturating_add(
                                    (tbl.max_groups as usize).saturating_mul(est_acc),
                                );
                                let target = tbl
                                    .approx_memory_bytes()
                                    .saturating_add(cur_accs.approx_memory_bytes())
                                    .saturating_add(delta);
                                res.try_resize(target)
                            },
                        );
                        if let Err(err) = grow_res {
                            if err.code == ErrorCode::MemoryLimitExceeded && self.spill.is_some() {
                                need_fallback_from_tile = Some(base);
                                break;
                            }
                            return Err(err);
                        }
                    }
                    PrimitiveMode::Grouped128 { table, accs } => {
                        let key_reg = self.plan.key_reg.expect("grouped key_reg");
                        let hash_reg = self.plan.hash_reg.expect("grouped hash_reg");
                        let est_acc = self.plan.est_acc_bytes_per_group;
                        let res = &mut self.reservation;
                        let grow_res = ingest_tile_grouped_128(
                            table,
                            accs,
                            &self.plan.agg_arg_regs,
                            &inner.regs,
                            key_reg,
                            hash_reg,
                            active,
                            tile_len,
                            nullable_direct,
                            |tbl, cur_accs| {
                                let delta = tbl.next_grow_delta_bytes().saturating_add(
                                    (tbl.max_groups as usize).saturating_mul(est_acc),
                                );
                                let target = tbl
                                    .approx_memory_bytes()
                                    .saturating_add(cur_accs.approx_memory_bytes())
                                    .saturating_add(delta);
                                res.try_resize(target)
                            },
                        );
                        if let Err(err) = grow_res {
                            if err.code == ErrorCode::MemoryLimitExceeded && self.spill.is_some() {
                                need_fallback_from_tile = Some(base);
                                break;
                            }
                            return Err(err);
                        }
                    }
                }
            }
            base += tile_len;
        }

        // Attribute fused filter/project step metrics and post-filter aggregate input rows.
        self.plan.agg_exec.metrics.add_rows_in(surviving_rows);
        if surviving_rows > 0 || self.plan.tail_steps.is_empty() {
            self.plan.agg_exec.metrics.add_batches_in(1);
        }
        let mut cur_rows = in_rows;
        for step in &self.plan.tail_steps {
            match step {
                FusedTailStep::Filter { op } => {
                    op.metrics.add_rows_in(cur_rows);
                    op.metrics.add_batches_in(1);
                    op.metrics.add_rows_out(surviving_rows);
                    if surviving_rows > 0 {
                        op.metrics.add_batches_out(1);
                    }
                    if flow_active {
                        op.metrics.add_bytes_in(batch_bytes);
                        if surviving_rows > 0 {
                            let est_out = ((batch_bytes as u128 * surviving_rows as u128)
                                / cur_rows.max(1) as u128)
                                .max(1) as u64;
                            op.metrics.add_output_bytes(est_out);
                        }
                    }
                    cur_rows = surviving_rows;
                }
                FusedTailStep::Project { op } => {
                    op.metrics.add_rows_in(cur_rows);
                    op.metrics.add_batches_in(1);
                    op.metrics.add_rows_out(cur_rows);
                    op.metrics.add_batches_out(1);
                    if flow_active {
                        op.metrics.add_bytes_in(batch_bytes);
                        op.metrics.add_output_bytes(batch_bytes);
                    }
                }
            }
        }
        self.plan
            .agg_exec
            .metrics
            .add_wall_ns(global.monotonic_ns().saturating_sub(t0_ns));

        self.rows_seen = self.rows_seen.saturating_add(surviving_rows);

        if let Some(failed_base) = need_fallback_from_tile {
            // Only replay the unprocessed remainder of this batch after migrating
            // already-ingested tiles into the fallback `AggregateSink`.
            self.transition_to_fallback()?;
            let remainder = slice_unprocessed_rows(&batch, failed_base);
            let DriverStateKind::Fallback(agg_sink) = &mut self.state else {
                unreachable!()
            };
            return replay_tail_steps_into_fallback(
                &self.plan.tail_steps,
                remainder,
                None,
                agg_sink,
            );
        }

        // Hand off high-cardinality multi-driver grouping to `HashAggExec`'s lock-free radix
        // partitioner once per-driver groups cross the L2 watermark with >= 75% uniqueness
        // (matching `HashAggExec::Radix` so moderate-cardinality groups stay in L2 primitive
        // tables).
        if self.plan.radix_fallback_enabled
            && let DriverStateKind::Primitive(inner) = &self.state
        {
            let ng = inner.mode.num_groups();
            if ng >= RADIX_HANDOFF_MIN_GROUPS
                && (ng as u64).saturating_mul(4) >= self.rows_seen.saturating_mul(3)
            {
                return self.transition_to_fallback();
            }
        }

        let current_bytes = match &self.state {
            DriverStateKind::Primitive(inner) => inner.mode.approx_memory_bytes(),
            DriverStateKind::Fallback(_) => 0,
        };
        if let Err(err) = self.reservation.try_resize(current_bytes) {
            if err.code == ErrorCode::MemoryLimitExceeded && self.spill.is_some() {
                self.transition_to_fallback()?;
            } else {
                return Err(err);
            }
        }
        Ok(())
    }

    /// Migrates accumulated primitive state into an unregistered `AggregateSink` in bounded
    /// chunks (or streams directly into `AggSpillCoordinator` if `work` is provided or memory
    /// admission fails under tight pools). Uses `AggregateSink::new_unregistered` so
    /// `FusedAggDriver` retains a single `SpillRegistration` and never re-enters
    /// `SpillArbiter::arbitration.lock()`.
    fn transition_to_fallback(&mut self) -> exn::Result<(), ExecError> {
        self.transition_to_fallback_inner(None)
    }

    fn transition_to_fallback_inner(
        &mut self,
        mut spill_work: Option<&mut SpillWork>,
    ) -> exn::Result<(), ExecError> {
        if matches!(self.state, DriverStateKind::Fallback(_)) {
            return Ok(());
        }
        let prev = std::mem::replace(
            &mut self.state,
            DriverStateKind::Fallback(Box::new(AggregateSink::new_unregistered(
                Arc::clone(&self.plan.agg_exec),
                self.spill.clone(),
                self.pool.clone(),
            ))),
        );
        self.reservation.clear();
        let DriverStateKind::Primitive(inner) = prev else {
            return Ok(());
        };
        let DriverStateKind::Fallback(agg_sink) = &mut self.state else {
            unreachable!()
        };
        let spill = self.spill.as_ref();
        let mut direct_spill = spill_work.is_some() && spill.is_some();
        let mut hash_buf = Vec::new();
        inner.mode.for_each_partial_chunk(&self.plan, |chunk| {
            if direct_spill {
                let sp = spill.expect("direct_spill requires spill coordinator");
                return sp.spill_partial_batch(chunk, &mut hash_buf, spill_work.as_deref_mut());
            }
            match agg_sink.ingest_partial(&chunk) {
                Ok(()) => Ok(()),
                Err(err) if err.code == ErrorCode::MemoryLimitExceeded && spill.is_some() => {
                    let sp = spill.unwrap();
                    agg_sink.flush_memory()?;
                    direct_spill = true;
                    sp.spill_partial_batch(chunk, &mut hash_buf, spill_work.as_deref_mut())
                }
                Err(err) => Err(err),
            }
        })?;
        if direct_spill && let Some(sp) = spill {
            if spill_work.is_some() {
                sp.flush_staged_with(spill_work)?;
            } else {
                sp.flush_staged()?;
            }
        }
        drop(inner);
        Ok(())
    }
}

fn slice_unprocessed_rows(batch: &RowVector, start_active: usize) -> RowVector {
    if start_active == 0 {
        return batch.clone();
    }
    if batch.selection.is_none() {
        return batch.slice(start_active, batch.num_rows - start_active);
    }
    let indices = batch.selection.as_ref().expect("selection").to_indices();
    batch.take(&indices[start_active..])
}

fn replay_tail_steps_into_fallback(
    steps: &[FusedTailStep],
    mut batch: RowVector,
    flow_bytes: Option<u64>,
    agg_sink: &mut AggregateSink,
) -> exn::Result<(), ExecError> {
    for step in steps {
        match step {
            FusedTailStep::Filter { op } => match op.process(batch)? {
                Some(b) => batch = b,
                None => return Ok(()),
            },
            FusedTailStep::Project { op } => {
                batch = op.process(batch)?;
            }
        }
    }
    agg_sink.ingest(&batch, flow_bytes)
}

impl SpillConsumer for Mutex<FusedAggDriver> {
    fn reclaimable_bytes(&self) -> usize {
        let driver = self.lock();
        match &driver.state {
            DriverStateKind::Primitive(inner) if inner.mode.has_groups() => {
                driver.reservation.releasable_charge()
            }
            DriverStateKind::Fallback(agg_sink) => agg_sink.reclaimable_bytes(),
            _ => 0,
        }
    }

    fn spill(&self, work: &mut SpillWork) -> exn::Result<usize, ExecError> {
        let mut driver = self.lock();
        match &mut driver.state {
            DriverStateKind::Primitive(inner) => {
                if !inner.mode.has_groups() {
                    return Ok(0);
                }
                let freed = driver.reservation.releasable_charge();
                if freed == 0 {
                    return Ok(0);
                }
                // Stream primitive state straight to radix spill files without building an
                // intermediate `DriverAggState` hash table while the pool is already full.
                driver.transition_to_fallback_inner(Some(work))?;
                Ok(freed)
            }
            DriverStateKind::Fallback(agg_sink) => agg_sink.spill_with_work(work),
        }
    }
}

/// Per-driver sink variant wired into `DriverSink::FusedPrimitives`.
pub enum FusedAggSink {
    // Pipeline sink construction is infallible. Report admission failure even on empty input.
    Failed(ExecError),
    Local(Box<FusedAggDriver>),
    Spillable(Arc<Mutex<FusedAggDriver>>, SpillRegistration),
}

/// Finished per-driver outcome passed from pipeline execution to finalization.
pub enum FusedDriverOutcome {
    Primitive(Box<PrimitiveDriverInner>, MemoryReservation),
    Fallback(Box<DriverAggState>, MemoryReservation),
}

#[cfg(feature = "test-utils")]
impl HashAggExec {
    pub fn fused_sink(
        self: &Arc<Self>,
        input: &Schema,
        pool: Arc<MemoryPool>,
    ) -> Option<FusedAggSink> {
        let plan = FusedAggPlan::try_compile(self, input, &[], 1)?;
        Some(FusedAggSink::new(plan, None, Some(pool)))
    }

    /// Aggregates each element of `inputs` in a driver of its own and merges the drivers.
    pub fn fused_merge(
        self: &Arc<Self>,
        inputs: Vec<RowVector>,
        ctx: &ExecutionContext<'_>,
    ) -> exn::Result<Vec<RowVector>, ExecError> {
        let drivers = inputs.len();
        let plan = FusedAggPlan::try_compile(self, &inputs[0].schema, &[], drivers)
            .expect("fusible aggregate");
        let spill = ctx.spill_runtime.as_ref().map(|runtime| {
            Arc::new(AggSpillCoordinator::new(
                Arc::clone(self),
                Arc::clone(runtime),
                ctx.config.batch_size,
                ctx.memory_pool.as_deref(),
                drivers,
            ))
        });
        let mut sinks = Vec::with_capacity(drivers);
        for input in inputs {
            let mut sink =
                FusedAggSink::new(Arc::clone(&plan), spill.clone(), ctx.memory_pool.clone());
            sink.ingest(input, None)?;
            sinks.push(sink);
        }
        let outcomes = sinks
            .into_iter()
            .map(FusedAggSink::finish)
            .collect::<Result<_, _>>()?;
        let merged =
            finalize_fused_primitives(&plan, spill.as_ref(), outcomes, None, None, false, ctx)?;
        std::iter::from_fn(|| merged.next_batch().transpose()).collect()
    }
}

impl FusedAggSink {
    pub fn new(
        plan: Arc<FusedAggPlan>,
        spill: Option<Arc<AggSpillCoordinator>>,
        pool: Option<Arc<MemoryPool>>,
    ) -> Self {
        let arbiter = spill.as_ref().and(pool.as_ref()).map(|p| &p.spill_arbiter);
        let driver = match FusedAggDriver::new(plan, spill, pool.clone()) {
            Ok(driver) => driver,
            Err(err) => return Self::Failed((*err).clone()),
        };
        match arbiter {
            Some(arbiter) => {
                let state = Arc::new(Mutex::new(driver));
                let registration = arbiter.register(&state);
                Self::Spillable(state, registration)
            }
            None => Self::Local(Box::new(driver)),
        }
    }

    pub fn ingest(
        &mut self,
        batch: RowVector,
        flow_bytes: Option<u64>,
    ) -> exn::Result<(), ExecError> {
        match self {
            Self::Failed(err) => Err(err.clone().into()),
            Self::Local(d) => d.ingest(batch, flow_bytes),
            Self::Spillable(d, _) => d.lock().ingest(batch, flow_bytes),
        }
    }

    pub fn flush_memory(&mut self) -> exn::Result<(), ExecError> {
        match self {
            Self::Failed(err) => Err(err.clone().into()),
            Self::Local(_) => Ok(()),
            Self::Spillable(d, _) => {
                let mut driver = d.lock();
                if matches!(&driver.state, DriverStateKind::Primitive(inner) if inner.mode.has_groups())
                {
                    driver.transition_to_fallback()?;
                }
                if let DriverStateKind::Fallback(agg_sink) = &mut driver.state {
                    agg_sink.flush_memory()?;
                }
                Ok(())
            }
        }
    }

    pub fn finish(self) -> exn::Result<FusedDriverOutcome, ExecError> {
        let driver = match self {
            Self::Failed(err) => return Err(err.into()),
            Self::Local(d) => *d,
            Self::Spillable(d, registration) => {
                drop(registration);
                Arc::into_inner(d)
                    .ok_or_else(|| {
                        ExecError::internal("Fused aggregate driver still referenced after detach")
                    })?
                    .into_inner()
            }
        };
        match driver.state {
            DriverStateKind::Primitive(inner) => {
                Ok(FusedDriverOutcome::Primitive(inner, driver.reservation))
            }
            DriverStateKind::Fallback(agg_sink) => {
                let (state, res) = agg_sink.finish()?;
                Ok(FusedDriverOutcome::Fallback(Box::new(state), res))
            }
        }
    }
}

fn ingest_partial_chunk_with_spill(
    agg_exec: &Arc<HashAggExec>,
    spill_coord: Option<&Arc<AggSpillCoordinator>>,
    st: &mut DriverAggState,
    res: &mut MemoryReservation,
    chunk: RowVector,
) -> exn::Result<(), ExecError> {
    match agg_exec.ingest_partial_batch(st, &chunk, Some(res)) {
        Ok(()) => match st.charge_to(res) {
            Err(err)
                if err.code == ErrorCode::MemoryLimitExceeded
                    && let Some(spill) = spill_coord
                    && st.has_groups() =>
            {
                let prev = std::mem::replace(st, agg_exec.new_driver_state());
                spill.spill_driver_state(prev, res, None)?;
                res.clear();
                Ok(())
            }
            other => other,
        },
        Err(err) if err.code == ErrorCode::MemoryLimitExceeded && spill_coord.is_some() => {
            let spill = spill_coord.unwrap();
            if st.has_groups() {
                let prev = std::mem::replace(st, agg_exec.new_driver_state());
                spill.spill_driver_state(prev, res, None)?;
                res.clear();
            }
            // Stream the overflowing partial chunk straight to radix spill files with zero
            // intermediate hash-table admission spike.
            let mut hash_buf = Vec::new();
            spill.spill_partial_batch(chunk, &mut hash_buf, None)?;
            spill.flush_staged()?;
            Ok(())
        }
        Err(err) => Err(err),
    }
}

fn finalize_tables_64_via_fallback(
    plan: &Arc<FusedAggPlan>,
    spill_coord: Option<&Arc<AggSpillCoordinator>>,
    tables: Vec<(OpenAddrTable64, PrimitiveAccTable)>,
    final_filter: Option<&FilterOp>,
    ownership: Option<&Ownership<'_>>,
    nonowner_global: bool,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<BatchStream, ExecError> {
    let partial_schema = plan.agg_exec.partial_state_schema();
    let mut pairs = Vec::with_capacity(tables.len());
    let mut hash_buf = Vec::new();
    for (table, accs) in tables {
        let mut st = plan.agg_exec.new_driver_state();
        let mut res = MemoryReservation::new(ctx.memory_pool.clone(), "FusedPrimitivesFallback");
        emit_grouped_64_partial_chunks(&table, &accs, plan, &partial_schema, &mut |chunk| {
            if let Some(spill) = spill_coord {
                spill.spill_partial_batch(chunk, &mut hash_buf, None)
            } else {
                ingest_partial_chunk_with_spill(
                    &plan.agg_exec,
                    spill_coord,
                    &mut st,
                    &mut res,
                    chunk,
                )
            }
        })?;
        drop(table);
        drop(accs);
        st.finish_ingest(&mut res)?;
        pairs.push((st, res));
    }
    if let Some(spill) = spill_coord {
        spill.flush_staged()?;
    }
    finalize_standard_grouping_states(
        &plan.agg_exec,
        spill_coord,
        pairs,
        final_filter,
        ownership,
        nonowner_global,
        ctx,
    )
}

fn finalize_tables_128_via_fallback(
    plan: &Arc<FusedAggPlan>,
    spill_coord: Option<&Arc<AggSpillCoordinator>>,
    tables: Vec<(OpenAddrTable128, PrimitiveAccTable)>,
    final_filter: Option<&FilterOp>,
    ownership: Option<&Ownership<'_>>,
    nonowner_global: bool,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<BatchStream, ExecError> {
    let partial_schema = plan.agg_exec.partial_state_schema();
    let mut pairs = Vec::with_capacity(tables.len());
    let mut hash_buf = Vec::new();
    for (table, accs) in tables {
        let mut st = plan.agg_exec.new_driver_state();
        let mut res = MemoryReservation::new(ctx.memory_pool.clone(), "FusedPrimitivesFallback");
        emit_grouped_128_partial_chunks(&table, &accs, plan, &partial_schema, &mut |chunk| {
            if let Some(spill) = spill_coord {
                spill.spill_partial_batch(chunk, &mut hash_buf, None)
            } else {
                ingest_partial_chunk_with_spill(
                    &plan.agg_exec,
                    spill_coord,
                    &mut st,
                    &mut res,
                    chunk,
                )
            }
        })?;
        drop(table);
        drop(accs);
        st.finish_ingest(&mut res)?;
        pairs.push((st, res));
    }
    if let Some(spill) = spill_coord {
        spill.flush_staged()?;
    }
    finalize_standard_grouping_states(
        &plan.agg_exec,
        spill_coord,
        pairs,
        final_filter,
        ownership,
        nonowner_global,
        ctx,
    )
}

fn merge_bucket_64_batched(
    merged_t: &mut OpenAddrTable64,
    merged_a: &mut PrimitiveAccTable,
    est_acc_bytes: usize,
    merge_res: &mut MemoryReservation,
    src_t: &OpenAddrTable64,
    src_a: &PrimitiveAccTable,
    src_gids: &[u32],
) -> exn::Result<(), ExecError> {
    let mut keys = [0u64; TILE_LANES];
    let mut hashes = [0u64; TILE_LANES];
    let mut dst_gids = [0u32; TILE_LANES];
    for chunk in src_gids.chunks(TILE_LANES) {
        let cnt = chunk.len();
        let mut valid_mask = u64::MAX;
        for (i, &gid_u32) in chunk.iter().enumerate() {
            let gid = gid_u32 as usize;
            keys[i] = src_t.keys[gid];
            hashes[i] = src_t.hashes[gid];
            if src_t.null_group == Some(gid_u32) {
                valid_mask &= !(1u64 << i);
            }
        }
        let vmask_opt = (valid_mask != u64::MAX).then_some(valid_mask);
        let mut off = 0usize;
        while off < cnt {
            let sub_vmask = vmask_opt.map(|m| m >> off);
            let out = merged_t.probe_bounded(
                &keys[off..cnt],
                &hashes[off..cnt],
                sub_vmask,
                &mut dst_gids[off..cnt],
            );
            off += out.processed;
            if out.needs_grow {
                let delta = merged_t
                    .next_grow_delta_bytes()
                    .saturating_add((merged_t.max_groups as usize).saturating_mul(est_acc_bytes));
                let target = merged_t
                    .approx_memory_bytes()
                    .saturating_add(merged_a.approx_memory_bytes())
                    .saturating_add(delta);
                merge_res.try_resize(target)?;
                merged_t.grow();
            }
        }
        if merged_t.num_groups() > merged_a.num_groups {
            merged_a.resize_groups(merged_t.num_groups());
        }
        for (i, &gid_u32) in chunk.iter().enumerate() {
            merged_a.merge_group_from(dst_gids[i] as usize, src_a, gid_u32 as usize);
        }
    }
    Ok(())
}

fn insert_one_128_reserved(
    table: &mut OpenAddrTable128,
    accs: &PrimitiveAccTable,
    est_acc_bytes: usize,
    res: &mut MemoryReservation,
    key: crate::primitives::span::Wide128,
    hash: u64,
    is_null: bool,
) -> exn::Result<usize, ExecError> {
    if table.num_groups().saturating_add(1) > table.max_groups as usize {
        let delta = table
            .next_grow_delta_bytes()
            .saturating_add((table.max_groups as usize).saturating_mul(est_acc_bytes));
        let target = table
            .approx_memory_bytes()
            .saturating_add(accs.approx_memory_bytes())
            .saturating_add(delta);
        res.try_resize(target)?;
        table.grow();
    }
    Ok(table.insert_one(key, hash, is_null) as usize)
}

/// Finalizes all driver outcomes from a `FusedPrimitives` pipeline run into a `BatchStream`.
pub(crate) fn finalize_fused_primitives(
    plan: &Arc<FusedAggPlan>,
    spill_coord: Option<&Arc<AggSpillCoordinator>>,
    outcomes: Vec<FusedDriverOutcome>,
    final_filter: Option<&FilterOp>,
    ownership: Option<&Ownership<'_>>,
    nonowner_global: bool,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<BatchStream, ExecError> {
    let any_fallback = outcomes
        .iter()
        .any(|o| matches!(o, FusedDriverOutcome::Fallback(..)));
    if any_fallback {
        let mut pairs = Vec::with_capacity(outcomes.len());
        for outcome in outcomes {
            match outcome {
                FusedDriverOutcome::Fallback(st, res) => pairs.push((*st, res)),
                FusedDriverOutcome::Primitive(inner, mut res) => {
                    // Release primitive reservation upfront and stream bounded partial chunks
                    // into `DriverAggState`, spilling on `MemoryLimitExceeded` if configured.
                    res.clear();
                    let mut st = plan.agg_exec.new_driver_state();
                    inner.mode.for_each_partial_chunk(plan, |chunk| {
                        ingest_partial_chunk_with_spill(
                            &plan.agg_exec,
                            spill_coord,
                            &mut st,
                            &mut res,
                            chunk,
                        )
                    })?;
                    drop(inner);
                    st.finish_ingest(&mut res)?;
                    pairs.push((st, res));
                }
            }
        }
        return finalize_standard_grouping_states(
            &plan.agg_exec,
            spill_coord,
            pairs,
            final_filter,
            ownership,
            nonowner_global,
            ctx,
        );
    }

    let t0_ns = goose_ir::GlobalContext::current().monotonic_ns();
    let mut drivers = Vec::with_capacity(outcomes.len());
    let mut reservations = Vec::with_capacity(outcomes.len());
    for outcome in outcomes {
        if let FusedDriverOutcome::Primitive(inner, res) = outcome {
            drivers.push(inner);
            reservations.push(res);
        }
    }

    let batch_size = ctx.config.batch_size.max(1);
    let output_schema = Arc::clone(&plan.agg_exec.output_schema);
    let mut out_batches: Vec<RowVector> = Vec::new();

    if let Some(layout) = &plan.key_layout {
        match layout.width {
            PackedKeyWidth::U64 => {
                let mut tables: Vec<(OpenAddrTable64, PrimitiveAccTable, MemoryReservation)> =
                    drivers
                        .into_iter()
                        .zip(reservations)
                        .filter_map(|(d, res)| match d.mode {
                            PrimitiveMode::Grouped64 { table, accs } if table.num_groups() > 0 => {
                                Some((table, accs, res))
                            }
                            _ => None,
                        })
                        .collect();
                let total_groups: usize = tables.iter().map(|(t, _, _)| t.num_groups()).sum();
                let num_drivers = ctx.config.num_drivers.max(1);
                if tables.len() > 1 && num_drivers > 1 && total_groups > 8_192 {
                    // Single-pass `O(D * G)` bucketing per source table, followed by parallel
                    // per-partition merge under explicit `MemoryPool` reservations.
                    let num_parts = num_drivers.next_power_of_two().min(32);
                    let pmask = num_parts - 1;
                    let bucket_bytes = total_groups.saturating_mul(size_of::<u32>());
                    let mut bucket_res =
                        MemoryReservation::new(ctx.memory_pool.clone(), "FusedPrimitivesBuckets");
                    if let Err(err) = bucket_res.try_resize(bucket_bytes) {
                        if err.code == ErrorCode::MemoryLimitExceeded && spill_coord.is_some() {
                            let bare: Vec<_> = tables.into_iter().map(|(t, a, _)| (t, a)).collect();
                            return finalize_tables_64_via_fallback(
                                plan,
                                spill_coord,
                                bare,
                                final_filter,
                                ownership,
                                nonowner_global,
                                ctx,
                            );
                        }
                        return Err(err);
                    }
                    let tables_ref = &tables;
                    let per_src_buckets: Vec<Vec<Vec<u32>>> =
                        MorselThreadPool::global().map(tables_ref.len(), num_drivers, |src_idx| {
                            let (src_t, _, _) = &tables_ref[src_idx];
                            let ng = src_t.num_groups();
                            let est = (ng / num_parts).saturating_add(16);
                            let mut buckets: Vec<Vec<u32>> =
                                (0..num_parts).map(|_| Vec::with_capacity(est)).collect();
                            for gid in 0..ng {
                                let is_null = src_t.null_group == Some(gid as u32);
                                let part = if is_null {
                                    0
                                } else {
                                    ((src_t.hashes[gid] >> 48) as usize) & pmask
                                };
                                buckets[part].push(gid as u32);
                            }
                            buckets
                        });
                    let part_batches = MorselThreadPool::global().map(
                        num_parts,
                        num_drivers,
                        |p| -> exn::Result<Vec<RowVector>, ExecError> {
                            let part_total: usize =
                                per_src_buckets.iter().map(|b| b[p].len()).sum();
                            if part_total == 0 {
                                return Ok(Vec::new());
                            }
                            let est_groups = part_total.clamp(64, 1 << 20);
                            let init_slots = (est_groups.saturating_mul(2)).next_power_of_two();
                            let init_bytes =
                                init_slots.saturating_mul(size_of::<u32>()).saturating_add(
                                    est_groups.saturating_mul(16 + plan.est_acc_bytes_per_group),
                                );
                            let mut merge_res = MemoryReservation::new(
                                ctx.memory_pool.clone(),
                                "FusedPrimitivesMerge",
                            );
                            merge_res.try_resize(init_bytes)?;
                            let mut merged_t = OpenAddrTable64::with_slot_capacity(init_slots);
                            let mut merged_a = PrimitiveAccTable::new(&plan.agg_specs, est_groups);
                            for (src_idx, (src_t, src_a, _)) in tables_ref.iter().enumerate() {
                                merge_bucket_64_batched(
                                    &mut merged_t,
                                    &mut merged_a,
                                    plan.est_acc_bytes_per_group,
                                    &mut merge_res,
                                    src_t,
                                    src_a,
                                    &per_src_buckets[src_idx][p],
                                )?;
                            }
                            // The tables can outgrow the estimate. A refusal falls back to
                            // spilling below, or fails the query when it cannot spill.
                            merge_res.try_resize(
                                merged_t
                                    .approx_memory_bytes()
                                    .saturating_add(merged_a.approx_memory_bytes()),
                            )?;
                            emit_grouped_64_batches(
                                &merged_t,
                                &merged_a,
                                layout,
                                plan,
                                batch_size,
                                final_filter,
                                ownership,
                                ctx,
                            )
                        },
                    );
                    drop(per_src_buckets);
                    drop(bucket_res);
                    for pb in part_batches {
                        match pb {
                            Ok(batches) => out_batches.extend(batches),
                            Err(err)
                                if err.code == ErrorCode::MemoryLimitExceeded
                                    && spill_coord.is_some() =>
                            {
                                drop(out_batches);
                                let bare: Vec<_> =
                                    tables.into_iter().map(|(t, a, _)| (t, a)).collect();
                                return finalize_tables_64_via_fallback(
                                    plan,
                                    spill_coord,
                                    bare,
                                    final_filter,
                                    ownership,
                                    nonowner_global,
                                    ctx,
                                );
                            }
                            Err(err) => return Err(err),
                        }
                    }
                } else if !tables.is_empty() {
                    // Reuse the largest driver's table AND its existing `MemoryReservation`
                    // so `dst_t + dst_a` is never double-charged during sequential merge.
                    let max_idx = tables
                        .iter()
                        .enumerate()
                        .max_by_key(|(_, (t, _, _))| t.num_groups())
                        .map_or(0, |(i, _)| i);
                    let (mut dst_t, mut dst_a, mut dst_res) = tables.swap_remove(max_idx);
                    let mut remaining = tables.into_iter();
                    while let Some((src_t, src_a, src_res)) = remaining.next() {
                        let ng = src_t.num_groups();
                        let needed_groups = dst_t.num_groups().saturating_add(ng);
                        let mut target_slots = dst_t.slots.len();
                        while (crate::primitives::open_addr::max_groups_for_slots(target_slots)
                            as usize)
                            < needed_groups
                        {
                            target_slots = target_slots.saturating_mul(2);
                        }
                        let target_max =
                            crate::primitives::open_addr::max_groups_for_slots(target_slots)
                                as usize;
                        let target_bytes = target_slots
                            .saturating_mul(size_of::<u32>())
                            .saturating_add(target_max.saturating_mul(size_of::<u64>() * 2))
                            .saturating_add(
                                needed_groups.saturating_mul(plan.est_acc_bytes_per_group),
                            );
                        if let Err(err) = dst_res.try_resize(target_bytes) {
                            if err.code == ErrorCode::MemoryLimitExceeded && spill_coord.is_some() {
                                drop(dst_res);
                                drop(src_res);
                                let mut all = Vec::with_capacity(2 + remaining.len());
                                all.push((dst_t, dst_a));
                                all.push((src_t, src_a));
                                all.extend(remaining.map(|(t, a, _)| (t, a)));
                                return finalize_tables_64_via_fallback(
                                    plan,
                                    spill_coord,
                                    all,
                                    final_filter,
                                    ownership,
                                    nonowner_global,
                                    ctx,
                                );
                            }
                            return Err(err);
                        }
                        while (dst_t.max_groups as usize) < needed_groups {
                            dst_t.grow();
                        }
                        let mut dst_gids = [0u32; TILE_LANES];
                        let mut base = 0usize;
                        while base < ng {
                            let cnt = (ng - base).min(TILE_LANES);
                            let vmask_opt = src_t.null_group.and_then(|ng_id| {
                                let idx = ng_id as usize;
                                (idx >= base && idx < base + cnt).then(|| !(1u64 << (idx - base)))
                            });
                            let out = dst_t.probe_bounded(
                                &src_t.keys[base..base + cnt],
                                &src_t.hashes[base..base + cnt],
                                vmask_opt,
                                &mut dst_gids[..cnt],
                            );
                            debug_assert!(!out.needs_grow && out.processed == cnt);
                            if dst_t.num_groups() > dst_a.num_groups {
                                dst_a.resize_groups(dst_t.num_groups());
                            }
                            for (i, &dst_gid) in dst_gids[..cnt].iter().enumerate() {
                                dst_a.merge_group_from(dst_gid as usize, &src_a, base + i);
                            }
                            base += cnt;
                        }
                        drop(src_t);
                        drop(src_a);
                        drop(src_res);
                        // Accumulator capacity can outgrow the estimate reserved above.
                        let merged_bytes = dst_t
                            .approx_memory_bytes()
                            .saturating_add(dst_a.approx_memory_bytes());
                        if let Err(err) = dst_res.try_resize(merged_bytes) {
                            if err.code == ErrorCode::MemoryLimitExceeded && spill_coord.is_some() {
                                drop(dst_res);
                                let mut all = Vec::with_capacity(1 + remaining.len());
                                all.push((dst_t, dst_a));
                                all.extend(remaining.map(|(t, a, _)| (t, a)));
                                return finalize_tables_64_via_fallback(
                                    plan,
                                    spill_coord,
                                    all,
                                    final_filter,
                                    ownership,
                                    nonowner_global,
                                    ctx,
                                );
                            }
                            return Err(err);
                        }
                    }
                    out_batches = emit_grouped_64_batches(
                        &dst_t,
                        &dst_a,
                        layout,
                        plan,
                        batch_size,
                        final_filter,
                        ownership,
                        ctx,
                    )?;
                }
            }
            PackedKeyWidth::W128 => {
                let mut tables: Vec<(OpenAddrTable128, PrimitiveAccTable, MemoryReservation)> =
                    drivers
                        .into_iter()
                        .zip(reservations)
                        .filter_map(|(d, res)| match d.mode {
                            PrimitiveMode::Grouped128 { table, accs } if table.num_groups() > 0 => {
                                Some((table, accs, res))
                            }
                            _ => None,
                        })
                        .collect();
                let total_groups: usize = tables.iter().map(|(t, _, _)| t.num_groups()).sum();
                let num_drivers = ctx.config.num_drivers.max(1);
                if tables.len() > 1 && num_drivers > 1 && total_groups > 8_192 {
                    let num_parts = num_drivers.next_power_of_two().min(32);
                    let pmask = num_parts - 1;
                    let bucket_bytes = total_groups.saturating_mul(size_of::<u32>());
                    let mut bucket_res =
                        MemoryReservation::new(ctx.memory_pool.clone(), "FusedPrimitivesBuckets");
                    if let Err(err) = bucket_res.try_resize(bucket_bytes) {
                        if err.code == ErrorCode::MemoryLimitExceeded && spill_coord.is_some() {
                            let bare: Vec<_> = tables.into_iter().map(|(t, a, _)| (t, a)).collect();
                            return finalize_tables_128_via_fallback(
                                plan,
                                spill_coord,
                                bare,
                                final_filter,
                                ownership,
                                nonowner_global,
                                ctx,
                            );
                        }
                        return Err(err);
                    }
                    let tables_ref = &tables;
                    let per_src_buckets: Vec<Vec<Vec<u32>>> =
                        MorselThreadPool::global().map(tables_ref.len(), num_drivers, |src_idx| {
                            let (src_t, _, _) = &tables_ref[src_idx];
                            let ng = src_t.num_groups();
                            let est = (ng / num_parts).saturating_add(16);
                            let mut buckets: Vec<Vec<u32>> =
                                (0..num_parts).map(|_| Vec::with_capacity(est)).collect();
                            for gid in 0..ng {
                                let is_null = src_t.null_group == Some(gid as u32);
                                let part = if is_null {
                                    0
                                } else {
                                    ((src_t.hashes[gid] >> 48) as usize) & pmask
                                };
                                buckets[part].push(gid as u32);
                            }
                            buckets
                        });
                    let part_batches = MorselThreadPool::global().map(
                        num_parts,
                        num_drivers,
                        |p| -> exn::Result<Vec<RowVector>, ExecError> {
                            let part_total: usize =
                                per_src_buckets.iter().map(|b| b[p].len()).sum();
                            if part_total == 0 {
                                return Ok(Vec::new());
                            }
                            let est_groups = part_total.clamp(64, 1 << 20);
                            let init_slots = (est_groups.saturating_mul(2)).next_power_of_two();
                            let init_bytes =
                                init_slots.saturating_mul(size_of::<u32>()).saturating_add(
                                    est_groups.saturating_mul(24 + plan.est_acc_bytes_per_group),
                                );
                            let mut merge_res = MemoryReservation::new(
                                ctx.memory_pool.clone(),
                                "FusedPrimitivesMerge",
                            );
                            merge_res.try_resize(init_bytes)?;
                            let mut merged_t = OpenAddrTable128::with_slot_capacity(init_slots);
                            let mut merged_a = PrimitiveAccTable::new(&plan.agg_specs, est_groups);
                            for (src_idx, (src_t, src_a, _)) in tables_ref.iter().enumerate() {
                                for &gid_u32 in &per_src_buckets[src_idx][p] {
                                    let gid = gid_u32 as usize;
                                    let is_null = src_t.null_group == Some(gid_u32);
                                    let dst_gid = insert_one_128_reserved(
                                        &mut merged_t,
                                        &merged_a,
                                        plan.est_acc_bytes_per_group,
                                        &mut merge_res,
                                        src_t.keys[gid],
                                        src_t.hashes[gid],
                                        is_null,
                                    )?;
                                    if dst_gid >= merged_a.num_groups {
                                        merged_a.resize_groups(merged_t.num_groups());
                                    }
                                    merged_a.merge_group_from(dst_gid, src_a, gid);
                                }
                            }
                            // The tables can outgrow the estimate. A refusal falls back to
                            // spilling below, or fails the query when it cannot spill.
                            merge_res.try_resize(
                                merged_t
                                    .approx_memory_bytes()
                                    .saturating_add(merged_a.approx_memory_bytes()),
                            )?;
                            emit_grouped_128_batches(
                                &merged_t,
                                &merged_a,
                                layout,
                                plan,
                                batch_size,
                                final_filter,
                                ownership,
                                ctx,
                            )
                        },
                    );
                    drop(per_src_buckets);
                    drop(bucket_res);
                    for pb in part_batches {
                        match pb {
                            Ok(batches) => out_batches.extend(batches),
                            Err(err)
                                if err.code == ErrorCode::MemoryLimitExceeded
                                    && spill_coord.is_some() =>
                            {
                                drop(out_batches);
                                let bare: Vec<_> =
                                    tables.into_iter().map(|(t, a, _)| (t, a)).collect();
                                return finalize_tables_128_via_fallback(
                                    plan,
                                    spill_coord,
                                    bare,
                                    final_filter,
                                    ownership,
                                    nonowner_global,
                                    ctx,
                                );
                            }
                            Err(err) => return Err(err),
                        }
                    }
                } else if !tables.is_empty() {
                    let max_idx = tables
                        .iter()
                        .enumerate()
                        .max_by_key(|(_, (t, _, _))| t.num_groups())
                        .map_or(0, |(i, _)| i);
                    let (mut dst_t, mut dst_a, mut dst_res) = tables.swap_remove(max_idx);
                    let mut remaining = tables.into_iter();
                    while let Some((src_t, src_a, src_res)) = remaining.next() {
                        let ng = src_t.num_groups();
                        let needed_groups = dst_t.num_groups().saturating_add(ng);
                        let mut target_slots = dst_t.slots.len();
                        while (crate::primitives::open_addr::max_groups_for_slots(target_slots)
                            as usize)
                            < needed_groups
                        {
                            target_slots = target_slots.saturating_mul(2);
                        }
                        let target_max =
                            crate::primitives::open_addr::max_groups_for_slots(target_slots)
                                as usize;
                        let target_bytes = target_slots
                            .saturating_mul(size_of::<u32>())
                            .saturating_add(target_max.saturating_mul(
                                size_of::<crate::primitives::span::Wide128>() + size_of::<u64>(),
                            ))
                            .saturating_add(
                                needed_groups.saturating_mul(plan.est_acc_bytes_per_group),
                            );
                        if let Err(err) = dst_res.try_resize(target_bytes) {
                            if err.code == ErrorCode::MemoryLimitExceeded && spill_coord.is_some() {
                                drop(dst_res);
                                drop(src_res);
                                let mut all = Vec::with_capacity(2 + remaining.len());
                                all.push((dst_t, dst_a));
                                all.push((src_t, src_a));
                                all.extend(remaining.map(|(t, a, _)| (t, a)));
                                return finalize_tables_128_via_fallback(
                                    plan,
                                    spill_coord,
                                    all,
                                    final_filter,
                                    ownership,
                                    nonowner_global,
                                    ctx,
                                );
                            }
                            return Err(err);
                        }
                        while (dst_t.max_groups as usize) < needed_groups {
                            dst_t.grow();
                        }
                        let mut dst_gids = [0u32; TILE_LANES];
                        let mut base = 0usize;
                        while base < ng {
                            let cnt = (ng - base).min(TILE_LANES);
                            let vmask_opt = src_t.null_group.and_then(|ng_id| {
                                let idx = ng_id as usize;
                                (idx >= base && idx < base + cnt).then(|| !(1u64 << (idx - base)))
                            });
                            let out = dst_t.probe_bounded(
                                &src_t.keys[base..base + cnt],
                                &src_t.hashes[base..base + cnt],
                                vmask_opt,
                                &mut dst_gids[..cnt],
                            );
                            debug_assert!(!out.needs_grow && out.processed == cnt);
                            if dst_t.num_groups() > dst_a.num_groups {
                                dst_a.resize_groups(dst_t.num_groups());
                            }
                            for (i, &dst_gid) in dst_gids[..cnt].iter().enumerate() {
                                dst_a.merge_group_from(dst_gid as usize, &src_a, base + i);
                            }
                            base += cnt;
                        }
                        drop(src_t);
                        drop(src_a);
                        drop(src_res);
                        // Accumulator capacity can outgrow the estimate reserved above.
                        let merged_bytes = dst_t
                            .approx_memory_bytes()
                            .saturating_add(dst_a.approx_memory_bytes());
                        if let Err(err) = dst_res.try_resize(merged_bytes) {
                            if err.code == ErrorCode::MemoryLimitExceeded && spill_coord.is_some() {
                                drop(dst_res);
                                let mut all = Vec::with_capacity(1 + remaining.len());
                                all.push((dst_t, dst_a));
                                all.extend(remaining.map(|(t, a, _)| (t, a)));
                                return finalize_tables_128_via_fallback(
                                    plan,
                                    spill_coord,
                                    all,
                                    final_filter,
                                    ownership,
                                    nonowner_global,
                                    ctx,
                                );
                            }
                            return Err(err);
                        }
                    }
                    out_batches = emit_grouped_128_batches(
                        &dst_t,
                        &dst_a,
                        layout,
                        plan,
                        batch_size,
                        final_filter,
                        ownership,
                        ctx,
                    )?;
                }
            }
        }
    } else {
        // Global aggregation finalization.
        let mut merged_accs: Option<PrimitiveAccTable> = None;
        for d in drivers {
            if let PrimitiveMode::Global { accs, has_rows } = d.mode
                && has_rows
            {
                match &mut merged_accs {
                    None => merged_accs = Some(accs),
                    Some(dst) => dst.merge_group_from(0, &accs, 0),
                }
            }
        }
        drop(reservations);
        if let Some(accs) = merged_accs {
            let mut cols = Vec::with_capacity(output_schema.len());
            for (col, spec) in accs.cols.iter().zip(plan.agg_exec.agg_specs.iter()) {
                cols.extend(col.emit_slice(0, 1, spec, plan.agg_exec.mode.clone())?);
            }
            let batch = RowVector::new_with_rows(Arc::clone(&output_schema), cols, 1)
                .map_err(ExecError::from_vector)?;
            push_filtered_output(
                batch,
                final_filter,
                ownership,
                &plan.agg_exec.metrics,
                &mut out_batches,
                ctx,
            )?;
        } else if !nonowner_global {
            let mut empty_accs = PrimitiveAccTable::new(&plan.agg_specs, 1);
            empty_accs.resize_groups(1);
            let mut cols = Vec::with_capacity(output_schema.len());
            for (col, spec) in empty_accs.cols.iter().zip(plan.agg_exec.agg_specs.iter()) {
                cols.extend(col.emit_slice(0, 1, spec, plan.agg_exec.mode.clone())?);
            }
            let batch = RowVector::new_with_rows(Arc::clone(&output_schema), cols, 1)
                .map_err(ExecError::from_vector)?;
            push_filtered_output(
                batch,
                final_filter,
                ownership,
                &plan.agg_exec.metrics,
                &mut out_batches,
                ctx,
            )?;
        }
    }

    plan.agg_exec.metrics.add_wall_ns(
        goose_ir::GlobalContext::current()
            .monotonic_ns()
            .saturating_sub(t0_ns),
    );

    let mut buffer = SpillableBatchBuffer::new(
        ctx.memory_pool.clone(),
        ctx.spill_runtime.clone(),
        Arc::clone(&plan.agg_exec.metrics),
        "FusedPrimitivesOutput",
    );
    buffer.extend(out_batches)?;
    buffer.finish()
}

fn push_filtered_output(
    batch: RowVector,
    final_filter: Option<&FilterOp>,
    ownership: Option<&Ownership<'_>>,
    metrics: &Arc<OperatorMetrics>,
    out_batches: &mut Vec<RowVector>,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<(), ExecError> {
    ctx.check_cancelled()?;
    metrics.add_rows_out(batch.num_rows as u64);
    metrics.add_batches_out(1);
    if crate::flow::is_active() {
        metrics.add_output_bytes(batch.decoded_bytes() as u64);
    }
    if ownership.is_some_and(|range| !range.accepts(&batch)) {
        return Ok(());
    }
    if let Some(filter) = final_filter {
        if let Some(filtered) = filter.process(batch)? {
            let compact = if filtered.selection.is_some() {
                filtered.compact()
            } else {
                filtered
            };
            if compact.num_rows > 0 {
                out_batches.push(compact);
            }
        }
    } else if batch.num_rows > 0 {
        out_batches.push(batch);
    }
    Ok(())
}

#[expect(
    clippy::too_many_arguments,
    reason = "Grouped 64-bit batch emitter threads HAVING filter, ownership guard, and output schema"
)]
fn emit_grouped_64_batches(
    table: &OpenAddrTable64,
    accs: &PrimitiveAccTable,
    layout: &KeyPackLayout,
    plan: &FusedAggPlan,
    batch_size: usize,
    final_filter: Option<&FilterOp>,
    ownership: Option<&Ownership<'_>>,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<Vec<RowVector>, ExecError> {
    let ng = table.num_groups();
    let mut out = Vec::new();
    let mut start = 0usize;
    while start < ng {
        let len = (ng - start).min(batch_size);
        let slice_null = table
            .null_group
            .filter(|&g| (start..start + len).contains(&(g as usize)))
            .map(|g| g - start as u32);
        let mut cols = layout.unpack_u64_keys(&table.keys[start..start + len], slice_null);
        for (col, spec) in accs.cols.iter().zip(plan.agg_exec.agg_specs.iter()) {
            cols.extend(col.emit_slice(start, len, spec, plan.agg_exec.mode.clone())?);
        }
        let batch = RowVector::new_with_rows(Arc::clone(&plan.agg_exec.output_schema), cols, len)
            .map_err(ExecError::from_vector)?;
        push_filtered_output(
            batch,
            final_filter,
            ownership,
            &plan.agg_exec.metrics,
            &mut out,
            ctx,
        )?;
        start += len;
    }
    Ok(out)
}

#[expect(
    clippy::too_many_arguments,
    reason = "Grouped 128-bit batch emitter threads HAVING filter, ownership guard, and output schema"
)]
fn emit_grouped_128_batches(
    table: &OpenAddrTable128,
    accs: &PrimitiveAccTable,
    layout: &KeyPackLayout,
    plan: &FusedAggPlan,
    batch_size: usize,
    final_filter: Option<&FilterOp>,
    ownership: Option<&Ownership<'_>>,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<Vec<RowVector>, ExecError> {
    let ng = table.num_groups();
    let mut out = Vec::new();
    let mut start = 0usize;
    while start < ng {
        let len = (ng - start).min(batch_size);
        let slice_null = table
            .null_group
            .filter(|&g| (start..start + len).contains(&(g as usize)))
            .map(|g| g - start as u32);
        let mut cols = layout.unpack_w128_keys(&table.keys[start..start + len], slice_null);
        for (col, spec) in accs.cols.iter().zip(plan.agg_exec.agg_specs.iter()) {
            cols.extend(col.emit_slice(start, len, spec, plan.agg_exec.mode.clone())?);
        }
        let batch = RowVector::new_with_rows(Arc::clone(&plan.agg_exec.output_schema), cols, len)
            .map_err(ExecError::from_vector)?;
        push_filtered_output(
            batch,
            final_filter,
            ownership,
            &plan.agg_exec.metrics,
            &mut out,
            ctx,
        )?;
        start += len;
    }
    Ok(out)
}
