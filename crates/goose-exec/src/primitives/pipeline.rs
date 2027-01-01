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
//! Aggregate`) into `goose-exec`, preserving `MemoryPool`, `SpillArbiter`, and
//! `ExecutionProfile` contracts. Start with `FusedAggPlan` for admission.
//! `finalize` combines driver outcomes and `replay` reduces spilled partials.

mod fast_ingest;
mod finalize;
mod replay;

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::sync::Arc;

use fast_ingest::BareKeyCols;
use fast_ingest::DecimalStagePlan;
use fast_ingest::GlobalDecimalStage;
use fast_ingest::SmallDictKeyLut;
use fast_ingest::SmallGroupDecimalStage;
pub(crate) use finalize::finalize_aggregate;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Schema;
use goose_vector::RowVector;
pub(crate) use replay::PackedPartition;
pub(crate) use replay::PackedReplay;

use crate::engine::grouping::sink::AggregateDriver;
use crate::engine::grouping::sink::DriverStateKind;
use crate::engine::steps::PipelineSource;
use crate::engine::steps::StreamStep;
use crate::engine::steps::step_profile_node;
use crate::error::ExecError;
use crate::expr_compile::ExprCompiler;
use crate::expr_compile::dag::Op;
use crate::memory_pool::MemoryReservation;
use crate::metrics::ExecutionProfileNode;
use crate::metrics::OperatorMetrics;
use crate::operators::hash_agg::AggSpec;
use crate::operators::hash_agg::ColumnarAccs;
use crate::operators::hash_agg::DriverAggState;
use crate::operators::hash_agg::HashAggExec;
use crate::operators::hash_agg::HashAggMode;
use crate::operators::hash_agg::Ingest;
use crate::operators::hash_agg::adaptive::AdaptiveState;
use crate::operators::hash_agg::exec::agg_entry_bytes;
use crate::operators::hash_agg::numeric::wide_decimal::SMALL_DECIMAL_GROUPS as SMALL_GROUP_LIMIT;
use crate::operators::hash_agg::spill::AggSpillCoordinator;
use crate::operators::hash_agg::table::I64AggTable;
use crate::primitives::fused_filter_project::step_output_schema;
use crate::primitives::key_pack::KeyPackLayout;
use crate::primitives::key_pack::PackedKey;
use crate::primitives::key_pack::PackedKeyKind;
use crate::primitives::key_pack::PackedKeyWidth;
use crate::primitives::key_pack::integral_group_key;
use crate::primitives::key_pack::null_group_bitmap;
use crate::primitives::lane_ir::KernelErrorKind;
use crate::primitives::lane_ir::LaneLowerer;
use crate::primitives::lane_ir::LaneProgram;
use crate::primitives::lane_ir::LaneType;
use crate::primitives::lane_ir::Reg;
use crate::primitives::lane_ir::TILE_LANES;
use crate::primitives::lane_ir::TileRegisterFile;
use crate::primitives::lane_ir::TileSlice;
use crate::primitives::lane_ir::eval_tile_masked_with_bounds;
use crate::primitives::lane_ir::lower::KeyRegisters;
use crate::primitives::lane_ir::lower::KeySource;
use crate::primitives::lane_ir::lower::LaneRegion;
use crate::primitives::lane_ir::tile_mask_for_len;
use crate::primitives::open_addr::MIN_TABLE_SLOTS;
use crate::primitives::open_addr::OpenAddrTable;
use crate::primitives::open_addr::OpenAddrTable64;
use crate::primitives::open_addr::OpenAddrTable128;
use crate::primitives::open_addr::ProbeInput;
use crate::primitives::scatter_agg::PrimitiveAccSpec;
use crate::primitives::scatter_agg::TileGroupInput;
use crate::primitives::scatter_agg::fixed_accumulators;
use crate::primitives::scatter_agg::global_reduce;
use crate::primitives::scatter_agg::ingest_tile_grouped_64;
use crate::primitives::scatter_agg::ingest_tile_grouped_128;
use crate::primitives::scatter_agg::required_arg_lane_type;
use crate::primitives::scatter_agg::scatter_agg_ordered;
use crate::primitives::span::HostBatchView;
use crate::spill_arbiter::CheckCancelled;
use crate::spill_arbiter::SpillWork;

/// Maximum number of groups emitted per partial-state chunk during fallback or spill migration
/// so a tight `MemoryPool` never needs to materialize an entire hash table in one `RowVector`.
const PARTIAL_CHUNK_GROUPS: usize = 512;

struct Grouping {
    layout: KeyPackLayout,
    keys: KeyRegisters,
    allow_segmented: bool,
    bare_key_cols: Option<BareKeyCols>,
}

/// Compiled single-pipeline fused plan (`Filter* -> Project* -> Aggregate`).
pub struct FusedAggPlan {
    pub program: LaneProgram,
    grouping: Option<Grouping>,
    arg_eval_end: usize,
    decimal_stage: Option<DecimalStagePlan>,
    pub(super) agg_specs: Arc<Vec<AggSpec>>,
    pub agg_arg_regs: Vec<Option<Reg>>,
    acc_bytes_per_group: usize,
    pub(crate) host: Option<Arc<goose_ir::GlobalContext>>,
    tail_steps: Vec<StreamStep>,
}

impl FusedAggPlan {
    pub(super) fn key_layout(&self) -> Option<&KeyPackLayout> {
        self.grouping.as_ref().map(|g| &g.layout)
    }

    // Combining two packed siblings ahead of an intervening ordinary driver
    // can overflow a floating subtotal even when the final sum is finite.
    fn needs_driver_order(&self) -> bool {
        self.agg_specs
            .iter()
            .any(|spec| spec.output_type.is_float() && !spec.has_int_avg_state())
    }

    /// A direct word can also be a float or decimal, which use the ordinary row store.
    pub(super) fn direct_integral_key(&self) -> Option<&DataType> {
        let layout = self.key_layout()?;
        let [field] = layout.fields.as_slice() else {
            return None;
        };
        (layout.kind == PackedKeyKind::Direct64 && integral_group_key(&field.data_type))
            .then_some(&field.data_type)
    }

    /// Heap bytes for the typed column headers and their fixed-width group arrays.
    pub fn accumulator_bytes(&self, capacity: usize) -> usize {
        ColumnarAccs::header_bytes(self.agg_specs.len())
            .saturating_add(capacity.saturating_mul(self.acc_bytes_per_group))
    }

    pub(super) fn grouped_bytes(&self, table_bytes: usize, capacity: usize) -> usize {
        table_bytes.saturating_add(self.accumulator_bytes(capacity))
    }

    /// Compiles the trailing filters and projects with the aggregate. Only a successful
    /// plan takes the original operators for fallback and profiling, leaving the prefix in `steps`.
    pub(crate) fn try_compile(
        agg_exec: &HashAggExec,
        tail_input_schema: &Schema,
        steps: &mut Vec<StreamStep>,
        tail_start: usize,
        host: Option<Arc<goose_ir::GlobalContext>>,
    ) -> Option<Arc<Self>> {
        let schema_matches = match agg_exec.mode {
            HashAggMode::Single => {
                agg_exec.output_schema.len() == agg_exec.key_types.len() + agg_exec.agg_specs.len()
            }
            HashAggMode::Partial => {
                let partial = agg_exec.partial_state_schema();
                agg_exec.output_schema.len() == partial.len()
                    && agg_exec
                        .output_schema
                        .fields()
                        .iter()
                        .zip(partial.fields())
                        .all(|(out, exp)| out.data_type == exp.data_type)
            }
            _ => false,
        };
        if agg_exec.positional_groups || !schema_matches {
            return None;
        }

        let prim_specs = agg_exec
            .agg_specs
            .iter()
            .map(PrimitiveAccSpec::from_agg_spec)
            .collect::<Option<Vec<_>>>()?;

        // Lower Filter* / Project* chain into one SSA LaneProgram.
        let mut lowerer = LaneLowerer::new(tail_input_schema);
        let mut cur_schema = tail_input_schema;
        for step in &steps[tail_start..] {
            match step {
                StreamStep::Filter { op, .. } => {
                    lowerer.lower_bound_filter(op.compiled_program(cur_schema)?, cur_schema)?;
                }
                StreamStep::Project { op, .. } => {
                    lowerer.lower_bound_project(op.compiled_program(cur_schema)?, cur_schema)?;
                    cur_schema = &op.output_schema;
                }
                _ => return None,
            }
        }

        // Bind keys, arguments and per-aggregate filters in a common row domain.
        // A FILTER changes one argument's validity, never the pipeline's active rows.
        let combined;
        let bound = if agg_exec
            .agg_specs
            .iter()
            .all(|spec| spec.arg_expr.is_none() && spec.filter_expr.is_none())
            && let Some(Some(groups)) = agg_exec.compiled_groups.get()
        {
            // The ordinary grouping program already covers every input to COUNT(*).
            groups
        } else {
            let args = agg_exec
                .agg_specs
                .iter()
                .flat_map(|spec| spec.arg_expr.iter().chain(&spec.filter_expr));
            let expressions = agg_exec
                .group_exprs
                .iter()
                .chain(args)
                .cloned()
                .collect::<Vec<_>>();
            combined = ExprCompiler::compile(&expressions, cur_schema, None).ok()?;
            &combined
        };
        let has_tail_project = steps[tail_start..]
            .iter()
            .any(|s| matches!(s, StreamStep::Project { .. }));
        let block = lowerer.bound_block(bound, cur_schema)?;
        let mut region = LaneRegion::new(block);
        let (keys, arguments) = block.outputs.split_at(agg_exec.group_exprs.len());
        let bare_key_cols = if has_tail_project {
            None
        } else {
            match keys {
                [k0] => match block.nodes[*k0].op.as_ref() {
                    Op::Column(s0) => Some(BareKeyCols::One(*s0)),
                    _ => None,
                },
                [k0, k1] => match (block.nodes[*k0].op.as_ref(), block.nodes[*k1].op.as_ref()) {
                    (Op::Column(s0), Op::Column(s1)) => Some(BareKeyCols::Two(*s0, *s1)),
                    _ => None,
                },
                _ => None,
            }
        };

        let lower_agg_args = |lowerer: &mut LaneLowerer,
                              region: &mut LaneRegion<'_>|
         -> Option<Vec<Option<Reg>>> {
            let mut arguments = arguments.iter();
            let mut filtered = HashMap::new();
            let mut agg_arg_regs = Vec::with_capacity(prim_specs.len());
            for (spec, prim) in agg_exec.agg_specs.iter().zip(&prim_specs) {
                let arg = if spec.arg_expr.is_some() {
                    Some(*arguments.next()?)
                } else {
                    None
                };
                if let Some(filter) = &spec.filter_expr {
                    let predicate = *arguments.next()?;
                    let reg = match filtered.entry((arg, predicate)) {
                        Entry::Occupied(entry) => *entry.get(),
                        Entry::Vacant(entry) => *entry.insert(
                            lowerer.lower_filtered_argument(region, arg, predicate, filter)?,
                        ),
                    };
                    agg_arg_regs.push(Some(reg));
                    continue;
                }
                let Some(arg) = arg else {
                    agg_arg_regs.push(None);
                    continue;
                };
                let mut val = lowerer.lower_output(region, arg)?;
                if matches!(prim, PrimitiveAccSpec::AvgF64) && val.lane_ty != LaneType::F64 {
                    val = lowerer.coerce_val(&val, &DataType::Float64)?;
                }
                if let Some(req_ty) = required_arg_lane_type(prim)
                    && val.lane_ty != req_ty
                    && !(matches!(prim, PrimitiveAccSpec::AvgI64) && val.lane_ty == LaneType::U64)
                {
                    return None;
                }
                agg_arg_regs.push(Some(val.reg));
            }
            Some(agg_arg_regs)
        };

        let lower_grouping = |lowerer: &mut LaneLowerer,
                              region: &mut LaneRegion<'_>,
                              bare_cols: Option<BareKeyCols>|
         -> Option<Grouping> {
            let non_null = keys
                .iter()
                .map(|&id| match block.nodes[id].op.as_ref() {
                    Op::Column(slot) => !cur_schema.field(*slot).nullable,
                    _ => false,
                })
                .collect::<Vec<_>>();
            let layout = KeyPackLayout::plan(&agg_exec.key_types, &non_null)?;
            let key_regs = lowerer.lower_group_keys(&layout, KeySource::Input(region, keys))?;
            let allow_segmented = layout.width() == PackedKeyWidth::U64
                && prim_specs
                    .iter()
                    .all(PrimitiveAccSpec::supports_segmented_reduce);
            let bare_key_cols = bare_cols.filter(|_| layout.width() == PackedKeyWidth::U64);
            Some(Grouping {
                layout,
                keys: key_regs,
                allow_segmented,
                bare_key_cols,
            })
        };

        // Bare column keys are infallible: lower aggregate arguments before keys so batches
        // resolved by `SmallDictKeyLut` can skip `LoadStrPack64`/`PackKey64`/`HashMix64` cleanly.
        let (grouping, agg_arg_regs, arg_eval_end) = if keys.is_empty() {
            let agg_arg_regs = lower_agg_args(&mut lowerer, &mut region)?;
            let end = lowerer.insts_len();
            (None, agg_arg_regs, end)
        } else if bare_key_cols.is_some() {
            let agg_arg_regs = lower_agg_args(&mut lowerer, &mut region)?;
            let end = lowerer.insts_len();
            let grouping = lower_grouping(&mut lowerer, &mut region, bare_key_cols)?;
            (Some(grouping), agg_arg_regs, end)
        } else {
            let grouping = lower_grouping(&mut lowerer, &mut region, None)?;
            let agg_arg_regs = lower_agg_args(&mut lowerer, &mut region)?;
            let end = lowerer.insts_len();
            (Some(grouping), agg_arg_regs, end)
        };

        let program = lowerer.finish();
        let decimal_stage = DecimalStagePlan::try_build(&agg_exec.agg_specs, &agg_arg_regs);
        let acc_bytes_per_group = agg_exec.agg_specs.iter().map(agg_entry_bytes).sum();

        Some(Arc::new(Self {
            program,
            grouping,
            arg_eval_end,
            decimal_stage,
            agg_specs: Arc::clone(&agg_exec.agg_specs),
            agg_arg_regs,
            acc_bytes_per_group,
            host,
            tail_steps: if tail_start == 0 {
                std::mem::take(steps)
            } else {
                steps.split_off(tail_start)
            },
        }))
    }

    pub(crate) fn tail_profile(&self, mut child: ExecutionProfileNode) -> ExecutionProfileNode {
        for step in &self.tail_steps {
            child = step_profile_node(step, child);
        }
        child
    }
}

/// Computes the output schema of `source`, returning `None` if unavailable.
pub(crate) fn pipeline_source_schema(source: &PipelineSource<'_>) -> Option<Schema> {
    match source {
        PipelineSource::Union(_, schema, _) => Some(schema.as_ref().clone()),
        PipelineSource::Grace { source, .. } => Some(source.output_schema.as_ref().clone()),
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
    prefix_steps
        .iter()
        .try_fold(base_schema.clone(), |cur, step| {
            step_output_schema(&cur, step)
        })
}

pub enum PrimitiveMode {
    Global { accs: ColumnarAccs, has_rows: bool },
    Grouped64(OpenAddrTable64),
    Grouped128(OpenAddrTable128),
}

/// Admit the unpacked keys and state vectors before materializing a chunk.
/// Only inline keys and fixed-width partial states reach the packed path.
/// Retained slices and codec buffers have separate staging and I/O charges.
pub(super) struct PartialChunks {
    schema: Arc<Schema>,
    first: usize,
    rows: usize,
    _scratch: MemoryReservation,
}

impl PartialChunks {
    pub(super) fn new(
        exec: &HashAggExec,
        source: &MemoryReservation,
        groups: usize,
    ) -> exn::Result<Self, ExecError> {
        let scratch = MemoryReservation::new(source.pool().cloned(), "FusedAggPartial");
        Self::admit(exec, scratch, groups, 0)
    }

    fn admit(
        exec: &HashAggExec,
        mut scratch: MemoryReservation,
        groups: usize,
        prepaid: usize,
    ) -> exn::Result<Self, ExecError> {
        let schema = exec.partial_state_schema();
        let mut rows = groups.min(PARTIAL_CHUNK_GROUPS);
        let header = size_of::<RowVector>().saturating_add(
            schema
                .len()
                .saturating_mul(size_of::<goose_vector::Vector>()),
        );
        // A repartitioned slice can coexist with its source. Include the
        // temporary packed words, hashes and row indices for this chunk.
        let routing = size_of::<u128>() + size_of::<u64>() + size_of::<u32>();
        while rows > 0 {
            let valid = rows
                .div_ceil(u64::BITS as usize)
                .saturating_mul(size_of::<u64>())
                .saturating_mul(schema.len());
            let batch = header
                .saturating_add(valid)
                .saturating_add(rows.saturating_mul(schema.nominal_row_bytes()));
            let bytes = batch
                .saturating_mul(2)
                .saturating_add(rows.saturating_mul(routing));
            match scratch.try_resize(bytes.saturating_sub(prepaid)) {
                Ok(()) => break,
                Err(err) if rows > 1 && err.code == ErrorCode::MemoryLimitExceeded => rows /= 2,
                Err(err) => return Err(err),
            }
        }
        scratch.flush_slack();
        Ok(Self {
            schema,
            first: 0,
            rows: rows.max(1),
            _scratch: scratch,
        })
    }
}

impl PrimitiveMode {
    /// Global aggregation already owns the ordinary columns, including the
    /// initial group for a driver that has not seen any active rows.
    pub(crate) fn into_global(self) -> DriverAggState {
        let Self::Global { accs, has_rows } = self else {
            unreachable!("packed groups require their key table")
        };
        DriverAggState::Global { accs, has_rows }
    }

    /// Keep group IDs, accumulator columns and key storage together. The
    /// ordinary integral table recomputes hashes from its stored keys.
    pub(super) fn into_integral(
        self,
        key_type: &DataType,
        charge: &mut MemoryReservation,
        check: CheckCancelled<'_>,
    ) -> exn::Result<DriverAggState, ExecError> {
        let Self::Grouped64(table) = self else {
            unreachable!("direct integral keys require 64-bit groups")
        };
        debug_assert_eq!(charge.bytes(), table.approx_memory_bytes());
        let table = I64AggTable::from_direct(table, key_type, check)?;
        let state = DriverAggState::I64(AdaptiveState::from_local(table));
        debug_assert!(state.approx_memory_bytes() <= charge.bytes());
        state.charge_to(charge)?;
        charge.flush_slack();
        Ok(state)
    }

    fn num_groups(&self) -> usize {
        match self {
            Self::Global { has_rows, .. } => usize::from(*has_rows),
            Self::Grouped64(table) => table.num_groups(),
            Self::Grouped128(table) => table.num_groups(),
        }
    }

    pub(crate) fn has_groups(&self) -> bool {
        self.num_groups() != 0
    }

    fn approx_memory_bytes(&self) -> usize {
        match self {
            Self::Global { accs, .. } => accs.approx_memory_bytes(),
            Self::Grouped64(table) => table.approx_memory_bytes(),
            Self::Grouped128(table) => table.approx_memory_bytes(),
        }
    }

    /// Only full migrations consume the index. A tail spill must still
    /// roll back the emitted groups and probe the remaining ones.
    fn release_index(&mut self, charge: &mut MemoryReservation) {
        debug_assert_eq!(charge.bytes(), self.approx_memory_bytes());
        charge.shrink(self.discard_index());
        charge.flush_slack();
    }

    fn discard_index(&mut self) -> usize {
        match self {
            Self::Global { .. } => 0,
            Self::Grouped64(table) => table.discard_index(),
            Self::Grouped128(table) => table.discard_index(),
        }
    }

    pub(super) fn drain_chunks(
        &mut self,
        exec: &HashAggExec,
        source: &mut MemoryReservation,
    ) -> exn::Result<PartialChunks, ExecError> {
        self.release_index(source);
        PartialChunks::new(exec, source, self.num_groups())
    }

    /// A denied growth only needs free group slots. An arbiter request
    /// still evicts the entire table to release its reservation.
    #[cold]
    fn spill_tail(
        &mut self,
        plan: &FusedAggPlan,
        source: &MemoryReservation,
        spill: &AggSpillCoordinator,
        check: CheckCancelled<'_>,
    ) -> exn::Result<bool, ExecError> {
        let keep = self.num_groups().saturating_sub(PARTIAL_CHUNK_GROUPS);
        if keep == 0 {
            return Ok(false);
        }
        let mut chunks = match PartialChunks::new(&spill.exec, source, PARTIAL_CHUNK_GROUPS) {
            Ok(chunks) => chunks,
            // Full eviction can reclaim the register file for scratch.
            Err(err) if err.code == ErrorCode::MemoryLimitExceeded => return Ok(false),
            Err(err) => return Err(err),
        };
        chunks.first = keep;
        let mut hashes = Vec::new();
        self.for_each_partial_chunk(plan, &chunks, check, |chunk| {
            spill.spill_partial_batch(chunk, &mut hashes, None)?;
            check()
        })?;
        match self {
            Self::Global { .. } => unreachable!(),
            Self::Grouped64(table) => table.truncate_groups(keep),
            Self::Grouped128(table) => table.truncate_groups(keep),
        }
        Ok(true)
    }

    /// Streams accumulated state as bounded partial-state `RowVector` chunks (at most
    /// [`PARTIAL_CHUNK_GROUPS`] groups per chunk) into `on_chunk`, avoiding whole-table
    /// peak allocations during fallback or spill migration.
    pub(super) fn for_each_partial_chunk(
        &self,
        plan: &FusedAggPlan,
        chunks: &PartialChunks,
        check: CheckCancelled<'_>,
        mut on_chunk: impl FnMut(RowVector) -> exn::Result<(), ExecError>,
    ) -> exn::Result<(), ExecError> {
        match self {
            Self::Global { accs, has_rows } => {
                if !*has_rows {
                    return Ok(());
                }
                check()?;
                let cols = accs.emit_columns(0, 1, HashAggMode::Partial)?;
                let batch = RowVector::new_with_rows(chunks.schema.clone(), cols, 1)
                    .map_err(ExecError::from_vector)?;
                on_chunk(batch)
            }
            Self::Grouped64(table) => emit_grouped_chunks(
                table,
                plan,
                GroupedOutput::Partial(chunks),
                check,
                &mut on_chunk,
            ),
            Self::Grouped128(table) => emit_grouped_chunks(
                table,
                plan,
                GroupedOutput::Partial(chunks),
                check,
                &mut on_chunk,
            ),
        }
    }
}

pub(super) enum GroupedOutput<'a> {
    Partial(&'a PartialChunks),
    Final(&'a HashAggExec, usize),
}

pub(super) fn emit_grouped_chunks<K: PackedKey>(
    table: &OpenAddrTable<K>,
    plan: &FusedAggPlan,
    output: GroupedOutput<'_>,
    check: CheckCancelled<'_>,
    on_chunk: &mut dyn FnMut(RowVector) -> exn::Result<(), ExecError>,
) -> exn::Result<(), ExecError> {
    let (schema, mode, chunk_size, mut start) = match output {
        GroupedOutput::Partial(chunks) => (
            &chunks.schema,
            HashAggMode::Partial,
            chunks.rows,
            chunks.first,
        ),
        GroupedOutput::Final(exec, size) => {
            (&exec.output_schema, exec.mode.clone(), size.max(1), 0)
        }
    };
    let ng = table.num_groups();
    if ng == 0 {
        return Ok(());
    }
    let layout = plan.key_layout().expect("grouped layout");
    while start < ng {
        // Check before unpacking keys or serializing the next accumulator range.
        check()?;
        let len = (ng - start).min(chunk_size);
        let nulls = null_group_bitmap(table.keys.null_group, start, len);
        let mut cols = K::unpack_keys(layout, &table.keys.values[start..start + len], nulls);
        cols.extend(table.accs.emit_columns(start, len, mode.clone())?);
        let batch = RowVector::new_with_rows(Arc::clone(schema), cols, len)
            .map_err(ExecError::from_vector)?;
        on_chunk(batch)?;
        start += len;
    }
    Ok(())
}

pub(crate) struct PrimitiveDriverInner {
    pub mode: PrimitiveMode,
    regs: TileRegisterFile,
    register_charge: MemoryReservation,
}

impl PrimitiveDriverInner {
    /// Pass a cancellation check only when admission runs outside consumer locks.
    pub(crate) fn admit(
        plan: &FusedAggPlan,
        reservation: &mut MemoryReservation,
        initial_check: Option<CheckCancelled<'_>>,
    ) -> exn::Result<Self, ExecError> {
        Self::admit_for_program(plan, &plan.program, reservation, initial_check)
    }

    fn admit_for_program(
        plan: &FusedAggPlan,
        program: &LaneProgram,
        reservation: &mut MemoryReservation,
        initial_check: Option<CheckCancelled<'_>>,
    ) -> exn::Result<Self, ExecError> {
        let pool = reservation.pool().cloned();
        let state_bytes = match plan.key_layout() {
            None => plan.accumulator_bytes(1),
            Some(layout) => {
                let table_bytes = match layout.width() {
                    PackedKeyWidth::U64 => OpenAddrTable64::bytes_for_slots(MIN_TABLE_SLOTS),
                    PackedKeyWidth::W128 => OpenAddrTable128::bytes_for_slots(MIN_TABLE_SLOTS),
                };
                plan.grouped_bytes(table_bytes, MIN_TABLE_SLOTS)
            }
        };
        let register_bytes = TileRegisterFile::bytes_for_program(program);
        let initial = state_bytes.saturating_add(register_bytes);
        if let (Some(pool), Some(check)) = (&pool, initial_check) {
            pool.spill_arbiter
                .retry(|| reservation.try_resize(initial), check)?;
        } else {
            reservation.try_resize(initial)?;
        }
        // Admit the whole driver atomically. Table growth and shrinkage must
        // leave the fixed register charge untouched throughout ingestion.
        let mut register_charge = MemoryReservation::new(pool.clone(), "FusedPrimitivesAgg");
        register_charge.take_charge(reservation, register_bytes)?;
        let inner = Self::new(plan, program, register_charge);
        debug_assert_eq!(state_bytes, inner.mode.approx_memory_bytes());
        Ok(inner)
    }

    fn new(plan: &FusedAggPlan, program: &LaneProgram, register_charge: MemoryReservation) -> Self {
        let mode = match plan.key_layout() {
            None => PrimitiveMode::Global {
                accs: fixed_accumulators(&plan.agg_specs, 1),
                has_rows: false,
            },
            Some(layout) => match layout.width() {
                PackedKeyWidth::U64 => {
                    PrimitiveMode::Grouped64(OpenAddrTable64::with_accumulators(
                        MIN_TABLE_SLOTS,
                        &plan.agg_specs,
                        MIN_TABLE_SLOTS,
                    ))
                }
                PackedKeyWidth::W128 => {
                    PrimitiveMode::Grouped128(OpenAddrTable128::with_accumulators(
                        MIN_TABLE_SLOTS,
                        &plan.agg_specs,
                        MIN_TABLE_SLOTS,
                    ))
                }
            },
        };
        Self {
            mode,
            regs: TileRegisterFile::for_program(program),
            register_charge,
        }
    }

    /// Migration and finalization read only the accumulated state. Drop the
    /// register file and its reservation before admitting any merge buffers.
    pub(crate) fn into_mode(self) -> PrimitiveMode {
        self.mode
    }

    pub(crate) fn reclaimable_bytes(&self, state: &MemoryReservation) -> usize {
        if !self.mode.has_groups() {
            return 0;
        }
        state
            .releasable_charge()
            .saturating_add(self.register_charge.releasable_charge())
    }
}

enum AfterSpill<'a, 'check> {
    RetryTile,
    Evict(Option<&'a mut SpillWork<'check>>),
}

impl DriverStateKind {
    fn active(&mut self) -> &mut PrimitiveDriverInner {
        let Self::Primitive(inner) = self else {
            unreachable!("packed input requires an admitted driver")
        };
        inner
    }

    fn take_primitive(&mut self) -> PrimitiveDriverInner {
        let Self::Primitive(inner) = std::mem::replace(self, Self::Evicted) else {
            unreachable!()
        };
        inner
    }

    /// Serialize from the packed table while its charge is still live. A write
    /// can fail after publishing frames, so a failed eviction cannot be retried.
    #[cold]
    fn spill_all(
        &mut self,
        plan: &FusedAggPlan,
        charge: &mut MemoryReservation,
        spill: &AggSpillCoordinator,
        check: CheckCancelled<'_>,
        after: AfterSpill<'_, '_>,
    ) -> exn::Result<(), ExecError> {
        let PrimitiveDriverInner {
            mut mode,
            regs,
            register_charge,
        } = self.take_primitive();
        drop(regs);
        debug_assert!(mode.has_groups());
        // A local retry still owns its working set. Lend the retired index and
        // registers to the writer without making them available to a sibling.
        let (scratch, prepaid, retained, mut work) = match after {
            AfterSpill::RetryTile => {
                let prepaid = mode.discard_index() + register_charge.bytes();
                let scratch = MemoryReservation::new(charge.pool().cloned(), "FusedAggPartial");
                (scratch, prepaid, Some(register_charge), None)
            }
            AfterSpill::Evict(work) => {
                mode.release_index(charge);
                (register_charge, 0, None, work)
            }
        };
        let result = (|| {
            let chunks = PartialChunks::admit(&spill.exec, scratch, mode.num_groups(), prepaid)?;
            let mut hashes = Vec::new();
            let local = work.is_none();
            mode.for_each_partial_chunk(plan, &chunks, check, |chunk| {
                spill.spill_partial_batch(chunk, &mut hashes, work.as_deref_mut())?;
                if local {
                    check()?;
                }
                Ok(())
            })?;
            spill.flush_staged_with(work)?;
            if local { check() } else { Ok(()) }
        })();
        drop(mode);
        if let Err(err) = result {
            charge.clear();
            *self = Self::Failed((*err).clone());
            return Err(err);
        }
        if let Some(register_charge) = retained {
            // The old table was at least as large as an empty one.
            let next = PrimitiveDriverInner::new(plan, &plan.program, register_charge);
            charge.shrink(charge.bytes() - next.mode.approx_memory_bytes());
            charge.flush_slack();
            *self = Self::Primitive(next);
        } else {
            charge.clear();
        }
        Ok(())
    }
}

impl AggregateDriver {
    pub(crate) fn lane_input(
        &self,
        batch: &RowVector,
    ) -> exn::Result<Option<(HostBatchView, u64)>, ExecError> {
        self.check_poison()?;
        let Some(plan) = self.lanes.as_deref() else {
            return Ok(None);
        };
        if batch.active_rows() == 0 || matches!(self.state, DriverStateKind::Ordinary(_)) {
            return Ok(None);
        }
        let start = crate::pool::monotonic_ns(plan.host.as_deref());
        Ok(
            HostBatchView::from_row_vector_for_program(batch, &plan.program)
                .map(|view| (view, start)),
        )
    }

    pub(crate) fn ingest(
        &mut self,
        batch: RowVector,
        lanes: Option<(HostBatchView, u64)>,
        flow_bytes: Option<u64>,
        check: CheckCancelled<'_>,
    ) -> exn::Result<(), ExecError> {
        let Some(plan) = self.lanes.as_deref() else {
            return self.ingest_ordinary(&batch, flow_bytes);
        };
        let Some((view, t0_ns)) = lanes else {
            if batch.active_rows() == 0 {
                return Ok(());
            }
            return self.ingest_fallback(batch, flow_bytes, check).map(|_| ());
        };
        let flow_active = crate::flow::is_active();
        let mut inner = self.state.active();

        let cols = view.cols_slice();
        let col_bounds = view.dec64_bounds_opt();
        let sel = view.sel_slice();
        let total = view.active_len() as usize;
        let mut surviving_rows = 0u64;
        let mut counts = plan.program.filter_counts();
        let mut empty_outs: [crate::primitives::span::MutColumnSpan; 0] = [];
        let mut base = 0usize;

        let mut dict_lut = plan
            .grouping
            .as_ref()
            .and_then(|g| g.bare_key_cols.map(|cols| (&g.layout, cols)))
            .and_then(|(layout, cols)| SmallDictKeyLut::try_new(&batch, layout, cols));
        let inst_limit = if dict_lut.is_some() {
            plan.arg_eval_end
        } else {
            plan.program.insts.len()
        };
        let mut global_stage = GlobalDecimalStage::new();
        let mut group_stage = SmallGroupDecimalStage::new();

        let flush_stages = |mode: &mut PrimitiveMode,
                            global_stage: &mut GlobalDecimalStage,
                            group_stage: &mut SmallGroupDecimalStage| {
            if let Some(stage_plan) = &plan.decimal_stage {
                match mode {
                    PrimitiveMode::Global { accs, .. } => global_stage.flush(stage_plan, accs),
                    PrimitiveMode::Grouped64(table) => {
                        group_stage.flush(stage_plan, &mut table.accs)
                    }
                    PrimitiveMode::Grouped128(_) => {}
                }
            }
        };

        const ALL_LANES: [u8; TILE_LANES] = {
            let mut arr = [0u8; TILE_LANES];
            let mut i = 0;
            while i < TILE_LANES {
                arr[i] = i as u8;
                i += 1;
            }
            arr
        };

        let mut tile_capacity = TILE_LANES;
        while base < total {
            // Dense bitmap loads require a word-aligned base, even when a
            // denied probe splits one tile across several smaller tables.
            let offset = base % TILE_LANES;
            let base_idx = base - offset;
            let tile_len = (total - base_idx).min(TILE_LANES);
            let advance = (tile_len - offset).min(tile_capacity);
            let active_mask = tile_mask_for_len(advance) << offset;
            let slice = TileSlice {
                sel,
                base_idx,
                tile_len,
                active_mask,
            };
            // SAFETY: the aligned window stays inside the live batch view.
            let outcome = unsafe {
                eval_tile_masked_with_bounds(
                    &plan.program,
                    cols,
                    col_bounds,
                    inst_limit,
                    &mut empty_outs,
                    slice,
                    &mut inner.regs,
                )
            };
            if outcome.error_mask != 0 {
                debug_assert_ne!(outcome.error_kind, KernelErrorKind::None);
                flush_stages(&mut inner.mode, &mut global_stage, &mut group_stage);
                if let Some(error) = outcome.sql_error(&plan.program, &inner.regs) {
                    return Err(error);
                }
                // Re-evaluate only ambiguous diagnostics and key layout misses.
                // Tiles before base have already committed their groups.
                break;
            }
            let active = outcome.active_mask;
            if active != 0 {
                let input = |group: &Grouping| TileGroupInput {
                    arg_regs: &plan.agg_arg_regs,
                    regs: &inner.regs,
                    key_reg: group.keys.key,
                    hash_reg: group.keys.hash,
                    active_mask: active,
                    tile_len,
                    key_valid: group.keys.validity(&inner.regs, active),
                };
                let admit = |bytes, groups| {
                    self.reservation
                        .try_resize(plan.grouped_bytes(bytes, groups))
                };
                let result = match (&plan.grouping, &mut inner.mode) {
                    (None, PrimitiveMode::Global { accs, has_rows }) => {
                        *has_rows = true;
                        let staged = plan.decimal_stage.as_ref().is_some_and(|sp| {
                            global_stage.try_ingest_tile(sp, accs, &inner.regs, active, tile_len)
                        });
                        if !staged {
                            if let Some(sp) = &plan.decimal_stage {
                                global_stage.flush(sp, accs);
                            }
                            global_reduce(accs, &plan.agg_arg_regs, &inner.regs, active, tile_len);
                        }
                        Ok(())
                    }
                    // A composite key with no spare tag needs the ordinary key store.
                    (Some(group), _)
                        if dict_lut.is_none() && !group.keys.fits(&inner.regs, active) =>
                    {
                        flush_stages(&mut inner.mode, &mut global_stage, &mut group_stage);
                        break;
                    }
                    (Some(group), PrimitiveMode::Grouped64(table)) => {
                        if let Some(lut) = &mut dict_lut {
                            let mut lanes = [0u8; TILE_LANES];
                            let mut gids = [0u32; TILE_LANES];
                            match lut
                                .resolve_tile(table, slice, active, &mut lanes, &mut gids, admit)
                            {
                                Ok((n, ordered)) => {
                                    let ng = table.num_groups();
                                    let staged = ordered
                                        && plan.decimal_stage.as_ref().is_some_and(|sp| {
                                            group_stage.try_ingest_ordered_tile(
                                                sp,
                                                &mut table.accs,
                                                ng,
                                                &inner.regs,
                                                &gids[..n],
                                                active,
                                            )
                                        });
                                    if !staged {
                                        if let Some(sp) = &plan.decimal_stage {
                                            group_stage.flush(sp, &mut table.accs);
                                        }
                                        let lane_slice = if ordered {
                                            &ALL_LANES[..n]
                                        } else {
                                            &lanes[..n]
                                        };
                                        scatter_agg_ordered(
                                            &mut table.accs,
                                            &plan.agg_arg_regs,
                                            &inner.regs,
                                            lane_slice,
                                            &gids[..n],
                                            ordered,
                                        );
                                    }
                                    Ok(())
                                }
                                Err(err) => Err(err),
                            }
                        } else if let Some(sp) = &plan.decimal_stage
                            && table.num_groups() <= SMALL_GROUP_LIMIT
                            && active == tile_mask_for_len(tile_len)
                        {
                            let kr = group.keys.key.0 as usize;
                            let hr = group.keys.hash.0 as usize;
                            let vmask = group
                                .keys
                                .validity(&inner.regs, active)
                                .and_then(|kv| (kv != active).then_some(kv));
                            let mut gids = [0u32; TILE_LANES];
                            match table.probe_groups(
                                ProbeInput {
                                    keys: &inner.regs.lo[kr][..tile_len],
                                    hashes: &inner.regs.lo[hr][..tile_len],
                                    valid_mask: vmask,
                                },
                                &mut gids[..tile_len],
                                admit,
                            ) {
                                Ok(()) => {
                                    let ng = table.num_groups();
                                    if !group_stage.try_ingest_ordered_tile(
                                        sp,
                                        &mut table.accs,
                                        ng,
                                        &inner.regs,
                                        &gids[..tile_len],
                                        active,
                                    ) {
                                        group_stage.flush(sp, &mut table.accs);
                                        scatter_agg_ordered(
                                            &mut table.accs,
                                            &plan.agg_arg_regs,
                                            &inner.regs,
                                            &ALL_LANES[..tile_len],
                                            &gids[..tile_len],
                                            true,
                                        );
                                    }
                                    Ok(())
                                }
                                Err(err) => Err(err),
                            }
                        } else {
                            if !group_stage.is_empty()
                                && let Some(sp) = &plan.decimal_stage
                            {
                                group_stage.flush(sp, &mut table.accs);
                            }
                            ingest_tile_grouped_64(
                                table,
                                input(group),
                                group.allow_segmented,
                                admit,
                            )
                        }
                    }
                    (Some(group), PrimitiveMode::Grouped128(table)) => {
                        ingest_tile_grouped_128(table, input(group), admit)
                    }
                    _ => unreachable!("aggregate state does not match its grouping plan"),
                };
                if let Err(err) = result {
                    flush_stages(&mut inner.mode, &mut global_stage, &mut group_stage);
                    let Some(spill) = self
                        .spill
                        .as_ref()
                        .filter(|_| err.code == ErrorCode::MemoryLimitExceeded)
                    else {
                        return Err(err);
                    };
                    // A denied probe rolls back the entire tile. Only committed
                    // groups can be written. Neither the cursor nor counts advance.
                    if inner.mode.has_groups() {
                        self.reservation.flush_slack();
                        match inner.mode.spill_tail(plan, &self.reservation, spill, check) {
                            Ok(true) => {
                                if let Some(lut) = &mut dict_lut {
                                    lut.reset();
                                }
                                continue;
                            }
                            Ok(false) => {
                                self.state.spill_all(
                                    plan,
                                    &mut self.reservation,
                                    spill,
                                    check,
                                    AfterSpill::RetryTile,
                                )?;
                                inner = self.state.active();
                                if let Some(lut) = &mut dict_lut {
                                    lut.reset();
                                }
                            }
                            Err(err) => {
                                // A prefix of the frame may already be on disk.
                                self.state = DriverStateKind::Failed((*err).clone());
                                self.reservation.clear();
                                return Err(err);
                            }
                        }
                    } else if advance > 1 {
                        // A minimum table can be smaller than one high-NDV tile.
                        tile_capacity = advance / 2;
                    } else {
                        return Err(err);
                    }
                    continue;
                }
                surviving_rows += active.count_ones() as u64;
            }
            counts.record(&inner.regs, active_mask);
            base += advance;
        }
        flush_stages(&mut inner.mode, &mut global_stage, &mut group_stage);

        // Attribute fused filter/project step metrics and post-filter aggregate input rows.
        let batch_bytes = if !flow_active {
            0
        } else if base < total {
            let end = sel.map_or(base, |indices| indices[base] as usize);
            batch.decoded_bytes_in_range(0..end) as u64
        } else {
            flow_bytes.unwrap_or_else(|| batch.decoded_bytes() as u64)
        };
        self.exec
            .metrics
            .add_wall_ns(crate::pool::monotonic_ns(plan.host.as_deref()).saturating_sub(t0_ns));

        let mut filter_outputs = counts.into_outputs(surviving_rows);
        // A suffix can stop at any filter. Its ordinary operators already
        // accounted for each batch up to that edge. Count a prefix batch
        // only on later edges that the suffix did not reach.
        let recorded = if base < total {
            let remainder = if base == 0 {
                batch
            } else if let Some(indices) = sel {
                batch.take(&indices[base..])
            } else {
                batch.slice(base, total - base)
            };
            self.ingest_fallback(remainder, None, check)?
        } else {
            0
        };

        let plan = self.lanes.as_deref().expect("compiled aggregate tail");
        if surviving_rows > 0 {
            self.exec.metrics.add_rows_in(surviving_rows);
            if recorded <= plan.tail_steps.len() {
                self.exec.metrics.add_batches_in(1);
            }
        }
        if flow_active && base > 0 {
            self.exec.metrics.add_bytes_in(batch_bytes);
        }
        let mut cur_rows = base as u64;
        for (index, step) in plan.tail_steps.iter().enumerate() {
            if cur_rows == 0 {
                break;
            }
            match step {
                StreamStep::Filter { op, .. } => {
                    let rows = filter_outputs.next().expect("one mask per filter");
                    op.metrics.add_rows_in(cur_rows);
                    op.metrics.add_batches_in(u64::from(recorded <= index));
                    op.metrics.add_rows_out(rows);
                    if rows > 0 {
                        op.metrics.add_batches_out(u64::from(recorded <= index + 1));
                    }
                    if flow_active {
                        op.metrics.add_bytes_in(batch_bytes);
                        if rows > 0 {
                            let est_out = ((batch_bytes as u128 * rows as u128) / cur_rows as u128)
                                .max(1) as u64;
                            op.metrics.add_output_bytes(est_out);
                        }
                    }
                    cur_rows = rows;
                }
                StreamStep::Project { op, .. } => {
                    op.metrics.add_rows_in(cur_rows);
                    op.metrics.add_batches_in(u64::from(recorded <= index));
                    op.metrics.add_rows_out(cur_rows);
                    op.metrics.add_batches_out(u64::from(recorded <= index + 1));
                    if flow_active {
                        op.metrics.add_bytes_in(batch_bytes);
                        op.metrics.add_output_bytes(batch_bytes);
                    }
                }
                _ => unreachable!("only filters and projects enter a fused aggregate tail"),
            }
        }
        if base < total {
            return Ok(());
        }

        if let DriverStateKind::Primitive(inner) = &self.state {
            debug_assert_eq!(self.reservation.bytes(), inner.mode.approx_memory_bytes());
        }
        Ok(())
    }

    /// Return the number of input edges with a recorded batch, including
    /// the aggregate input when the suffix reaches the sink.
    fn ingest_fallback(
        &mut self,
        mut batch: RowVector,
        mut flow_bytes: Option<u64>,
        check: CheckCancelled<'_>,
    ) -> exn::Result<usize, ExecError> {
        let plan = self.lanes.as_deref().expect("compiled aggregate tail");
        let flow_active = crate::flow::is_active();
        for (index, step) in plan.tail_steps.iter().enumerate() {
            let mut record_input = |metrics: &OperatorMetrics| {
                if flow_active {
                    metrics.add_bytes_in(
                        flow_bytes
                            .take()
                            .unwrap_or_else(|| batch.decoded_bytes() as u64),
                    );
                }
            };
            match step {
                StreamStep::Filter { op, .. } => {
                    record_input(&op.metrics);
                    let Some(filtered) = op.process(batch)? else {
                        return Ok(index + 1);
                    };
                    batch = filtered;
                }
                StreamStep::Project { op, .. } => {
                    record_input(&op.metrics);
                    batch = op.process(batch)?;
                    if flow_active {
                        let bytes = batch.decoded_bytes() as u64;
                        op.metrics.add_output_bytes(bytes);
                        flow_bytes = Some(bytes);
                    }
                }
                _ => unreachable!("only filters and projects enter a fused aggregate tail"),
            }
        }

        let edges = plan.tail_steps.len() + 1;
        self.transition_to_fallback(&batch, check)?;
        self.ingest_ordinary(&batch, flow_bytes)?;
        Ok(edges)
    }

    pub(crate) fn evict(
        &mut self,
        check: CheckCancelled<'_>,
        work: Option<&mut SpillWork>,
    ) -> exn::Result<(), ExecError> {
        self.state.spill_all(
            self.lanes.as_deref().expect("packed driver"),
            &mut self.reservation,
            self.spill.as_deref().expect("registered spill coordinator"),
            check,
            AfterSpill::Evict(work),
        )
    }

    /// Only a change of input representation needs the ordinary evaluator.
    fn transition_to_fallback(
        &mut self,
        batch: &RowVector,
        check: CheckCancelled<'_>,
    ) -> exn::Result<(), ExecError> {
        match &self.state {
            DriverStateKind::Ordinary(_) | DriverStateKind::Failed(_) => {
                return self.check_poison();
            }
            DriverStateKind::Primitive(inner)
                if matches!(inner.mode, PrimitiveMode::Global { .. }) =>
            {
                check().inspect_err(|error| self.fail(error))?;
                // Drop the registers and keep the accumulated columns and their charge.
                let mode = self.state.take_primitive().into_mode();
                debug_assert_eq!(self.reservation.bytes(), mode.approx_memory_bytes());
                self.state = DriverStateKind::Ordinary(mode.into_global());
                return Ok(());
            }
            DriverStateKind::Primitive(inner) if inner.mode.has_groups() => {
                let plan = self.lanes.as_deref().expect("packed driver");
                let direct = plan.direct_integral_key();
                // A direct transfer needs no scratch. Ordinary ingestion evaluates
                // keys before admission, but arguments and FILTERs only afterwards.
                // A sibling can start spilling while the expressions run.
                if direct.is_none()
                    || self.spill.is_some()
                    || plan.agg_arg_regs.iter().any(Option::is_some)
                {
                    self.exec.prepare_ingest_values(batch, false)?;
                }
                if let Some(key_type) = direct
                    && self.spill.as_ref().is_none_or(|spill| !spill.has_spilled())
                {
                    let mode = self.state.take_primitive().into_mode();
                    let state = mode
                        .into_integral(key_type, &mut self.reservation, check)
                        .inspect_err(|error| self.fail(error))?;
                    self.state = DriverStateKind::Ordinary(state);
                    return Ok(());
                }
            }
            DriverStateKind::Primitive(_) | DriverStateKind::Evicted => {}
        }
        let mut target = Self::ordinary(
            Arc::clone(&self.exec),
            self.spill.clone(),
            self.reservation.pool().cloned(),
        );
        // The remaining input still runs the compiled filter/project tail.
        target.lanes = self.lanes.take();
        let prev = std::mem::replace(self, target);
        let DriverStateKind::Primitive(inner) = prev.state else {
            return Ok(());
        };
        let mut source = prev.reservation;
        let mut mode = inner.into_mode();
        let plan = Arc::clone(self.lanes.as_ref().expect("packed driver"));
        let result = mode
            .drain_chunks(&prev.exec, &mut source)
            .and_then(|chunks| self.migrate_packed(&plan, &mode, &chunks, check));
        // The source stays charged while the target ingests or spills its chunks.
        drop((mode, source));
        result.inspect_err(|error| self.fail(error))
    }

    /// Consume the packed prefix in the ordinary driver, both on a change
    /// of representation and when finalizing mixed driver outcomes.
    pub(super) fn migrate_packed(
        &mut self,
        plan: &FusedAggPlan,
        mode: &PrimitiveMode,
        chunks: &PartialChunks,
        check: CheckCancelled<'_>,
    ) -> exn::Result<(), ExecError> {
        let mut direct = None;
        let mut hashes = Vec::new();
        mode.for_each_partial_chunk(plan, chunks, check, |chunk| {
            if direct.is_none()
                && let Ingest::Denied(error) = self.try_ingest_partial(&chunk)?
            {
                let Some(spill) = self
                    .spill
                    .clone()
                    .filter(|_| error.code == ErrorCode::MemoryLimitExceeded)
                else {
                    return Err(error);
                };
                self.flush_memory(check)?;
                check()?;
                direct = Some(spill);
            }
            if let Some(spill) = &direct {
                spill.spill_partial_batch(chunk, &mut hashes, None)?;
            }
            Ok(())
        })?;
        check()?;
        if let Some(spill) = direct {
            spill.flush_staged()?;
            check()?;
        }
        Ok(())
    }
}
