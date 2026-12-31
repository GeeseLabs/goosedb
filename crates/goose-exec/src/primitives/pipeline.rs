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

mod finalize;
mod replay;

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::sync::Arc;

pub(crate) use finalize::FusedAggSink;
pub use finalize::FusedDriverOutcome;
pub(crate) use finalize::finalize_fused_primitives;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Schema;
use goose_vector::RowVector;
use parking_lot::Mutex;
pub(crate) use replay::PackedPartition;
pub(crate) use replay::PackedReplay;

use crate::engine::grouping::sink::AggregateDriver;
use crate::engine::steps::PipelineSource;
use crate::engine::steps::StreamStep;
use crate::engine::steps::step_profile_node;
use crate::error::ExecError;
use crate::expr_compile::ExprCompiler;
use crate::expr_compile::dag::Op;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::metrics::ExecutionProfileNode;
use crate::metrics::OperatorMetrics;
use crate::operators::hash_agg::HashAggExec;
use crate::operators::hash_agg::HashAggMode;
use crate::operators::hash_agg::spill::AggSpillCoordinator;
use crate::primitives::fused_filter_project::step_output_schema;
use crate::primitives::key_pack::KeyPackLayout;
use crate::primitives::key_pack::PackedKey;
use crate::primitives::key_pack::PackedKeyWidth;
use crate::primitives::lane_ir::KernelErrorKind;
use crate::primitives::lane_ir::LaneLowerer;
use crate::primitives::lane_ir::LaneProgram;
use crate::primitives::lane_ir::LaneType;
use crate::primitives::lane_ir::Reg;
use crate::primitives::lane_ir::TILE_LANES;
use crate::primitives::lane_ir::TileRegisterFile;
use crate::primitives::lane_ir::TileSlice;
use crate::primitives::lane_ir::eval_tile_masked;
use crate::primitives::lane_ir::lower::LaneRegion;
use crate::primitives::lane_ir::tile_mask_for_len;
use crate::primitives::open_addr::MIN_TABLE_SLOTS;
use crate::primitives::open_addr::OpenAddrTable;
use crate::primitives::open_addr::OpenAddrTable64;
use crate::primitives::open_addr::OpenAddrTable128;
use crate::primitives::scatter_agg::PrimitiveAccSpec;
use crate::primitives::scatter_agg::PrimitiveAccTable;
use crate::primitives::scatter_agg::TileGroupInput;
use crate::primitives::scatter_agg::global_reduce;
use crate::primitives::scatter_agg::ingest_tile_grouped_64;
use crate::primitives::scatter_agg::ingest_tile_grouped_128;
use crate::primitives::scatter_agg::required_arg_lane_type;
use crate::primitives::span::HostBatchView;
use crate::spill_arbiter::CheckCancelled;
use crate::spill_arbiter::SpillConsumer;
use crate::spill_arbiter::SpillWork;

/// Returns whether the fused primitives fast path is enabled on `host` (default `true`;
/// disable via `GOOSE_EXEC_PRIMITIVES=0` for diagnostic A/B comparisons).
pub(crate) fn primitives_enabled_for_host(host: &goose_ir::GlobalContext) -> bool {
    !matches!(
        host.env_var("GOOSE_EXEC_PRIMITIVES").as_deref(),
        Some("0" | "false" | "FALSE" | "off" | "OFF")
    )
}

/// Maximum number of groups emitted per partial-state chunk during fallback or spill migration
/// so a tight `MemoryPool` never needs to materialize an entire hash table in one `RowVector`.
const PARTIAL_CHUNK_GROUPS: usize = 512;

/// Compiled single-pipeline fused plan (`Filter* -> Project* -> Aggregate`).
pub struct FusedAggPlan {
    pub agg_exec: Arc<HashAggExec>,
    pub program: LaneProgram,
    pub key_layout: Option<KeyPackLayout>,
    pub key_reg: Option<Reg>,
    pub hash_reg: Option<Reg>,
    /// Registers whose packed fields omit a NULL tag.
    non_null_keys: Vec<Reg>,
    pub agg_specs: Vec<PrimitiveAccSpec>,
    pub agg_arg_regs: Vec<Option<Reg>>,
    pub allow_segmented: bool,
    pub est_acc_bytes_per_group: usize,
    pub(crate) host: Arc<goose_ir::GlobalContext>,
    tail_steps: Vec<StreamStep>,
}

impl FusedAggPlan {
    pub(super) fn grouped_bytes(&self, table_bytes: usize, capacity: usize) -> usize {
        table_bytes.saturating_add(capacity.saturating_mul(self.est_acc_bytes_per_group))
    }

    /// Compiles the trailing filters and projects with the aggregate. Only a successful
    /// plan takes the original operators for fallback and profiling, leaving the prefix in `steps`.
    pub(crate) fn try_compile(
        agg_exec: &Arc<HashAggExec>,
        tail_input_schema: &Schema,
        steps: &mut Vec<StreamStep>,
        tail_start: usize,
        host: Arc<goose_ir::GlobalContext>,
    ) -> Option<Arc<Self>> {
        // Keep `FusedAggPlan` restricted to `HashAggMode::Single`: `HashAggExec(Partial)`
        // preserves its L2-bounded `Partitioned` promotion and high-cardinality protection while
        // avoiding dead-lane `Project`/`PackKey`/`HashMix` work on low-selectivity inputs.
        if !primitives_enabled_for_host(&host)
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
        let block = lowerer.bound_block(bound, cur_schema)?;
        let mut region = LaneRegion::new(block);
        let (keys, arguments) = block.outputs.split_at(agg_exec.group_exprs.len());
        let mut non_null_keys = Vec::new();
        let (key_layout, key_reg, hash_reg) = if keys.is_empty() {
            (None, None, None)
        } else {
            let non_null = keys
                .iter()
                .map(|&id| match block.nodes[id].op.as_ref() {
                    Op::Column(slot) => !cur_schema.field(*slot).nullable,
                    _ => false,
                })
                .collect::<Vec<_>>();
            let layout = KeyPackLayout::plan(&agg_exec.key_types, &non_null)?;
            let mut key_vals = Vec::with_capacity(keys.len());
            for (&id, field) in keys.iter().zip(&layout.fields) {
                let node = &block.nodes[id];
                if node.output_type != field.data_type {
                    return None;
                }
                let val = if field.inline_str_max_bytes > 0 {
                    let Op::Column(slot) = node.op.as_ref() else {
                        return None;
                    };
                    lowerer.lower_str_column(*slot, field.inline_str_max_bytes)?
                } else {
                    lowerer.lower_output(&mut region, id)?
                };
                if !field.has_null_bit {
                    non_null_keys.push(val.reg);
                }
                key_vals.push(val);
            }
            let (kr, hr) = lowerer.emit_key_pack_and_hash(&layout, &key_vals)?;
            (Some(layout), Some(kr), Some(hr))
        };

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
                    Entry::Vacant(entry) => *entry.insert(lowerer.lower_filtered_argument(
                        &mut region,
                        arg,
                        predicate,
                        filter,
                    )?),
                };
                agg_arg_regs.push(Some(reg));
                continue;
            }
            let Some(arg) = arg else {
                agg_arg_regs.push(None);
                continue;
            };
            let mut val = lowerer.lower_output(&mut region, arg)?;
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

        let program = lowerer.finish();
        let allow_segmented = key_layout
            .as_ref()
            .is_some_and(|l| l.width() == PackedKeyWidth::U64)
            && prim_specs
                .iter()
                .all(PrimitiveAccSpec::supports_segmented_reduce);
        let est_acc_bytes_per_group: usize = prim_specs
            .iter()
            .map(PrimitiveAccSpec::bytes_per_group)
            .sum();

        Some(Arc::new(Self {
            agg_exec: Arc::clone(agg_exec),
            program,
            key_layout,
            key_reg,
            hash_reg,
            non_null_keys,
            agg_specs: prim_specs,
            agg_arg_regs,
            allow_segmented,
            est_acc_bytes_per_group,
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
        plan: &FusedAggPlan,
        source: &MemoryReservation,
        groups: usize,
    ) -> exn::Result<Self, ExecError> {
        let scratch = MemoryReservation::new(source.pool().cloned(), "FusedAggPartial");
        Self::admit(plan, scratch, groups, 0)
    }

    fn admit(
        plan: &FusedAggPlan,
        mut scratch: MemoryReservation,
        groups: usize,
        prepaid: usize,
    ) -> exn::Result<Self, ExecError> {
        let schema = plan.agg_exec.partial_state_schema();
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
    pub(super) fn num_groups(&self) -> usize {
        match self {
            Self::Global { has_rows, .. } => usize::from(*has_rows),
            Self::Grouped64 { table, .. } => table.num_groups(),
            Self::Grouped128 { table, .. } => table.num_groups(),
        }
    }

    pub(crate) fn has_groups(&self) -> bool {
        self.num_groups() != 0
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

    /// Only full migrations consume the index. A tail spill must still
    /// roll back the emitted groups and probe the remaining ones.
    pub(super) fn release_index(&mut self, charge: &mut MemoryReservation) {
        debug_assert_eq!(charge.bytes(), self.approx_memory_bytes());
        charge.shrink(self.discard_index());
        charge.flush_slack();
    }

    fn discard_index(&mut self) -> usize {
        match self {
            Self::Global { .. } => 0,
            Self::Grouped64 { table, .. } => table.discard_index(),
            Self::Grouped128 { table, .. } => table.discard_index(),
        }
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
        let mut chunks = match PartialChunks::new(plan, source, PARTIAL_CHUNK_GROUPS) {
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
        let accs = match self {
            Self::Global { .. } => unreachable!(),
            Self::Grouped64 { table, accs } => {
                table.rollback_groups(keep as u32);
                accs
            }
            Self::Grouped128 { table, accs } => {
                table.rollback_groups(keep as u32);
                accs
            }
        };
        accs.resize_groups(keep);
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
                let mut cols = Vec::with_capacity(chunks.schema.len());
                for (col, spec) in accs.cols.iter().zip(plan.agg_exec.agg_specs.iter()) {
                    cols.extend(col.emit_slice(0, 1, spec, HashAggMode::Partial)?);
                }
                let batch = RowVector::new_with_rows(chunks.schema.clone(), cols, 1)
                    .map_err(ExecError::from_vector)?;
                on_chunk(batch)
            }
            Self::Grouped64 { table, accs } => emit_grouped_chunks(
                table,
                accs,
                plan,
                GroupedOutput::Partial(chunks),
                check,
                &mut on_chunk,
            ),
            Self::Grouped128 { table, accs } => emit_grouped_chunks(
                table,
                accs,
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
    Final(usize),
}

pub(super) fn emit_grouped_chunks<K: PackedKey>(
    table: &OpenAddrTable<K>,
    accs: &PrimitiveAccTable,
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
        GroupedOutput::Final(size) => (
            &plan.agg_exec.output_schema,
            plan.agg_exec.mode.clone(),
            size.max(1),
            0,
        ),
    };
    let ng = table.num_groups();
    if ng == 0 {
        return Ok(());
    }
    let layout = plan.key_layout.as_ref().expect("grouped layout");
    while start < ng {
        // Check before unpacking keys or serializing the next accumulator range.
        check()?;
        let len = (ng - start).min(chunk_size);
        let slice_null = table
            .null_group
            .filter(|&g| (start..start + len).contains(&(g as usize)))
            .map(|g| g - start as u32);
        let mut cols = K::unpack_keys(layout, &table.keys[start..start + len], slice_null);
        for (col, spec) in accs.cols.iter().zip(plan.agg_exec.agg_specs.iter()) {
            cols.extend(col.emit_slice(start, len, spec, mode.clone())?);
        }
        let batch = RowVector::new_with_rows(Arc::clone(schema), cols, len)
            .map_err(ExecError::from_vector)?;
        on_chunk(batch)?;
        start += len;
    }
    Ok(())
}

pub(crate) struct PrimitiveDriverInner {
    pub mode: Box<PrimitiveMode>,
    regs: TileRegisterFile,
    register_charge: MemoryReservation,
}

impl PrimitiveDriverInner {
    /// Pass a cancellation check only when admission runs outside consumer locks.
    fn admit(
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
        let state_bytes = match &plan.key_layout {
            None => plan.est_acc_bytes_per_group,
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
        let mode = match &plan.key_layout {
            None => {
                let mut accs = PrimitiveAccTable::new(&plan.agg_specs, 1);
                accs.resize_groups(1);
                PrimitiveMode::Global {
                    accs,
                    has_rows: false,
                }
            }
            Some(layout) => match layout.width() {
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
            mode: Box::new(mode),
            regs: TileRegisterFile::for_program(program),
            register_charge,
        }
    }

    /// Migration and finalization read only the accumulated state. Drop the
    /// register file and its reservation before admitting any merge buffers.
    pub(crate) fn into_mode(self) -> Box<PrimitiveMode> {
        self.mode
    }

    fn reclaimable_bytes(&self, state: &MemoryReservation) -> usize {
        if !self.mode.has_groups() {
            return 0;
        }
        state
            .releasable_charge()
            .saturating_add(self.register_charge.releasable_charge())
    }
}

pub(crate) enum DriverStateKind {
    Primitive(PrimitiveDriverInner),
    /// The coordinator owns every committed group. No live table or registers remain.
    Evicted,
    Fallback(Box<AggregateDriver>),
    Failed(ExecError),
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
        let Self::Primitive(inner) = std::mem::replace(self, Self::Evicted) else {
            unreachable!()
        };
        let PrimitiveDriverInner {
            mut mode,
            regs,
            register_charge,
        } = inner;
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
            let chunks = PartialChunks::admit(plan, scratch, mode.num_groups(), prepaid)?;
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

pub struct FusedAggDriver {
    plan: Arc<FusedAggPlan>,
    pub(crate) state: DriverStateKind,
    pub(crate) reservation: MemoryReservation,
    spill: Option<Arc<AggSpillCoordinator>>,
    pool: Option<Arc<MemoryPool>>,
}

impl FusedAggDriver {
    pub(crate) fn new(
        plan: Arc<FusedAggPlan>,
        spill: Option<Arc<AggSpillCoordinator>>,
        pool: Option<Arc<MemoryPool>>,
        check: CheckCancelled<'_>,
    ) -> exn::Result<Self, ExecError> {
        let mut reservation = MemoryReservation::new(pool.clone(), "FusedPrimitivesAgg");
        let inner =
            PrimitiveDriverInner::admit(&plan, &mut reservation, spill.as_ref().map(|_| check))?;
        Ok(Self {
            plan,
            state: DriverStateKind::Primitive(inner),
            reservation,
            spill,
            pool,
        })
    }

    pub(crate) fn check_poison(&self) -> exn::Result<(), ExecError> {
        match &self.state {
            DriverStateKind::Failed(err) => Err(exn::Exn::new(err.clone())),
            DriverStateKind::Fallback(ordinary) => ordinary.check_poison(),
            DriverStateKind::Primitive(_) | DriverStateKind::Evicted => Ok(()),
        }
    }

    fn lane_input(
        &self,
        batch: &RowVector,
    ) -> exn::Result<Option<(HostBatchView, u64)>, ExecError> {
        self.check_poison()?;
        if batch.active_rows() == 0
            || matches!(self.state, DriverStateKind::Fallback(_))
            || !self.plan.program.matches_input(batch)
        {
            return Ok(None);
        }
        let t0_ns = self.plan.host.monotonic_ns();
        Ok(
            HostBatchView::from_row_vector(batch, Some(&self.plan.program.used_cols))
                .map(|view| (view, t0_ns)),
        )
    }

    fn ingest(
        &mut self,
        batch: RowVector,
        lanes: Option<(HostBatchView, u64)>,
        flow_bytes: Option<u64>,
        check: CheckCancelled<'_>,
    ) -> exn::Result<(), ExecError> {
        let Some((view, t0_ns)) = lanes else {
            if batch.active_rows() == 0 {
                return Ok(());
            }
            return self.ingest_fallback(batch, flow_bytes, check).map(|_| ());
        };

        let flow_active = crate::flow::is_active();
        let global = &self.plan.host;
        let mut inner = self.state.active();

        let cols = view.cols_slice();
        let sel = view.sel_slice();
        let total = view.active_len() as usize;
        let nullable_direct = self
            .plan
            .key_layout
            .as_ref()
            .is_some_and(|l| l.kind.is_direct() && l.fields[0].has_null_bit);

        let mut surviving_rows = 0u64;
        let mut counts = self.plan.program.filter_counts();
        let mut empty_outs: [crate::primitives::span::MutColumnSpan; 0] = [];
        let mut base = 0usize;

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
                eval_tile_masked(
                    &self.plan.program,
                    cols,
                    &mut empty_outs,
                    slice,
                    &mut inner.regs,
                )
            };
            if outcome.error_mask != 0 {
                debug_assert_ne!(outcome.error_kind, KernelErrorKind::None);
                if let Some(error) = outcome.sql_error(&self.plan.program, &inner.regs) {
                    return Err(error);
                }
                // Re-evaluate only ambiguous diagnostics and key layout misses.
                // Tiles before base have already committed their groups.
                break;
            }
            let active = outcome.active_mask;
            if active != 0 {
                // A later batch may introduce NULLs under the same column ID.
                // A packed field without a NULL tag would conflate NULL and zero.
                // Replay the entire uncommitted tile with the ordinary key store.
                if self
                    .plan
                    .non_null_keys
                    .iter()
                    .any(|reg| active & !inner.regs.valid[reg.0 as usize] != 0)
                {
                    break;
                }
                let input = || TileGroupInput {
                    arg_regs: &self.plan.agg_arg_regs,
                    regs: &inner.regs,
                    key_reg: self.plan.key_reg.expect("grouped key_reg"),
                    hash_reg: self.plan.hash_reg.expect("grouped hash_reg"),
                    active_mask: active,
                    tile_len,
                    nullable_direct_key: nullable_direct,
                };
                let admit = |bytes, groups| {
                    self.reservation
                        .try_resize(self.plan.grouped_bytes(bytes, groups))
                };
                let result = match inner.mode.as_mut() {
                    PrimitiveMode::Global { accs, has_rows } => {
                        *has_rows = true;
                        global_reduce(accs, &self.plan.agg_arg_regs, &inner.regs, active, tile_len);
                        Ok(())
                    }
                    PrimitiveMode::Grouped64 { table, accs } => ingest_tile_grouped_64(
                        table,
                        accs,
                        input(),
                        self.plan.allow_segmented,
                        admit,
                    ),
                    PrimitiveMode::Grouped128 { table, accs } => {
                        ingest_tile_grouped_128(table, accs, input(), admit)
                    }
                };
                if let Err(err) = result {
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
                        match inner
                            .mode
                            .spill_tail(&self.plan, &self.reservation, spill, check)
                        {
                            Ok(true) => continue,
                            Ok(false) => {
                                self.state.spill_all(
                                    &self.plan,
                                    &mut self.reservation,
                                    spill,
                                    check,
                                    AfterSpill::RetryTile,
                                )?;
                                inner = self.state.active();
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

        // Attribute fused filter/project step metrics and post-filter aggregate input rows.
        let batch_bytes = if !flow_active {
            0
        } else if base < total {
            let end = sel.map_or(base, |indices| indices[base] as usize);
            batch.decoded_bytes_in_range(0..end) as u64
        } else {
            flow_bytes.unwrap_or_else(|| batch.decoded_bytes() as u64)
        };
        self.plan
            .agg_exec
            .metrics
            .add_wall_ns(global.monotonic_ns().saturating_sub(t0_ns));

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

        if surviving_rows > 0 {
            self.plan.agg_exec.metrics.add_rows_in(surviving_rows);
            if recorded <= self.plan.tail_steps.len() {
                self.plan.agg_exec.metrics.add_batches_in(1);
            }
        }
        if flow_active && base > 0 {
            self.plan.agg_exec.metrics.add_bytes_in(batch_bytes);
        }
        let mut cur_rows = base as u64;
        for (index, step) in self.plan.tail_steps.iter().enumerate() {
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
        let flow_active = crate::flow::is_active();
        for (index, step) in self.plan.tail_steps.iter().enumerate() {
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

        // Serializing existing groups or reserving memory for them can mask a SQL
        // error in the remainder. Validate it once before migration, even when
        // admission or key packing stopped the tile before argument evaluation.
        if matches!(&self.state, DriverStateKind::Primitive(inner) if inner.mode.has_groups()) {
            self.plan.agg_exec.prepare_ingest_values(&batch, false)?;
        }
        self.transition_to_fallback(check)?;
        let DriverStateKind::Fallback(ordinary) = &mut self.state else {
            unreachable!()
        };
        ordinary.ingest(&batch, flow_bytes)?;
        Ok(self.plan.tail_steps.len() + 1)
    }

    pub(crate) fn evict(
        &mut self,
        check: CheckCancelled<'_>,
        work: Option<&mut SpillWork>,
    ) -> exn::Result<(), ExecError> {
        self.state.spill_all(
            &self.plan,
            &mut self.reservation,
            self.spill.as_deref().expect("registered spill coordinator"),
            check,
            AfterSpill::Evict(work),
        )
    }

    /// Only a change of input representation needs the ordinary evaluator.
    fn transition_to_fallback(&mut self, check: CheckCancelled<'_>) -> exn::Result<(), ExecError> {
        self.check_poison()?;
        if matches!(self.state, DriverStateKind::Fallback(_)) {
            return Ok(());
        }
        let prev = std::mem::replace(
            &mut self.state,
            DriverStateKind::Fallback(Box::new(AggregateDriver::new(
                Arc::clone(&self.plan.agg_exec),
                self.spill.clone(),
                self.pool.clone(),
            ))),
        );
        let DriverStateKind::Primitive(inner) = prev else {
            return Ok(());
        };
        let mut mode = inner.into_mode();
        mode.release_index(&mut self.reservation);
        let DriverStateKind::Fallback(ordinary) = &mut self.state else {
            unreachable!()
        };
        let spill = self.spill.as_ref();
        let mut direct_spill = false;
        let migrate_res = (|| -> exn::Result<(), ExecError> {
            let chunks = PartialChunks::new(&self.plan, &self.reservation, mode.num_groups())?;
            let mut hash_buf = Vec::new();
            mode.for_each_partial_chunk(&self.plan, &chunks, check, |chunk| {
                if direct_spill {
                    let sp = spill.expect("direct_spill requires spill coordinator");
                    return sp.spill_partial_batch(chunk, &mut hash_buf, None);
                }
                match ordinary.ingest_partial(&chunk) {
                    Ok(()) => Ok(()),
                    Err(err) if err.code == ErrorCode::MemoryLimitExceeded && spill.is_some() => {
                        let sp = spill.unwrap();
                        ordinary.flush_memory()?;
                        direct_spill = true;
                        sp.spill_partial_batch(chunk, &mut hash_buf, None)
                    }
                    Err(err) => Err(err),
                }
            })?;
            if direct_spill && let Some(sp) = spill {
                sp.flush_staged()?;
            }
            Ok(())
        })();
        // The source table stays live while the target ingests or spills its chunks.
        drop(mode);
        self.reservation.clear();
        if let Err(err) = migrate_res {
            ordinary.fail(&err);
            return Err(err);
        }
        Ok(())
    }
}

impl SpillConsumer for Mutex<FusedAggDriver> {
    fn reclaimable_bytes(&self) -> usize {
        let driver = self.lock();
        match &driver.state {
            DriverStateKind::Evicted | DriverStateKind::Failed(_) => 0,
            DriverStateKind::Primitive(inner) => inner.reclaimable_bytes(&driver.reservation),
            DriverStateKind::Fallback(ordinary) => ordinary.reclaimable_bytes(),
        }
    }

    fn spill(&self, work: &mut SpillWork) -> exn::Result<usize, ExecError> {
        let mut locked = self.lock();
        let driver = &mut *locked;
        driver.check_poison()?;
        match &mut driver.state {
            DriverStateKind::Primitive(inner) => {
                let freed = inner.reclaimable_bytes(&driver.reservation);
                if freed == 0 {
                    return Ok(0);
                }
                driver.evict(work.cancellation(), Some(work))?;
                Ok(freed)
            }
            DriverStateKind::Evicted => Ok(0),
            DriverStateKind::Failed(_) => unreachable!(),
            DriverStateKind::Fallback(ordinary) => ordinary.spill(work),
        }
    }
}
