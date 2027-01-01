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

//! Unified 64-lane register-tile projection evaluators (`LaneProjection`, `LaneProjectEval`)
//! and shared tile-scratch helpers for [`crate::expr_compile::CompiledProgram`],
//! [`crate::operators::project::ProjectOp`], and
//! [`crate::primitives::tile::TileProgram`].

use std::cell::RefCell;
use std::sync::Arc;

use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::hash::TableMap;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::QueryDeadline;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;
use goose_vector::eval_memory::EvalScratchGuard;

use crate::error::ExecError;
use crate::expr_compile::CompiledProgram;
use crate::expr_compile::dag::Op;
use crate::expr_compile::prepare::bitmap_bytes;
use crate::expr_compile::prepare::resolve_active;
use crate::primitives::lane_ir::LaneLowerer;
use crate::primitives::lane_ir::LaneProgram;
use crate::primitives::lane_ir::Reg;
use crate::primitives::lane_ir::TILE_LANES;
use crate::primitives::lane_ir::TileHostEnv;
use crate::primitives::lane_ir::TileRegisterFile;
use crate::primitives::lane_ir::TileSlice;
use crate::primitives::lane_ir::TileVecFile;
use crate::primitives::lane_ir::WIDE_DEC64_BOUND;
use crate::primitives::lane_ir::dictionary::DictionaryOutputs;
use crate::primitives::lane_ir::eval_tile_masked_with_host;
use crate::primitives::lane_ir::host_call::TileVecValue;
use crate::primitives::lane_ir::lower::EnvSlot;
use crate::primitives::lane_ir::lower::LaneRegion;
use crate::primitives::lane_ir::materializer::LaneMaterializer;
use crate::primitives::lane_ir::materializer::LaneOutSpec;
use crate::primitives::lane_ir::materializer::lane_output_est_bytes;
use crate::primitives::lane_ir::materializer::project_column;
use crate::primitives::lane_ir::materializer::supports_lane_materialization;
use crate::primitives::lane_ir::tile_mask_for_len;
use crate::primitives::span::HostBatchView;

/// Read-only view of the evaluated tile register files for materialization.
#[derive(Clone, Copy)]
pub(crate) struct TileRegView<'a> {
    pub(crate) program: &'a LaneProgram,
    pub(crate) regs: &'a TileRegisterFile,
    pub(crate) vecs: Option<&'a TileVecFile>,
}

/// Releases transient `eval_memory` bytes allocated by host vector callouts during one 64-lane
/// tile after outputs have been appended into batch materializers.
pub(crate) struct TileEvalRelease(pub(crate) usize);

impl Drop for TileEvalRelease {
    fn drop(&mut self) {
        if self.0 != 0 {
            goose_vector::eval_memory::release_eval_bytes(self.0);
        }
    }
}

const MAX_REUSED_INDICES_CAP: usize = 65_536;

thread_local! {
    static LANE_REGS_SCRATCH: RefCell<TileRegisterFile> = const {
        RefCell::new(TileRegisterFile {
            lo: Vec::new(),
            hi: Vec::new(),
            valid: Vec::new(),
            dec64_bound: Vec::new(),
        })
    };
    static LANE_INDICES_SCRATCH: RefCell<Vec<u32>> = const { RefCell::new(Vec::new()) };
}

#[inline]
pub(crate) fn with_lane_regs<R>(num_regs: usize, f: impl FnOnce(&mut TileRegisterFile) -> R) -> R {
    with_tile_frame(num_regs, num_regs, f)
}

pub(in crate::primitives) fn with_tile_frame<R>(
    num_regs: usize,
    wide: usize,
    f: impl FnOnce(&mut TileRegisterFile) -> R,
) -> R {
    let mut f = Some(f);
    let reused = LANE_REGS_SCRATCH.try_with(|cell| {
        cell.try_borrow_mut().ok().map(|mut regs| {
            regs.ensure_layout(num_regs, wide);
            (f.take().unwrap())(&mut regs)
        })
    });
    if let Ok(Some(result)) = reused {
        return result;
    }
    let mut fallback = TileRegisterFile {
        lo: vec![[0u64; TILE_LANES]; num_regs.max(1)],
        hi: vec![[0i64; TILE_LANES]; wide],
        valid: vec![0u64; num_regs.max(1)],
        dec64_bound: vec![WIDE_DEC64_BOUND; num_regs.max(1)],
    };
    (f.take().unwrap())(&mut fallback)
}

#[inline]
pub(in crate::primitives::lane_ir) fn with_filter_out_indices<R>(
    len: usize,
    f: impl FnOnce(&mut [u32]) -> R,
) -> R {
    if len <= MAX_REUSED_INDICES_CAP {
        let mut f = Some(f);
        let reused = LANE_INDICES_SCRATCH.try_with(|cell| {
            cell.try_borrow_mut().ok().map(|mut buf| {
                if buf.len() < len {
                    buf.resize(len, 0);
                }
                (f.take().unwrap())(&mut buf[..len])
            })
        });
        if let Ok(Some(result)) = reused {
            return result;
        }
        let mut fallback = vec![0u32; len];
        return (f.take().unwrap())(&mut fallback);
    }
    let mut fallback = vec![0u32; len];
    f(&mut fallback)
}

/// Panic-safe, re-entrancy-safe TLS scratch buffer for compacted row indices.
pub(crate) struct KeptIndicesBuf(pub(crate) Vec<u32>);

impl KeptIndicesBuf {
    #[inline]
    pub(crate) fn take_sized(min_len: usize) -> Self {
        let mut v = LANE_INDICES_SCRATCH
            .try_with(|cell| {
                cell.try_borrow_mut()
                    .map(|mut s| std::mem::take(&mut *s))
                    .unwrap_or_default()
            })
            .unwrap_or_default();
        if v.len() < min_len {
            v.resize(min_len, 0);
        }
        Self(v)
    }
}

impl Drop for KeptIndicesBuf {
    fn drop(&mut self) {
        if self.0.capacity() == 0 || self.0.capacity() > MAX_REUSED_INDICES_CAP {
            return;
        }
        let v = std::mem::take(&mut self.0);
        let _ = LANE_INDICES_SCRATCH.try_with(|cell| {
            if let Ok(mut s) = cell.try_borrow_mut()
                && s.capacity() < v.capacity()
            {
                *s = v;
            }
        });
    }
}

/// Builds a synthetic `len`-row batch placing `col_vec` at `col_idx` and zero-cost `Null`
/// placeholders at all other columns for `O(dict_size)` or `O(1)` constant evaluation.
pub(in crate::primitives::lane_ir) fn synthetic_single_col_batch(
    schema: &Arc<Schema>,
    col_idx: usize,
    col_vec: Vector,
) -> exn::Result<RowVector, ExecError> {
    let len = col_vec.len();
    let cols = schema
        .fields
        .iter()
        .enumerate()
        .map(|(i, f)| {
            if i == col_idx {
                col_vec.clone()
            } else {
                Vector::new_null(f.data_type.clone(), len)
            }
        })
        .collect();
    RowVector::new_with_rows(Arc::clone(schema), cols, len).map_err(ExecError::from_vector)
}

/// Builds a 1-row batch slicing each constant column of `batch` to row 0.
pub(in crate::primitives::lane_ir) fn constant_one_row_batch(
    batch: &RowVector,
) -> exn::Result<RowVector, ExecError> {
    let cols = batch
        .columns
        .iter()
        .enumerate()
        .map(|(i, col)| match col {
            Vector::Constant(cv) => Vector::new_constant(cv.value().clone(), 1),
            _ => Vector::new_null(batch.schema.field(i).data_type.clone(), 1),
        })
        .collect();
    RowVector::new_with_rows(Arc::clone(&batch.schema), cols, 1).map_err(ExecError::from_vector)
}

#[inline]
pub(in crate::primitives) fn check_deadline() -> exn::Result<(), ExecError> {
    if QueryDeadline::current().remaining_ms() == Some(0) {
        exn::bail!(ExecError::cancelled("Query deadline exceeded"));
    }
    Ok(())
}

pub(in crate::primitives::lane_ir) fn masked_constant_vector(
    sv: ScalarValue,
    dt: &DataType,
    rows: usize,
    mask: &Bitmap,
) -> exn::Result<Vector, ExecError> {
    if sv.is_null() {
        return Ok(Vector::new_null(dt.clone(), rows));
    }
    if let ScalarValue::Boolean(b) = sv {
        let mut scratch = EvalScratchGuard::default();
        let values = if b {
            mask.clone()
        } else {
            scratch
                .try_reserve_total(bitmap_bytes(rows))
                .map_err(ExecError::from_vector)?;
            Bitmap::new_all_unset(rows)
        };
        scratch.transfer_to_scope();
        return Ok(Vector::Flat(FlatVector::Boolean {
            values,
            nulls: Some(mask.clone()),
        }));
    }
    let base = Vector::new_constant(sv, rows);
    let bytes = base.cast_workspace(dt, true);
    let mut scratch = EvalScratchGuard::default();
    scratch
        .try_reserve_total(bytes)
        .map_err(ExecError::from_vector)?;
    let masked = base
        .with_active_rows(Some(mask))
        .map_err(ExecError::from_vector)?;
    scratch.transfer_to_scope();
    Ok(masked)
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum ProjectSource {
    Column(usize),
    Register(Reg),
}

#[derive(Clone, Debug)]
pub(in crate::primitives::lane_ir) enum ProjectSlot {
    PassThrough(usize),
    Build(u16, u16),
    Constant(ScalarValue),
    LaneOut,
    Reuse(usize),
}

#[inline]
fn is_reinterpret_cast_pair(from: &DataType, to: &DataType) -> bool {
    matches!(
        (from, to),
        (DataType::TimestampMicros, DataType::Int64)
            | (DataType::Int64, DataType::TimestampMicros)
            | (DataType::Date32, DataType::Int32)
            | (DataType::Int32, DataType::Date32)
    )
}

/// Output bindings for a projection with optional leading filters. The caller materializes
/// these slots at the original row positions or packs the surviving rows into a dense batch.
#[derive(Clone, Debug)]
pub(crate) struct LaneProjection {
    pub(in crate::primitives::lane_ir) single_col: Option<usize>,
    pub(in crate::primitives::lane_ir) has_volatile: bool,
    pub(in crate::primitives::lane_ir) all_infallible: bool,
    reinterpret_cast: Option<(usize, DataType)>,
    /// Per `lane_outputs` entry: `Some(inactive_value)` for `Op::NullIfValidity` outputs that
    /// produce a non-null Boolean vector with `inactive_value` on masked-out rows.
    nullif_validity_inactive: Vec<Option<bool>>,
    dict_split: Option<Box<DictionaryOutputs>>,
    pub(in crate::primitives) program: LaneProgram,
    pub(in crate::primitives) lane_outputs: Vec<LaneOutSpec>,
    slots: Vec<ProjectSlot>,
}

impl LaneProjection {
    pub(in crate::primitives::lane_ir) fn from_parts(
        single_col: Option<usize>,
        all_infallible: bool,
        nullif_validity_inactive: Vec<Option<bool>>,
        program: LaneProgram,
        lane_outputs: Vec<LaneOutSpec>,
        slots: Vec<ProjectSlot>,
    ) -> Self {
        Self {
            single_col,
            has_volatile: false,
            all_infallible,
            reinterpret_cast: None,
            nullif_validity_inactive,
            dict_split: None,
            program,
            lane_outputs,
            slots,
        }
    }
    pub(crate) fn try_compile_for_types(
        bound: &CompiledProgram,
        input_schema: Arc<Schema>,
        output_types: &[DataType],
    ) -> Option<Self> {
        let fields: Vec<Field> = output_types
            .iter()
            .enumerate()
            .map(|(i, dt)| Field::nullable(format!("c{i}"), dt.clone()))
            .collect();
        let output_schema = Schema::new(fields);
        Self::try_compile(bound, input_schema, &output_schema)
    }

    pub(in crate::primitives) fn try_compile(
        bound: &CompiledProgram,
        input_schema: Arc<Schema>,
        output_schema: &Schema,
    ) -> Option<Self> {
        let mut lowerer = LaneLowerer::from_schema(Arc::clone(&input_schema)).with_host_calls();
        let block = lowerer.bound_block(bound, &input_schema)?;
        if block.outputs.len() != output_schema.len() {
            return None;
        }
        let has_volatile = block.has_volatile();
        let all_infallible = bound.is_infallible();
        let reinterpret_cast = if block.outputs.len() == 1 {
            let out_node = &block.nodes[block.outputs[0]];
            let out_dt = &output_schema.field(0).data_type;
            if let (Op::Cast(false), &[in_id]) = (out_node.op.as_ref(), out_node.inputs.as_slice())
                && let Op::Column(col_idx) = block.nodes[in_id].op.as_ref()
                && is_reinterpret_cast_pair(&input_schema.field(*col_idx).data_type, out_dt)
            {
                Some((*col_idx, out_dt.clone()))
            } else {
                None
            }
        } else {
            None
        };

        let mut region = LaneRegion::new(block);
        let mut slots = Vec::with_capacity(block.outputs.len());
        let mut lane_outputs = Vec::new();
        let mut nullif_validity_inactive = Vec::new();
        let mut lane_node_specs = Vec::new();
        let mut materialized = TableMap::default();

        for (i, &id) in block.outputs.iter().enumerate() {
            let out_dt = &output_schema.field(i).data_type;
            let node = &block.nodes[id];
            if let Op::Literal(sv) = node.op.as_ref() {
                if sv.is_null() {
                    slots.push(ProjectSlot::Constant(ScalarValue::Null(out_dt.clone())));
                    continue;
                }
                if sv.data_type() == *out_dt {
                    slots.push(ProjectSlot::Constant(sv.clone()));
                    continue;
                }
            }
            let passthrough_col = match node.op.as_ref() {
                Op::Column(idx) if node.output_type == *out_dt => Some(*idx),
                Op::Try(inner) if node.output_type == *out_dt => match inner.outputs[..] {
                    [inner_id] => match inner.nodes[inner_id].op.as_ref() {
                        Op::Column(idx) if inner.nodes[inner_id].output_type == *out_dt => {
                            Some(*idx)
                        }
                        _ => None,
                    },
                    _ => None,
                },
                _ => None,
            };
            let source = if let Some(idx) = passthrough_col {
                ProjectSource::Column(idx)
            } else if supports_lane_materialization(out_dt)
                && let Some(reg) = lowerer.try_lower_output(&mut region, id, out_dt)
            {
                ProjectSource::Register(reg)
            } else {
                return None;
            };
            if block.outputs.len() > 1 {
                let first = *materialized.entry((source, out_dt)).or_insert(i);
                if first != i {
                    slots.push(ProjectSlot::Reuse(first));
                    continue;
                }
            }
            match source {
                ProjectSource::Column(idx) => slots.push(ProjectSlot::PassThrough(idx)),
                ProjectSource::Register(reg) => {
                    lane_outputs.push(LaneOutSpec {
                        reg,
                        data_type: out_dt.clone(),
                    });
                    let inactive_val = match node.op.as_ref() {
                        Op::NullIfValidity(negated) => Some(!*negated),
                        _ => None,
                    };
                    nullif_validity_inactive.push(inactive_val);
                    lane_node_specs.push((
                        id,
                        out_dt.clone(),
                        inactive_val,
                        bound.is_output_infallible(i),
                    ));
                    slots.push(ProjectSlot::LaneOut);
                }
            }
        }
        let dict_split = if !has_volatile && lane_outputs.len() > 1 {
            DictionaryOutputs::try_compile(bound, block, &input_schema, &lane_node_specs)
        } else {
            None
        };
        let program = lowerer.finish_with_inputs(&block.used_slots);
        let loaded = program.all_loaded_cols();
        let single_col = (!has_volatile && loaded.len() == 1).then(|| loaded[0]);
        Some(Self {
            single_col,
            has_volatile,
            all_infallible,
            reinterpret_cast,
            nullif_validity_inactive,
            dict_split,
            program,
            lane_outputs,
            slots,
        })
    }

    /// Finalizes a lowered `(Filter | Project)+` chain into output projection bindings directly
    /// from the lowerer's final `EnvSlot` environment.
    pub(in crate::primitives) fn from_chain(
        mut lowerer: LaneLowerer,
        output_schema: &Schema,
    ) -> Option<Self> {
        if lowerer.env.len() != output_schema.len() {
            return None;
        }
        let mut slots = Vec::with_capacity(lowerer.env.len());
        let mut lane_outputs = Vec::new();
        let mut materialized = TableMap::default();
        let mut passthrough_slots = Vec::new();
        let mut live_regs = Vec::new();

        for (i, binding) in lowerer.env.iter().enumerate() {
            let out_dt = &output_schema.field(i).data_type;
            match binding {
                EnvSlot::Build {
                    table_id,
                    field,
                    data_type,
                    ..
                } => {
                    if data_type != out_dt {
                        return None;
                    }
                    slots.push(ProjectSlot::Build(*table_id, *field));
                }
                EnvSlot::Constant { value, data_type } => {
                    if data_type != out_dt {
                        return None;
                    }
                    slots.push(ProjectSlot::Constant(value.clone()));
                }
                EnvSlot::BaseCol {
                    base_slot,
                    data_type,
                } => {
                    if data_type != out_dt {
                        return None;
                    }
                    let source = ProjectSource::Column(*base_slot);
                    if output_schema.len() > 1 {
                        let first = *materialized.entry((source, out_dt)).or_insert(i);
                        if first != i {
                            slots.push(ProjectSlot::Reuse(first));
                            continue;
                        }
                    }
                    passthrough_slots.push(*base_slot);
                    slots.push(ProjectSlot::PassThrough(*base_slot));
                }
                EnvSlot::Value(val) => {
                    if &val.data_type != out_dt {
                        return None;
                    }
                    let source = ProjectSource::Register(val.reg);
                    if output_schema.len() > 1 {
                        let first = *materialized.entry((source, out_dt)).or_insert(i);
                        if first != i {
                            slots.push(ProjectSlot::Reuse(first));
                            continue;
                        }
                    }
                    live_regs.push(val.reg);
                    lane_outputs.push(LaneOutSpec {
                        reg: val.reg,
                        data_type: out_dt.clone(),
                    });
                    slots.push(ProjectSlot::LaneOut);
                }
            }
        }
        for reg in live_regs {
            lowerer.mark_live_out(reg);
        }
        let program = lowerer.finish_with_inputs(&passthrough_slots);
        let loaded = program.all_loaded_cols();
        let single_col = (lane_outputs.len() == 1 && loaded.len() == 1).then(|| loaded[0]);
        let nullif_validity_inactive = vec![None; lane_outputs.len()];
        Some(Self {
            single_col,
            has_volatile: false,
            all_infallible: false,
            reinterpret_cast: None,
            nullif_validity_inactive,
            dict_split: None,
            program,
            lane_outputs,
            slots,
        })
    }

    pub(in crate::primitives) fn try_materializers(
        &self,
        capacity: usize,
    ) -> exn::Result<Vec<LaneMaterializer>, ExecError> {
        self.lane_outputs
            .iter()
            .map(|spec| LaneMaterializer::try_with_capacity(&spec.data_type, capacity))
            .collect()
    }

    /// Atomically reserves fixed-width value storage for `capacity` surviving rows and builds
    /// materializers with metered `reserved_bytes` (validity bitmaps stay lazy until first NULL).
    pub(in crate::primitives) fn try_materializers_metered(
        &self,
        capacity: usize,
        scratch: &mut EvalScratchGuard,
    ) -> exn::Result<Vec<LaneMaterializer>, ExecError> {
        let total_bytes = self.lane_outputs.iter().fold(0usize, |acc, spec| {
            acc.saturating_add(LaneMaterializer::fixed_value_bytes(
                &spec.data_type,
                capacity,
            ))
        });
        scratch
            .try_reserve_additional(total_bytes)
            .map_err(ExecError::from_vector)?;
        self.lane_outputs
            .iter()
            .map(|spec| {
                let mut mat = LaneMaterializer::try_with_capacity(&spec.data_type, capacity)?;
                mat.set_reserved_bytes(LaneMaterializer::fixed_value_bytes(
                    &spec.data_type,
                    capacity,
                ));
                Ok(mat)
            })
            .collect()
    }

    pub(in crate::primitives) fn needs_kept_indices(&self) -> bool {
        self.lane_outputs.is_empty()
            || self
                .slots
                .iter()
                .any(|s| matches!(s, ProjectSlot::PassThrough(_)))
    }

    /// A physical i64 decimal needs a new wider buffer at output. Gather
    /// sparse rows into it directly instead of widening discarded rows.
    pub(in crate::primitives) fn can_borrow_outputs(&self, batch: &RowVector) -> bool {
        self.lane_outputs.is_empty()
            && self.slots.iter().all(|slot| {
                if matches!(slot, ProjectSlot::Build(..)) {
                    return false;
                }
                let ProjectSlot::PassThrough(idx) = slot else {
                    return true;
                };
                !matches!(
                    self.program.input_schema.field(*idx).data_type,
                    DataType::Decimal(..)
                ) || !matches!(batch.column(*idx).data_type(), DataType::Int64)
            })
    }

    /// Evaluate on the encoded input domain only when this projection is
    /// the whole program. Volatile expressions must still run for each row.
    pub(in crate::primitives) fn encoded_domain(&self, batch: &RowVector) -> bool {
        self.program.input_schema.len() == batch.columns.len()
            && !self.has_volatile
            && (self.reinterpret_cast.is_some()
                || self.program.constant_inputs(batch)
                || self
                    .single_col
                    .is_some_and(|idx| matches!(batch.column(idx), Vector::Dictionary(_)))
                || self
                    .dict_split
                    .as_ref()
                    .is_some_and(|d| d.has_active_dictionary(batch, false)))
    }

    /// Consume materialized vectors in projection order. Repeated outputs share
    /// the completed column and its validity bitmap with the first use.
    pub(in crate::primitives) fn assemble(
        &self,
        rows: usize,
        batch: &RowVector,
        selected: Option<&[u32]>,
        lanes: Vec<LaneMaterializer>,
    ) -> exn::Result<Vec<Vector>, ExecError> {
        self.assemble_with_mask(rows, batch, selected, None, lanes)
    }

    fn assemble_with_mask(
        &self,
        rows: usize,
        batch: &RowVector,
        selected: Option<&[u32]>,
        inactive_mask: Option<&Bitmap>,
        lanes: Vec<LaneMaterializer>,
    ) -> exn::Result<Vec<Vector>, ExecError> {
        self.assemble_with_build(rows, batch, selected, inactive_mask, lanes, |_, _| {
            unreachable!("no join payload")
        })
    }

    pub(in crate::primitives) fn assemble_with_build(
        &self,
        rows: usize,
        batch: &RowVector,
        selected: Option<&[u32]>,
        inactive_mask: Option<&Bitmap>,
        lanes: Vec<LaneMaterializer>,
        mut build: impl FnMut(u16, u16) -> exn::Result<Vector, ExecError>,
    ) -> exn::Result<Vec<Vector>, ExecError> {
        debug_assert!(selected.is_none_or(|indices| indices.len() == rows));
        let mut gathered = EvalScratchGuard::default();
        let mut widened = EvalScratchGuard::default();
        let mut lane_idx = 0usize;
        let mut lanes = lanes.into_iter();
        let mut cols: Vec<Vector> = Vec::with_capacity(self.slots.len());
        for slot in &self.slots {
            let col = match slot {
                ProjectSlot::PassThrough(idx) => project_column(
                    batch.column(*idx),
                    &self.program.input_schema.field(*idx).data_type,
                    selected,
                    &mut gathered,
                    &mut widened,
                )?,
                ProjectSlot::Constant(sv) => {
                    if let Some(mask) = inactive_mask {
                        masked_constant_vector(sv.clone(), &sv.data_type(), rows, mask)?
                    } else {
                        Vector::new_constant(sv.clone(), rows)
                    }
                }
                ProjectSlot::Build(table_id, field) => build(*table_id, *field)?,
                ProjectSlot::LaneOut => {
                    let spec = &self.lane_outputs[lane_idx];
                    let inactive_val = self.nullif_validity_inactive[lane_idx];
                    lane_idx += 1;
                    lanes
                        .next()
                        .expect("lane output")
                        .into_vector_with_inactive(rows, &spec.data_type, inactive_val)?
                }
                ProjectSlot::Reuse(first) => cols[*first].clone(),
            };
            cols.push(col);
        }
        debug_assert_eq!(lanes.len(), 0);
        widened.transfer_to_scope();
        Ok(cols)
    }

    pub(in crate::primitives::lane_ir) fn assemble_vectors(
        &self,
        rows: usize,
        batch: &RowVector,
        selected: Option<&[u32]>,
        inactive_mask: Option<&Bitmap>,
        lane_vecs: Vec<Vector>,
    ) -> exn::Result<Vec<Vector>, ExecError> {
        let mut gathered = EvalScratchGuard::default();
        let mut widened = EvalScratchGuard::default();
        let mut lane_vecs = lane_vecs.into_iter();
        let mut cols: Vec<Vector> = Vec::with_capacity(self.slots.len());
        for slot in &self.slots {
            let col = match slot {
                ProjectSlot::PassThrough(idx) => project_column(
                    batch.column(*idx),
                    &self.program.input_schema.field(*idx).data_type,
                    selected,
                    &mut gathered,
                    &mut widened,
                )?,
                ProjectSlot::Constant(sv) => {
                    if let Some(mask) = inactive_mask {
                        masked_constant_vector(sv.clone(), &sv.data_type(), rows, mask)?
                    } else {
                        Vector::new_constant(sv.clone(), rows)
                    }
                }
                ProjectSlot::Build(..) => unreachable!("no join payload"),
                ProjectSlot::LaneOut => lane_vecs.next().expect("lane output vector"),
                ProjectSlot::Reuse(first) => cols[*first].clone(),
            };
            cols.push(col);
        }
        debug_assert_eq!(lane_vecs.len(), 0);
        widened.transfer_to_scope();
        Ok(cols)
    }

    /// Evaluates all projection outputs against `batch` and optional `active` mask (intersected
    /// with `batch.selection`), preserving row positions.
    pub(crate) fn eval(
        &self,
        batch: &RowVector,
        active: Option<&SelectivityVector>,
        preserve_dictionaries: bool,
        mask_inactive_slots: bool,
    ) -> exn::Result<Vec<Vector>, ExecError> {
        let effective = resolve_active(batch, active)?;
        self.eval_resolved(
            batch,
            effective.as_deref(),
            preserve_dictionaries,
            mask_inactive_slots,
        )
    }

    pub(crate) fn eval_resolved(
        &self,
        batch: &RowVector,
        active: Option<&SelectivityVector>,
        preserve_dictionaries: bool,
        mask_inactive_slots: bool,
    ) -> exn::Result<Vec<Vector>, ExecError> {
        let num_rows = batch.num_rows;
        let partial_mask = active.filter(|sel| !sel.is_all_selected());
        let inactive_bm = if mask_inactive_slots {
            partial_mask.and_then(SelectivityVector::bitmap)
        } else {
            None
        };
        if num_rows == 0 || active.is_some_and(SelectivityVector::is_empty_selection) {
            let lane_vecs = self
                .lane_outputs
                .iter()
                .zip(&self.nullif_validity_inactive)
                .map(|(s, &inactive_val)| match inactive_val {
                    Some(v) => Vector::new_constant(ScalarValue::Boolean(v), num_rows),
                    None => Vector::new_null(s.data_type.clone(), num_rows),
                })
                .collect();
            return self.assemble_vectors(num_rows, batch, None, inactive_bm, lane_vecs);
        }

        // Pure pass-through / constant projection: zero-copy assembly without entering tile loop.
        if self.lane_outputs.is_empty() && self.program.insts.is_empty() {
            return self.assemble_with_mask(num_rows, batch, None, inactive_bm, Vec::new());
        }

        // Zero-copy temporal <-> integer cast on Dictionary/Flat inputs.
        if let Some((col_idx, ref target_dt)) = self.reinterpret_cast
            && partial_mask.is_none()
        {
            match &batch.columns[col_idx] {
                Vector::Dictionary(dict) => {
                    let cast_vals =
                        goose_function::eval_cast(&dict.values.to_vector(), None, target_dt)
                            .map_err(ExecError::from_function)?;
                    let out = Vector::from_dictionary(
                        dict.indices.clone(),
                        cast_vals,
                        dict.nulls.clone(),
                    )
                    .map_err(ExecError::from_vector)?;
                    return Ok(vec![out]);
                }
                Vector::Flat(_) => {
                    let out = goose_function::eval_cast(&batch.columns[col_idx], None, target_dt)
                        .map_err(ExecError::from_function)?;
                    return Ok(vec![out]);
                }
                _ => {}
            }
        }

        // All-constant inputs (or 0-column constant expressions): evaluate once in O(1).
        if !self.has_volatile
            && !self.lane_outputs.is_empty()
            && self.program.constant_inputs(batch)
        {
            let one_row = constant_one_row_batch(batch)?;
            let one_scalars = self.eval_temp_scalars(&one_row)?;
            let mut lane_vecs = Vec::with_capacity(one_scalars.len());
            let mut retained_guard = EvalScratchGuard::default();
            let mut retained_bytes = 0usize;
            for ((spec, &inactive_val), sv) in self
                .lane_outputs
                .iter()
                .zip(&self.nullif_validity_inactive)
                .zip(one_scalars)
            {
                if let (Some(inactive_b), Some(sel)) = (inactive_val, partial_mask)
                    && let ScalarValue::Boolean(active_b) = sv
                {
                    if active_b == inactive_b {
                        lane_vecs.push(Vector::new_constant(
                            ScalarValue::Boolean(active_b),
                            num_rows,
                        ));
                    } else if let Some(bm) = sel.bitmap() {
                        if active_b {
                            lane_vecs.push(Vector::Flat(FlatVector::Boolean {
                                values: bm.clone(),
                                nulls: None,
                            }));
                        } else {
                            retained_bytes = retained_bytes.saturating_add(bitmap_bytes(num_rows));
                            retained_guard
                                .try_reserve_total(retained_bytes)
                                .map_err(ExecError::from_vector)?;
                            lane_vecs.push(Vector::Flat(FlatVector::Boolean {
                                values: bm.bitwise_not(),
                                nulls: None,
                            }));
                        }
                    } else {
                        lane_vecs.push(Vector::new_constant(
                            ScalarValue::Boolean(active_b),
                            num_rows,
                        ));
                    }
                    continue;
                }
                if sv.is_null() {
                    lane_vecs.push(Vector::new_null(spec.data_type.clone(), num_rows));
                    continue;
                }
                let payload = match &sv {
                    ScalarValue::Utf8(s) => s.len(),
                    ScalarValue::Binary(b) => b.len(),
                    ScalarValue::Variant(v) => v.as_bytes().len(),
                    _ => 0,
                };
                if payload > 0 {
                    retained_bytes = retained_bytes.saturating_add(payload);
                    retained_guard
                        .try_reserve_total(retained_bytes)
                        .map_err(ExecError::from_vector)?;
                }
                if let Some(mask) = partial_mask.and_then(SelectivityVector::bitmap) {
                    if let ScalarValue::Boolean(b) = sv {
                        let values = if b {
                            mask.clone()
                        } else {
                            retained_bytes = retained_bytes.saturating_add(bitmap_bytes(num_rows));
                            retained_guard
                                .try_reserve_total(retained_bytes)
                                .map_err(ExecError::from_vector)?;
                            Bitmap::new_all_unset(num_rows)
                        };
                        lane_vecs.push(Vector::Flat(FlatVector::Boolean {
                            values,
                            nulls: Some(mask.clone()),
                        }));
                    } else {
                        let base = Vector::new_constant(sv, num_rows);
                        retained_bytes = retained_bytes
                            .saturating_add(base.cast_workspace(&spec.data_type, true));
                        retained_guard
                            .try_reserve_total(retained_bytes)
                            .map_err(ExecError::from_vector)?;
                        lane_vecs.push(
                            base.with_active_rows(Some(mask))
                                .map_err(ExecError::from_vector)?,
                        );
                    }
                } else {
                    lane_vecs.push(Vector::new_constant(sv, num_rows));
                }
            }
            retained_guard.transfer_to_scope();
            return self.assemble_vectors(num_rows, batch, None, inactive_bm, lane_vecs);
        }

        // `O(dict_size)` single-column dictionary projection (supports masked active subsets via
        // `dict.active_codes`, preserving dictionary codes whenever `dict.values.len() < num_rows`
        // or `preserve_dictionaries`).
        if let Some(col_idx) = self.single_col
            && self.lane_outputs.len() == 1
            && (partial_mask.is_none() || self.nullif_validity_inactive[0].is_none())
            && let Vector::Dictionary(dict) = &batch.columns[col_idx]
            && !dict.values.is_empty()
            && (preserve_dictionaries || dict.values.len() < num_rows)
            && let Some(res) =
                self.try_eval_dictionary_project(batch, col_idx, dict, partial_mask, inactive_bm)
        {
            return res;
        }

        // Multi-output projection with single-column dictionary-eligible outputs (e.g.
        // `[UPPER(dict_col), a + b]`): preserve dictionary encoding in `O(|dict|)` without
        // flattening dictionary inputs, falling back to lockstep tile execution if a fallible
        // split output cannot prove zero SQL errors across all active rows.
        if let Some(split) = &self.dict_split
            && split.has_active_dictionary(batch, preserve_dictionaries)
            && let Some(res) = split.try_eval(
                self,
                batch,
                active,
                partial_mask,
                inactive_bm,
                preserve_dictionaries,
            )
        {
            return res;
        }

        // Single-tile zero-copy handoff for a single Vector output (`Utf8`/`Binary`/`Variant`)
        // avoids copying large single-tile host results into a second builder.
        if num_rows <= TILE_LANES
            && partial_mask.is_none()
            && self.lane_outputs.len() == 1
            && LaneLowerer::lane_type_of(&self.lane_outputs[0].data_type).is_none()
            && let Some(res) = self.try_eval_single_tile_vec_direct(batch)
        {
            let vec = res?;
            return self.assemble_vectors(num_rows, batch, None, None, vec![vec]);
        }

        let mats = self.eval_tiles_mats(batch, active, true)?;
        self.assemble_with_mask(num_rows, batch, None, inactive_bm, mats)
    }

    fn try_eval_single_tile_vec_direct(
        &self,
        batch: &RowVector,
    ) -> Option<exn::Result<Vector, ExecError>> {
        let num_rows = batch.num_rows;
        let program = &self.program;
        if !program.has_host_ops() {
            return None;
        }
        let view = HostBatchView::with_selection(batch, Some(&program.used_cols), None)?;
        let mut vecs = TileVecFile::for_program(program);
        let spec = &self.lane_outputs[0];
        let full_mask = tile_mask_for_len(num_rows);
        let tile_mark = goose_vector::eval_memory::held_bytes();
        let outcome = with_lane_regs(program.num_regs(), |regs| {
            let mut host_env = TileHostEnv {
                batch,
                vecs: &mut vecs,
            };
            // SAFETY: `view` borrows live 1-tile spans for `0..num_rows`.
            let out = unsafe {
                eval_tile_masked_with_host(
                    program,
                    view.cols_slice(),
                    &mut [],
                    TileSlice {
                        sel: None,
                        base_idx: 0,
                        tile_len: num_rows,
                        active_mask: full_mask,
                    },
                    regs,
                    Some(&mut host_env),
                )
            };
            if out.error_mask != 0 {
                let err = out.into_exec_error_with_host(program, regs, Some(&mut vecs));
                vecs.clear_tile();
                let delta = goose_vector::eval_memory::held_bytes().saturating_sub(tile_mark);
                goose_vector::eval_memory::release_eval_bytes(delta);
                return Err(err);
            }
            let slot = program.vec_slot(spec.reg);
            let vmask = regs.valid[spec.reg.0 as usize] & full_mask;
            if vmask == 0 {
                vecs.clear_tile();
                let delta = goose_vector::eval_memory::held_bytes().saturating_sub(tile_mark);
                goose_vector::eval_memory::release_eval_bytes(delta);
                return Ok(Some(Vector::new_null(spec.data_type.clone(), num_rows)));
            }
            let taken = match std::mem::replace(&mut vecs.slots[slot], TileVecValue::AllNull) {
                TileVecValue::Constant(sv) if vmask == full_mask => {
                    Some(Vector::new_constant(sv, num_rows))
                }
                TileVecValue::Dense {
                    values,
                    exact_nulls: true,
                } if values.len() == num_rows => Some(values),
                other => {
                    vecs.slots[slot] = other;
                    None
                }
            };
            vecs.clear_tile();
            if taken.is_none() {
                let delta = goose_vector::eval_memory::held_bytes().saturating_sub(tile_mark);
                goose_vector::eval_memory::release_eval_bytes(delta);
            }
            Ok(taken)
        });
        match outcome {
            Ok(Some(vec)) => Some(Ok(vec)),
            Ok(None) => None,
            Err(err) => Some(Err(err)),
        }
    }

    pub(in crate::primitives::lane_ir) fn eval_temp_scalars(
        &self,
        one_row: &RowVector,
    ) -> exn::Result<Vec<ScalarValue>, ExecError> {
        let before = goose_vector::eval_memory::held_bytes();
        if self.lane_outputs.len() == 1
            && LaneLowerer::lane_type_of(&self.lane_outputs[0].data_type).is_none()
            && let Some(res) = self.try_eval_single_tile_vec_direct(one_row)
        {
            let scalar = res.map(|v| vec![v.get_scalar(0)]);
            let delta = goose_vector::eval_memory::held_bytes().saturating_sub(before);
            goose_vector::eval_memory::release_eval_bytes(delta);
            return scalar;
        }
        let mats = match self.eval_tiles_mats(one_row, None, false) {
            Ok(m) => m,
            Err(err) => {
                let delta = goose_vector::eval_memory::held_bytes().saturating_sub(before);
                goose_vector::eval_memory::release_eval_bytes(delta);
                return Err(err);
            }
        };
        let mut scalars = Vec::with_capacity(mats.len());
        for (spec, mat) in self.lane_outputs.iter().zip(mats) {
            let v = match mat.into_vector_with_inactive(1, &spec.data_type, None) {
                Ok(v) => v,
                Err(err) => {
                    let delta = goose_vector::eval_memory::held_bytes().saturating_sub(before);
                    goose_vector::eval_memory::release_eval_bytes(delta);
                    return Err(err);
                }
            };
            scalars.push(v.get_scalar(0));
        }
        let delta = goose_vector::eval_memory::held_bytes().saturating_sub(before);
        goose_vector::eval_memory::release_eval_bytes(delta);
        Ok(scalars)
    }

    pub(in crate::primitives::lane_ir) fn eval_tiles_mats(
        &self,
        batch: &RowVector,
        active: Option<&SelectivityVector>,
        transfer_to_scope: bool,
    ) -> exn::Result<Vec<LaneMaterializer>, ExecError> {
        let program = &self.program;
        let lane_outputs = &self.lane_outputs;
        let num_rows = batch.num_rows;
        let num_regs = program.num_regs();
        let dense_sel_bm = active.and_then(|sel| {
            if sel.active_count().saturating_mul(4) >= num_rows {
                sel.bitmap()
            } else {
                None
            }
        });
        let Some(view) = HostBatchView::with_selection(
            batch,
            Some(&program.used_cols),
            active.filter(|_| dense_sel_bm.is_none()),
        ) else {
            exn::bail!(ExecError::internal(
                "HostBatchView rejected validated projection batch"
            ));
        };

        let est_bytes = lane_output_est_bytes(lane_outputs, num_rows);
        let mut scratch = EvalScratchGuard::default();
        scratch
            .try_reserve_total(est_bytes)
            .map_err(ExecError::from_vector)?;

        let mut mats = self.try_materializers(num_rows)?;
        if let Some(sel_indices) = view.sel_slice() {
            let has_gaps = sel_indices.len() < num_rows;
            for mat in &mut mats {
                mat.pad_sparse_init(num_rows, has_gaps);
            }
        }

        let has_host = program.has_host_ops();
        let mut vecs = has_host.then(|| TileVecFile::for_program(program));

        let result = with_lane_regs(num_regs, |regs| {
            if let Some(sel_indices) = view.sel_slice() {
                let active_n = sel_indices.len();
                let mut base = 0usize;
                while base < active_n {
                    if (base & 0xFFFF) == 0 {
                        check_deadline()?;
                    }
                    let tile_len = (active_n - base).min(TILE_LANES);
                    let full_mask = tile_mask_for_len(tile_len);
                    let tile_mark = if has_host {
                        goose_vector::eval_memory::held_bytes()
                    } else {
                        0
                    };
                    let mut host_env = vecs.as_mut().map(|v| TileHostEnv { batch, vecs: v });
                    // SAFETY: `view` borrows live column and selection slices for `0..active_n`.
                    let out = unsafe {
                        eval_tile_masked_with_host(
                            program,
                            view.cols_slice(),
                            &mut [],
                            TileSlice {
                                sel: Some(sel_indices),
                                base_idx: base,
                                tile_len,
                                active_mask: full_mask,
                            },
                            regs,
                            host_env.as_mut(),
                        )
                    };
                    let _tile_release = TileEvalRelease(if has_host {
                        goose_vector::eval_memory::held_bytes().saturating_sub(tile_mark)
                    } else {
                        0
                    });
                    if out.error_mask != 0 {
                        let err = out.into_exec_error_with_host(program, regs, vecs.as_mut());
                        if let Some(v) = vecs.as_mut() {
                            v.clear_tile();
                        }
                        return Err(err);
                    }
                    let tile_view = TileRegView {
                        program,
                        regs,
                        vecs: vecs.as_ref(),
                    };
                    for (spec, mat) in lane_outputs.iter().zip(mats.iter_mut()) {
                        if let Err(err) = mat.write_sparse_tile(
                            sel_indices,
                            base,
                            tile_len,
                            full_mask,
                            tile_view,
                            spec.reg,
                        ) {
                            if let Some(v) = vecs.as_mut() {
                                v.clear_tile();
                            }
                            return Err(err);
                        }
                    }
                    if let Some(v) = vecs.as_mut() {
                        v.clear_tile();
                    }
                    base += tile_len;
                }
            } else {
                let mut base = 0usize;
                let offsets = std::array::from_fn::<_, TILE_LANES, _>(|i| i as u8);
                let mut word_idx = 0usize;
                while base < num_rows {
                    if (base & 0xFFFF) == 0 {
                        check_deadline()?;
                    }
                    let tile_len = (num_rows - base).min(TILE_LANES);
                    let full_mask = tile_mask_for_len(tile_len);
                    let init_mask = match dense_sel_bm {
                        Some(bm) => bm.get_word(word_idx) & full_mask,
                        None => full_mask,
                    };
                    if init_mask != 0 {
                        let tile_mark = if has_host {
                            goose_vector::eval_memory::held_bytes()
                        } else {
                            0
                        };
                        let mut host_env = vecs.as_mut().map(|v| TileHostEnv { batch, vecs: v });
                        // SAFETY: `view` borrows live dense column slices for `0..num_rows`.
                        let out = unsafe {
                            eval_tile_masked_with_host(
                                program,
                                view.cols_slice(),
                                &mut [],
                                TileSlice {
                                    sel: None,
                                    base_idx: base,
                                    tile_len,
                                    active_mask: init_mask,
                                },
                                regs,
                                host_env.as_mut(),
                            )
                        };
                        let _tile_release = TileEvalRelease(if has_host {
                            goose_vector::eval_memory::held_bytes().saturating_sub(tile_mark)
                        } else {
                            0
                        });
                        if out.error_mask != 0 {
                            let err = out.into_exec_error_with_host(program, regs, vecs.as_mut());
                            if let Some(v) = vecs.as_mut() {
                                v.clear_tile();
                            }
                            return Err(err);
                        }
                        let lanes = (tile_len < TILE_LANES).then_some(&offsets[..tile_len]);
                        let tile_view = TileRegView {
                            program,
                            regs,
                            vecs: vecs.as_ref(),
                        };
                        for (spec, mat) in lane_outputs.iter().zip(mats.iter_mut()) {
                            if let Err(err) =
                                mat.append_tile(base, init_mask, lanes, tile_view, spec.reg)
                            {
                                if let Some(v) = vecs.as_mut() {
                                    v.clear_tile();
                                }
                                return Err(err);
                            }
                        }
                        if let Some(v) = vecs.as_mut() {
                            v.clear_tile();
                        }
                    } else {
                        for mat in &mut mats {
                            mat.pad_to_masked(base, base + tile_len);
                        }
                    }
                    base += tile_len;
                    word_idx += 1;
                }
            }
            Ok(())
        });
        result?;

        if transfer_to_scope {
            let actual_fixed: usize = lane_outputs
                .iter()
                .zip(&self.nullif_validity_inactive)
                .zip(&mats)
                .map(|((spec, &inactive_val), mat)| {
                    mat.fixed_retained_bytes(&spec.data_type, num_rows, inactive_val)
                })
                .sum();
            scratch
                .try_resize(actual_fixed)
                .map_err(ExecError::from_vector)?;
            scratch.transfer_to_scope();
        }
        Ok(mats)
    }

    /// Evaluates projection outputs strictly on the compacted slice of row indices `rows`,
    /// returning `rows.len()`-element vectors without compacting unused input columns.
    pub(crate) fn eval_on_rows(
        &self,
        batch: &RowVector,
        rows: &[u32],
    ) -> exn::Result<Vec<Vector>, ExecError> {
        let out_len = rows.len();
        if out_len == 0 {
            let lane_vecs = self
                .lane_outputs
                .iter()
                .map(|s| Vector::new_null(s.data_type.clone(), 0))
                .collect();
            return self.assemble_vectors(0, batch, Some(rows), None, lane_vecs);
        }
        if self.lane_outputs.is_empty() && self.program.insts.is_empty() {
            return self.assemble(out_len, batch, Some(rows), Vec::new());
        }

        let program = &self.program;
        let lane_outputs = &self.lane_outputs;
        let num_regs = program.num_regs();
        let Some(view) = HostBatchView::with_selection(batch, Some(&program.used_cols), None)
        else {
            exn::bail!(ExecError::internal(
                "HostBatchView rejected validated eval_on_rows batch"
            ));
        };

        let est_bytes = lane_output_est_bytes(lane_outputs, out_len);
        let mut scratch = EvalScratchGuard::default();
        scratch
            .try_reserve_total(est_bytes)
            .map_err(ExecError::from_vector)?;

        let mut mats = self.try_materializers(out_len)?;
        let has_host = program.has_host_ops();
        let mut vecs = has_host.then(|| TileVecFile::for_program(program));
        let offsets = std::array::from_fn::<_, TILE_LANES, _>(|i| i as u8);

        let result = with_lane_regs(num_regs, |regs| {
            let mut base = 0usize;
            while base < out_len {
                if (base & 0xFFFF) == 0 {
                    check_deadline()?;
                }
                let tile_len = (out_len - base).min(TILE_LANES);
                let full_mask = tile_mask_for_len(tile_len);
                let tile_mark = if has_host {
                    goose_vector::eval_memory::held_bytes()
                } else {
                    0
                };
                let mut host_env = vecs.as_mut().map(|v| TileHostEnv { batch, vecs: v });
                // SAFETY: `view` borrows live spans and `rows` is valid for `0..out_len`.
                let out = unsafe {
                    eval_tile_masked_with_host(
                        program,
                        view.cols_slice(),
                        &mut [],
                        TileSlice {
                            sel: Some(rows),
                            base_idx: base,
                            tile_len,
                            active_mask: full_mask,
                        },
                        regs,
                        host_env.as_mut(),
                    )
                };
                let _tile_release = TileEvalRelease(if has_host {
                    goose_vector::eval_memory::held_bytes().saturating_sub(tile_mark)
                } else {
                    0
                });
                if out.error_mask != 0 {
                    let err = out.into_exec_error_with_host(program, regs, vecs.as_mut());
                    if let Some(v) = vecs.as_mut() {
                        v.clear_tile();
                    }
                    return Err(err);
                }
                let lanes = (tile_len < TILE_LANES).then_some(&offsets[..tile_len]);
                let tile_view = TileRegView {
                    program,
                    regs,
                    vecs: vecs.as_ref(),
                };
                for (spec, mat) in lane_outputs.iter().zip(mats.iter_mut()) {
                    if let Err(err) = mat.append_tile(base, full_mask, lanes, tile_view, spec.reg) {
                        if let Some(v) = vecs.as_mut() {
                            v.clear_tile();
                        }
                        return Err(err);
                    }
                }
                if let Some(v) = vecs.as_mut() {
                    v.clear_tile();
                }
                base += tile_len;
            }
            Ok(())
        });
        result?;

        let actual_fixed: usize = lane_outputs
            .iter()
            .zip(&self.nullif_validity_inactive)
            .zip(&mats)
            .map(|((spec, &inactive_val), mat)| {
                mat.fixed_retained_bytes(&spec.data_type, out_len, inactive_val)
            })
            .sum();
        scratch
            .try_resize(actual_fixed)
            .map_err(ExecError::from_vector)?;
        scratch.transfer_to_scope();
        self.assemble(out_len, batch, Some(rows), mats)
    }
}

/// Standalone [`crate::operators::project::ProjectOp`] evaluator preserving the input selection.
#[derive(Clone, Debug)]
pub(crate) struct LaneProjectEval(LaneProjection);

impl LaneProjectEval {
    pub(crate) fn try_compile(
        bound: &CompiledProgram,
        input_schema: Arc<Schema>,
        output_schema: &Schema,
    ) -> Option<Self> {
        LaneProjection::try_compile(bound, input_schema, output_schema).map(Self)
    }

    pub(crate) fn try_eval(
        &self,
        batch: &RowVector,
    ) -> Option<exn::Result<Vec<Vector>, ExecError>> {
        if !self.0.program.matches_input(batch) {
            return None;
        }
        Some(self.0.eval(batch, batch.selection.as_ref(), false, false))
    }
}
