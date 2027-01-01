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

//! Compile independent dictionary outputs and evaluate their value domains.

use std::sync::Arc;

use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Schema;
use goose_vector::Bitmap;
use goose_vector::DictionaryVector;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;
use goose_vector::eval_memory::EvalScratchGuard;

use crate::error::ExecError;
use crate::expr_compile::CompiledProgram;
use crate::expr_compile::dag::DagBlock;
use crate::expr_compile::dag::Op;
use crate::expr_compile::prepare::bitmap_bytes;
use crate::primitives::lane_ir::LaneLowerer;
use crate::primitives::lane_ir::lower::LaneRegion;
use crate::primitives::lane_ir::materializer::LaneOutSpec;
use crate::primitives::lane_ir::materializer::supports_lane_materialization;
use crate::primitives::lane_ir::operators::LaneProjection;
use crate::primitives::lane_ir::operators::ProjectSlot;
use crate::primitives::lane_ir::operators::masked_constant_vector;
use crate::primitives::lane_ir::operators::synthetic_single_col_batch;

#[derive(Clone, Debug)]
struct SingleColDictOutput {
    /// Index into the parent `LaneProjection::lane_outputs`.
    lane_idx: usize,
    /// Input column index referenced exclusively by this output.
    col_idx: usize,
    /// Whether this output cannot raise any SQL value error on valid typed inputs.
    infallible: bool,
    /// Single-output `LaneProjection` lowered for this output alone.
    proj: Box<LaneProjection>,
}

/// Optional split plan for multi-output projections containing one or more single-column
/// dictionary-eligible outputs alongside other outputs (e.g. `[UPPER(dict_col), a + b]`).
#[derive(Clone, Debug)]
pub(in crate::primitives::lane_ir) struct DictionaryOutputs {
    dict_outputs: Vec<SingleColDictOutput>,
    remainder: Option<(Vec<usize>, Box<LaneProjection>)>,
    has_fallible_rem: bool,
    fallible_dict_count: usize,
}

/// Bind a dictionary's checked value domain once. Only codes reachable
/// from active rows can participate in a fallible expression. Outer NULLs
/// have their own semantics and must never be used as array indices.
pub(super) struct DictionaryDomain {
    pub batch: RowVector,
    pub active: Option<SelectivityVector>,
    validity: Option<Bitmap>,
    _codes: Option<EvalScratchGuard>,
}

impl DictionaryDomain {
    pub fn bind(
        schema: &Arc<Schema>,
        col: usize,
        dict: &DictionaryVector,
        selection: Option<&SelectivityVector>,
        infallible: bool,
    ) -> exn::Result<Self, ExecError> {
        let mask = selection
            .filter(|s| !s.is_all_selected())
            .and_then(SelectivityVector::bitmap);
        let mut codes = EvalScratchGuard::default();
        let (validity, active) = if mask.is_none() && infallible {
            (dict.nulls.clone(), None)
        } else {
            codes
                .try_reserve_total(bitmap_bytes(dict.values.len()))
                .map_err(ExecError::from_vector)?;
            let (validity, used) = dict.active_codes(mask);
            (
                validity,
                (!used.all_set()).then(|| SelectivityVector::from_bitmap(used)),
            )
        };
        Ok(Self {
            batch: synthetic_single_col_batch(schema, col, dict.values.to_vector())?,
            // The temporary code bitmap is gone for an all-selected
            // domain. Release its charge before allocating the outputs.
            _codes: active.is_some().then_some(codes),
            active,
            validity,
        })
    }

    fn into_validity(self) -> Option<Bitmap> {
        self.validity
    }

    pub fn null_row(schema: &Arc<Schema>, col: usize) -> exn::Result<RowVector, ExecError> {
        synthetic_single_col_batch(
            schema,
            col,
            Vector::new_null(schema.field(col).data_type.clone(), 1),
        )
    }
}

fn compile_subset_projection(
    bound: &CompiledProgram,
    block: &DagBlock,
    input_schema: Arc<Schema>,
    items: &[(usize, DataType, bool)],
) -> Option<Box<LaneProjection>> {
    let mut lowerer = LaneLowerer::from_schema(Arc::clone(&input_schema)).with_host_calls();
    let _ = lowerer.bound_block(bound, &input_schema)?;
    let mut region = LaneRegion::new(block);
    let mut lane_outputs = Vec::with_capacity(items.len());
    let mut nullif_validity_inactive = Vec::with_capacity(items.len());
    let mut slots = Vec::with_capacity(items.len());
    let mut all_infallible = true;

    for (node_id, out_dt, infallible) in items {
        if !supports_lane_materialization(out_dt) {
            return None;
        }
        let reg = lowerer.try_lower_output(&mut region, *node_id, out_dt)?;
        let inactive_val = match block.nodes[*node_id].op.as_ref() {
            Op::NullIfValidity(negated) => Some(!*negated),
            _ => None,
        };
        lane_outputs.push(LaneOutSpec {
            reg,
            data_type: out_dt.clone(),
        });
        nullif_validity_inactive.push(inactive_val);
        slots.push(ProjectSlot::LaneOut);
        all_infallible &= *infallible;
    }

    let program = lowerer.finish_with_inputs(&[]);
    let loaded = program.all_loaded_cols();
    let single_col = (lane_outputs.len() == 1 && loaded.len() == 1).then(|| loaded[0]);
    Some(Box::new(LaneProjection::from_parts(
        single_col,
        all_infallible,
        nullif_validity_inactive,
        program,
        lane_outputs,
        slots,
    )))
}

impl DictionaryOutputs {
    /// Builds a split dictionary projection when a multi-output projection has at least one
    /// single-column output that can preserve dictionary encoding. Fallible dictionary outputs
    /// are only accepted at runtime when their `O(|dict|)` evaluation succeeds with zero SQL
    /// errors on every active entry; otherwise evaluation rolls back to the parent's un-split
    /// lockstep tile loop so row-by-row left-to-right error priority is preserved exactly.
    pub(in crate::primitives::lane_ir) fn try_compile(
        bound: &CompiledProgram,
        block: &DagBlock,
        input_schema: &Arc<Schema>,
        lane_node_specs: &[(usize, DataType, Option<bool>, bool)],
    ) -> Option<Box<Self>> {
        if lane_node_specs.len() <= 1 {
            return None;
        }
        let mut dict_outputs = Vec::new();
        let mut rem_items = Vec::new();
        let mut rem_lane_indices = Vec::new();

        for (lane_idx, (node_id, out_dt, inactive_val, infallible)) in
            lane_node_specs.iter().enumerate()
        {
            if inactive_val.is_none()
                && let Some(proj) = compile_subset_projection(
                    bound,
                    block,
                    Arc::clone(input_schema),
                    &[(*node_id, out_dt.clone(), *infallible)],
                )
                && let Some(col_idx) = proj.single_col
            {
                dict_outputs.push(SingleColDictOutput {
                    lane_idx,
                    col_idx,
                    infallible: *infallible,
                    proj,
                });
                continue;
            }
            rem_lane_indices.push(lane_idx);
            rem_items.push((*node_id, out_dt.clone(), *infallible));
        }
        if dict_outputs.is_empty() {
            return None;
        }

        let has_fallible_rem = rem_items.iter().any(|(_, _, inf)| !*inf);
        let fallible_dict_count = dict_outputs.iter().filter(|d| !d.infallible).count();
        let remainder = if rem_items.is_empty() {
            None
        } else {
            let proj =
                compile_subset_projection(bound, block, Arc::clone(input_schema), &rem_items)?;
            Some((rem_lane_indices, proj))
        };
        Some(Box::new(Self {
            dict_outputs,
            remainder,
            has_fallible_rem,
            fallible_dict_count,
        }))
    }

    #[inline]
    pub(in crate::primitives::lane_ir) fn has_active_dictionary(
        &self,
        batch: &RowVector,
        preserve_dictionaries: bool,
    ) -> bool {
        let num_rows = batch.num_rows;
        self.dict_outputs.iter().any(|d| {
            matches!(
                &batch.columns[d.col_idx],
                Vector::Dictionary(dict)
                    if !dict.values.is_empty()
                        && (preserve_dictionaries || dict.values.len() < num_rows)
            )
        })
    }

    /// Evaluates split dictionary outputs while preserving exact un-split SQL error priority.
    /// Returns `None` to fall back to the parent's lockstep tile evaluator whenever a fallible
    /// dictionary output cannot prove zero SQL errors in `O(|dict|)` time alongside another
    /// fallible output.
    pub(in crate::primitives::lane_ir) fn try_eval(
        &self,
        parent: &LaneProjection,
        batch: &RowVector,
        active: Option<&SelectivityVector>,
        partial_mask: Option<&SelectivityVector>,
        inactive_bm: Option<&Bitmap>,
        preserve_dictionaries: bool,
    ) -> Option<exn::Result<Vec<Vector>, ExecError>> {
        let num_rows = batch.num_rows;
        let multiple_fallible = self.fallible_dict_count + usize::from(self.has_fallible_rem) > 1;
        let is_qualifying_dict = |col_idx: usize| -> Option<&DictionaryVector> {
            match &batch.columns[col_idx] {
                Vector::Dictionary(dict)
                    if !dict.values.is_empty()
                        && (preserve_dictionaries || dict.values.len() < num_rows) =>
                {
                    Some(dict)
                }
                _ => None,
            }
        };

        // Each speculative result owns its charge until every fallible
        // dictionary expression has succeeded. Replay in original tile order
        // if two fallible expressions would both need row evaluation.
        let mark = goose_vector::eval_memory::held_bytes();
        let mut lane_vecs = vec![None; parent.lane_outputs.len()];
        let mut row_fallback = None;
        let attempt = (|| {
            for d in self.dict_outputs.iter().filter(|d| !d.infallible) {
                if let Some(dict) = is_qualifying_dict(d.col_idx)
                    && let Some(result) =
                        d.proj
                            .try_eval_dictionary_vec(batch, d.col_idx, dict, partial_mask)
                {
                    lane_vecs[d.lane_idx] = Some(result?);
                } else if multiple_fallible && (self.has_fallible_rem || row_fallback.is_some()) {
                    return Ok(false);
                } else {
                    row_fallback = Some(d);
                }
            }
            if let Some(d) = row_fallback {
                lane_vecs[d.lane_idx] = d
                    .proj
                    .eval_resolved(batch, active, preserve_dictionaries, true)?
                    .pop();
            }
            if let Some((indices, proj)) = &self.remainder {
                let cols = proj.eval_resolved(batch, active, preserve_dictionaries, true)?;
                for (&idx, col) in indices.iter().zip(cols) {
                    lane_vecs[idx] = Some(col);
                }
            }
            for d in self.dict_outputs.iter().filter(|d| d.infallible) {
                lane_vecs[d.lane_idx] = d
                    .proj
                    .eval_resolved(batch, active, preserve_dictionaries, true)?
                    .pop();
            }
            Ok(true)
        })();
        if !matches!(attempt, Ok(true)) {
            drop(lane_vecs);
            let bytes = goose_vector::eval_memory::held_bytes().saturating_sub(mark);
            if bytes != 0 {
                goose_vector::eval_memory::release_eval_bytes(bytes);
            }
            return attempt.err().map(Err);
        }

        let resolved: Vec<Vector> = lane_vecs
            .into_iter()
            .map(|v| v.expect("all split lane outputs populated"))
            .collect();
        match parent.assemble_vectors(num_rows, batch, None, inactive_bm, resolved) {
            Ok(cols) => Some(Ok(cols)),
            Err(err) => {
                let delta = goose_vector::eval_memory::held_bytes().saturating_sub(mark);
                if delta != 0 {
                    goose_vector::eval_memory::release_eval_bytes(delta);
                }
                Some(Err(err))
            }
        }
    }
}

#[inline]
fn is_non_sql_abort(code: ErrorCode) -> bool {
    matches!(
        code,
        ErrorCode::MemoryLimitExceeded | ErrorCode::Cancelled | ErrorCode::Timeout
    )
}

impl LaneProjection {
    /// Evaluates a single-column `LaneProjection` over `dict.values` in `O(|dict|)` time,
    /// returning a dictionary-encoded `Vector` (or `Constant`/`Null`) with zero dictionary
    /// flattening. Returns `None` if evaluation must fall back to row-wise tile execution.
    pub(in crate::primitives::lane_ir) fn try_eval_dictionary_vec(
        &self,
        batch: &RowVector,
        col_idx: usize,
        dict: &DictionaryVector,
        partial_mask: Option<&SelectivityVector>,
    ) -> Option<exn::Result<Vector, ExecError>> {
        if self.has_volatile || self.single_col != Some(col_idx) || self.lane_outputs.len() != 1 {
            return None;
        }
        let num_rows = batch.num_rows;
        let dict_len = dict.values.len();
        let active_bm = partial_mask.and_then(SelectivityVector::bitmap);

        if dict.nulls.is_some() {
            let null_batch = match DictionaryDomain::null_row(&self.program.input_schema, col_idx) {
                Ok(b) => b,
                Err(e) => return Some(Err(e)),
            };
            match self.eval_temp_scalars(&null_batch) {
                Ok(v) if v[0].is_null() => {}
                Ok(_) => return None,
                Err(err) if !is_non_sql_abort(err.code) => return None,
                Err(err) => return Some(Err(err)),
            }
        }

        let needs_intersect_alloc = dict.nulls.is_some() && active_bm.is_some();
        let mut null_guard = EvalScratchGuard::default();
        if needs_intersect_alloc
            && let Err(err) = null_guard.try_reserve_total(bitmap_bytes(num_rows))
        {
            return Some(Err(ExecError::from_vector(err)));
        }
        let domain = match DictionaryDomain::bind(
            &self.program.input_schema,
            col_idx,
            dict,
            partial_mask,
            self.all_infallible,
        ) {
            Ok(domain) => domain,
            Err(err) => return Some(Err(err)),
        };
        let mut mats = match self.eval_tiles_mats(&domain.batch, domain.active.as_ref(), true) {
            Ok(m) => m,
            Err(err) if !is_non_sql_abort(err.code) => return None,
            Err(err) => return Some(Err(err)),
        };
        let out_nulls = domain.into_validity();
        let mat = mats.pop().expect("single lane output");
        let out_entries =
            match mat.into_vector_with_inactive(dict_len, &self.lane_outputs[0].data_type, None) {
                Ok(v) => v,
                Err(err) => return Some(Err(err)),
            };
        let projected = if let Vector::Constant(cv) = &out_entries {
            if cv.value().is_null() {
                Vector::new_null(self.lane_outputs[0].data_type.clone(), num_rows)
            } else if let Some(mask) = out_nulls.as_ref() {
                match masked_constant_vector(
                    cv.value().clone(),
                    &self.lane_outputs[0].data_type,
                    num_rows,
                    mask,
                ) {
                    Ok(v) => v,
                    Err(e) => return Some(Err(e)),
                }
            } else {
                Vector::new_constant(cv.value().clone(), num_rows)
            }
        } else {
            match Vector::from_dictionary(dict.indices.clone(), out_entries, out_nulls) {
                Ok(v) => v,
                Err(e) => return Some(Err(ExecError::from_vector(e))),
            }
        };
        if needs_intersect_alloc {
            null_guard.transfer_to_scope();
        }
        Some(Ok(projected))
    }

    pub(in crate::primitives::lane_ir) fn try_eval_dictionary_project(
        &self,
        batch: &RowVector,
        col_idx: usize,
        dict: &DictionaryVector,
        partial_mask: Option<&SelectivityVector>,
        inactive_bm: Option<&Bitmap>,
    ) -> Option<exn::Result<Vec<Vector>, ExecError>> {
        let projected = match self.try_eval_dictionary_vec(batch, col_idx, dict, partial_mask)? {
            Ok(v) => v,
            Err(e) => return Some(Err(e)),
        };
        Some(self.assemble_vectors(batch.num_rows, batch, None, inactive_bm, vec![projected]))
    }
}
