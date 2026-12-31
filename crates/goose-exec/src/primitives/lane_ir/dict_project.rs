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

//! Single-column `O(|dict|)` dictionary-preserving projection helpers for [`LaneProjection`],
//! supporting both single-output and split multi-output projections without flattening
//! dictionary-encoded inputs.

use std::sync::Arc;

use goose_ir::DataType;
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
    /// Single-output `LaneProjection` lowered for this output alone.
    proj: Box<LaneProjection>,
}

/// Optional split plan for multi-output projections containing one or more single-column
/// dictionary-eligible outputs alongside other outputs (e.g. `[UPPER(dict_col), a + b]`).
#[derive(Clone, Debug)]
pub(in crate::primitives::lane_ir) struct DictOutputSplit {
    dict_outputs: Vec<SingleColDictOutput>,
    remainder: Option<(Vec<usize>, Box<LaneProjection>)>,
}

fn collect_node_cols(
    block: &DagBlock,
    id: usize,
    visited: &mut [bool],
    only_col: &mut Option<usize>,
) -> bool {
    if visited[id] {
        return true;
    }
    visited[id] = true;
    let node = &block.nodes[id];
    let mut record = |slot: usize| -> bool {
        match *only_col {
            None => {
                *only_col = Some(slot);
                true
            }
            Some(prev) => prev == slot,
        }
    };
    match node.op.as_ref() {
        Op::Column(slot) => {
            if !record(*slot) {
                return false;
            }
        }
        Op::Guard(_, sub) | Op::Try(sub) => {
            if sub.has_volatile() {
                return false;
            }
            for &slot in &sub.used_slots {
                if !record(slot) {
                    return false;
                }
            }
        }
        Op::Case {
            operand,
            branches,
            otherwise,
            ..
        } => {
            let blocks = operand
                .iter()
                .chain(branches.iter().flat_map(|(w, t)| [w, t]))
                .chain(otherwise.iter());
            for sub in blocks {
                if sub.has_volatile() {
                    return false;
                }
                for &slot in &sub.used_slots {
                    if !record(slot) {
                        return false;
                    }
                }
            }
        }
        _ => {}
    }
    for &input in &node.inputs {
        if !collect_node_cols(block, input, visited, only_col) {
            return false;
        }
    }
    true
}

fn single_col_for_node(block: &DagBlock, id: usize) -> Option<usize> {
    let mut visited = vec![false; block.nodes.len()];
    let mut only_col = None;
    if collect_node_cols(block, id, &mut visited, &mut only_col) {
        only_col
    } else {
        None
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

impl DictOutputSplit {
    /// Builds a split dictionary projection when a multi-output projection has at least one
    /// single-column output that can preserve dictionary encoding without breaking left-to-right
    /// error order.
    pub(in crate::primitives::lane_ir) fn try_compile(
        bound: &CompiledProgram,
        block: &DagBlock,
        input_schema: &Arc<Schema>,
        lane_node_specs: &[(usize, DataType, Option<bool>, bool)],
    ) -> Option<Box<Self>> {
        if lane_node_specs.len() <= 1 {
            return None;
        }
        let mut dict_items = Vec::new();
        let mut rem_items = Vec::new();
        let mut rem_lane_indices = Vec::new();
        let mut saw_fallible_rem = false;

        for (lane_idx, (node_id, out_dt, inactive_val, infallible)) in
            lane_node_specs.iter().enumerate()
        {
            if inactive_val.is_none()
                && !saw_fallible_rem
                && let Some(col_idx) = single_col_for_node(block, *node_id)
            {
                dict_items.push((lane_idx, col_idx, *node_id, out_dt.clone(), *infallible));
            } else {
                if !*infallible {
                    saw_fallible_rem = true;
                }
                rem_lane_indices.push(lane_idx);
                rem_items.push((*node_id, out_dt.clone(), *infallible));
            }
        }
        if dict_items.is_empty() {
            return None;
        }

        let mut dict_outputs = Vec::with_capacity(dict_items.len());
        for (lane_idx, col_idx, node_id, out_dt, infallible) in dict_items {
            let proj = compile_subset_projection(
                bound,
                block,
                Arc::clone(input_schema),
                &[(node_id, out_dt, infallible)],
            )?;
            dict_outputs.push(SingleColDictOutput {
                lane_idx,
                col_idx,
                proj,
            });
        }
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

    pub(in crate::primitives::lane_ir) fn eval(
        &self,
        parent: &LaneProjection,
        batch: &RowVector,
        active: Option<&SelectivityVector>,
        partial_mask: Option<&SelectivityVector>,
        inactive_bm: Option<&Bitmap>,
        preserve_dictionaries: bool,
    ) -> exn::Result<Vec<Vector>, ExecError> {
        let num_rows = batch.num_rows;
        let mut lane_vecs: Vec<Option<Vector>> = vec![None; parent.lane_outputs.len()];

        for d in &self.dict_outputs {
            let vec = if let Vector::Dictionary(dict) = &batch.columns[d.col_idx]
                && !dict.values.is_empty()
                && (preserve_dictionaries || dict.values.len() < num_rows)
                && let Some(res) =
                    d.proj
                        .try_eval_dictionary_vec(batch, d.col_idx, dict, partial_mask)
            {
                res?
            } else {
                let mut cols = d.proj.eval(batch, active, preserve_dictionaries, true)?;
                cols.pop().expect("single dict output")
            };
            lane_vecs[d.lane_idx] = Some(vec);
        }

        if let Some((rem_indices, rem_proj)) = &self.remainder {
            let rem_cols = rem_proj.eval(batch, active, preserve_dictionaries, true)?;
            for (&lane_idx, vec) in rem_indices.iter().zip(rem_cols) {
                lane_vecs[lane_idx] = Some(vec);
            }
        }

        let resolved: Vec<Vector> = lane_vecs
            .into_iter()
            .map(|v| v.expect("all split lane outputs populated"))
            .collect();
        parent.assemble_vectors(num_rows, batch, None, inactive_bm, resolved)
    }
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
        let num_rows = batch.num_rows;
        let dict_len = dict.values.len();
        let active_bm = partial_mask.and_then(SelectivityVector::bitmap);

        if dict.nulls.is_some() {
            let null_col = Vector::new_null(
                self.program.input_schema.field(col_idx).data_type.clone(),
                1,
            );
            let null_batch =
                match synthetic_single_col_batch(&self.program.input_schema, col_idx, null_col) {
                    Ok(b) => b,
                    Err(e) => return Some(Err(e)),
                };
            match self.eval_temp_scalars(&null_batch) {
                Ok(v) if v[0].is_null() => {}
                Ok(_) => return None,
                Err(err) if err.code.is_try_recoverable() => return None,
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
        let mut used_guard = EvalScratchGuard::default();
        let (out_nulls, used_sel) = if active_bm.is_none() && self.all_infallible {
            (dict.nulls.clone(), None)
        } else {
            if let Err(err) = used_guard.try_reserve_total(bitmap_bytes(dict_len)) {
                return Some(Err(ExecError::from_vector(err)));
            }
            let (out_nulls, used_codes) = dict.active_codes(active_bm);
            let used_sel =
                (!used_codes.all_set()).then(|| SelectivityVector::from_bitmap(used_codes));
            (out_nulls, used_sel)
        };
        let dict_batch = match synthetic_single_col_batch(
            &self.program.input_schema,
            col_idx,
            dict.values.to_vector(),
        ) {
            Ok(b) => b,
            Err(e) => return Some(Err(e)),
        };
        let mats = match self.eval_tiles_mats(&dict_batch, used_sel.as_ref(), true) {
            Ok(m) => m,
            Err(err) if err.code.is_try_recoverable() => return None,
            Err(err) => return Some(Err(err)),
        };
        drop(used_sel);
        drop(used_guard);

        let mut dict_vecs = Vec::with_capacity(mats.len());
        for (spec, mat) in self.lane_outputs.iter().zip(mats) {
            match mat.into_vector_with_inactive(dict_len, &spec.data_type, None) {
                Ok(v) => dict_vecs.push(v),
                Err(err) => return Some(Err(err)),
            }
        }
        let out_entries = dict_vecs.pop().expect("single lane output");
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
