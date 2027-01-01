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

//! Compile predicates once and expose either a selection or a dictionary truth table.

use std::sync::Arc;

use goose_ir::DataType;
use goose_ir::Schema;
use goose_vector::Bitmap;
use goose_vector::DictionaryVector;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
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
use crate::primitives::lane_ir::TILE_LANES;
use crate::primitives::lane_ir::dictionary::DictionaryDomain;
use crate::primitives::lane_ir::operators::TileEvalRelease;
use crate::primitives::lane_ir::operators::constant_one_row_batch;
use crate::primitives::lane_ir::operators::with_filter_out_indices;
use crate::primitives::span::HostBatchView;
use crate::primitives::tile::source::sparse_selection;
use crate::primitives::tile::source::visit_masks;

/// Compiled 64-lane register-tile filter evaluator (SSOT for `CompiledProgram::eval_filter*`
/// and standalone [`crate::operators::filter::FilterOp`]).
#[derive(Clone, Debug)]
pub(crate) struct TilePredicate {
    program: LaneProgram,
    extra_masks: usize,
    wide: usize,
    /// Single-column deterministic filter enabling `O(dict_size)` dictionary entry evaluation.
    single_col: Option<usize>,
    /// Direct bare Boolean column predicate (`WHERE flag`) enabling zero-copy bitmap borrow.
    bare_bool_col: Option<usize>,
    /// Direct `WHERE col IS NOT NULL` predicate enabling zero-copy validity bitmap borrow.
    bare_not_null_col: Option<usize>,
    has_volatile: bool,
    infallible: bool,
}

impl TilePredicate {
    pub(crate) fn try_compile(
        predicate: &CompiledProgram,
        input_schema: Arc<Schema>,
    ) -> Option<Self> {
        let block = predicate.block_for_schema(&input_schema)?;
        let has_volatile = block.has_volatile();
        let infallible = predicate.is_infallible();
        let bare_bool_col = match block.outputs[..] {
            [id] => match block.nodes[id].op.as_ref() {
                Op::Column(idx) if input_schema.field(*idx).data_type == DataType::Boolean => {
                    Some(*idx)
                }
                _ => None,
            },
            _ => None,
        };
        let bare_not_null_col = match block.outputs[..] {
            [id] => match (
                block.nodes[id].op.as_ref(),
                block.nodes[id].inputs.as_slice(),
            ) {
                (Op::IsNull(true), &[in_id]) => match block.nodes[in_id].op.as_ref() {
                    Op::Column(idx) => Some(*idx),
                    _ => None,
                },
                _ => None,
            },
            _ => None,
        };
        let mut lowerer = LaneLowerer::from_schema(Arc::clone(&input_schema)).with_host_calls();
        lowerer.lower_bound_filter(predicate, &input_schema)?;
        let mut program = lowerer.finish();
        let (extra_masks, wide) = match program.allocate(&mut [], &[], None) {
            Some(allocation) => (allocation.extra_masks, program.wide_regs()),
            // A standalone expression can exceed the pipeline register limit.
            None => (program.insts.len(), program.num_regs()),
        };
        let loaded = program.all_loaded_cols();
        let single_col = (!has_volatile && loaded.len() == 1).then(|| loaded[0]);
        Some(Self {
            program,
            extra_masks,
            wide,
            single_col,
            bare_bool_col,
            bare_not_null_col,
            has_volatile,
            infallible,
        })
    }

    /// Evaluates this filter against `batch` and optional `active` mask (intersecting with
    /// `batch.selection` via [`resolve_active`]).
    pub(crate) fn eval(
        &self,
        batch: &RowVector,
        active: Option<&SelectivityVector>,
    ) -> exn::Result<SelectivityVector, ExecError> {
        let effective = resolve_active(batch, active)?;
        self.eval_resolved(batch, effective.as_deref())
    }

    pub(crate) fn eval_resolved(
        &self,
        batch: &RowVector,
        active: Option<&SelectivityVector>,
    ) -> exn::Result<SelectivityVector, ExecError> {
        let n = batch.num_rows;
        if n == 0 || active.is_some_and(SelectivityVector::is_empty_selection) {
            return Ok(SelectivityVector::empty(n));
        }

        // Fast path 1: bare non-null Boolean column (`WHERE flag`) borrows its bitmap zero-copy.
        if let Some(col_idx) = self.bare_bool_col
            && active.is_none_or(SelectivityVector::is_all_selected)
            && let Vector::Flat(FlatVector::Boolean {
                values,
                nulls: None,
            }) = &batch.columns[col_idx]
        {
            if values.all_set() {
                return Ok(SelectivityVector::all(n));
            }
            if !values.any_set() {
                return Ok(SelectivityVector::empty(n));
            }
            return Ok(SelectivityVector::from_bitmap(values.clone()));
        }

        // Fast path 1b: bare `WHERE col IS NOT NULL` borrows flat validity bitmap zero-copy.
        if let Some(col_idx) = self.bare_not_null_col
            && active.is_none_or(SelectivityVector::is_all_selected)
            && let Vector::Flat(flat) = &batch.columns[col_idx]
        {
            return Ok(match flat.nulls() {
                None => SelectivityVector::all(n),
                Some(bm) if bm.all_set() => SelectivityVector::all(n),
                Some(bm) if !bm.any_set() => SelectivityVector::empty(n),
                Some(bm) => SelectivityVector::from_bitmap(bm.clone()),
            });
        }

        // Fast path 2: constant-only inputs (or 0-column literal predicate) evaluate once in O(1)
        // on the stack with zero bitmap allocation.
        if !self.has_volatile && self.program.constant_inputs(batch) {
            let one_row = constant_one_row_batch(batch)?;
            let matched = self.eval_single_row(&one_row)?;
            return if matched {
                Ok(active.cloned().unwrap_or_else(|| SelectivityVector::all(n)))
            } else {
                Ok(SelectivityVector::empty(n))
            };
        }

        // Fast path 3: `O(dict_size)` single-column dictionary evaluation.
        if let Some(col_idx) = self.single_col
            && let Vector::Dictionary(dict) = &batch.columns[col_idx]
            && !dict.values.is_empty()
            && dict.values.len().saturating_mul(2)
                < active.map_or(n, SelectivityVector::active_count)
            && let Some(res) = self.try_eval_dictionary_filter(batch, col_idx, dict, active)
        {
            return res;
        }

        self.eval_tiles(batch, active)
    }

    /// Evaluates a 1-row batch on the stack without allocating a result bitmap.
    fn eval_single_row(&self, one_row: &RowVector) -> exn::Result<bool, ExecError> {
        debug_assert_eq!(one_row.num_rows, 1);
        let Some(view) =
            HostBatchView::with_selection(one_row, Some(&self.program.used_cols), None)
        else {
            exn::bail!(ExecError::internal(
                "HostBatchView rejected validated single-row filter batch"
            ));
        };
        let mut matched = false;
        visit_masks(
            &self.program,
            self.extra_masks,
            self.wide,
            one_row,
            &view,
            None,
            |_, mask| matched = mask != 0,
        )?;
        Ok(matched)
    }

    pub(in crate::primitives) fn dictionary<'a>(
        &self,
        col_idx: usize,
        dict: &'a DictionaryVector,
        active: Option<&SelectivityVector>,
    ) -> Option<exn::Result<TestDictBitset<'a>, ExecError>> {
        if self.single_col != Some(col_idx) {
            return None;
        }
        let dict_len = dict.values.len();
        let domain = match DictionaryDomain::bind(
            &self.program.input_schema,
            col_idx,
            dict,
            active,
            self.infallible,
        ) {
            Ok(domain) => domain,
            Err(err) => return Some(Err(err)),
        };
        let entry_sel = match self.eval_tiles(&domain.batch, domain.active.as_ref()) {
            Ok(sel) => sel,
            Err(err) if err.code.is_try_recoverable() => return None,
            Err(err) => return Some(Err(err)),
        };
        let entry_sel_bytes = if !entry_sel.is_all_selected() && !entry_sel.is_empty_selection() {
            bitmap_bytes(dict_len)
        } else {
            0
        };
        let _entry_release = TileEvalRelease(entry_sel_bytes);
        drop(domain);

        let null_matches = if dict.nulls.is_some() {
            let null_batch = match DictionaryDomain::null_row(&self.program.input_schema, col_idx) {
                Ok(b) => b,
                Err(e) => return Some(Err(e)),
            };
            match self.eval_single_row(&null_batch) {
                Ok(matched) => matched,
                Err(err) if err.code.is_try_recoverable() => return None,
                Err(err) => return Some(Err(err)),
            }
        } else {
            false
        };

        Some(Ok(TestDictBitset {
            dict,
            entries: entry_sel,
            null_matches,
            _release: _entry_release,
        }))
    }

    fn try_eval_dictionary_filter(
        &self,
        batch: &RowVector,
        col_idx: usize,
        dict: &DictionaryVector,
        active: Option<&SelectivityVector>,
    ) -> Option<exn::Result<SelectivityVector, ExecError>> {
        let n = batch.num_rows;
        let test = match self.dictionary(col_idx, dict, active)? {
            Ok(test) => test,
            Err(e) => return Some(Err(e)),
        };
        let entry_sel = &test.entries;
        let null_matches = test.null_matches;
        if entry_sel.is_empty_selection() && !null_matches {
            return Some(Ok(SelectivityVector::empty(n)));
        }
        if entry_sel.is_all_selected() && (dict.nulls.is_none() || null_matches) {
            return Some(Ok(active
                .cloned()
                .unwrap_or_else(|| SelectivityVector::all(n))));
        }

        let mut scratch = EvalScratchGuard::default();
        if let Err(err) = scratch.try_reserve_total(bitmap_bytes(n)) {
            return Some(Err(ExecError::from_vector(err)));
        }
        let mut out = MutableBitmap::new_all_unset(n);
        let mut kept = 0;
        for row in 0..n {
            if active.is_none_or(|sel| sel.is_selected(row)) && test.accepts(row) {
                out.set(row);
                kept += 1;
            }
        }
        if kept == 0 {
            return Some(Ok(SelectivityVector::empty(n)));
        }
        if kept == n {
            return Some(Ok(SelectivityVector::all(n)));
        }
        scratch.transfer_to_scope();
        Some(Ok(SelectivityVector::from_bitmap(out.freeze())))
    }

    fn eval_tiles(
        &self,
        batch: &RowVector,
        active: Option<&SelectivityVector>,
    ) -> exn::Result<SelectivityVector, ExecError> {
        let n = batch.num_rows;
        let Some(view) = HostBatchView::with_selection(
            batch,
            Some(&self.program.used_cols),
            sparse_selection(active, n),
        ) else {
            exn::bail!(ExecError::internal(
                "HostBatchView rejected validated filter batch"
            ));
        };
        let mut scratch = EvalScratchGuard::default();
        let sel = view.sel_slice();
        let rows = view.active_len() as usize;
        let run = |emit: &mut dyn FnMut(usize, u64)| {
            visit_masks(
                &self.program,
                self.extra_masks,
                self.wide,
                batch,
                &view,
                active,
                emit,
            )
        };
        if let Some(indices) = sel {
            scratch
                .try_reserve_total(std::mem::size_of_val(indices))
                .map_err(ExecError::from_vector)?;
            return with_filter_out_indices(rows, |kept| {
                let mut len = 0;
                run(&mut |base, mut mask| {
                    while mask != 0 {
                        kept[len] = indices[base + mask.trailing_zeros() as usize];
                        len += 1;
                        mask &= mask - 1;
                    }
                })?;
                let mut output = EvalScratchGuard::default();
                let chosen =
                    SelectivityVector::try_from_sorted_u32_indices(n, &kept[..len], |bytes| {
                        output.try_reserve_additional(bytes)
                    })
                    .map_err(ExecError::from_vector)?;
                if !chosen.is_all_selected() && !chosen.is_empty_selection() {
                    output.transfer_to_scope();
                }
                Ok(chosen)
            });
        }
        scratch
            .try_reserve_total(bitmap_bytes(n))
            .map_err(ExecError::from_vector)?;
        let mut words = MutableBuffer::<u64>::zeroed(n.div_ceil(TILE_LANES));
        let mut kept = 0;
        run(&mut |base, mask| {
            words[base / TILE_LANES] = mask;
            kept += mask.count_ones() as usize;
        })?;
        if kept == 0 {
            return Ok(SelectivityVector::empty(n));
        }
        if kept == n {
            return Ok(SelectivityVector::all(n));
        }
        scratch.transfer_to_scope();
        Ok(SelectivityVector::from_bitmap(Bitmap::from_raw_words(
            words.freeze(),
            n,
        )))
    }
}

/// Per-morsel truth table. Outer nulls must not read a dictionary code:
/// their slot may be a sentinel and their predicate can still be true.
pub(in crate::primitives) struct TestDictBitset<'a> {
    dict: &'a DictionaryVector,
    entries: SelectivityVector,
    null_matches: bool,
    _release: TileEvalRelease,
}

impl TestDictBitset<'_> {
    #[inline]
    pub(in crate::primitives) fn accepts(&self, row: usize) -> bool {
        if self.dict.nulls.as_ref().is_some_and(|bm| !bm.is_set(row)) {
            self.null_matches
        } else {
            self.entries
                .is_selected(self.dict.indices.as_slice()[row] as usize)
        }
    }
}
