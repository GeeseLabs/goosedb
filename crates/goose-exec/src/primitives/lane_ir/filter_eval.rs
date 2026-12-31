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

//! Unified 64-lane register-tile filter evaluator (`LaneFilterEval`), serving as the single
//! filter evaluation engine for [`crate::expr_compile::CompiledProgram`] and
//! [`crate::operators::filter::FilterOp`].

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
use crate::primitives::lane_ir::TileHostEnv;
use crate::primitives::lane_ir::TileSlice;
use crate::primitives::lane_ir::TileVecFile;
use crate::primitives::lane_ir::eval_tile_masked_with_host;
use crate::primitives::lane_ir::operators::TileEvalRelease;
use crate::primitives::lane_ir::operators::all_loaded_cols_constant;
use crate::primitives::lane_ir::operators::check_deadline;
use crate::primitives::lane_ir::operators::constant_one_row_batch;
use crate::primitives::lane_ir::operators::synthetic_single_col_batch;
use crate::primitives::lane_ir::operators::with_filter_out_indices;
use crate::primitives::lane_ir::operators::with_lane_regs;
use crate::primitives::lane_ir::tile_mask_for_len;
use crate::primitives::span::HostBatchView;

/// Compiled 64-lane register-tile filter evaluator (SSOT for `CompiledProgram::eval_filter*`
/// and standalone [`crate::operators::filter::FilterOp`]).
#[derive(Clone, Debug)]
pub(crate) struct LaneFilterEval {
    program: LaneProgram,
    /// Single-column deterministic filter enabling `O(dict_size)` dictionary entry evaluation.
    single_col: Option<usize>,
    /// Direct bare Boolean column predicate (`WHERE flag`) enabling zero-copy bitmap borrow.
    bare_bool_col: Option<usize>,
    /// Direct `WHERE col IS NOT NULL` predicate enabling zero-copy validity bitmap borrow.
    bare_not_null_col: Option<usize>,
    has_volatile: bool,
    infallible: bool,
}

impl LaneFilterEval {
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
        let program = lowerer.finish();
        let loaded = program.all_loaded_cols();
        let single_col = (!has_volatile && loaded.len() == 1).then(|| loaded[0]);
        Some(Self {
            program,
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
        if !self.has_volatile
            && (self.program.all_loaded_cols().is_empty()
                || all_loaded_cols_constant(&self.program, batch))
        {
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
        let has_host = self.program.has_host_ops();
        let mut vecs = has_host.then(|| TileVecFile::for_program(&self.program));
        with_lane_regs(self.program.num_regs(), |regs| {
            let tile_mark = if has_host {
                goose_vector::eval_memory::held_bytes()
            } else {
                0
            };
            let mut host_env = vecs.as_mut().map(|v| TileHostEnv {
                batch: one_row,
                vecs: v,
            });
            // SAFETY: `view` borrows live 1-row spans for the duration of this call.
            let out = unsafe {
                eval_tile_masked_with_host(
                    &self.program,
                    view.cols_slice(),
                    &mut [],
                    TileSlice {
                        sel: None,
                        base_idx: 0,
                        tile_len: 1,
                        active_mask: 1,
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
                let err = out.into_exec_error_with_host(&self.program, regs, vecs.as_mut());
                if let Some(v) = vecs.as_mut() {
                    v.clear_tile();
                }
                return Err(err);
            }
            if let Some(v) = vecs.as_mut() {
                v.clear_tile();
            }
            Ok((out.active_mask & 1) != 0)
        })
    }

    fn try_eval_dictionary_filter(
        &self,
        batch: &RowVector,
        col_idx: usize,
        dict: &DictionaryVector,
        active: Option<&SelectivityVector>,
    ) -> Option<exn::Result<SelectivityVector, ExecError>> {
        let n = batch.num_rows;
        let dict_len = dict.values.len();
        let active_bm = active
            .filter(|m| !m.is_all_selected())
            .and_then(SelectivityVector::bitmap);
        let mut dict_scratch = EvalScratchGuard::default();
        let used_sel = if active_bm.is_some() || !self.infallible {
            if let Err(err) = dict_scratch.try_reserve_total(bitmap_bytes(dict_len)) {
                return Some(Err(ExecError::from_vector(err)));
            }
            let (_, used_codes) = dict.active_codes(active_bm);
            (!used_codes.all_set()).then(|| SelectivityVector::from_bitmap(used_codes))
        } else {
            None
        };

        let dict_batch = match synthetic_single_col_batch(
            &self.program.input_schema,
            col_idx,
            dict.values.to_vector(),
        ) {
            Ok(b) => b,
            Err(e) => return Some(Err(e)),
        };
        let entry_sel = match self.eval_tiles(&dict_batch, used_sel.as_ref()) {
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
        drop(used_sel);
        drop(dict_scratch);

        let null_matches = if dict.nulls.is_some() {
            let null_col = Vector::new_null(
                self.program.input_schema.field(col_idx).data_type.clone(),
                1,
            );
            let null_batch =
                match synthetic_single_col_batch(&self.program.input_schema, col_idx, null_col) {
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
        let codes = dict.indices.as_slice();
        let outer_nulls = dict.nulls.as_ref();
        let mut out = MutableBitmap::new_all_unset(n);
        let mut kept = 0usize;
        if let Some(mask) = active.filter(|m| !m.is_all_selected()) {
            for row in mask.iter_selected() {
                let matched = if outer_nulls.is_some_and(|bm| !bm.is_set(row)) {
                    null_matches
                } else {
                    entry_sel.is_selected(codes[row] as usize)
                };
                if matched {
                    out.set(row);
                    kept += 1;
                }
            }
        } else {
            for (row, &code) in codes.iter().enumerate() {
                let matched = if outer_nulls.is_some_and(|bm| !bm.is_set(row)) {
                    null_matches
                } else {
                    entry_sel.is_selected(code as usize)
                };
                if matched {
                    out.set(row);
                    kept += 1;
                }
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
        let num_regs = self.program.num_regs();
        let dense_active_bm = active.and_then(|sel| {
            if sel.active_count().saturating_mul(4) >= n {
                sel.bitmap()
            } else {
                None
            }
        });
        let Some(view) = HostBatchView::with_selection(
            batch,
            Some(&self.program.used_cols),
            active.filter(|_| dense_active_bm.is_none()),
        ) else {
            exn::bail!(ExecError::internal(
                "HostBatchView rejected validated filter batch"
            ));
        };

        let has_host = self.program.has_host_ops();
        let mut vecs = has_host.then(|| TileVecFile::for_program(&self.program));

        if let Some(sel_indices) = view.sel_slice() {
            let active_n = sel_indices.len();
            let mut scratch = EvalScratchGuard::default();
            scratch
                .try_reserve_total(active_n.saturating_mul(size_of::<u32>()))
                .map_err(ExecError::from_vector)?;
            with_filter_out_indices(active_n, |out_indices| {
                let mut out_pos = 0usize;
                let result = with_lane_regs(num_regs, |regs| {
                    let mut base = 0usize;
                    while base < active_n {
                        if (base & 0xFFFF) == 0 {
                            check_deadline()?;
                        }
                        let tile_len = (active_n - base).min(TILE_LANES);
                        let tile_mark = if has_host {
                            goose_vector::eval_memory::held_bytes()
                        } else {
                            0
                        };
                        let mut host_env = vecs.as_mut().map(|v| TileHostEnv { batch, vecs: v });
                        // SAFETY: `view` borrows live column and selection slices for
                        // `0..active_n`.
                        let out = unsafe {
                            eval_tile_masked_with_host(
                                &self.program,
                                view.cols_slice(),
                                &mut [],
                                TileSlice {
                                    sel: Some(sel_indices),
                                    base_idx: base,
                                    tile_len,
                                    active_mask: tile_mask_for_len(tile_len),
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
                            let err =
                                out.into_exec_error_with_host(&self.program, regs, vecs.as_mut());
                            if let Some(v) = vecs.as_mut() {
                                v.clear_tile();
                            }
                            return Err(err);
                        }
                        let mask = out.active_mask;
                        if mask == u64::MAX && tile_len == TILE_LANES {
                            out_indices[out_pos..out_pos + TILE_LANES]
                                .copy_from_slice(&sel_indices[base..base + TILE_LANES]);
                            out_pos += TILE_LANES;
                        } else if mask != 0 {
                            let mut m = mask;
                            while m != 0 {
                                let tz = m.trailing_zeros() as usize;
                                out_indices[out_pos] = sel_indices[base + tz];
                                out_pos += 1;
                                m &= m - 1;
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
                let mut out_scratch = EvalScratchGuard::default();
                let sel = SelectivityVector::try_from_sorted_u32_indices(
                    n,
                    &out_indices[..out_pos],
                    |bytes| out_scratch.try_reserve_additional(bytes),
                )
                .map_err(ExecError::from_vector)?;
                if !sel.is_all_selected() && !sel.is_empty_selection() {
                    out_scratch.transfer_to_scope();
                }
                Ok(sel)
            })
        } else {
            let num_words = n.div_ceil(64);
            let mut scratch = EvalScratchGuard::default();
            scratch
                .try_reserve_total(bitmap_bytes(n))
                .map_err(ExecError::from_vector)?;
            let mut words = MutableBuffer::<u64>::zeroed(num_words);
            let mut total_kept = 0usize;
            let result = with_lane_regs(num_regs, |regs| {
                let mut base = 0usize;
                let mut word_idx = 0usize;
                while base < n {
                    if (base & 0xFFFF) == 0 {
                        check_deadline()?;
                    }
                    let tile_len = (n - base).min(TILE_LANES);
                    let init_mask = match dense_active_bm {
                        Some(bm) => bm.get_word(word_idx) & tile_mask_for_len(tile_len),
                        None => tile_mask_for_len(tile_len),
                    };
                    if init_mask != 0 {
                        let tile_mark = if has_host {
                            goose_vector::eval_memory::held_bytes()
                        } else {
                            0
                        };
                        let mut host_env = vecs.as_mut().map(|v| TileHostEnv { batch, vecs: v });
                        // SAFETY: `view` borrows live dense column slices for `0..n`.
                        let out = unsafe {
                            eval_tile_masked_with_host(
                                &self.program,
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
                            let err =
                                out.into_exec_error_with_host(&self.program, regs, vecs.as_mut());
                            if let Some(v) = vecs.as_mut() {
                                v.clear_tile();
                            }
                            return Err(err);
                        }
                        words[word_idx] = out.active_mask;
                        total_kept += out.active_mask.count_ones() as usize;
                        if let Some(v) = vecs.as_mut() {
                            v.clear_tile();
                        }
                    }
                    base += tile_len;
                    word_idx += 1;
                }
                Ok(())
            });
            result?;
            if total_kept == 0 {
                return Ok(SelectivityVector::empty(n));
            }
            if total_kept == n {
                return Ok(SelectivityVector::all(n));
            }
            scratch.transfer_to_scope();
            let bm = Bitmap::from_raw_words(words.freeze(), n);
            Ok(SelectivityVector::from_bitmap(bm))
        }
    }
}
