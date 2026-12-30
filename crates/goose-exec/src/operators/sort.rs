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

pub mod cutoff;
mod heap_topn;
mod kway_merge;
pub mod merge;
pub mod merge_ranges;
pub mod radix;
pub mod topn;

use std::cmp::Ordering;
use std::sync::Arc;

pub(crate) use cutoff::SplitRank;
pub use cutoff::TopNCutoff;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::Vector;
#[cfg(feature = "test-utils")]
pub use heap_topn::HEAP_SLOT;
#[cfg(feature = "test-utils")]
pub use heap_topn::HeapItem;
pub use heap_topn::LocalTopNState;
pub(crate) use heap_topn::MergedTopN;
pub use heap_topn::heap_candidate_bytes;
pub use heap_topn::merge_topn_states;
use heap_topn::note_key_oom;
pub use heap_topn::scalar_slice_bytes;
#[cfg(feature = "test-utils")]
pub use heap_topn::sort_candidates;
#[cfg(feature = "test-utils")]
pub use heap_topn::topn_batch_workspace;
use heap_topn::topn_sort_fallback;
pub(crate) use heap_topn::value_heap_bytes;
pub use merge::FinishSortParams;
pub use merge::LocalSortState;
pub use merge::SortOutput;
pub use merge::finish_sort_states;
pub(crate) use merge::finish_sort_states_for_output;
pub(crate) use merge::finish_sort_states_with_spill_output;

use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::memory_pool::estimate_batches_bytes;
use crate::operators::exchange::PreparedValue;
use crate::operators::ordering::comparator;
use crate::operators::ordering::compare_scalars_with_sort;
use crate::operators::ordering::compare_vector_row_to_scalar;
use crate::operators::ordering::concat_batches;
use crate::pool::MorselThreadPool;

/// A single cache for the sort, shared across drivers, spills and replay.
/// Separate programs release each key's intermediates before admitting the next.
pub struct SortPrograms {
    pub(crate) exprs: Arc<Vec<SortExpr>>,
    pub values: Vec<PreparedValue>,
}

impl SortPrograms {
    pub fn new(exprs: Arc<Vec<SortExpr>>) -> Arc<Self> {
        let values = exprs.iter().map(|_| PreparedValue::default()).collect();
        Arc::new(Self { exprs, values })
    }

    pub fn eval_one(
        &self,
        index: usize,
        batch: &RowVector,
        preserve_dictionaries: bool,
    ) -> exn::Result<Vector, ExecError> {
        if preserve_dictionaries {
            self.values[index].eval_preserving_dictionaries(
                &self.exprs[index].expr,
                batch,
                batch.selection.as_ref(),
            )
        } else {
            self.values[index].eval(&self.exprs[index].expr, batch, batch.selection.as_ref())
        }
    }

    pub fn flat(
        &self,
        batch: &RowVector,
        drivers: usize,
        reservation: &mut MemoryReservation,
        live: usize,
        seen: goose_ir::hash::TableSet<usize>,
    ) -> exn::Result<Vec<FlatVector>, ExecError> {
        let mut evaluated_keys = 0;
        self.flat_tracking(batch, drivers, reservation, live, seen, &mut evaluated_keys)
    }

    pub fn flat_tracking(
        &self,
        batch: &RowVector,
        drivers: usize,
        reservation: &mut MemoryReservation,
        mut live: usize,
        mut seen: goose_ir::hash::TableSet<usize>,
        evaluated_keys: &mut usize,
    ) -> exn::Result<Vec<FlatVector>, ExecError> {
        let bounded = reservation.pool().is_some_and(|pool| pool.is_bounded());
        let compacted;
        let eval_batch = if bounded {
            let referenced =
                exprs_referenced_columns(self.exprs.iter().map(|s| &s.expr), &batch.schema);
            let before = reservation.bytes();
            compacted = compact_dictionary_columns(
                batch,
                batch.selection.as_ref(),
                &referenced,
                reservation,
                &mut seen,
                None,
            )?;
            live = live.saturating_add(reservation.bytes().saturating_sub(before));
            &compacted
        } else {
            batch
        };
        if bounded {
            let mut out = Vec::with_capacity(self.exprs.len());
            for i in 0..self.exprs.len() {
                reservation.try_resize(live)?;
                let eval_scope = reservation
                    .pool()
                    .and_then(MemoryPool::enter_eval_memory_scope);
                let val = self.eval_one(i, eval_batch, true)?;
                *evaluated_keys += 1;
                let mut temporary = goose_ir::hash::TableSet::default();
                let mut peak = live;
                val.visit_allocations(&mut |id, bytes| {
                    if !seen.contains(&id) && temporary.insert(id) {
                        peak = peak.saturating_add(bytes);
                    }
                });
                reservation.absorb_eval_scope_resize(eval_scope, peak)?;
                let flatten_target =
                    peak.saturating_add(crate::operators::window::flatten_workspace_bytes(&val));
                reservation.try_grow(flatten_target.saturating_sub(reservation.bytes()))?;
                let key = val.try_to_flat_shared().map_err(ExecError::from_vector)?;
                drop(val);
                let mut flat_extra = 0usize;
                key.visit_allocations(&mut |id, bytes| {
                    if seen.insert(id) {
                        flat_extra = flat_extra.saturating_add(bytes);
                    }
                });
                live = live.saturating_add(flat_extra);
                reservation.try_resize(live)?;
                out.push(key);
            }
            return Ok(out);
        }
        let evaluate = |i| self.eval_one(i, eval_batch, false).map(|v| v.to_flat());
        let parallel = drivers > 1 && self.exprs.len() > 1;
        let admit = |result: exn::Result<FlatVector, ExecError>| {
            let key = result?;
            *evaluated_keys += 1;
            key.visit_allocations(&mut |id, bytes| {
                if seen.insert(id) {
                    live = live.saturating_add(bytes);
                }
            });
            // The initial workspace estimate may already cover these outputs.
            reservation.try_grow(live.saturating_sub(reservation.bytes()))?;
            Ok(key)
        };
        if parallel {
            MorselThreadPool::global()
                .map(self.exprs.len(), drivers, evaluate)
                .into_iter()
                .map(admit)
                .collect()
        } else {
            (0..self.exprs.len()).map(evaluate).map(admit).collect()
        }
    }
}

// Deferred input still needs every column. Share variable-width broadcasts
// through their original Arc instead of copying the payload on each retry.
pub fn spill_slice(
    batch: &RowVector,
    start: usize,
    len: usize,
    pool: Option<&Arc<MemoryPool>>,
) -> exn::Result<(RowVector, MemoryReservation), ExecError> {
    let mut charge = MemoryReservation::new(pool.cloned(), "Spill broadcast indices");
    let slice = spill_slice_with_budget(batch, start, len, &mut charge, 0)?;
    Ok((slice, charge))
}

/// Reuse a worker's prepaid bytes for both its workspace and the one
/// shared index buffer. The caller keeps the charge until the slice retires.
pub(crate) fn spill_slice_with_budget(
    batch: &RowVector,
    start: usize,
    len: usize,
    charge: &mut MemoryReservation,
    workspace: usize,
) -> exn::Result<RowVector, ExecError> {
    charge.try_grow(workspace.saturating_sub(charge.bytes()))?;
    if len == batch.num_rows {
        return Ok(batch.clone());
    }
    Ok(batch.slice(start, len))
}

pub fn input_allocations(batch: &RowVector) -> goose_ir::hash::TableSet<usize> {
    let mut seen = goose_ir::hash::TableSet::default();
    batch.visit_allocations(|id, _| {
        seen.insert(id);
    });
    seen
}

#[cfg(feature = "test-utils")]
pub fn sort_batches_parallel(
    batches: Vec<RowVector>,
    schema: Arc<Schema>,
    sort_exprs: &[SortExpr],
    batch_size: usize,
    drivers: usize,
    output: std::ops::Range<usize>,
) -> exn::Result<Vec<RowVector>, ExecError> {
    let mut reservation = MemoryReservation::new(None, "SortExec");
    sort_batches_parallel_with_reservation(
        &batches,
        schema,
        &SortPrograms::new(Arc::new(sort_exprs.to_vec())),
        batch_size,
        drivers,
        output,
        &mut reservation,
    )
}

pub(crate) fn gather_chunk_from_batches(
    batches: &[RowVector],
    schema: &Arc<Schema>,
    batch_offsets: &[usize],
    batch_selections: &[Option<Vec<u32>>],
    selected: &[u32],
) -> exn::Result<RowVector, ExecError> {
    let n = selected.len();
    if n == 0 {
        return Ok(RowVector::empty(Arc::clone(schema)));
    }
    let uniform_stride = (batches.len() > 1
        && batch_selections.iter().all(Option::is_none)
        && batches[0].num_rows > 0
        && batches[..batches.len() - 1]
            .iter()
            .all(|b| b.num_rows == batches[0].num_rows)
        && batches
            .last()
            .is_some_and(|b| b.num_rows <= batches[0].num_rows))
    .then_some(batches[0].num_rows);
    let mut coords: Vec<(u32, u32)> = Vec::with_capacity(n);
    if let Some(stride) = uniform_stride {
        if stride.is_power_of_two() {
            let shift = stride.trailing_zeros();
            let mask = (stride - 1) as u32;
            for &g in selected {
                coords.push((g >> shift, g & mask));
            }
        } else {
            let s = stride as u32;
            for &g in selected {
                coords.push((g / s, g % s));
            }
        }
    } else {
        for &g in selected {
            let (bi, local) = radix::locate_global_row(g, batch_offsets, batch_selections);
            coords.push((bi as u32, local as u32));
        }
    }
    let mut columns = Vec::with_capacity(schema.len());
    for (col_idx, field) in schema.fields.iter().enumerate() {
        let all_flat = batches
            .iter()
            .all(|b| matches!(b.column(col_idx), Vector::Flat(_)));
        let gathered = if all_flat {
            gather_flat_column(batches, col_idx, &coords, &field.data_type)?
        } else {
            gather_generic_column(batches, col_idx, &coords, &field.data_type)?
        };
        columns.push(gathered);
    }
    RowVector::new_with_rows(Arc::clone(schema), columns, n).map_err(ExecError::from_vector)
}

fn gather_flat_column(
    batches: &[RowVector],
    col_idx: usize,
    coords: &[(u32, u32)],
    dt: &goose_ir::DataType,
) -> exn::Result<Vector, ExecError> {
    let n = coords.len();
    let any_null = batches.iter().any(|b| b.column(col_idx).may_have_nulls());
    macro_rules! gather_prim {
        ($variant:ident, $ty:ty) => {{
            let slices: Vec<(&[$ty], Option<&goose_vector::Bitmap>)> = batches
                .iter()
                .map(|b| {
                    let Vector::Flat(FlatVector::$variant { values, nulls, .. }) =
                        b.column(col_idx)
                    else {
                        unreachable!()
                    };
                    (values.as_slice(), nulls.as_ref())
                })
                .collect();
            let mut values = goose_vector::MutableBuffer::<$ty>::with_capacity(n);
            if !any_null {
                for &(bi, local) in coords {
                    values.push(slices[bi as usize].0[local as usize]);
                }
                Ok(Vector::Flat(FlatVector::$variant {
                    values: values.freeze(),
                    nulls: None,
                }))
            } else {
                let mut valid = goose_vector::MutableBitmap::with_capacity(n);
                for &(bi, local) in coords {
                    let (src, nulls) = slices[bi as usize];
                    let r = local as usize;
                    values.push(src[r]);
                    valid.push(nulls.is_none_or(|m| m.is_set(r)));
                }
                Ok(Vector::Flat(FlatVector::$variant {
                    values: values.freeze(),
                    nulls: Some(valid.freeze()),
                }))
            }
        }};
    }
    match dt {
        goose_ir::DataType::Int8 => gather_prim!(Int8, i8),
        goose_ir::DataType::Int16 => gather_prim!(Int16, i16),
        goose_ir::DataType::Int32 => gather_prim!(Int32, i32),
        goose_ir::DataType::Int64 => gather_prim!(Int64, i64),
        goose_ir::DataType::UInt8 => gather_prim!(UInt8, u8),
        goose_ir::DataType::UInt16 => gather_prim!(UInt16, u16),
        goose_ir::DataType::UInt32 => gather_prim!(UInt32, u32),
        goose_ir::DataType::UInt64 => gather_prim!(UInt64, u64),
        goose_ir::DataType::Float32 => gather_prim!(Float32, f32),
        goose_ir::DataType::Float64 => gather_prim!(Float64, f64),
        goose_ir::DataType::Date32 => gather_prim!(Date32, i32),
        goose_ir::DataType::TimestampMicros => gather_prim!(TimestampMicros, i64),
        goose_ir::DataType::Decimal(p, s) => {
            let mut values = goose_vector::MutableBuffer::<i128>::with_capacity(n);
            let mut valid = any_null.then(|| goose_vector::MutableBitmap::with_capacity(n));
            for &(bi, local) in coords {
                let Vector::Flat(FlatVector::Decimal128 {
                    values: src, nulls, ..
                }) = batches[bi as usize].column(col_idx)
                else {
                    unreachable!()
                };
                let r = local as usize;
                values.push(src[r]);
                if let Some(bm) = &mut valid {
                    bm.push(nulls.as_ref().is_none_or(|m| m.is_set(r)));
                }
            }
            Ok(Vector::Flat(FlatVector::Decimal128 {
                values: values.freeze(),
                precision: *p,
                scale: *s,
                nulls: valid.map(goose_vector::MutableBitmap::freeze),
            }))
        }
        goose_ir::DataType::Boolean => {
            let mut values = goose_vector::MutableBitmap::with_capacity(n);
            let mut valid = any_null.then(|| goose_vector::MutableBitmap::with_capacity(n));
            for &(bi, local) in coords {
                let Vector::Flat(FlatVector::Boolean {
                    values: src, nulls, ..
                }) = batches[bi as usize].column(col_idx)
                else {
                    unreachable!()
                };
                let r = local as usize;
                values.push(src.is_set(r));
                if let Some(bm) = &mut valid {
                    bm.push(nulls.as_ref().is_none_or(|m| m.is_set(r)));
                }
            }
            Ok(Vector::Flat(FlatVector::Boolean {
                values: values.freeze(),
                nulls: valid.map(goose_vector::MutableBitmap::freeze),
            }))
        }
        _ => gather_generic_column(batches, col_idx, coords, dt),
    }
}

fn gather_generic_column(
    batches: &[RowVector],
    col_idx: usize,
    coords: &[(u32, u32)],
    dt: &goose_ir::DataType,
) -> exn::Result<Vector, ExecError> {
    let n = coords.len();
    let mut order: Vec<usize> = (0..n).collect();
    order.sort_unstable_by_key(|&i| coords[i].0);
    let mut inverse = vec![0u32; n];
    let mut pieces: Vec<Vector> = Vec::new();
    let mut pos = 0;
    while pos < n {
        let bi = coords[order[pos]].0;
        let mut end = pos + 1;
        while end < n && coords[order[end]].0 == bi {
            end += 1;
        }
        let mut take = Vec::with_capacity(end - pos);
        for (j, &orig_idx) in order[pos..end].iter().enumerate() {
            inverse[orig_idx] = (pos + j) as u32;
            take.push(coords[orig_idx].1);
        }
        pieces.push(batches[bi as usize].column(col_idx).take(&take));
        pos = end;
    }
    let refs: Vec<&Vector> = pieces.iter().collect();
    let joined = Vector::concat(dt, &refs).map_err(ExecError::from_vector)?;
    Ok(joined.take(&inverse))
}

fn sort_range<T: Copy + Send + Sync>(
    items: &mut [T],
    start: usize,
    end: usize,
    drivers: usize,
    cmp: impl Fn(&T, &T) -> Ordering + Sync,
) {
    if start > 0 {
        items.select_nth_unstable_by(start, &cmp);
    }
    let tail = &mut items[start..];
    if end < start + tail.len() {
        tail.select_nth_unstable_by(end - start, &cmp);
    }
    crate::operators::ordering::sort_row_indices(&mut tail[..end - start], drivers, cmp);
}

struct DirectMultiSortSpec {
    total_rows: usize,
    batch_size: usize,
    drivers: usize,
    start: usize,
    end: usize,
    input_bytes: usize,
}

fn try_sort_multi_batch_direct(
    batches: &[RowVector],
    schema: &Arc<Schema>,
    compiled: &SortPrograms,
    spec: DirectMultiSortSpec,
    reservation: &mut MemoryReservation,
) -> exn::Result<Option<Vec<RowVector>>, ExecError> {
    let DirectMultiSortSpec {
        total_rows,
        batch_size,
        drivers,
        start,
        end,
        input_bytes,
    } = spec;
    let sort_exprs = &compiled.exprs;
    if batches.len() <= 1
        || total_rows < 256
        || sort_exprs.is_empty()
        || sort_exprs
            .iter()
            .any(|s| count_fallible_ops(&s.expr, schema) > 0)
    {
        return Ok(None);
    }
    let mut seen = goose_ir::hash::TableSet::default();
    for b in batches {
        b.visit_allocations(|id, _| {
            seen.insert(id);
        });
    }
    let mut batch_offsets = Vec::with_capacity(batches.len() + 1);
    batch_offsets.push(0usize);
    let mut batch_selections = Vec::with_capacity(batches.len());
    let mut total_sel_bytes = 0usize;
    for b in batches {
        let active = b.active_rows();
        batch_offsets.push(batch_offsets.last().unwrap() + active);
        let sel = b.selection.as_ref().map(|s| {
            let idx = s.to_indices();
            total_sel_bytes = total_sel_bytes.saturating_add(idx.len() * size_of::<u32>());
            idx
        });
        batch_selections.push(sel);
    }
    let mut live = input_bytes.saturating_add(total_sel_bytes);
    if reservation.try_resize(live).is_err() {
        return Ok(None);
    }

    let bounded = reservation.pool().is_some_and(|p| p.is_bounded());
    let mut batch_keys: Vec<Vec<FlatVector>> = Vec::with_capacity(batches.len());
    for batch in batches {
        let mut keys = Vec::with_capacity(sort_exprs.len());
        for i in 0..sort_exprs.len() {
            let val = if bounded {
                let scope = reservation
                    .pool()
                    .and_then(MemoryPool::enter_eval_memory_scope);
                let v = match compiled.eval_one(i, batch, true) {
                    Ok(v) => v,
                    Err(err) if err.code == ErrorCode::MemoryLimitExceeded => return Ok(None),
                    Err(err) => return Err(err),
                };
                let mut tmp = goose_ir::hash::TableSet::default();
                let mut peak = live;
                v.visit_allocations(&mut |id, bytes| {
                    if !seen.contains(&id) && tmp.insert(id) {
                        peak = peak.saturating_add(bytes);
                    }
                });
                if reservation.absorb_eval_scope_resize(scope, peak).is_err() {
                    return Ok(None);
                }
                if reservation
                    .try_grow(crate::operators::window::flatten_workspace_bytes(&v))
                    .is_err()
                {
                    return Ok(None);
                }
                v
            } else {
                compiled.eval_one(i, batch, false)?
            };
            let flat = val.try_to_flat_shared().map_err(ExecError::from_vector)?;
            drop(val);
            flat.visit_allocations(&mut |id, bytes| {
                if seen.insert(id) {
                    live = live.saturating_add(bytes);
                }
            });
            if reservation.try_resize(live).is_err() {
                return Ok(None);
            }
            keys.push(flat);
        }
        batch_keys.push(keys);
    }

    let eff = MorselThreadPool::effective_workers(total_rows, 32, drivers);
    let tie_cmp = |a: u32, b: u32| {
        let (batch_a, la) = radix::locate_global_row(a, &batch_offsets, &batch_selections);
        let (batch_b, lb) = radix::locate_global_row(b, &batch_offsets, &batch_selections);
        for (i, spec) in sort_exprs.iter().enumerate() {
            let ord = merge::compare_flat_rows(
                &batch_keys[batch_a][i],
                la,
                &batch_keys[batch_b][i],
                lb,
                spec,
            );
            if !ord.is_eq() {
                return ord;
            }
        }
        Ordering::Equal
    };
    let selected = match radix::try_radix_sort_multi_batch(
        &radix::MultiBatchRadixKeys {
            batch_keys: &batch_keys,
            batch_selections: &batch_selections,
            batch_offsets: &batch_offsets,
            total_rows,
        },
        sort_exprs,
        radix::RadixSortRange {
            start,
            end,
            drivers: eff,
        },
        reservation,
        &tie_cmp,
    ) {
        Ok(Some(selected)) => selected,
        Ok(None) => return Ok(None),
        Err(err) if err.code == ErrorCode::MemoryLimitExceeded => return Ok(None),
        Err(err) => return Err(err),
    };
    drop(batch_keys);
    let output_rows = selected.len();
    let copied_bytes = batches
        .iter()
        .map(RowVector::decoded_bytes)
        .sum::<usize>()
        .max(total_rows.saturating_mul(schema.nominal_row_bytes()));
    let out_est = if total_rows == 0 {
        0
    } else {
        copied_bytes
            .saturating_mul(output_rows)
            .div_ceil(total_rows)
    };
    reservation.try_resize(
        input_bytes
            .saturating_add(out_est)
            .saturating_add(output_rows.saturating_mul(size_of::<u32>()))
            .saturating_add(total_sel_bytes),
    )?;
    let size = batch_size.max(1);
    let pool = MorselThreadPool::global();
    let num_chunks = output_rows.div_ceil(size);
    let out = pool
        .map(num_chunks, eff, |i| {
            let chunk = &selected[i * size..((i + 1) * size).min(output_rows)];
            gather_chunk_from_batches(batches, schema, &batch_offsets, &batch_selections, chunk)
        })
        .into_iter()
        .collect::<exn::Result<Vec<_>, _>>()?;
    Ok(Some(out))
}

fn sort_batches_parallel_with_reservation(
    batches: &[RowVector],
    schema: Arc<Schema>,
    compiled: &SortPrograms,
    batch_size: usize,
    drivers: usize,
    output: std::ops::Range<usize>,
    reservation: &mut MemoryReservation,
) -> exn::Result<Vec<RowVector>, ExecError> {
    let sort_exprs = &compiled.exprs;
    let total_rows: usize = batches.iter().map(|b| b.active_rows()).sum();
    // Row indices are u32. A larger run reports a memory miss before copying any
    // input, so an external sort writes it as smaller sorted runs instead.
    if total_rows > u32::MAX as usize {
        exn::bail!(ExecError::memory_limit_exceeded(format!(
            "Sort run of {total_rows} rows exceeds the u32 row index limit"
        )));
    }
    let end = output.end.min(total_rows);
    let start = output.start.min(end);
    if total_rows == 0 {
        return Ok(vec![]);
    }
    let input_bytes = estimate_batches_bytes(batches);
    if start < end
        && let Some(out) = try_sort_multi_batch_direct(
            batches,
            &schema,
            compiled,
            DirectMultiSortSpec {
                total_rows,
                batch_size,
                drivers,
                start,
                end,
                input_bytes,
            },
            reservation,
        )?
    {
        return Ok(out);
    }

    let copied_bytes = batches
        .iter()
        .map(RowVector::decoded_bytes)
        .sum::<usize>()
        .max(total_rows.saturating_mul(schema.nominal_row_bytes()));
    let workspace = total_rows.saturating_mul(sort_exprs.len().saturating_mul(8).saturating_add(8));
    // Input, concat output and workspace can all be live at the same time.
    reservation.try_resize(
        input_bytes
            .saturating_add(copied_bytes)
            .saturating_add(workspace),
    )?;
    let merged = concat_batches(schema, batches, drivers)?;
    let n = merged.num_rows;
    let merged_bytes = merged.approx_memory_bytes();
    reservation.try_resize(
        input_bytes
            .saturating_add(merged_bytes)
            .saturating_add(workspace),
    )?;
    if n == 0 {
        return Ok(vec![]);
    }

    u32::try_from(n).map_err(|_| ExecError::internal("Sort input exceeds vector row limit"))?;
    let pool = MorselThreadPool::global();
    let drivers = MorselThreadPool::effective_workers(n, 32, drivers);
    let live = input_bytes
        .saturating_add(merged_bytes)
        .saturating_add(n.saturating_mul(2 * std::mem::size_of::<u32>()));
    let keys = compiled.flat(
        &merged,
        drivers,
        reservation,
        live,
        input_allocations(&merged),
    )?;
    if start == end {
        return Ok(vec![]);
    }
    let key_order = comparator(&keys, sort_exprs);
    let cmp = |a: &u32, b: &u32| key_order(*a as usize, *b as usize).then_with(|| a.cmp(b));
    let mut indices;
    let selected = if let Some(sorted_indices) = radix::try_radix_sort_single_batch(
        &keys,
        sort_exprs,
        n,
        radix::RadixSortRange {
            start,
            end,
            drivers,
        },
        reservation,
        &|a, b| key_order(a as usize, b as usize),
    ) {
        indices = sorted_indices;
        &indices[..]
    } else {
        indices = (0..n as u32).collect::<Vec<_>>();
        sort_range(&mut indices, start, end, drivers, cmp);
        &indices[start..end]
    };
    drop(key_order);
    drop(keys);
    // The gathered results coexist with the source until the parallel gather completes.
    reservation.try_resize(
        input_bytes
            .saturating_add(merged_bytes.saturating_mul(2))
            .saturating_add(n.saturating_mul(2 * std::mem::size_of::<u32>())),
    )?;
    let size = batch_size.max(1);
    let output_rows = selected.len();
    let out = pool.map(output_rows.div_ceil(size), drivers, |i| {
        merged.take(&selected[i * size..((i + 1) * size).min(output_rows)])
    });
    Ok(out)
}

pub(crate) fn exprs_referenced_columns<'a>(
    exprs: impl IntoIterator<Item = &'a goose_ir::Expr>,
    schema: &Schema,
) -> Vec<bool> {
    let mut referenced = vec![false; schema.len()];
    let mut unresolved = false;
    for expr in exprs {
        expr.any_expr(&mut |node| {
            if let goose_ir::Expr::Column {
                id,
                qualifier,
                name,
                ..
            } = node
            {
                if let Some(slot) = schema.resolve_column(*id, qualifier.as_deref(), name) {
                    referenced[slot] = true;
                } else {
                    unresolved = true;
                }
            }
            false
        });
    }
    if unresolved {
        referenced.fill(true);
    }
    referenced
}

pub fn descriptor_bytes(ty: &goose_ir::DataType, len: usize) -> usize {
    match ty {
        DataType::Boolean => len.div_ceil(8),
        DataType::Int8 | DataType::UInt8 => len,
        DataType::Int16 | DataType::UInt16 => len.saturating_mul(2),
        DataType::Int32 | DataType::UInt32 | DataType::Float32 | DataType::Date32 => {
            len.saturating_mul(4)
        }
        DataType::Int64 | DataType::UInt64 | DataType::Float64 | DataType::TimestampMicros => {
            len.saturating_mul(8)
        }
        DataType::Decimal(..) => len.saturating_mul(16),
        DataType::Null | DataType::Utf8 | DataType::Binary => {
            len.saturating_mul(std::mem::size_of::<goose_vector::StringView>())
        }
        DataType::Variant => len.saturating_mul(std::mem::size_of::<goose_vector::VariantSlice>()),
        _ => len.saturating_mul(ty.nominal_byte_width()),
    }
}

fn take_shared_descriptor_bytes(values: &Vector, used_len: usize) -> usize {
    let desc = descriptor_bytes(&values.data_type(), used_len);
    let validity = if values.may_have_nulls() {
        used_len.div_ceil(8)
    } else {
        0
    };
    desc.saturating_add(validity)
}

/// Compact referenced dictionary columns down to active slice codes using shared variable-width
/// buffers (`take_shared`), metering both scratch and retained new allocations.
pub fn compact_dictionary_columns(
    batch: &RowVector,
    active: Option<&goose_vector::SelectivityVector>,
    referenced: &[bool],
    scratch: &mut MemoryReservation,
    seen: &mut goose_ir::hash::TableSet<usize>,
    mut added_ids: Option<&mut Vec<usize>>,
) -> exn::Result<RowVector, ExecError> {
    let mut changed = false;
    let mut columns = Vec::with_capacity(batch.columns.len());
    for (col_idx, col) in batch.columns.iter().enumerate() {
        if !referenced.get(col_idx).copied().unwrap_or(false) {
            columns.push(col.clone());
            continue;
        }
        if let Vector::Dictionary(dict) = col
            && dict.values.len() > 1
        {
            let col_base = scratch.bytes();
            let indices_bytes = batch.num_rows.saturating_mul(std::mem::size_of::<u32>());
            let used_bytes = batch
                .num_rows
                .min(dict.values.len())
                .saturating_mul(std::mem::size_of::<u32>());
            let dense = dict.values.len() <= batch.num_rows.saturating_mul(2);
            let remap_bytes = if dense {
                dict.values.len().saturating_mul(std::mem::size_of::<u32>())
            } else {
                batch.num_rows.saturating_mul(16)
            };
            let temp_bytes = remap_bytes
                .saturating_add(used_bytes)
                .saturating_add(indices_bytes);
            scratch.try_grow(temp_bytes)?;

            let mut used = Vec::new();
            let mut indices = Vec::with_capacity(batch.num_rows);
            if dense {
                let mut remap = vec![u32::MAX; dict.values.len()];
                for (row, &code) in dict.indices.as_slice().iter().enumerate() {
                    let inactive = active.is_some_and(|a| !a.is_selected(row))
                        || batch
                            .selection
                            .as_ref()
                            .is_some_and(|s| !s.is_selected(row))
                        || dict.nulls.as_ref().is_some_and(|n| !n.is_set(row));
                    if inactive {
                        indices.push(0);
                        continue;
                    }
                    let slot = code as usize;
                    let next = if remap[slot] == u32::MAX {
                        let id = used.len() as u32;
                        remap[slot] = id;
                        used.push(code);
                        id
                    } else {
                        remap[slot]
                    };
                    indices.push(next);
                }
            } else {
                let mut remap = std::collections::HashMap::with_capacity(batch.num_rows);
                for (row, &code) in dict.indices.as_slice().iter().enumerate() {
                    let inactive = active.is_some_and(|a| !a.is_selected(row))
                        || batch
                            .selection
                            .as_ref()
                            .is_some_and(|s| !s.is_selected(row))
                        || dict.nulls.as_ref().is_some_and(|n| !n.is_set(row));
                    if inactive {
                        indices.push(0);
                        continue;
                    }
                    let next = *remap.entry(code).or_insert_with(|| {
                        let id = used.len() as u32;
                        used.push(code);
                        id
                    });
                    indices.push(next);
                }
            }
            if used.len() < dict.values.len() {
                changed = true;
                if used.is_empty() {
                    drop(used);
                    drop(indices);
                    scratch.shrink(temp_bytes);
                    columns.push(Vector::new_constant(
                        ScalarValue::Null(dict.values.data_type()),
                        batch.num_rows,
                    ));
                } else {
                    let est_values =
                        take_shared_descriptor_bytes(&dict.values.to_vector(), used.len());
                    scratch.try_grow(est_values.saturating_add(indices_bytes))?;
                    let values = dict.values.to_vector().take_shared(&used).to_flat();
                    let compacted = Vector::Dictionary(goose_vector::DictionaryVector {
                        indices: goose_vector::AlignedBuffer::from_slice(&indices),
                        values: Arc::new(values),
                        nulls: dict.nulls.clone(),
                    });
                    drop(used);
                    drop(indices);
                    let mut retained = 0usize;
                    compacted.visit_allocations(&mut |id, bytes| {
                        if seen.insert(id) {
                            if let Some(out) = added_ids.as_deref_mut() {
                                out.push(id);
                            }
                            retained = retained.saturating_add(bytes);
                        }
                    });
                    scratch.try_resize(col_base.saturating_add(retained))?;
                    columns.push(compacted);
                }
                continue;
            }
            drop(used);
            drop(indices);
            scratch.shrink(temp_bytes);
        }
        columns.push(col.clone());
    }
    if !changed {
        return Ok(batch.clone());
    }
    Ok(RowVector {
        schema: Arc::clone(&batch.schema),
        columns,
        num_rows: batch.num_rows,
        selection: batch.selection.clone(),
    })
}

/// Counts distinct fallible operations in `expr` (capped at 2). Expressions with at most 1
/// fallible operation preserve exact row-order error semantics under left-to-right batch slicing.
#[stacksafe::stacksafe]
pub fn count_fallible_ops(expr: &goose_ir::Expr, schema: &Schema) -> usize {
    if goose_function::expr_is_infallible(expr, Some(schema)) {
        return 0;
    }
    let count = match expr {
        goose_ir::Expr::IsNull(expr)
        | goose_ir::Expr::IsNotNull(expr)
        | goose_ir::Expr::TryCast { expr, .. } => count_fallible_ops(expr, schema),
        goose_ir::Expr::Cast { expr, data_type } => {
            let inner = count_fallible_ops(expr, schema);
            let cast_total = expr
                .data_type(schema)
                .is_ok_and(|src| src.widens_to(data_type));
            inner.saturating_add(usize::from(!cast_total))
        }
        goose_ir::Expr::BinaryExpr {
            left, right, op, ..
        } => {
            let children =
                count_fallible_ops(left, schema).saturating_add(count_fallible_ops(right, schema));
            let same_type = left
                .data_type(schema)
                .ok()
                .zip(right.data_type(schema).ok())
                .is_some_and(|(l, r)| l == r);
            let op_infallible = same_type
                && matches!(
                    op,
                    goose_ir::BinaryOp::Eq
                        | goose_ir::BinaryOp::NotEq
                        | goose_ir::BinaryOp::Lt
                        | goose_ir::BinaryOp::LtEq
                        | goose_ir::BinaryOp::Gt
                        | goose_ir::BinaryOp::GtEq
                        | goose_ir::BinaryOp::IsDistinctFrom
                        | goose_ir::BinaryOp::IsNotDistinctFrom
                        | goose_ir::BinaryOp::And
                        | goose_ir::BinaryOp::Or
                );
            children.saturating_add(usize::from(!op_infallible))
        }
        goose_ir::Expr::UnaryExpr { op, expr, .. } => {
            let op_fallible = !matches!(op, goose_ir::UnaryOp::Not | goose_ir::UnaryOp::BitNot);
            count_fallible_ops(expr, schema).saturating_add(usize::from(op_fallible))
        }
        goose_ir::Expr::ScalarFunction { func, args, .. } => {
            let mut sum = 0usize;
            for arg in args {
                sum = sum.saturating_add(count_fallible_ops(arg, schema));
                if sum >= 2 {
                    return 2;
                }
            }
            let total_on_args = goose_function::scalar_is_total(*func)
                || (matches!(
                    func,
                    goose_ir::ScalarFunc::Length | goose_ir::ScalarFunc::OctetLength
                ) && args.len() == 1
                    && args[0].data_type(schema).is_ok_and(|dt| {
                        matches!(dt, goose_ir::DataType::Utf8 | goose_ir::DataType::Binary)
                    }));
            sum.saturating_add(usize::from(!total_on_args))
        }
        _ => 2,
    };
    count.min(2)
}

/// A compound key must run as one program over all buffered rows. Concatenate
/// only its inputs, keeping physical slots stable for the cached program. If
/// this cannot fit, propagate the admission failure without splitting guards
/// or changing the relative order of fallible operations.
pub(crate) fn merged_validation_input(
    batches: &[RowVector],
    key: &goose_ir::Expr,
    memory: &mut MemoryReservation,
    check: crate::spill_arbiter::CheckCancelled<'_>,
) -> exn::Result<Option<RowVector>, ExecError> {
    if batches.len() <= 1 || count_fallible_ops(key, &batches[0].schema) <= 1 {
        return Ok(None);
    }
    check()?;
    let schema = &batches[0].schema;
    let rows = batches.iter().map(RowVector::active_rows).sum::<usize>();
    if rows > u32::MAX as usize {
        exn::bail!(ExecError::memory_limit_exceeded(
            "Too many rows for compound key validation"
        ));
    }
    let referenced = exprs_referenced_columns(std::iter::once(key), schema);
    memory.try_grow(schema.len().saturating_mul(size_of::<Vector>()))?;
    let mut columns = Vec::with_capacity(schema.len());
    let mut seen = goose_ir::hash::TableSet::default();
    for (index, used) in referenced.into_iter().enumerate() {
        if !used {
            columns.push(Vector::new_null(
                schema.field(index).data_type.clone(),
                rows,
            ));
            continue;
        }
        let mut scratch = MemoryReservation::new(memory.pool().cloned(), "Validation inputs");
        scratch.try_grow(
            batches
                .len()
                .saturating_mul(size_of::<Vector>() + size_of::<&Vector>()),
        )?;
        let mut parts = Vec::with_capacity(batches.len());
        for batch in batches {
            check()?;
            let column = batch.column(index);
            column.visit_allocations(&mut |id, _| {
                seen.insert(id);
            });
            if let Some(mask) = &batch.selection {
                let bytes = mask.active_count().saturating_mul(size_of::<u32>());
                scratch.try_grow(bytes)?;
                let scope = scratch.pool().and_then(MemoryPool::enter_eval_memory_scope);
                let mut indices = Vec::with_capacity(mask.active_count());
                indices.extend(mask.iter_selected().map(|i| i as u32));
                let part = column
                    .gather_with_indices(&indices)
                    .map_err(ExecError::from_vector)?;
                drop(indices);
                scratch.absorb_eval_scope(scope, goose_vector::eval_memory::held_bytes())?;
                scratch.shrink(bytes);
                parts.push(part);
            } else {
                parts.push(column.clone());
            }
        }
        let mut retained = memory.bytes();
        memory.try_grow(crate::operators::window::concat_workspace_bytes(&parts))?;
        let refs = parts.iter().collect::<Vec<_>>();
        let column =
            Vector::concat(&parts[0].data_type(), &refs).map_err(ExecError::from_vector)?;
        // Retire concat scratch before the next column. The outer Vector
        // was prepaid above, and shared slabs still belong to the input.
        column.visit_allocations(&mut |id, bytes| {
            if seen.insert(id) {
                retained = retained.saturating_add(bytes);
            }
        });
        memory.try_resize(retained)?;
        columns.push(column);
    }
    RowVector::new_with_rows(schema.clone(), columns, rows)
        .map(Some)
        .map_err(ExecError::from_vector)
}

/// Validate a complete key across the buffered input before advancing to
/// the next key. Only expressions with one fallible operation can subdivide
/// a batch without changing which operation fails first.
pub(crate) fn validate_fallible_keys_in_order(
    compiled: &SortPrograms,
    batches: &[RowVector],
    validated_keys: &mut usize,
    pool: Option<&Arc<MemoryPool>>,
    referenced: &[bool],
    cancelled: Option<&std::sync::atomic::AtomicBool>,
    parent_cancelled: Option<&std::sync::atomic::AtomicBool>,
) -> exn::Result<(), ExecError> {
    let bounded = pool.is_some_and(|p| p.is_bounded());
    let mut scratch = MemoryReservation::new(pool.cloned(), "Sort key validation");
    while *validated_keys < compiled.exprs.len() {
        let index = *validated_keys;
        let key = &compiled.exprs[index].expr;
        let mut input = MemoryReservation::new(pool.cloned(), "Sort validation input");
        let merged = merged_validation_input(batches, key, &mut input, &|| {
            merge::check_sort_cancelled(cancelled, parent_cancelled)
        })?;
        for batch in merged.as_ref().map_or(batches, std::slice::from_ref) {
            merge::check_sort_cancelled(cancelled, parent_cancelled)?;
            let ops = count_fallible_ops(key, &batch.schema);
            if ops == 0 {
                continue;
            }
            let mut start = 0;
            let mut step = if bounded && ops == 1 {
                batch.num_rows.min(1024)
            } else {
                batch.num_rows
            };
            while start < batch.num_rows {
                merge::check_sort_cancelled(cancelled, parent_cancelled)?;
                let len = step.min(batch.num_rows - start);
                let mut attempt = || -> exn::Result<(), ExecError> {
                    let slice;
                    let current = if len == batch.num_rows {
                        batch
                    } else {
                        slice = crate::operators::window::slice_referenced_columns(
                            batch,
                            start,
                            len,
                            referenced,
                            &mut scratch,
                        )?;
                        &slice
                    };
                    let mut seen = input_allocations(current);
                    let compacted;
                    let eval_batch = if bounded {
                        compacted = compact_dictionary_columns(
                            current,
                            current.selection.as_ref(),
                            referenced,
                            &mut scratch,
                            &mut seen,
                            None,
                        )?;
                        &compacted
                    } else {
                        current
                    };
                    let scope = pool.and_then(MemoryPool::enter_eval_memory_scope);
                    let value = compiled.eval_one(index, eval_batch, bounded)?;
                    let mut extra = 0usize;
                    value.visit_allocations(&mut |id, bytes| {
                        if seen.insert(id) {
                            extra = extra.saturating_add(bytes);
                        }
                    });
                    scratch.absorb_eval_scope(scope, extra)
                };
                match attempt() {
                    Ok(()) => start += len,
                    Err(err)
                        if ops == 1 && len > 1 && err.code == ErrorCode::MemoryLimitExceeded =>
                    {
                        step = len / 2;
                    }
                    Err(err) => return Err(err),
                }
                scratch.clear();
            }
        }
        *validated_keys += 1;
    }
    Ok(())
}
