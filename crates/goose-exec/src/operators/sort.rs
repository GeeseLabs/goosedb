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
pub mod merge;
pub mod merge_ranges;
pub mod radix;
pub mod topn;

use std::cmp::Ordering;
use std::collections::BinaryHeap;
use std::sync::Arc;

pub(crate) use cutoff::SplitRank;
pub use cutoff::TopNCutoff;
use fastant::Instant;
use goose_ir::ErrorCode;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::SpillRuntime;
use goose_vector::Vector;
pub use merge::FinishSortParams;
pub use merge::LocalSortState;
pub use merge::SortOutput;
pub use merge::finish_sort_states;
pub(crate) use merge::finish_sort_states_for_output;
pub(crate) use merge::finish_sort_states_with_spill_output;

use super::ordering::comparator;
use super::ordering::concat_batches;
use super::ordering::sql_cmp_f32;
use super::ordering::sql_cmp_f64;
use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::memory_pool::estimate_batches_bytes;
use crate::metrics::TopNCounters;
use crate::operators::exchange::PreparedValue;
use crate::pool::MorselThreadPool;
use crate::spill_buffer::BatchStream;
use crate::spill_buffer::SpillableBatchBuffer;

#[inline]
pub fn compare_scalars_with_sort(a: &ScalarValue, b: &ScalarValue, s: &SortExpr) -> Ordering {
    match (a.is_null(), b.is_null()) {
        (true, true) => Ordering::Equal,
        (true, false) => {
            if s.nulls_first {
                Ordering::Less
            } else {
                Ordering::Greater
            }
        }
        (false, true) => {
            if s.nulls_first {
                Ordering::Greater
            } else {
                Ordering::Less
            }
        }
        (false, false) => {
            let base = match (a, b) {
                (ScalarValue::Float32(x), ScalarValue::Float32(y)) => sql_cmp_f32(*x, *y),
                (ScalarValue::Float64(x), ScalarValue::Float64(y)) => sql_cmp_f64(*x, *y),
                _ => a.sql_partial_cmp(b).unwrap_or_else(|| a.cmp(b)),
            };
            if s.asc { base } else { base.reverse() }
        }
    }
}

#[inline]
pub fn compare_vector_row_to_scalar(
    vec: &Vector,
    row: usize,
    other: &ScalarValue,
    s: &SortExpr,
) -> Ordering {
    match (vec.is_null(row), other.is_null()) {
        (true, true) => Ordering::Equal,
        (true, false) => {
            if s.nulls_first {
                Ordering::Less
            } else {
                Ordering::Greater
            }
        }
        (false, true) => {
            if s.nulls_first {
                Ordering::Greater
            } else {
                Ordering::Less
            }
        }
        (false, false) => {
            // Compare the stored value in place: a dictionary row resolves to its value, and
            // variable-width values are compared as borrowed bytes rather than copied.
            let base = match (vec.decoded_row(row), other) {
                (Some(goose_vector::DecodedRow::Constant(constant)), _) => {
                    return compare_scalars_with_sort(constant, other, s);
                }
                (
                    Some(goose_vector::DecodedRow::Flat(FlatVector::Int32 { values, .. }, row)),
                    ScalarValue::Int32(b),
                )
                | (
                    Some(goose_vector::DecodedRow::Flat(FlatVector::Date32 { values, .. }, row)),
                    ScalarValue::Date32(b),
                ) => values[row].cmp(b),
                (
                    Some(goose_vector::DecodedRow::Flat(FlatVector::Int64 { values, .. }, row)),
                    ScalarValue::Int64(b),
                )
                | (
                    Some(goose_vector::DecodedRow::Flat(
                        FlatVector::TimestampMicros { values, .. },
                        row,
                    )),
                    ScalarValue::TimestampMicros(b),
                ) => values[row].cmp(b),
                (
                    Some(goose_vector::DecodedRow::Flat(
                        FlatVector::Decimal128 { values, scale, .. },
                        row,
                    )),
                    ScalarValue::Decimal128(b, _, b_scale),
                ) => {
                    if *scale == *b_scale {
                        values[row].cmp(b)
                    } else {
                        goose_ir::decimal::compare(values[row], *scale, *b, *b_scale)
                    }
                }
                (
                    Some(goose_vector::DecodedRow::Flat(FlatVector::Float32 { values, .. }, row)),
                    ScalarValue::Float32(b),
                ) => sql_cmp_f32(values[row], *b),
                (
                    Some(goose_vector::DecodedRow::Flat(FlatVector::Float64 { values, .. }, row)),
                    ScalarValue::Float64(b),
                ) => sql_cmp_f64(values[row], *b),
                (
                    Some(goose_vector::DecodedRow::Flat(FlatVector::Boolean { values, .. }, row)),
                    ScalarValue::Boolean(b),
                ) => values.is_set(row).cmp(b),
                (
                    Some(goose_vector::DecodedRow::Flat(
                        FlatVector::Utf8 { views, buffers, .. },
                        row,
                    )),
                    ScalarValue::Utf8(b),
                ) => views[row].as_bytes(buffers).cmp(b.as_bytes()),
                (
                    Some(goose_vector::DecodedRow::Flat(
                        FlatVector::Binary { views, buffers, .. },
                        row,
                    )),
                    ScalarValue::Binary(b),
                ) => views[row].0.as_bytes(buffers).cmp(b.as_slice()),
                (
                    Some(goose_vector::DecodedRow::Flat(
                        FlatVector::Variant { slices, arena, .. },
                        row,
                    )),
                    ScalarValue::Variant(b),
                ) => slices[row].as_variant(arena.as_slice()).cmp(&b.as_ref()),
                _ => {
                    let a = vec.get_scalar(row);
                    return compare_scalars_with_sort(&a, other, s);
                }
            };
            if s.asc { base } else { base.reverse() }
        }
    }
}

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
                    peak.saturating_add(super::window::flatten_workspace_bytes(&val));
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

pub(super) fn gather_chunk_from_batches(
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
                len: n,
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
    super::ordering::sort_row_indices(&mut tail[..end - start], drivers, cmp);
}

#[expect(
    clippy::too_many_arguments,
    reason = "Direct multi-batch sort coordinates input batches, schema, programs, range, and memory reservation"
)]
fn try_sort_multi_batch_direct(
    batches: &[RowVector],
    schema: &Arc<Schema>,
    compiled: &SortPrograms,
    total_rows: usize,
    batch_size: usize,
    drivers: usize,
    start: usize,
    end: usize,
    input_bytes: usize,
    reservation: &mut MemoryReservation,
) -> exn::Result<Option<Vec<RowVector>>, ExecError> {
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
                    .try_grow(super::window::flatten_workspace_bytes(&v))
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
    let Some(selected) = radix::try_radix_sort_multi_batch(
        &batch_keys,
        &batch_selections,
        &batch_offsets,
        total_rows,
        sort_exprs,
        start,
        end,
        eff,
        reservation,
        &tie_cmp,
    ) else {
        return Ok(None);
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
            total_rows,
            batch_size,
            drivers,
            start,
            end,
            input_bytes,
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
        start,
        end,
        drivers,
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

#[derive(Clone)]
pub struct HeapItem {
    pub keys: Vec<ScalarValue>,
    pub row: Vec<ScalarValue>,
    sort_exprs: Arc<Vec<SortExpr>>,
    pub bytes: usize,
}

/// A candidate's slot in a heap's backing allocation, counted in its `bytes`.
pub const HEAP_SLOT: usize = std::mem::size_of::<HeapItem>();

/// Heap bytes `get_scalar(row)` allocates for a variable-width value, read from the vector
/// without copying the value.
fn value_heap_bytes(vector: &Vector, row: usize) -> usize {
    match vector.decoded_row(row) {
        Some(goose_vector::DecodedRow::Constant(constant)) => {
            scalar_slice_bytes(std::slice::from_ref(constant))
                .saturating_sub(std::mem::size_of::<ScalarValue>())
        }
        Some(goose_vector::DecodedRow::Flat(FlatVector::Utf8 { views, .. }, i)) => {
            views[i].len as usize
        }
        Some(goose_vector::DecodedRow::Flat(FlatVector::Binary { views, .. }, i)) => {
            views[i].0.len as usize
        }
        Some(goose_vector::DecodedRow::Flat(FlatVector::Variant { slices, .. }, i)) => {
            slices[i].len as usize
        }
        _ => 0,
    }
}

/// Marks a refused charge as one a smaller input slice may avoid.
fn note_key_oom<T>(
    result: exn::Result<T, ExecError>,
    key_oom: &mut bool,
) -> exn::Result<T, ExecError> {
    if let Err(err) = &result
        && err.code == ErrorCode::MemoryLimitExceeded
    {
        *key_oom = true;
    }
    result
}

/// Sorts candidates best first in place, checking `check` every 256 steps so a large fetch
/// stops promptly once the query is cancelled.
pub fn sort_candidates(
    heap: BinaryHeap<HeapItem>,
    check: &dyn Fn() -> exn::Result<(), ExecError>,
) -> exn::Result<Vec<HeapItem>, ExecError> {
    fn sift_down(items: &mut [HeapItem], mut root: usize) {
        loop {
            let mut child = 2 * root + 1;
            if child >= items.len() {
                return;
            }
            if child + 1 < items.len() && items[child] < items[child + 1] {
                child += 1;
            }
            if items[root] >= items[child] {
                return;
            }
            items.swap(root, child);
            root = child;
        }
    }
    check()?;
    let mut items = heap.into_vec();
    let len = items.len();
    for (step, root) in (0..len / 2).rev().enumerate() {
        if step % 256 == 255 {
            check()?;
        }
        sift_down(&mut items, root);
    }
    for (step, end) in (1..len).rev().enumerate() {
        if step % 256 == 255 {
            check()?;
        }
        items.swap(0, end);
        sift_down(&mut items[..end], 0);
    }
    Ok(items)
}

/// Heap candidates own both their output row and their ordering keys as scalar values.
pub fn heap_candidate_bytes(columns: usize, keys: usize) -> usize {
    std::mem::size_of::<HeapItem>().saturating_add(
        columns
            .saturating_add(keys)
            .saturating_mul(std::mem::size_of::<ScalarValue>()),
    )
}

pub fn scalar_slice_bytes(vals: &[ScalarValue]) -> usize {
    let base = vals
        .len()
        .saturating_mul(std::mem::size_of::<ScalarValue>());
    let heap = vals.iter().fold(0usize, |acc, v| match v {
        ScalarValue::Utf8(s) => acc.saturating_add(s.capacity()),
        ScalarValue::Variant(value) => acc.saturating_add(value.as_bytes().len()),
        ScalarValue::Binary(value) => acc.saturating_add(value.capacity()),
        _ => acc,
    });
    base.saturating_add(heap)
}

impl HeapItem {
    pub fn new(
        keys: Vec<ScalarValue>,
        row: Vec<ScalarValue>,
        sort_exprs: Arc<Vec<SortExpr>>,
    ) -> Self {
        let bytes = std::mem::size_of::<Self>()
            .saturating_add(scalar_slice_bytes(&keys))
            .saturating_add(scalar_slice_bytes(&row));
        Self {
            keys,
            row,
            sort_exprs,
            bytes,
        }
    }
}

impl PartialEq for HeapItem {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for HeapItem {}

impl PartialOrd for HeapItem {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// Max-heap ordering: largest (worst) element sits at root so we can evict in O(log K).
impl Ord for HeapItem {
    fn cmp(&self, other: &Self) -> Ordering {
        for (i, se) in self.sort_exprs.iter().enumerate() {
            let ord = compare_scalars_with_sort(&self.keys[i], &other.keys[i], se);
            if ord != Ordering::Equal {
                return ord;
            }
        }
        Ordering::Equal
    }
}

/// Per-driver bounded Top-K heap merged across drivers at the end of the pipeline.
pub struct LocalTopNState {
    compiled: Arc<SortPrograms>,
    fetch: usize,
    pub heap: BinaryHeap<HeapItem>,
    columnar: Option<topn::ColumnarTopN>,
    /// Every retained candidate's `bytes`, its heap slot included.
    pub reservation: MemoryReservation,
    /// The heap allocation's unused slots.
    pub slots: MemoryReservation,
    /// With a spill fallback, room to convert the largest candidate alone, so spilling
    /// the candidates can always proceed.
    headroom: MemoryReservation,
    fallback: Option<Box<LocalSortState>>,
    pub sorting: bool,
    cancelled: Option<Arc<std::sync::atomic::AtomicBool>>,
    cutoff: Option<Arc<TopNCutoff>>,
    /// The shared cutoff as of `cutoff_version`, cached to avoid locking per batch.
    pub global: Option<Arc<cutoff::PublishedCutoff>>,
    cutoff_version: u64,
    pub counters: TopNCounters,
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
    use goose_ir::DataType;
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
pub(super) fn merged_validation_input(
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
                    .gather_with_indices(&indices, &mut None)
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
        memory.try_grow(super::window::concat_workspace_bytes(&parts))?;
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
fn validate_fallible_keys_in_order(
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
                        slice = super::window::slice_referenced_columns(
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

impl LocalTopNState {
    #[cfg(feature = "test-utils")]
    pub fn new(fetch: usize, sort_exprs: Arc<Vec<SortExpr>>) -> Self {
        Self::new_inner(fetch, SortPrograms::new(sort_exprs), None, false)
    }

    pub fn new_with_pool(
        fetch: usize,
        compiled: Arc<SortPrograms>,
        memory_pool: Option<Arc<MemoryPool>>,
    ) -> Self {
        let use_columnar = fetch > 64
            && !compiled.exprs.is_empty()
            && memory_pool
                .as_ref()
                .is_none_or(|p| !p.is_bounded() || p.limit_bytes() >= 256 << 10);
        Self::new_inner(fetch, compiled, memory_pool, use_columnar)
    }

    /// Creates a `LocalTopNState` backed by the unboxed columnar candidate buffer regardless of
    /// `fetch` size.
    pub fn new_columnar_with_pool(
        fetch: usize,
        compiled: Arc<SortPrograms>,
        memory_pool: Option<Arc<MemoryPool>>,
    ) -> Self {
        let use_columnar = !compiled.exprs.is_empty();
        Self::new_inner(fetch, compiled, memory_pool, use_columnar)
    }

    fn new_inner(
        fetch: usize,
        compiled: Arc<SortPrograms>,
        memory_pool: Option<Arc<MemoryPool>>,
        use_columnar: bool,
    ) -> Self {
        Self {
            fetch,
            compiled,
            heap: BinaryHeap::new(),
            columnar: use_columnar.then(topn::ColumnarTopN::new),
            slots: MemoryReservation::new(memory_pool.clone(), "TopN heap slots"),
            headroom: MemoryReservation::new(memory_pool.clone(), "TopN spill headroom"),
            reservation: MemoryReservation::new(memory_pool, "TopNExec"),
            fallback: None,
            sorting: false,
            cancelled: None,
            cutoff: None,
            global: None,
            cutoff_version: 0,
            counters: TopNCounters::default(),
        }
    }

    pub fn with_cancellation(
        mut self,
        cancelled: Option<Arc<std::sync::atomic::AtomicBool>>,
    ) -> Self {
        self.cancelled = cancelled;
        self
    }

    pub fn with_fallback(mut self, sort: Option<LocalSortState>) -> Self {
        self.fallback = sort.map(Box::new);
        self
    }

    /// Share this driver's `fetch`-th primary key with the other drivers and scans of the
    /// same TopN, and skip rows that sort after theirs.
    pub fn with_cutoff(mut self, cutoff: Option<Arc<TopNCutoff>>) -> Self {
        self.cutoff = cutoff;
        self
    }

    fn refresh_global_cutoff(&mut self) {
        if let Some(cutoff) = &self.cutoff {
            let version = cutoff.version();
            if version != self.cutoff_version {
                self.cutoff_version = version;
                self.global = cutoff.current();
            }
        }
    }

    /// Ingestion is over: drop this driver's handles on the shared cutoff so the published
    /// value's charge is released before the final merge.
    fn release_cutoff(&mut self) {
        self.cutoff = None;
        self.global = None;
    }

    /// Grows the heap's allocation to hold `needed` candidates. The new allocation is
    /// charged before it exists, while the old one is still charged, since both are live
    /// while the heap moves.
    fn reserve_heap(&mut self, needed: usize) -> exn::Result<(), ExecError> {
        let capacity = self.heap.capacity();
        if needed <= capacity {
            return Ok(());
        }
        let target = needed.max(capacity.saturating_mul(2).min(self.fetch));
        self.slots.try_grow(target.saturating_mul(HEAP_SLOT))?;
        self.heap.reserve_exact(target - self.heap.len());
        self.slots
            .try_resize((self.heap.capacity() - self.heap.len()).saturating_mul(HEAP_SLOT))
    }

    /// Releases the charge of heap slots that candidates now occupy.
    fn release_used_slots(&mut self) {
        let free = (self.heap.capacity() - self.heap.len()).saturating_mul(HEAP_SLOT);
        self.slots.shrink(self.slots.bytes().saturating_sub(free));
    }

    /// Selects this slice's winners before copying any row. Rows that sort after the shared
    /// cutoff or the retained `fetch`-th row are rejected by their keys alone, compared in
    /// place. At most `fetch` survivors are selected, then copied into the heap while the
    /// rows they evict stay charged.
    ///
    /// Memory is charged before it is allocated: each key is evaluated under the pool's
    /// bounded evaluation scope, and its flattening workspace is charged before it is
    /// flattened; the candidate and eviction lists and any heap growth are charged before
    /// they grow; the fixed size of every entering row is charged before any is copied, and
    /// each row's variable-width bytes, read from the vectors without copying, before that
    /// row is copied. A refused charge leaves the heap and its reservations exactly as before
    /// the slice, so the caller can retry a smaller slice or spill.
    pub fn ingest_heap(
        &mut self,
        input: (&RowVector, usize, usize),
        preserve_dictionaries: bool,
        referenced: &[bool],
        evaluated_keys: &mut usize,
        key_oom: &mut bool,
    ) -> exn::Result<(), ExecError> {
        let mut scratch = MemoryReservation::new(self.reservation.pool().cloned(), "TopN keys");
        let (source, start, len) = input;
        let slice;
        let batch = if len == source.num_rows {
            source
        } else {
            slice = super::window::slice_referenced_columns(
                source,
                start,
                len,
                referenced,
                &mut scratch,
            )?;
            &slice
        };
        let mut seen = input_allocations(batch);
        let compacted;
        let eval_batch = if preserve_dictionaries {
            compacted = note_key_oom(
                compact_dictionary_columns(
                    batch,
                    batch.selection.as_ref(),
                    referenced,
                    &mut scratch,
                    &mut seen,
                    None,
                ),
                key_oom,
            )?;
            &compacted
        } else {
            batch
        };
        let exprs = Arc::clone(&self.compiled.exprs);
        let mut flat: Vec<FlatVector> = Vec::with_capacity(exprs.len());
        for index in 0..exprs.len() {
            let live = scratch.bytes();
            let eval_scope = scratch.pool().and_then(MemoryPool::enter_eval_memory_scope);
            let value = note_key_oom(
                self.compiled
                    .eval_one(index, eval_batch, preserve_dictionaries),
                key_oom,
            )?;
            *evaluated_keys = index + 1;
            let mut temporary = goose_ir::hash::TableSet::default();
            let mut peak = live;
            value.visit_allocations(&mut |id, bytes| {
                if !seen.contains(&id) && temporary.insert(id) {
                    peak = peak.saturating_add(bytes);
                }
            });
            note_key_oom(scratch.absorb_eval_scope_resize(eval_scope, peak), key_oom)?;
            // A constant flattens to one copy of its value plus a view per row.
            note_key_oom(
                scratch.try_grow(super::window::flatten_workspace_bytes(&value)),
                key_oom,
            )?;
            let key = value.try_to_flat_shared().map_err(ExecError::from_vector)?;
            drop(value);
            let mut retained = live;
            key.visit_allocations(&mut |id, bytes| {
                if seen.insert(id) {
                    retained = retained.saturating_add(bytes);
                }
            });
            note_key_oom(scratch.try_resize(retained), key_oom)?;
            flat.push(key);
        }

        let active = batch.active_rows();
        note_key_oom(
            scratch.try_grow(
                active
                    .saturating_mul(std::mem::size_of::<usize>())
                    .saturating_add(exprs.len().saturating_mul(std::mem::size_of::<Vector>())),
            ),
            key_oom,
        )?;
        let keys: Vec<Vector> = flat.iter().cloned().map(Vector::Flat).collect();
        self.refresh_global_cutoff();
        let global = self.global.as_deref().zip(exprs.first());
        let ties = exprs.len() > 1;
        let below = |row: usize, item: &HeapItem| {
            exprs
                .iter()
                .enumerate()
                .map(|(i, se)| compare_vector_row_to_scalar(&keys[i], row, &item.keys[i], se))
                .find(|order| !order.is_eq())
                .unwrap_or(Ordering::Equal)
                .is_lt()
        };

        let worst = (self.heap.len() == self.fetch)
            .then(|| self.heap.peek())
            .flatten();
        let mut candidates: Vec<usize> = Vec::with_capacity(active);
        // Every comparison made is counted, including a row tested against both thresholds.
        let mut comparisons = 0u64;
        let all = goose_vector::SelectivityVector::all(batch.num_rows);
        for row in batch.selection.as_ref().unwrap_or(&all).iter_selected() {
            if let Some((global, primary)) = global {
                comparisons += 1;
                let order = compare_vector_row_to_scalar(&keys[0], row, global.value(), primary);
                if order.is_gt() || (order.is_eq() && !ties) {
                    continue;
                }
            }
            if let Some(worst) = worst {
                comparisons += 1;
                if !below(row, worst) {
                    continue;
                }
            }
            candidates.push(row);
        }
        if !candidates.is_empty() {
            // Equal keys keep input order, so an earlier row wins a tie as it would row by
            // row.
            let order = comparator(&flat, &exprs);
            let calls = std::cell::Cell::new(0u64);
            let cmp = |a: &usize, b: &usize| {
                calls.set(calls.get() + 1);
                order(*a, *b).then_with(|| a.cmp(b))
            };
            if candidates.len() > self.fetch {
                candidates.select_nth_unstable_by(self.fetch - 1, cmp);
                candidates.truncate(self.fetch);
            }
            candidates.sort_unstable_by(cmp);
            comparisons += calls.get();
        }
        self.counters.comparisons = self.counters.comparisons.saturating_add(comparisons);

        // Candidates enter best first. Each one that finds the heap full replaces the
        // current root; an earlier candidate is never evicted by a later one.
        let room = self.fetch - self.heap.len();
        let mut entering = candidates.len().min(room);
        let contenders = candidates.len() - entering;
        let mut evicted: Vec<HeapItem> = Vec::new();
        if contenders > 0 {
            note_key_oom(
                scratch.try_grow(contenders.saturating_mul(HEAP_SLOT)),
                key_oom,
            )?;
            evicted.reserve_exact(contenders);
        }
        let mut entry_comparisons = 0u64;
        for &row in &candidates[entering..] {
            let Some(root) = self.heap.peek() else {
                break;
            };
            entry_comparisons += 1;
            if !below(row, root) {
                break;
            }
            evicted.push(self.heap.pop().expect("peeked TopN root"));
            entering += 1;
        }
        self.counters.comparisons = self.counters.comparisons.saturating_add(entry_comparisons);
        if entering == 0 {
            return Ok(());
        }

        let before = self.reservation.bytes();
        let headroom_before = self.headroom.bytes();
        let spills = self.fallback.is_some();
        let columns = source.schema.len();
        let fixed = heap_candidate_bytes(columns, exprs.len());
        let mut items: Vec<HeapItem> = Vec::new();
        let mut copies = 0u64;
        let charged = (|| -> exn::Result<(), ExecError> {
            scratch.try_grow(entering.saturating_mul(HEAP_SLOT))?;
            self.reserve_heap(self.heap.len() + entering)?;
            self.reservation.try_grow(entering.saturating_mul(fixed))?;
            items.reserve_exact(entering);
            for &row in &candidates[..entering] {
                let variable = keys
                    .iter()
                    .map(|key| value_heap_bytes(key, row))
                    .chain(
                        source
                            .columns
                            .iter()
                            .map(|column| value_heap_bytes(column, start + row)),
                    )
                    .fold(0usize, usize::saturating_add);
                self.reservation.try_grow(variable)?;
                if spills {
                    let room = topn_row_workspace(fixed.saturating_add(variable), columns);
                    if room > self.headroom.bytes() {
                        self.headroom.try_resize(room)?;
                    }
                }
                let item = HeapItem::new(
                    keys.iter().map(|key| key.get_scalar(row)).collect(),
                    source.get_row(start + row),
                    Arc::clone(&exprs),
                );
                copies += 1;
                // Charged sizes are exact for every supported type; cover any excess.
                let excess = item.bytes.saturating_sub(fixed.saturating_add(variable));
                let room = topn_row_workspace(item.bytes, columns);
                items.push(item);
                self.reservation.try_grow(excess)?;
                if spills && room > self.headroom.bytes() {
                    self.headroom.try_resize(room)?;
                }
            }
            Ok(())
        })();
        // Copies made before a refusal still happened.
        self.counters.payload_copies = self.counters.payload_copies.saturating_add(copies);
        if let Err(error) = charged {
            drop(items);
            let grown = self.reservation.bytes().saturating_sub(before);
            self.reservation.shrink(grown);
            let grown = self.headroom.bytes().saturating_sub(headroom_before);
            self.headroom.shrink(grown);
            self.heap.extend(evicted);
            self.release_used_slots();
            // A smaller slice needs less of every charge but the heap's own.
            if error.code == ErrorCode::MemoryLimitExceeded && scratch.bytes() > 0 {
                *key_oom = true;
            }
            return Err(error);
        }
        let removed: usize = evicted.iter().map(|item| item.bytes).sum();
        self.counters.replacements = self
            .counters
            .replacements
            .saturating_add(evicted.len() as u64);
        self.heap.extend(items);
        drop(evicted);
        self.reservation.shrink(removed);
        self.release_used_slots();
        if self.heap.len() == self.fetch
            && let (Some(cutoff), Some(primary)) = (
                &self.cutoff,
                self.heap.peek().and_then(|root| root.keys.first()),
            )
        {
            cutoff.publish(primary);
        }
        Ok(())
    }

    pub fn ingest(&mut self, batch: &RowVector) -> exn::Result<(), ExecError> {
        self.ingest_with(batch, None, None)
    }

    pub(crate) fn ingest_with(
        &mut self,
        batch: &RowVector,
        cancelled: Option<&std::sync::atomic::AtomicBool>,
        parent_cancelled: Option<&std::sync::atomic::AtomicBool>,
    ) -> exn::Result<(), ExecError> {
        if self.fetch == 0 || batch.active_rows() == 0 {
            return Ok(());
        }
        let start = Instant::now();
        let result = self.ingest_timed(batch, cancelled, parent_cancelled);
        self.counters.ingest_ns = self
            .counters
            .ingest_ns
            .saturating_add(start.elapsed().as_nanos() as u64);
        result
    }

    /// Moves every candidate to the spill fallback, which takes the rest of the input.
    fn switch_to_sort(
        &mut self,
        schema: &Arc<Schema>,
        cancelled: Option<&std::sync::atomic::AtomicBool>,
        parent_cancelled: Option<&std::sync::atomic::AtomicBool>,
    ) -> exn::Result<(), ExecError> {
        let sort = self.fallback.as_mut().expect("spill fallback");
        if let Some(columnar) = &mut self.columnar {
            columnar.drain_to_sort(sort, &mut self.reservation, cancelled, parent_cancelled)?;
            self.headroom.clear();
            self.slots.clear();
            self.sorting = true;
            return Ok(());
        }
        let candidates = sort_candidates(std::mem::take(&mut self.heap), &|| {
            merge::check_sort_cancelled(cancelled, parent_cancelled)
        })?;
        let headroom = std::mem::replace(
            &mut self.headroom,
            MemoryReservation::new(self.reservation.pool().cloned(), "TopN spill headroom"),
        );
        spill_topn_candidates(
            sort,
            schema,
            candidates,
            &mut self.reservation,
            headroom,
            cancelled,
            parent_cancelled,
        )?;
        self.slots.clear();
        self.sorting = true;
        Ok(())
    }

    fn ingest_timed(
        &mut self,
        batch: &RowVector,
        cancelled: Option<&std::sync::atomic::AtomicBool>,
        parent_cancelled: Option<&std::sync::atomic::AtomicBool>,
    ) -> exn::Result<(), ExecError> {
        let self_cancelled = self.cancelled.clone();
        let eff_cancelled = cancelled.or(self_cancelled.as_deref());
        merge::check_sort_cancelled(eff_cancelled, parent_cancelled)?;
        if self.sorting {
            return self
                .fallback
                .as_mut()
                .expect("TopN switched to Sort")
                .ingest_unmetered_with(batch.clone(), eff_cancelled, parent_cancelled);
        }

        let fallible_ops: Vec<usize> = self
            .compiled
            .exprs
            .iter()
            .map(|s| count_fallible_ops(&s.expr, &batch.schema))
            .collect();
        let compact;
        let batch = if batch.selection.is_some() && fallible_ops.iter().any(|&c| c > 0) {
            compact = batch.compact();
            &compact
        } else {
            batch
        };
        let referenced =
            exprs_referenced_columns(self.compiled.exprs.iter().map(|s| &s.expr), &batch.schema);
        let bounded = self.reservation.pool().is_some_and(|p| p.is_bounded());
        let mut slice_safe = fallible_ops.iter().sum::<usize>() <= 1;
        let mut start = 0;
        let mut step = batch.num_rows;
        while start < batch.num_rows {
            merge::check_sort_cancelled(eff_cancelled, parent_cancelled)?;
            let len = step.min(batch.num_rows - start);
            let is_full = start == 0 && len == batch.num_rows;
            let mut evaluated_keys = 0;
            let mut key_oom = false;
            // A refused slice leaves the heap as it was, so the fallback resumes at `start`.
            let slice_result = if self.columnar.is_some() {
                self.refresh_global_cutoff();
                let global = self.global.clone();
                let cutoff_out = self.cutoff.clone();
                let compiled = Arc::clone(&self.compiled);
                let fetch = self.fetch;
                let columnar = self.columnar.as_mut().expect("checked columnar");
                columnar.ingest_slice(
                    (batch, start, len),
                    fetch,
                    &compiled,
                    bounded || !is_full,
                    &referenced,
                    &mut self.reservation,
                    global.as_deref(),
                    cutoff_out.as_ref(),
                    &mut self.counters,
                    &mut evaluated_keys,
                    &mut key_oom,
                )
            } else {
                self.ingest_heap(
                    (batch, start, len),
                    bounded || !is_full,
                    &referenced,
                    &mut evaluated_keys,
                    &mut key_oom,
                )
            };
            match slice_result {
                Ok(()) => {
                    start += len;
                    step = len;
                }
                Err(error)
                    if error.code == ErrorCode::MemoryLimitExceeded && key_oom && len > 1 =>
                {
                    if !slice_safe && is_full {
                        let remaining_ops: usize = fallible_ops[evaluated_keys..].iter().sum();
                        if remaining_ops <= 1 {
                            slice_safe = true;
                        } else {
                            let mut validated = evaluated_keys;
                            match validate_fallible_keys_in_order(
                                &self.compiled,
                                std::slice::from_ref(batch),
                                &mut validated,
                                self.reservation.pool(),
                                &referenced,
                                eff_cancelled,
                                parent_cancelled,
                            ) {
                                Ok(()) => slice_safe = true,
                                Err(err) if err.code != ErrorCode::MemoryLimitExceeded => {
                                    return Err(err);
                                }
                                Err(_) => {}
                            }
                        }
                    }
                    if slice_safe {
                        step = (len / 2).max(1);
                    } else if self.fallback.is_some() {
                        self.switch_to_sort(&batch.schema, eff_cancelled, parent_cancelled)?;
                        return ingest_fallback_suffix(
                            self.fallback.as_mut().expect("spill fallback"),
                            batch,
                            start,
                            self.reservation.pool(),
                            eff_cancelled,
                            parent_cancelled,
                        );
                    } else {
                        return Err(error);
                    }
                }
                Err(error)
                    if error.code == ErrorCode::MemoryLimitExceeded && self.fallback.is_some() =>
                {
                    self.switch_to_sort(&batch.schema, eff_cancelled, parent_cancelled)?;
                    return ingest_fallback_suffix(
                        self.fallback.as_mut().expect("spill fallback"),
                        batch,
                        start,
                        self.reservation.pool(),
                        eff_cancelled,
                        parent_cancelled,
                    );
                }
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }
}

/// Builds a batch from candidates' output rows, moving each value out of its candidate
/// rather than copying it.
fn topn_batch(items: &mut [HeapItem], schema: &Arc<Schema>) -> exn::Result<RowVector, ExecError> {
    let mut cols = Vec::with_capacity(schema.len());
    for (index, field) in schema.fields.iter().enumerate() {
        let scalars: Vec<ScalarValue> = items
            .iter_mut()
            .map(|item| {
                std::mem::replace(
                    &mut item.row[index],
                    ScalarValue::Null(field.data_type.clone()),
                )
            })
            .collect();
        let column =
            Vector::from_scalars(&field.data_type, &scalars).map_err(ExecError::from_vector)?;
        cols.push(column);
    }
    RowVector::new_with_rows(Arc::clone(schema), cols, items.len()).map_err(ExecError::from_vector)
}

/// Memory converting `items` to a batch needs beyond the candidates themselves: their
/// slots in the chunk being converted, one column's scalar list, and the output vectors,
/// which hold no more than the candidates' own bytes plus each column's handles.
pub fn topn_batch_workspace(items: &[HeapItem]) -> usize {
    let columns = items.first().map_or(0, |item| item.row.len());
    items
        .iter()
        .map(|item| item.bytes)
        .fold(0usize, usize::saturating_add)
        .saturating_add(
            items
                .len()
                .saturating_mul(HEAP_SLOT + std::mem::size_of::<ScalarValue>()),
        )
        .saturating_add(columns.saturating_mul(TOPN_COLUMN_HANDLE))
}

/// A converted column's handles: its vector and the shared pointer holding it.
const TOPN_COLUMN_HANDLE: usize = std::mem::size_of::<Vector>() + 4 * std::mem::size_of::<usize>();

/// The conversion workspace of a one-row chunk of a candidate of `bytes` over `columns`.
fn topn_row_workspace(bytes: usize, columns: usize) -> usize {
    bytes
        .saturating_add(HEAP_SLOT + std::mem::size_of::<ScalarValue>())
        .saturating_add(columns.saturating_mul(TOPN_COLUMN_HANDLE))
}

fn ingest_fallback_suffix(
    sort: &mut LocalSortState,
    batch: &RowVector,
    resume: usize,
    pool: Option<&Arc<MemoryPool>>,
    cancelled: Option<&std::sync::atomic::AtomicBool>,
    parent_cancelled: Option<&std::sync::atomic::AtomicBool>,
) -> exn::Result<(), ExecError> {
    if resume >= batch.num_rows {
        return Ok(());
    }
    if resume == 0 {
        return sort.ingest_unmetered_with(batch.clone(), cancelled, parent_cancelled);
    }
    // `resume > 0` only happens after every key on the full batch has already
    // been validated (or `slice_safe` is true), so chunking the remaining suffix
    // preserves error precedence while bounding the broadcast zero-index buffer.
    let budget_rows = pool
        .map(|p| (p.limit_bytes() / 8 / size_of::<u32>()).max(1))
        .unwrap_or(usize::MAX);
    let max_chunk = sort.spill_batch_size().max(1).min(budget_rows);
    let mut pos = resume;
    let mut chunk = max_chunk;
    while pos < batch.num_rows {
        merge::check_sort_cancelled(cancelled, parent_cancelled)?;
        let len = chunk.min(batch.num_rows - pos);
        let (slice, _charge) = match spill_slice(batch, pos, len, pool) {
            Ok(sliced) => sliced,
            Err(err) if err.code == ErrorCode::MemoryLimitExceeded && len > 1 => {
                chunk = len.div_ceil(2);
                continue;
            }
            Err(err) => return Err(err),
        };
        sort.ingest_unmetered_with(slice, cancelled, parent_cancelled)?;
        pos += len;
        chunk = len.saturating_mul(2).min(max_chunk);
    }
    Ok(())
}

/// Writes candidates, sorted best first, as one ordered spill run. Each chunk's conversion
/// workspace is charged before the chunk is converted, halving the chunk while the charge
/// is refused, and the candidates' own bytes are released once their chunk is converted.
/// `reservation` holds every candidate's `bytes`; their slots in `sorted` stay charged until
/// the whole run is written, since that allocation lives until then. `headroom`, held for
/// the largest candidate's one-row conversion while the candidates were collected, is kept
/// as the workspace's floor, so the run can always proceed a row at a time.
fn spill_topn_candidates(
    sort: &mut LocalSortState,
    schema: &Arc<Schema>,
    sorted: Vec<HeapItem>,
    reservation: &mut MemoryReservation,
    headroom: MemoryReservation,
    cancelled: Option<&std::sync::atomic::AtomicBool>,
    parent_cancelled: Option<&std::sync::atomic::AtomicBool>,
) -> exn::Result<(), ExecError> {
    let mut workspace = headroom;
    let floor = workspace.bytes();
    let max_rows = sort.spill_batch_size().max(1);
    let mut items = sorted.into_iter();
    let batches = std::iter::from_fn(|| {
        // The previous batch has been written and dropped by now.
        let remaining = items.as_mut_slice();
        if remaining.is_empty() {
            return None;
        }
        let mut rows = max_rows.min(remaining.len());
        loop {
            let need = topn_batch_workspace(&remaining[..rows]).max(floor);
            match workspace.try_resize(need) {
                Ok(()) => break,
                Err(err) if err.code == ErrorCode::MemoryLimitExceeded && rows > 1 => {
                    rows /= 2;
                }
                Err(err) => return Some(Err(err)),
            }
        }
        let batch = topn_batch(&mut remaining[..rows], schema);
        let converted = remaining[..rows]
            .iter()
            .map(|item| item.bytes - HEAP_SLOT)
            .fold(0usize, usize::saturating_add);
        items.by_ref().take(rows).for_each(drop);
        reservation.shrink(converted);
        Some(batch)
    });
    sort.spill_ordered_batches(batches, cancelled, parent_cancelled)?;
    reservation.clear();
    Ok(())
}

fn topn_sort_fallback(
    params: &FinishSortParams<'_>,
    runtime: Arc<dyn SpillRuntime>,
    compiled: Arc<SortPrograms>,
) -> LocalSortState {
    LocalSortState::with_programs(
        params.schema.clone(),
        compiled,
        params.batch_size,
        params.memory_pool.clone(),
        Some(runtime),
        params.metrics.clone(),
    )
}

/// The merged candidates, or sorts that finish a merge that spilled.
pub(super) enum MergedTopN {
    Done(BatchStream),
    Spilled(Vec<LocalSortState>),
}

/// Merges the driver candidates and records the TopN work counters on `params.metrics`.
///
/// Driver ingestion and the merge, up to any spilled sort that finishes it, are this
/// operator's wall time, and the merge is measured once for both. A spilled merge adds the
/// time of the sort that finishes it.
pub fn merge_topn_states(
    mut states: Vec<LocalTopNState>,
    params: FinishSortParams<'_>,
) -> exn::Result<BatchStream, ExecError> {
    let start = crate::engine::ProfileStart::now();
    let metrics = Arc::clone(params.metrics);
    let mut counters = TopNCounters::default();
    for state in &mut states {
        counters.merge(&state.counters);
        state.release_cutoff();
    }
    let merged = merge_topn_candidates(states, &params, &mut counters);
    counters.merge_ns = start.elapsed_ns();
    metrics.add_wall_ns(counters.ingest_ns.saturating_add(counters.merge_ns));
    metrics.record_topn(&counters);
    match merged? {
        MergedTopN::Done(stream) => Ok(stream),
        MergedTopN::Spilled(sorts) => finish_sort_states(sorts, params),
    }
}

fn spill_topn_states(
    states: Vec<LocalTopNState>,
    params: &FinishSortParams<'_>,
    runtime: Option<&Arc<dyn SpillRuntime>>,
    compiled: &Arc<SortPrograms>,
    check: &impl Fn() -> exn::Result<(), ExecError>,
) -> exn::Result<MergedTopN, ExecError> {
    let mut sort_states = Vec::with_capacity(states.len());
    for state in states {
        let LocalTopNState {
            heap,
            mut columnar,
            fallback,
            mut reservation,
            mut slots,
            headroom,
            ..
        } = state;
        let mut sort = match fallback {
            Some(sort) => *sort,
            None => {
                let runtime = runtime.expect("spilling TopN states requires a spill runtime");
                topn_sort_fallback(params, Arc::clone(runtime), Arc::clone(compiled))
            }
        };
        if let Some(col) = &mut columnar {
            col.drain_to_sort(
                &mut sort,
                &mut reservation,
                params.cancelled,
                params.parent_cancelled,
            )?;
            drop(headroom);
        } else {
            spill_topn_candidates(
                &mut sort,
                &params.schema,
                sort_candidates(heap, check)?,
                &mut reservation,
                headroom,
                params.cancelled,
                params.parent_cancelled,
            )?;
        }
        slots.clear();
        sort_states.push(sort);
    }
    Ok(MergedTopN::Spilled(sort_states))
}

fn merge_topn_candidates(
    states: Vec<LocalTopNState>,
    params: &FinishSortParams<'_>,
    counters: &mut TopNCounters,
) -> exn::Result<MergedTopN, ExecError> {
    let fetch = params.fetch.expect("TopN always has a fetch bound");
    if fetch == 0 || states.is_empty() {
        return Ok(MergedTopN::Done(BatchStream::default()));
    }
    let check = || merge::check_sort_cancelled(params.cancelled, params.parent_cancelled);
    let compiled = states[0].compiled.clone();
    if states.iter().any(|state| state.sorting) {
        return spill_topn_states(
            states,
            params,
            params.spill_runtime.as_ref(),
            &compiled,
            &check,
        );
    }

    if states.iter().all(|state| state.columnar.is_some()) {
        let mut charge = MemoryReservation::new(params.memory_pool.clone(), "TopNMerge");
        let mut chunks = Vec::new();
        for mut state in states {
            let bytes = state.reservation.bytes();
            charge.take_charge(&mut state.reservation, bytes)?;
            if let Some(col) = &mut state.columnar
                && !col.is_empty()
            {
                chunks.extend(col.take_chunks());
            }
        }
        return topn::merge_columnar_chunks(chunks, charge, compiled, params, counters, &check);
    }

    // Release empty driver states before charging merge memory so their free heap slots
    // and headroom cannot crowd out a tight query memory pool.
    let mut non_empty: Vec<LocalTopNState> = states
        .into_iter()
        .filter(|state| !state.heap.is_empty())
        .collect();
    if non_empty.is_empty() {
        return Ok(MergedTopN::Done(BatchStream::default()));
    }

    let (combined, mut charge, headroom) = if non_empty.len() == 1 {
        // Single non-empty driver heap: reuse its backing allocation in place instead of
        // allocating a duplicate `capacity * HEAP_SLOT` merge heap.
        check()?;
        let LocalTopNState {
            heap,
            mut reservation,
            mut slots,
            headroom,
            ..
        } = non_empty.pop().expect("single non-empty driver state");
        let mut charge = MemoryReservation::new(params.memory_pool.clone(), "TopNMerge");
        let res_bytes = reservation.bytes();
        let slot_bytes = slots.bytes();
        charge.take_charge(&mut reservation, res_bytes)?;
        charge.take_charge(&mut slots, slot_bytes)?;
        (heap, charge, headroom)
    } else {
        // `charge` holds the merged heap's whole allocation, charged before it exists, plus
        // each merged candidate's bytes apart from its slot.
        let capacity = non_empty
            .iter()
            .map(|state| state.heap.len())
            .fold(0usize, usize::saturating_add)
            .min(fetch);
        let mut charge = MemoryReservation::new(params.memory_pool.clone(), "TopNMerge");
        if let Err(error) = charge.try_grow(capacity.saturating_mul(HEAP_SLOT)) {
            if error.code == ErrorCode::MemoryLimitExceeded
                && let Some(runtime) = params.spill_runtime.as_ref()
            {
                drop(charge);
                return spill_topn_states(non_empty, params, Some(runtime), &compiled, &check);
            }
            return Err(error);
        }
        let mut combined: BinaryHeap<HeapItem> = BinaryHeap::with_capacity(capacity);
        let mut steps = 0usize;
        // The largest driver headroom covers converting any one candidate.
        let mut headroom =
            MemoryReservation::new(params.memory_pool.clone(), "TopN spill headroom");
        for state in non_empty {
            // A driver heap's allocation lives until all its candidates have moved out, so each
            // candidate's slot there stays charged to `reservation` and the free ones to `_slots`.
            let LocalTopNState {
                heap,
                mut reservation,
                slots: _slots,
                headroom: driver_headroom,
                ..
            } = state;
            if driver_headroom.bytes() > headroom.bytes() {
                headroom = driver_headroom;
            }
            for item in heap {
                steps += 1;
                if steps.is_multiple_of(256) {
                    check()?;
                }
                let payload = item.bytes - HEAP_SLOT;
                if combined.len() == fetch {
                    let worst = combined.peek().expect("full TopN heap");
                    counters.comparisons = counters.comparisons.saturating_add(1);
                    if !item.cmp(worst).is_lt() {
                        reservation.shrink(payload);
                        continue;
                    }
                    counters.replacements = counters.replacements.saturating_add(1);
                    let worst = combined.pop().expect("full TopN heap");
                    charge.shrink(worst.bytes - HEAP_SLOT);
                }
                charge.take_charge(&mut reservation, payload)?;
                combined.push(item);
            }
        }
        (combined, charge, headroom)
    };

    let sorted = sort_candidates(combined, &check)?;
    let chunk_rows = params.batch_size.max(1);
    let skip = params.skip.min(sorted.len());
    let workspace = sorted[skip..]
        .chunks(chunk_rows)
        .map(topn_batch_workspace)
        .max()
        .unwrap_or_default();
    let mut workspace_reservation = headroom;
    let floor = workspace_reservation.bytes();
    if let Err(error) = workspace_reservation.try_resize(workspace.max(floor)) {
        if error.code != ErrorCode::MemoryLimitExceeded {
            return Err(error);
        }
        let Some(runtime) = params.spill_runtime.clone() else {
            return Err(error);
        };
        let mut sort = topn_sort_fallback(params, runtime, compiled);
        spill_topn_candidates(
            &mut sort,
            &params.schema,
            sorted,
            &mut charge,
            workspace_reservation,
            params.cancelled,
            params.parent_cancelled,
        )?;
        return Ok(MergedTopN::Spilled(vec![sort]));
    }

    let mut out = SpillableBatchBuffer::new(
        params.memory_pool.clone(),
        params.spill_runtime.clone(),
        params.metrics.clone(),
        "TopNOutput",
    );
    let mut items = sorted.into_iter();
    let skipped_bytes = items
        .by_ref()
        .take(skip)
        .map(|item| item.bytes - HEAP_SLOT)
        .fold(0usize, usize::saturating_add);
    charge.shrink(skipped_bytes);
    let mut batch = Vec::with_capacity(chunk_rows.min(fetch));
    loop {
        check()?;
        batch.extend(items.by_ref().take(chunk_rows));
        if batch.is_empty() {
            break;
        }
        let values = topn_batch(&mut batch, &params.schema)?;
        if crate::flow::is_active() {
            params
                .metrics
                .add_output_bytes(values.decoded_bytes() as u64);
        }
        let released = batch
            .iter()
            .map(|item| item.bytes - HEAP_SLOT)
            .fold(0usize, usize::saturating_add);
        batch.clear();
        charge.shrink(released);
        out.push(values)?;
    }
    let out = out.finish()?;
    params.metrics.add_rows_out(out.num_rows() as u64);
    params.metrics.add_batches_out(out.num_batches() as u64);
    Ok(MergedTopN::Done(out))
}

pub fn split_row_vector(batch: RowVector, batch_size: usize) -> Vec<RowVector> {
    let b_size = batch_size.max(1);
    if batch.num_rows == 0 {
        return vec![];
    }
    if batch.num_rows <= b_size {
        return vec![batch];
    }
    let mut out = Vec::new();
    let mut offset = 0usize;
    while offset < batch.num_rows {
        let len = (batch.num_rows - offset).min(b_size);
        out.push(batch.slice(offset, len));
        offset += len;
    }
    out
}
