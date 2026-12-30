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

//! Streaming slab deflation and pressure-driven batch coalescing for bounded result collection.

use std::mem::size_of;
use std::sync::Arc;

use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_vector::MutableBuffer;
use goose_vector::RowVector;
use goose_vector::Vector;
use goose_vector::vector::FlatVector;
use goose_vector::vector::StringView;
use goose_vector::vector::VariantSlice;

use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::memory_pool::spill_buffer::BatchStream;
use crate::memory_pool::spill_buffer::BufferedBatch;
use crate::memory_pool::spill_buffer::CheckCancelled;
use crate::memory_pool::spill_buffer::DEFAULT_COALESCE_MAX_BYTES;
use crate::memory_pool::spill_buffer::batch_private_bytes;
use crate::memory_pool::spill_buffer::charge_owned_batch_exclusive;
use crate::memory_pool::spill_buffer::reservation_matches_pool;

const DEFAULT_TARGET_ROWS: usize = 4_096;
const MIN_TARGET_ROWS: usize = 512;
const DEFLATE_MIN_SAVINGS_BYTES: usize = 16 * 1024;
const PRESSURE_HEADROOM_MAX_BYTES: usize = 512 * 1024;

type ChargedRowBatch = (RowVector, MemoryReservation);
type SplitOutcome = Result<(ChargedRowBatch, ChargedRowBatch), ChargedRowBatch>;

enum DeflateStatus {
    TightOrDeflated,
    InsufficientHeadroom,
}

#[inline]
fn pool_under_collect_pressure(pool: &MemoryPool) -> bool {
    let threshold = (pool.limit_bytes() / 2).min(PRESSURE_HEADROOM_MAX_BYTES);
    pool.available_bytes() < threshold
}

fn estimate_detached_col_bytes(
    dt: &DataType,
    decoded_data_bytes: usize,
    rows: usize,
    has_nulls: bool,
) -> usize {
    if rows == 0 {
        return 0;
    }
    let null_bytes = if has_nulls {
        FlatVector::values_buffer_bytes(&DataType::Boolean, rows)
    } else {
        0
    };
    let values_bytes = FlatVector::values_buffer_bytes(dt, rows);
    let ool_bytes = match dt {
        DataType::Utf8 | DataType::Binary => {
            decoded_data_bytes.saturating_sub(rows.saturating_mul(size_of::<StringView>()))
        }
        DataType::Variant => MutableBuffer::<u8>::allocation_bytes_for_capacity(
            decoded_data_bytes.saturating_sub(rows.saturating_mul(size_of::<VariantSlice>())),
        ),
        _ => 0,
    };
    null_bytes
        .saturating_add(values_bytes)
        .saturating_add(ool_bytes)
}

fn estimate_detached_batch_bytes(batch: &RowVector) -> usize {
    let rows = batch.active_rows();
    let base = batch_private_bytes(batch);
    if rows == 0 {
        return base;
    }
    let sel = batch.selection.as_ref();
    batch.columns.iter().fold(base, |sum, col| {
        if matches!(col, Vector::Constant(_)) {
            return sum;
        }
        let has_nulls = col.may_have_nulls();
        let decoded = col
            .decoded_bytes_for(0..batch.num_rows, sel, rows)
            .saturating_sub(if has_nulls { rows.div_ceil(8) } else { 0 });
        sum.saturating_add(estimate_detached_col_bytes(
            &col.data_type(),
            decoded,
            rows,
            has_nulls,
        ))
    })
}

fn estimate_detached_merged_bytes(batches: &[RowVector]) -> usize {
    let Some(first) = batches.first() else {
        return 0;
    };
    let base = batch_private_bytes(first);
    first
        .schema
        .fields
        .iter()
        .enumerate()
        .fold(base, |sum, (c, field)| {
            let mut total_rows = 0usize;
            let mut any_nulls = false;
            let mut all_narrow_i64 = true;
            let mut decoded_data = 0usize;
            for b in batches {
                let rows = b.active_rows();
                if rows == 0 {
                    continue;
                }
                total_rows = total_rows.saturating_add(rows);
                let col = &b.columns[c];
                let has_nulls = col.may_have_nulls();
                any_nulls |= has_nulls;
                all_narrow_i64 &= field.data_type.allows_narrow_i64_physical(&col.data_type());
                decoded_data = decoded_data.saturating_add(
                    col.decoded_bytes_for(0..b.num_rows, b.selection.as_ref(), rows)
                        .saturating_sub(if has_nulls { rows.div_ceil(8) } else { 0 }),
                );
            }
            let dt = if all_narrow_i64 {
                &DataType::Int64
            } else {
                &field.data_type
            };
            sum.saturating_add(estimate_detached_col_bytes(
                dt,
                decoded_data,
                total_rows,
                any_nulls,
            ))
        })
}

fn try_deflate_batch(
    batch: &mut RowVector,
    reservation: &mut MemoryReservation,
    pool: &Arc<MemoryPool>,
    label: &'static str,
) -> exn::Result<DeflateStatus, ExecError> {
    let has_selection = batch
        .selection
        .as_ref()
        .is_some_and(|s| !s.is_all_selected());
    let min_savings = if has_selection {
        4 * 1024
    } else {
        DEFLATE_MIN_SAVINGS_BYTES
    };
    let tight = estimate_detached_batch_bytes(batch);
    if reservation.releasable_charge() <= tight.saturating_add(min_savings) {
        return Ok(DeflateStatus::TightOrDeflated);
    }
    let mut scratch = MemoryReservation::new(Some(Arc::clone(pool)), label);
    match scratch.try_resize(tight) {
        Ok(()) => {}
        Err(err) if err.code == ErrorCode::MemoryLimitExceeded => {
            return Ok(DeflateStatus::InsufficientHeadroom);
        }
        Err(err) => return Err(err),
    }
    let owned = std::mem::replace(batch, RowVector::empty(Arc::clone(&batch.schema)));
    *batch = owned.into_detached_slabs();
    reservation.clear();
    *reservation =
        charge_owned_batch_exclusive(batch, Some(Arc::clone(pool)), label, Some(&mut scratch))?;
    scratch.clear();
    Ok(DeflateStatus::TightOrDeflated)
}

fn choose_target_rows(sample: &RowVector, max_chunk_bytes: usize, max_batch_rows: usize) -> usize {
    let cap = max_batch_rows.clamp(1, DEFAULT_TARGET_ROWS);
    let rows = sample.active_rows();
    if rows == 0 || cap <= 1 {
        return cap;
    }
    let sample_tight =
        estimate_detached_batch_bytes(sample).saturating_sub(batch_private_bytes(sample));
    let floor = MIN_TARGET_ROWS.min(cap);
    let mut target = cap;
    while target > floor {
        let est = sample_tight
            .saturating_mul(target)
            .div_ceil(rows)
            .saturating_add(batch_private_bytes(sample));
        if est <= max_chunk_bytes {
            break;
        }
        target = (target / 2).max(floor);
    }
    target
}

fn try_split_dense_batch(
    batch: RowVector,
    mut reservation: MemoryReservation,
    take_rows: usize,
    pool: &Arc<MemoryPool>,
    label: &'static str,
) -> exn::Result<SplitOutcome, ExecError> {
    let dense = if batch
        .selection
        .as_ref()
        .is_some_and(|s| !s.is_all_selected())
    {
        batch.into_detached_slabs()
    } else {
        batch
    };
    let head = dense.slice(0, take_rows);
    let tail = dense.slice(take_rows, dense.num_rows - take_rows);
    let work =
        estimate_detached_batch_bytes(&head).saturating_add(estimate_detached_batch_bytes(&tail));
    let mut scratch = MemoryReservation::new(Some(Arc::clone(pool)), label);
    match scratch.try_resize(work) {
        Ok(()) => {}
        Err(err) if err.code == ErrorCode::MemoryLimitExceeded => {
            return Ok(Err((dense, reservation)));
        }
        Err(err) => return Err(err),
    }
    drop(dense);
    let head = head.into_detached_slabs();
    let tail = tail.into_detached_slabs();
    reservation.clear();
    let head_res =
        charge_owned_batch_exclusive(&head, Some(Arc::clone(pool)), label, Some(&mut scratch))?;
    let tail_res =
        charge_owned_batch_exclusive(&tail, Some(Arc::clone(pool)), label, Some(&mut scratch))?;
    scratch.clear();
    Ok(Ok(((head, head_res), (tail, tail_res))))
}

fn try_merge_all_pending(
    pending: &mut Vec<RowVector>,
    pending_res: &mut Vec<MemoryReservation>,
    pool: &Arc<MemoryPool>,
    label: &'static str,
) -> exn::Result<Option<ChargedRowBatch>, ExecError> {
    if pending.is_empty() {
        return Ok(None);
    }
    if pending.len() == 1 {
        let b = pending.pop().expect("single pending batch");
        let r = pending_res.pop().expect("single pending reservation");
        return Ok(Some((b, r)));
    }
    let work = estimate_detached_merged_bytes(pending);
    let mut scratch = MemoryReservation::new(Some(Arc::clone(pool)), label);
    match scratch.try_resize(work) {
        Ok(()) => {}
        Err(err) if err.code == ErrorCode::MemoryLimitExceeded => return Ok(None),
        Err(err) => return Err(err),
    }
    let schema = Arc::clone(&pending[0].schema);
    let merged = RowVector::concat_preserving_narrow(schema, pending)
        .map_err(ExecError::from_vector)?
        .into_detached_slabs();
    pending.clear();
    for mut old in pending_res.drain(..) {
        old.clear();
    }
    let res =
        charge_owned_batch_exclusive(&merged, Some(Arc::clone(pool)), label, Some(&mut scratch))?;
    scratch.clear();
    Ok(Some((merged, res)))
}

fn try_compact_pending_in_place(
    pending: &mut Vec<RowVector>,
    pending_res: &mut Vec<MemoryReservation>,
    pool: &Arc<MemoryPool>,
    label: &'static str,
) -> exn::Result<bool, ExecError> {
    if pending.len() < 2 {
        return Ok(false);
    }
    let releasable: usize = pending_res
        .iter()
        .map(MemoryReservation::releasable_charge)
        .sum();
    let merged_tight = estimate_detached_merged_bytes(pending);
    if releasable < merged_tight {
        return Ok(false);
    }
    if let Some((merged, res)) = try_merge_all_pending(pending, pending_res, pool, label)? {
        pending.push(merged);
        pending_res.push(res);
        Ok(true)
    } else {
        Ok(false)
    }
}

fn flush_pending_to_output(
    pending: &mut Vec<RowVector>,
    pending_res: &mut Vec<MemoryReservation>,
    batches: &mut Vec<RowVector>,
    reservations: &mut Vec<MemoryReservation>,
    pool: &Arc<MemoryPool>,
    label: &'static str,
) -> exn::Result<(), ExecError> {
    if pending.is_empty() {
        return Ok(());
    }
    if let Some((merged, merged_res)) = try_merge_all_pending(pending, pending_res, pool, label)? {
        batches.push(merged);
        reservations.push(merged_res);
    } else {
        for (b, r) in pending.drain(..).zip(pending_res.drain(..)) {
            batches.push(b);
            reservations.push(r);
        }
    }
    Ok(())
}

/// Coalesces unsealed sub-`target_rows` batches in `batches[*compacted_up_to..]` in order,
/// ensuring no merged batch ever exceeds `target_rows` (`<= max_batch_rows`).
fn compact_tail_under_pressure(
    batches: &mut Vec<RowVector>,
    reservations: &mut Vec<MemoryReservation>,
    compacted_up_to: &mut usize,
    target_rows: usize,
    pool: &Arc<MemoryPool>,
    label: &'static str,
) -> exn::Result<(), ExecError> {
    if target_rows <= 1 {
        *compacted_up_to = batches.len();
        return Ok(());
    }
    while *compacted_up_to < batches.len() && batches[*compacted_up_to].active_rows() >= target_rows
    {
        *compacted_up_to += 1;
    }
    if batches.len().saturating_sub(*compacted_up_to) < 2 {
        return Ok(());
    }

    let tail_batches = batches.split_off(*compacted_up_to);
    let tail_res = reservations.split_off(*compacted_up_to);

    let mut pending: Vec<RowVector> = Vec::new();
    let mut pending_res: Vec<MemoryReservation> = Vec::new();
    let mut pending_rows = 0usize;

    for (batch, reservation) in tail_batches.into_iter().zip(tail_res) {
        if batch.active_rows() == 0 {
            if batches.is_empty() && pending.is_empty() {
                batches.push(batch);
                reservations.push(reservation);
            } else {
                drop(reservation);
            }
            continue;
        }
        let mut current = Some((batch, reservation));
        while let Some((cur_batch, cur_res)) = current.take() {
            let rows = cur_batch.active_rows();
            if pending_rows + rows < target_rows {
                pending_rows += rows;
                pending.push(cur_batch);
                pending_res.push(cur_res);
                break;
            }
            if pending.is_empty() && rows >= target_rows {
                batches.push(cur_batch);
                reservations.push(cur_res);
                *compacted_up_to = batches.len();
                break;
            }
            let need = target_rows - pending_rows;
            if need == rows {
                pending.push(cur_batch);
                pending_res.push(cur_res);
                flush_pending_to_output(
                    &mut pending,
                    &mut pending_res,
                    batches,
                    reservations,
                    pool,
                    label,
                )?;
                pending_rows = 0;
                *compacted_up_to = batches.len();
                break;
            }
            match try_split_dense_batch(cur_batch, cur_res, need, pool, label)? {
                Ok(((head, head_res), (rem_batch, rem_res))) => {
                    pending.push(head);
                    pending_res.push(head_res);
                    flush_pending_to_output(
                        &mut pending,
                        &mut pending_res,
                        batches,
                        reservations,
                        pool,
                        label,
                    )?;
                    pending_rows = 0;
                    *compacted_up_to = batches.len();
                    if rem_batch.active_rows() > 0 {
                        current = Some((rem_batch, rem_res));
                    } else {
                        drop(rem_res);
                    }
                }
                Err((unsplit, unsplit_res)) => {
                    flush_pending_to_output(
                        &mut pending,
                        &mut pending_res,
                        batches,
                        reservations,
                        pool,
                        label,
                    )?;
                    pending_rows = 0;
                    batches.push(unsplit);
                    reservations.push(unsplit_res);
                    *compacted_up_to = batches.len();
                    break;
                }
            }
        }
    }

    if pending.len() >= 2 {
        try_compact_pending_in_place(&mut pending, &mut pending_res, pool, label)?;
    }
    batches.extend(pending);
    reservations.extend(pending_res);
    Ok(())
}

pub(crate) fn collect_bounded(
    stream: &BatchStream,
    pool: &Arc<MemoryPool>,
    max_batch_rows: usize,
    label: &'static str,
    check_cancelled: CheckCancelled<'_>,
) -> exn::Result<Vec<RowVector>, ExecError> {
    if !pool.is_bounded() {
        let mut batches = Vec::new();
        let mut reservations = Vec::new();
        loop {
            check_cancelled()?;
            let Some(BufferedBatch {
                mut batch,
                reservation,
            }) = stream.pop_owned(Some(Arc::clone(pool)), label, check_cancelled)?
            else {
                break;
            };
            stream.transform.apply(&mut batch);
            let reservation = match reservation {
                Some(reservation) if reservation_matches_pool(&reservation, Some(pool)) => {
                    reservation
                }
                other => {
                    drop(other);
                    charge_owned_batch_exclusive(&batch, Some(Arc::clone(pool)), label, None)?
                }
            };
            batches.push(batch);
            reservations.push(reservation);
        }
        drop(reservations);
        return Ok(batches);
    }

    let max_batch_rows = max_batch_rows.max(1);
    let max_chunk_bytes = (pool.limit_bytes() / 3).clamp(64 * 1024, DEFAULT_COALESCE_MAX_BYTES);
    let mut batches: Vec<RowVector> = Vec::new();
    let mut reservations: Vec<MemoryReservation> = Vec::new();
    let mut compacted_up_to = 0usize;
    let mut target_rows = max_batch_rows.min(DEFAULT_TARGET_ROWS);
    let mut target_calibrated = false;

    loop {
        check_cancelled()?;
        let Some(BufferedBatch {
            mut batch,
            reservation,
        }) = stream.pop_owned(Some(Arc::clone(pool)), label, check_cancelled)?
        else {
            break;
        };
        stream.transform.apply(&mut batch);
        let mut reservation = match reservation {
            Some(reservation) if reservation_matches_pool(&reservation, Some(pool)) => reservation,
            other => {
                drop(other);
                charge_owned_batch_exclusive(&batch, Some(Arc::clone(pool)), label, None)?
            }
        };

        if !target_calibrated && batch.active_rows() > 0 {
            target_rows = choose_target_rows(&batch, max_chunk_bytes, max_batch_rows);
            target_calibrated = true;
        }

        if matches!(
            try_deflate_batch(&mut batch, &mut reservation, pool, label)?,
            DeflateStatus::InsufficientHeadroom
        ) && batches.len().saturating_sub(compacted_up_to) >= 2
        {
            compact_tail_under_pressure(
                &mut batches,
                &mut reservations,
                &mut compacted_up_to,
                target_rows,
                pool,
                label,
            )?;
            try_deflate_batch(&mut batch, &mut reservation, pool, label)?;
        }

        batches.push(batch);
        reservations.push(reservation);

        if pool_under_collect_pressure(pool) {
            compact_tail_under_pressure(
                &mut batches,
                &mut reservations,
                &mut compacted_up_to,
                target_rows,
                pool,
                label,
            )?;
        }
    }

    drop(reservations);
    Ok(batches)
}
