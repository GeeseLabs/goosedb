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

//! Streaming `O(1)`-memory ordered aggregation (`OrderedAgg`).
//!
//! When the upstream input is already physically ordered on `GROUP BY` keys (or any valid
//! permutation prefix), all rows belonging to the same group arrive contiguously. `OrderedAgg`
//! scans adjacent key tuples directly in flat vectors with zero hash-table allocation and zero
//! spill, flushing finalized groups in fixed `batch_size` output chunks so live accumulator
//! state stays strictly `O(batch_size)` = `O(1)` independent of total group cardinality.

use std::sync::Arc;

use goose_ir::types::canonical_f32_bits;
use goose_ir::types::canonical_f64_bits;
use goose_vector::ColumnBuilder;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::Vector;

use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::metrics::OperatorMetrics;
use crate::operators::hash_agg::ColumnarAccs;
use crate::operators::hash_agg::HashAggExec;
use crate::operators::hash_agg::HashAggMode;
use crate::spill_buffer::BatchStream;
use crate::spill_buffer::SpillableBatchBuffer;

#[inline]
fn is_null(v: &FlatVector, r: usize) -> bool {
    v.nulls().is_some_and(|bm| !bm.is_set(r))
}

/// Canonical SQL `GROUP BY` cell equality (`NULL == NULL`, `-0.0 == +0.0`, `NaN == NaN`).
#[inline]
fn eq_flat_cell(a: &FlatVector, ra: usize, b: &FlatVector, rb: usize) -> bool {
    let na = is_null(a, ra);
    let nb = is_null(b, rb);
    if na || nb {
        return na == nb;
    }
    match (a, b) {
        (FlatVector::Boolean { values: va, .. }, FlatVector::Boolean { values: vb, .. }) => {
            va.is_set(ra) == vb.is_set(rb)
        }
        (FlatVector::Int8 { values: va, .. }, FlatVector::Int8 { values: vb, .. }) => {
            va[ra] == vb[rb]
        }
        (FlatVector::Int16 { values: va, .. }, FlatVector::Int16 { values: vb, .. }) => {
            va[ra] == vb[rb]
        }
        (FlatVector::Int32 { values: va, .. }, FlatVector::Int32 { values: vb, .. })
        | (FlatVector::Date32 { values: va, .. }, FlatVector::Date32 { values: vb, .. }) => {
            va[ra] == vb[rb]
        }
        (FlatVector::Int64 { values: va, .. }, FlatVector::Int64 { values: vb, .. })
        | (
            FlatVector::TimestampMicros { values: va, .. },
            FlatVector::TimestampMicros { values: vb, .. },
        ) => va[ra] == vb[rb],
        (FlatVector::UInt8 { values: va, .. }, FlatVector::UInt8 { values: vb, .. }) => {
            va[ra] == vb[rb]
        }
        (FlatVector::UInt16 { values: va, .. }, FlatVector::UInt16 { values: vb, .. }) => {
            va[ra] == vb[rb]
        }
        (FlatVector::UInt32 { values: va, .. }, FlatVector::UInt32 { values: vb, .. }) => {
            va[ra] == vb[rb]
        }
        (FlatVector::UInt64 { values: va, .. }, FlatVector::UInt64 { values: vb, .. }) => {
            va[ra] == vb[rb]
        }
        (FlatVector::Float32 { values: va, .. }, FlatVector::Float32 { values: vb, .. }) => {
            canonical_f32_bits(va[ra]) == canonical_f32_bits(vb[rb])
        }
        (FlatVector::Float64 { values: va, .. }, FlatVector::Float64 { values: vb, .. }) => {
            canonical_f64_bits(va[ra]) == canonical_f64_bits(vb[rb])
        }
        (
            FlatVector::Decimal128 {
                values: va,
                scale: sa,
                ..
            },
            FlatVector::Decimal128 {
                values: vb,
                scale: sb,
                ..
            },
        ) => {
            if sa == sb {
                va[ra] == vb[rb]
            } else {
                goose_ir::decimal::compare(va[ra], *sa, vb[rb], *sb).is_eq()
            }
        }
        (
            FlatVector::Utf8 {
                views: va,
                buffers: bufs_a,
                ..
            },
            FlatVector::Utf8 {
                views: vb,
                buffers: bufs_b,
                ..
            },
        ) => va[ra].as_bytes(bufs_a) == vb[rb].as_bytes(bufs_b),
        (
            FlatVector::Binary {
                views: va,
                buffers: bufs_a,
                ..
            },
            FlatVector::Binary {
                views: vb,
                buffers: bufs_b,
                ..
            },
        ) => va[ra].0.as_bytes(bufs_a) == vb[rb].0.as_bytes(bufs_b),
        _ => a.get_scalar(ra) == b.get_scalar(rb),
    }
}

#[inline]
fn eq_tuple(a: &[FlatVector], ra: usize, b: &[FlatVector], rb: usize) -> bool {
    for (va, vb) in a.iter().zip(b.iter()) {
        if !eq_flat_cell(va, ra, vb, rb) {
            return false;
        }
    }
    true
}

fn append_key_rows(
    builders: &mut [ColumnBuilder],
    keys: &[FlatVector],
    rows: &[usize],
) -> exn::Result<(), ExecError> {
    if rows.is_empty() {
        return Ok(());
    }
    for (b, k) in builders.iter_mut().zip(keys.iter()) {
        b.append_rows(k, rows.iter().copied())
            .map_err(ExecError::from_vector)?;
    }
    Ok(())
}

/// Executes streaming `OrderedAgg` over a pre-ordered `BatchStream` using `O(batch_size)` = `O(1)`
/// live accumulator memory, zero hash table, and zero spill.
pub(crate) fn execute_ordered_agg(
    exec: &HashAggExec,
    input: BatchStream,
    batch_size: usize,
    pool: Option<Arc<MemoryPool>>,
    spill: Option<Arc<dyn goose_vector::SpillRuntime>>,
    metrics: Arc<OperatorMetrics>,
    check: &dyn Fn() -> exn::Result<(), ExecError>,
) -> exn::Result<BatchStream, ExecError> {
    let flush_groups = batch_size.max(1);
    let final_stage = exec.mode == HashAggMode::Final;
    let num_keys = exec.group_exprs.len();
    debug_assert!(
        num_keys > 0,
        "OrderedAgg requires at least one GROUP BY key"
    );

    let mut out = SpillableBatchBuffer::new(pool, spill, Arc::clone(&metrics), "OrderedAggOutput");
    let mut key_builders: Vec<ColumnBuilder> = exec
        .key_types
        .iter()
        .map(|dt| ColumnBuilder::with_capacity(dt, flush_groups.min(1024)))
        .collect();
    let mut accs = ColumnarAccs::new(Arc::clone(&exec.agg_specs));
    let mut num_buffered: usize = 0;
    let mut last_key: Option<Vec<FlatVector>> = None;

    let mut gids: Vec<u32> = Vec::new();
    let mut rows_buf: Vec<usize> = Vec::new();
    let mut key_rows: Vec<usize> = Vec::new();

    let emit_buffered = |key_builders: &mut Vec<ColumnBuilder>,
                         accs: &mut ColumnarAccs,
                         num_buffered: &mut usize,
                         out: &mut SpillableBatchBuffer|
     -> exn::Result<(), ExecError> {
        let count = *num_buffered;
        if count == 0 {
            return Ok(());
        }
        let mut cols: Vec<Vector> = Vec::with_capacity(num_keys + exec.agg_specs.len());
        for (i, dt) in exec.key_types.iter().enumerate() {
            let old = std::mem::replace(
                &mut key_builders[i],
                ColumnBuilder::with_capacity(dt, flush_groups.min(1024)),
            );
            cols.push(old.finish());
        }
        let agg_cols = accs.emit_columns(0, count, exec.mode.clone())?;
        cols.extend(agg_cols);
        *accs = ColumnarAccs::new(Arc::clone(&exec.agg_specs));
        *num_buffered = 0;
        let batch = RowVector::new_with_rows(Arc::clone(&exec.output_schema), cols, count)
            .map_err(ExecError::from_vector)?;
        metrics.add_rows_out(count as u64);
        metrics.add_batches_out(1);
        out.push(batch)
    };

    while let Some(batch) = input.next_batch()? {
        check()?;
        let active_n = batch.active_rows();
        metrics.add_batches_in(1);
        metrics.add_rows_in(active_n as u64);
        if active_n == 0 {
            continue;
        }
        let (key_vecs, values_in) = exec.prepare_ingest_values(&batch, final_stage)?;
        let flat_keys: Vec<FlatVector> = key_vecs.iter().map(Vector::to_flat).collect();

        let sparse = batch.selection.as_ref().filter(|s| !s.is_all_selected());
        let active_rows: Vec<usize> = match sparse {
            Some(sel) => sel.iter_selected().collect(),
            None => (0..batch.num_rows).collect(),
        };

        gids.clear();
        rows_buf.clear();
        key_rows.clear();
        gids.reserve(active_rows.len());
        rows_buf.reserve(active_rows.len());

        let mut prev_in_batch: Option<usize> = None;
        for &r in &active_rows {
            let same_as_prev = match prev_in_batch {
                Some(pr) => eq_tuple(&flat_keys, pr, &flat_keys, r),
                None => match &last_key {
                    Some(prev_k) => eq_tuple(prev_k, 0, &flat_keys, r),
                    None => false,
                },
            };
            if !same_as_prev {
                // Key boundary: if our fixed `flush_groups` output buffer is full, flush the
                // pending batch segment and emit the finalized chunk before starting the new group.
                if num_buffered >= flush_groups {
                    append_key_rows(&mut key_builders, &flat_keys, &key_rows)?;
                    key_rows.clear();
                    if !gids.is_empty() {
                        values_in.update_accs(&mut accs, &gids, &rows_buf)?;
                        gids.clear();
                        rows_buf.clear();
                    }
                    emit_buffered(&mut key_builders, &mut accs, &mut num_buffered, &mut out)?;
                }
                key_rows.push(r);
                accs.push_group();
                num_buffered += 1;
            }
            gids.push((num_buffered - 1) as u32);
            rows_buf.push(r);
            prev_in_batch = Some(r);
        }

        append_key_rows(&mut key_builders, &flat_keys, &key_rows)?;
        key_rows.clear();
        if !gids.is_empty() {
            values_in.update_accs(&mut accs, &gids, &rows_buf)?;
            gids.clear();
            rows_buf.clear();
        }
        if let Some(last_r) = prev_in_batch {
            let idx = [last_r as u32];
            last_key = Some(flat_keys.iter().map(|k| k.take(&idx)).collect());
        }
    }

    emit_buffered(&mut key_builders, &mut accs, &mut num_buffered, &mut out)?;
    out.finish()
}
