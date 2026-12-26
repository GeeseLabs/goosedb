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

use goose_vector::ColumnBuilder;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::Vector;

use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::metrics::OperatorMetrics;
use crate::operators::hash_agg::ColumnarAccs;
use crate::operators::hash_agg::HashAggExec;
use crate::operators::hash_agg::HashAggMode;
use crate::operators::hash_agg::filtered::Argument;
use crate::operators::hash_agg::slot::TypedAccCol;
use crate::operators::ordering::cmp_flat_nonnull;
use crate::spill_buffer::BatchStream;
use crate::spill_buffer::SpillableBatchBuffer;

/// Group adjacent NULLs together and use the same SQL ordering as the sorted input.
#[inline]
fn eq_tuple(a: &[FlatVector], ra: usize, b: &[FlatVector], rb: usize) -> bool {
    a.iter()
        .zip(b)
        .all(|(a, b)| match (a.is_null(ra), b.is_null(rb)) {
            (false, false) => cmp_flat_nonnull(a, ra, b, rb).is_eq(),
            (na, nb) => na == nb,
        })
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
    let mut flush_groups = batch_size.max(1);
    let final_stage = exec.mode == HashAggMode::Final;
    let num_keys = exec.group_exprs.len();
    debug_assert!(
        num_keys > 0,
        "OrderedAgg requires at least one GROUP BY key"
    );

    let mut state = MemoryReservation::new(exec.memory_pool.clone(), "OrderedAggState");
    let mut indices = MemoryReservation::new(exec.memory_pool.clone(), "OrderedAggIndices");
    if exec.memory_pool.is_some() {
        // Bound the chunk by the initial builder capacity. Include vector growth
        // and validity storage as well as the per-column objects.
        flush_groups = flush_groups.min(1024);
        let capacity = flush_groups.max(8).next_power_of_two();
        let keys = num_keys
            * (size_of::<ColumnBuilder>() + 2 * size_of::<FlatVector>() + size_of::<Vector>());
        let aggregates = exec.agg_specs.len() * (size_of::<TypedAccCol>() + size_of::<Argument>());
        let entry = exec.est_entry_bytes.saturating_add(num_keys);
        state.try_grow((keys + aggregates).saturating_add(capacity.saturating_mul(entry)))?;
    }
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
        // The finished columns coexist with the replacement builders. Transfer
        // this credit to the output buffer, or release it after a spill.
        let mut output = MemoryReservation::new(exec.memory_pool.clone(), "OrderedAggEmit");
        if exec.memory_pool.is_some() {
            let schema = &exec.output_schema;
            let width = schema.nominal_row_bytes().saturating_add(schema.len());
            // emit_columns also builds a temporary vector of partial columns.
            let columns = (schema.len() + 2 * exec.agg_specs.len()) * size_of::<Vector>();
            output.try_grow(columns.saturating_add(flush_groups.saturating_mul(width)))?;
        }
        let mut cols: Vec<Vector> = Vec::with_capacity(exec.output_schema.len());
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
        out.push_with_charge(batch, Some(&mut output))
    };

    while let Some((batch, _input_charge)) =
        input.next_charged_batch_checking(exec.memory_pool.clone(), "OrderedAggInput", check)?
    {
        let active_n = batch.active_rows();
        metrics.add_batches_in(1);
        metrics.add_rows_in(active_n as u64);
        if active_n == 0 {
            continue;
        }
        let bytes = active_n
            .saturating_mul(size_of::<u32>() + size_of::<usize>())
            .saturating_add(active_n.min(flush_groups) * size_of::<usize>());
        indices.try_resize(indices.bytes().max(bytes))?;
        let mut decoded = MemoryReservation::new(exec.memory_pool.clone(), "OrderedAggDecode");
        if exec.memory_pool.is_some() {
            // Flattening uses physical positions, including inactive rows.
            let width = batch
                .columns
                .iter()
                .filter(|v| !matches!(v, Vector::Flat(_)))
                .map(|v| v.data_type().nominal_byte_width() + 1)
                .sum::<usize>();
            decoded.try_grow(batch.num_rows.saturating_mul(width))?;
        }
        let (key_vecs, values_in) = exec.prepare_ingest_values(&batch, final_stage)?;
        let flat_keys: Vec<FlatVector> = key_vecs.iter().map(Vector::to_flat).collect();

        gids.clear();
        rows_buf.clear();
        key_rows.clear();
        gids.reserve_exact(active_n);
        rows_buf.reserve_exact(active_n);
        key_rows.reserve_exact(active_n.min(flush_groups));

        let mut prev_in_batch: Option<usize> = None;
        for r in batch.active_indices() {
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
