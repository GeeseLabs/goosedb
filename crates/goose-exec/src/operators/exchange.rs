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

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::Partitioning;
use goose_vector::RowVector;
use goose_vector::Vector;

use crate::error::ExecError;
pub(crate) use crate::expr_compile::CompiledKeys;
use crate::expr_compile::ExprCompiler;
pub(crate) use crate::expr_compile::KeyPrograms;
pub(crate) use crate::expr_compile::PreparedFilter;
pub(crate) use crate::expr_compile::PreparedValue;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::spill_arbiter::CheckCancelled;

/// Shared by all writers of one exchange. The partitioning owns the expressions.
pub struct CompiledPartitioning {
    partitioning: Partitioning,
    pool: Option<Arc<MemoryPool>>,
    null_key_tracker: Option<Arc<std::sync::atomic::AtomicBool>>,
    pub(crate) keys: Vec<PreparedValue>,
}

impl CompiledPartitioning {
    pub fn new(partitioning: &Partitioning) -> Self {
        Self {
            partitioning: partitioning.clone(),
            pool: None,
            null_key_tracker: None,
            keys: match partitioning {
                Partitioning::Hash(exprs, _) => {
                    exprs.iter().map(|_| PreparedValue::default()).collect()
                }
                _ => Vec::new(),
            },
        }
    }

    pub fn with_pool(mut self, pool: Option<&Arc<MemoryPool>>) -> Self {
        self.pool = pool.cloned();
        for key in &mut self.keys {
            key.0.set_pool(pool);
        }
        self
    }

    /// Attaches an atomic flag set to `true` if any active row evaluates to NULL on hash key 0.
    pub fn with_null_key_tracker(mut self, flag: Arc<std::sync::atomic::AtomicBool>) -> Self {
        self.null_key_tracker = Some(flag);
        self
    }

    #[cfg(feature = "test-utils")]
    pub fn keys(&self) -> &[PreparedValue] {
        &self.keys
    }

    fn record_null_key(&self, key: &Vector, selection: Option<&goose_vector::SelectivityVector>) {
        if let Some(flag) = &self.null_key_tracker
            && !flag.load(Ordering::Relaxed)
            && vector_has_null_active(key, selection)
        {
            flag.store(true, Ordering::Release);
        }
    }

    #[cfg(feature = "test-utils")]
    pub fn partition_batch_compiled(
        &self,
        batch: RowVector,
        n: usize,
        rr: &AtomicUsize,
        check: CheckCancelled<'_>,
    ) -> exn::Result<Vec<(usize, RowVector)>, ExecError> {
        let mut out = Vec::new();
        self.scatter_batch_compiled(batch, n, rr, 0, check, |bucket, rows| {
            out.push((bucket, rows));
            Ok(())
        })?;
        Ok(out)
    }

    pub fn scatter_batch_compiled(
        &self,
        batch: RowVector,
        n: usize,
        rr: &AtomicUsize,
        prepaid: usize,
        check: CheckCancelled<'_>,
        emit: impl FnMut(usize, RowVector) -> exn::Result<(), ExecError>,
    ) -> exn::Result<(), ExecError> {
        scatter(
            batch,
            &self.partitioning,
            Some((self, prepaid)),
            n,
            rr,
            check,
            emit,
        )
    }
}

/// Scatters a `RowVector` into `num_partitions` buckets according to `Partitioning`
/// using vectorized column hashing + `RowVector::take`.
pub(crate) fn partition_batch(
    batch: RowVector,
    partitioning: &Partitioning,
    num_partitions: usize,
    rr_counter: &AtomicUsize,
) -> exn::Result<Vec<(usize, RowVector)>, ExecError> {
    let mut out = Vec::new();
    scatter_batch(
        batch,
        partitioning,
        num_partitions,
        rr_counter,
        |bucket, rows| {
            out.push((bucket, rows));
            Ok(())
        },
    )?;
    Ok(out)
}

/// Supply each shard to its consumer before gathering the next one.
pub(crate) fn scatter_batch(
    batch: RowVector,
    partitioning: &Partitioning,
    num_partitions: usize,
    rr_counter: &AtomicUsize,
    emit: impl FnMut(usize, RowVector) -> exn::Result<(), ExecError>,
) -> exn::Result<(), ExecError> {
    scatter(
        batch,
        partitioning,
        None,
        num_partitions,
        rr_counter,
        &|| Ok(()),
        emit,
    )
}

pub(crate) fn scatter(
    batch: RowVector,
    partitioning: &Partitioning,
    compiled: Option<(&CompiledPartitioning, usize)>,
    num_partitions: usize,
    rr_counter: &AtomicUsize,
    check: CheckCancelled<'_>,
    mut emit: impl FnMut(usize, RowVector) -> exn::Result<(), ExecError>,
) -> exn::Result<(), ExecError> {
    if batch.active_rows() == 0 {
        return Ok(());
    }
    let exprs = match partitioning {
        Partitioning::Single => return emit(0, batch.into_compact()),
        Partitioning::RoundRobin(n) => {
            let target =
                rr_counter.fetch_add(1, Ordering::Relaxed) % (*n).min(num_partitions).max(1);
            return emit(target, batch.into_compact());
        }
        Partitioning::Broadcast => {
            let batch = batch.into_compact();
            for bucket in 0..num_partitions {
                emit(bucket, batch.clone())?;
            }
            return Ok(());
        }
        Partitioning::Hash(exprs, _) if num_partitions <= 1 || exprs.is_empty() => {
            if let Some(first) = exprs.first()
                && let Some((program, _)) = compiled
                && program.null_key_tracker.is_some()
            {
                let key = program.keys[0].eval(first, &batch, batch.selection.as_ref())?;
                program.record_null_key(&key, batch.selection.as_ref());
            }
            return emit(0, batch.into_compact());
        }
        Partitioning::Hash(exprs, _) => exprs,
    };
    let prepaid = compiled.map_or(0, |(_, bytes)| bytes);
    let compiled = compiled.map(|(program, _)| program);
    let pool = compiled
        .and_then(|c| c.pool.as_ref())
        .filter(|p| p.is_bounded());
    let rows = batch.active_rows();
    let sparse = rows != batch.num_rows;
    let selection = rows.saturating_mul(size_of::<u32>());
    let indices = |input: &RowVector| {
        let mut indices = Vec::with_capacity(rows);
        indices.extend(input.active_indices().map(|row| row as u32));
        indices
    };
    // Keep the compact input charged while either scatter path uses it.
    let mut compact = MemoryReservation::new(pool.cloned(), "Exchange selected input");
    let mut dense = None;
    let mut prepare = || -> exn::Result<_, ExecError> {
        if sparse && exprs.iter().any(|e| !matches!(e, Expr::Column { .. })) {
            let mut charge = MemoryReservation::new(pool.cloned(), "Exchange selection");
            if pool.is_some() {
                charge.try_grow(selection.saturating_sub(prepaid))?;
            }
            let indices = indices(&batch);
            dense = Some(
                if let Some(pool) = pool
                    && prepaid == 0
                {
                    let scope = pool.enter_eval_memory_scope();
                    let columns = (0..batch.columns.len()).collect::<Vec<_>>();
                    let dense = batch
                        .gather_selected(&columns, &indices)
                        .map_err(ExecError::from_vector)?;
                    let held = scope.as_ref().map_or(0, |s| s.held_bytes());
                    compact.absorb_eval_scope(scope, held)?;
                    dense
                } else {
                    batch.take(&indices)
                },
            );
        }
        let batch = dense.as_ref().unwrap_or(&batch);
        let sparse = rows != batch.num_rows;
        let mut workspace = MemoryReservation::new(pool.cloned(), "Exchange scatter");
        if pool.is_some() {
            let needed = rows
                .saturating_mul(size_of::<u64>() + size_of::<u32>())
                .saturating_add(num_partitions.saturating_mul(size_of::<u32>()))
                .saturating_add(if sparse { selection } else { 0 });
            workspace.try_grow(needed.saturating_sub(prepaid))?;
        }
        let selected = sparse.then(|| indices(batch));
        let mut hashes = vec![0u64; batch.active_rows()];
        for (idx, expr) in exprs.iter().enumerate() {
            let scope = pool.and_then(MemoryPool::enter_eval_memory_scope);
            let column = match compiled {
                Some(c) => c.keys[idx].eval(expr, batch, batch.selection.as_ref())?,
                None => ExprCompiler::eval_expr(expr, batch)?,
            };
            let gathered;
            let column = if let Some(rows) = &selected {
                gathered = if pool.is_some() && prepaid == 0 {
                    column
                        .gather_with_indices(rows)
                        .map_err(ExecError::from_vector)?
                } else {
                    column.take_shared(rows)
                };
                &gathered
            } else {
                &column
            };
            if idx == 0
                && let Some(c) = compiled
            {
                c.record_null_key(column, None);
            }
            goose_function::kernels::hash_key_column_scoped(
                column,
                &mut hashes,
                idx,
                exprs.len(),
                scope.as_ref(),
            );
        }
        Ok((workspace, selected, hashes))
    };
    let (mut workspace, selected, hashes) = match (prepare(), pool, compiled) {
        (Err(err), Some(pool), Some(compiled)) if err.code == ErrorCode::MemoryLimitExceeded => {
            // Sparse computed keys may fit only on the compact input. For
            // nearly dense selections the gather itself can crowd out keys.
            // Sibling operators on the same worker may still be holding memory that
            // the spill arbiter can reclaim, so retry admission through it before failing.
            let bounded = |input: &RowVector| {
                pool.spill_arbiter.retry(
                    || prepare_bounded(input, compiled, num_partitions, pool, prepaid, check),
                    check,
                )
            };
            let plan = match bounded(dense.as_ref().unwrap_or(&batch)) {
                Err(err) if dense.is_some() && err.code == ErrorCode::MemoryLimitExceeded => {
                    drop((dense.take(), compact));
                    bounded(&batch)?
                }
                result => result?,
            };
            let input = dense.as_ref().unwrap_or(&batch);
            return scatter_bounded(input, plan, num_partitions, check, emit);
        }
        (result, _, _) => result?,
    };
    let batch = dense.unwrap_or(batch);
    let n = num_partitions;
    let mask = n.is_power_of_two().then_some(n - 1);
    let bucket_of = |h: u64| match mask {
        Some(m) => h as usize & m,
        None => h as usize % n,
    };
    let mut ends = vec![0u32; n];
    for &h in &hashes {
        ends[bucket_of(h)] += 1;
    }
    let first = bucket_of(hashes[0]);
    if ends[first] as usize == hashes.len() {
        let shard = match selected {
            Some(indices) => batch.take(&indices),
            None => batch.into_compact(),
        };
        drop((hashes, ends, workspace));
        return emit(first, shard);
    }
    let mut start = 0;
    for count in &mut ends {
        let end = start + *count;
        *count = start;
        start = end;
    }
    let mut permutation = vec![0u32; hashes.len()];
    for (row, h) in hashes.into_iter().enumerate() {
        let end = &mut ends[bucket_of(h)];
        permutation[*end as usize] = selected.as_ref().map_or(row as u32, |indices| indices[row]);
        *end += 1;
    }
    drop(selected);
    // The sink can now reuse the hash and selection workspace.
    if pool.is_some() {
        let live = rows.saturating_add(n).saturating_mul(size_of::<u32>());
        workspace.shrink(
            workspace
                .bytes()
                .saturating_sub(live.saturating_sub(prepaid)),
        );
    }
    let non_empty_buckets = {
        let mut prev = 0usize;
        let mut count = 0usize;
        for &end in &ends {
            let end = end as usize;
            if prev < end {
                count += 1;
            }
            prev = end;
        }
        count
    };
    let all_contiguous = {
        let mut prev = 0usize;
        let mut ok = true;
        for &end in &ends {
            let end = end as usize;
            if prev < end {
                let len = end - prev;
                if permutation[end - 1] - permutation[prev] != (len - 1) as u32 {
                    ok = false;
                    break;
                }
            }
            prev = end;
        }
        ok
    };
    if all_contiguous {
        let mut start = 0;
        for (bucket, end) in ends.into_iter().enumerate() {
            let end = end as usize;
            if start < end {
                let base = permutation[start] as usize;
                emit(bucket, batch.slice(base, end - start))?;
            }
            start = end;
        }
        return Ok(());
    }
    // Materialize the permuted batch once when multiple non-empty buckets would otherwise
    // perform `B` separate column-wide `take_shared` allocations, then hand each bucket a
    // zero-copy slice of the contiguous permuted layout.
    let mut permuted_charge = MemoryReservation::new(pool.cloned(), "Exchange permuted batch");
    let use_single_gather = non_empty_buckets >= 2
        && (pool.is_none()
            || permuted_charge
                .try_grow(batch.decoded_bytes().saturating_sub(prepaid))
                .is_ok());
    if use_single_gather {
        let permuted = batch.take_shared(&permutation);
        drop((permutation, batch, workspace));
        let mut start = 0;
        for (bucket, end) in ends.into_iter().enumerate() {
            let end = end as usize;
            if start < end {
                emit(bucket, permuted.slice(start, end - start))?;
            }
            start = end;
        }
        return Ok(());
    }
    let mut start = 0;
    for (bucket, end) in ends.into_iter().enumerate() {
        let end = end as usize;
        if start < end {
            let len = end - start;
            let shard = if permutation[end - 1] - permutation[start] == (len - 1) as u32 {
                batch.slice(permutation[start] as usize, len)
            } else {
                batch.take_shared(&permutation[start..end])
            };
            emit(bucket, shard)?;
        }
        start = end;
    }
    Ok(())
}

struct BoundedScatter {
    keys: Vec<Vector>,
    gather_capacity: Option<usize>,
    hashed_partitions: usize,
    bucket_ids: Option<Vec<u16>>,
    non_empty_buckets: Vec<u64>,
    _charge: MemoryReservation,
}

// Evaluate every key in expression order and admit the gather list before
// publication. Only this phase can be retried on a different representation.
fn prepare_bounded(
    batch: &RowVector,
    compiled: &CompiledPartitioning,
    num_partitions: usize,
    pool: &Arc<MemoryPool>,
    prepaid: usize,
    check: CheckCancelled<'_>,
) -> exn::Result<BoundedScatter, ExecError> {
    let Partitioning::Hash(exprs, _) = &compiled.partitioning else {
        unreachable!("only hash partitioning needs bounded scatter");
    };
    check()?;
    let mut charge = MemoryReservation::new(Some(pool.clone()), "Exchange scatter");
    let scope = pool.enter_eval_memory_scope();
    let keys = exprs
        .iter()
        .enumerate()
        .map(|(i, expr)| compiled.keys[i].eval(expr, batch, batch.selection.as_ref()))
        .collect::<exn::Result<Vec<_>, _>>()?;
    if let Some(first) = keys.first() {
        compiled.record_null_key(first, batch.selection.as_ref());
    }
    let held = scope.as_ref().map_or(0, |s| s.held_bytes());
    charge.absorb_eval_scope(scope, held)?;
    let active_rows = batch.active_rows();
    let gather_capacity = if active_rows == batch.num_rows
        && keys.iter().all(|v| matches!(v, Vector::Constant(_)))
    {
        None
    } else {
        let capacity = ((pool.available_bytes() / 2).saturating_add(prepaid) / size_of::<u32>())
            .clamp(1, active_rows);
        charge.try_grow((capacity * size_of::<u32>()).saturating_sub(prepaid))?;
        Some(capacity)
    };
    let n = num_partitions.max(1);
    let mut bucket_ids = None;
    let mut non_empty_buckets = Vec::new();
    if gather_capacity.is_some()
        && n <= usize::from(u16::MAX)
        && active_rows > 0
        && charge
            .try_grow(active_rows.saturating_mul(size_of::<u16>()))
            .is_ok()
    {
        let mask = n.is_power_of_two().then_some(n - 1);
        let mut ids = Vec::with_capacity(active_rows);
        let mut mask_bits = vec![0u64; n.div_ceil(64)];
        for (offset, row) in batch.active_indices().enumerate() {
            if offset != 0 && offset.is_multiple_of(1024) {
                check()?;
            }
            let h = goose_function::hash_key_row(&keys, row);
            let b = match mask {
                Some(m) => h as usize & m,
                None => h as usize % n,
            };
            ids.push(b as u16);
            mask_bits[b >> 6] |= 1u64 << (b & 63);
        }
        bucket_ids = Some(ids);
        non_empty_buckets = mask_bits;
    }
    Ok(BoundedScatter {
        keys,
        gather_capacity,
        hashed_partitions: n,
        bucket_ids,
        non_empty_buckets,
        _charge: charge,
    })
}

// Visiting buckets in order keeps local concatenation and each shuffle
// stream stable across chunk sizes. Every sink error is terminal.
fn scatter_bounded(
    batch: &RowVector,
    plan: BoundedScatter,
    partitions: usize,
    check: CheckCancelled<'_>,
    mut emit: impl FnMut(usize, RowVector) -> exn::Result<(), ExecError>,
) -> exn::Result<(), ExecError> {
    let mask = partitions.is_power_of_two().then_some(partitions - 1);
    let bucket_of = |row| {
        let h = goose_function::hash_key_row(&plan.keys, row);
        match mask {
            Some(m) => h as usize & m,
            None => h as usize % partitions,
        }
    };
    let Some(capacity) = plan.gather_capacity else {
        return emit(bucket_of(0), batch.clone().into_compact());
    };
    let mut indices = Vec::with_capacity(capacity);
    if let Some(bucket_ids) = &plan.bucket_ids
        && plan.hashed_partitions == partitions
    {
        for bucket in 0..partitions {
            if (plan.non_empty_buckets[bucket >> 6] & (1u64 << (bucket & 63))) == 0 {
                continue;
            }
            check()?;
            for (offset, (row, &b)) in batch.active_indices().zip(bucket_ids.iter()).enumerate() {
                if offset != 0 && offset.is_multiple_of(4096) {
                    check()?;
                }
                if usize::from(b) == bucket {
                    indices.push(row as u32);
                    if indices.len() == capacity {
                        emit(bucket, batch.take_shared(&indices))?;
                        indices.clear();
                    }
                }
            }
            if !indices.is_empty() {
                emit(bucket, batch.take_shared(&indices))?;
                indices.clear();
            }
        }
        return Ok(());
    }
    for bucket in 0..partitions {
        check()?;
        for (offset, row) in batch.active_indices().enumerate() {
            if offset != 0 && offset.is_multiple_of(1024) {
                check()?;
            }
            if bucket_of(row) == bucket {
                indices.push(row as u32);
                if indices.len() == capacity {
                    emit(bucket, batch.take_shared(&indices))?;
                    indices.clear();
                }
            }
        }
        if !indices.is_empty() {
            emit(bucket, batch.take_shared(&indices))?;
            indices.clear();
        }
    }
    Ok(())
}

/// Returns `true` if `vec` contains any NULL value among its active rows.
pub(crate) fn vector_has_null_active(
    vec: &Vector,
    selection: Option<&goose_vector::SelectivityVector>,
) -> bool {
    let active = selection.map_or(vec.len(), goose_vector::SelectivityVector::active_count);
    if active == 0 {
        return false;
    }
    if vec.data_type() == goose_ir::DataType::Null {
        return true;
    }
    match vec {
        Vector::Constant(c) => c.value().is_null(),
        Vector::Flat(f) => match f.nulls() {
            None => false,
            Some(valid) => match selection {
                None => !valid.all_set(),
                Some(sel) => sel.iter_selected().any(|row| !valid.is_set(row)),
            },
        },
        Vector::Dictionary(d) => {
            if d.nulls.is_none() && d.values.nulls().is_none() {
                return false;
            }
            match selection {
                None => (0..vec.len()).any(|row| vec.is_null(row)),
                Some(sel) => sel.iter_selected().any(|row| vec.is_null(row)),
            }
        }
    }
}
