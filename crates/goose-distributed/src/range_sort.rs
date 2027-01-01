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

//! Sampled range-partitioned parallel global sorting for distributed `Exchange(Single) -> Sort`
//! stages without any IR schema or plan-variant changes.

use std::cmp::Ordering;
use std::sync::Arc;

use goose_exec::MemoryPool;
use goose_exec::MemoryReservation;
use goose_exec::expr_compile::ExprCompiler;
use goose_exec::operators::ordering::compare_vector_row_to_scalar;
use goose_exec::operators::ordering::sql_cmp_f32;
use goose_exec::operators::ordering::sql_cmp_f64;
use goose_exec::operators::sort::scalar_slice_bytes;
use goose_exec::operators::sort::value_heap_bytes;
use goose_ir::ScalarValue;
use goose_ir::SortExpr;
use goose_vector::RowVector;

use crate::DistributedError;

/// Maximum sort-key tuples sampled per producer worker during upstream execution.
pub const MAX_SORT_SAMPLES_PER_WORKER: usize = 256;

/// Maximum number of `ORDER BY` key expressions supported by sampled range partitioning.
pub const MAX_SORT_SAMPLE_COLS: usize = 16;

/// Maximum number of ordered range splitters transmitted on `OutgoingExchange`.
pub const MAX_RANGE_SPLITTERS: usize = 1024;

/// Maximum byte length of a single variable-width scalar (`Utf8`/`Binary`) retained in a sample.
pub const MAX_SAMPLE_SCALAR_BYTES: usize = 4096;

/// Minimum upstream row count before switching from single-worker gather sort to range-partitioned
/// parallel sort. Small results keep the zero-overhead single-worker fast path.
pub const PARALLEL_SORT_MIN_ROWS: u64 = 4_096;

/// Wire specification for range-partitioning outgoing shuffle batches into `0..num_partitions`
/// strictly ordered buckets using `splitters` sorted under `exprs`.
#[derive(Debug, Clone, PartialEq, Eq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct RangePartitionSpec {
    pub exprs: Vec<SortExpr>,
    pub splitters: Vec<Vec<ScalarValue>>,
    pub num_partitions: u16,
}

/// Canonical SQL total ordering of two sort-key scalar tuples matching `operators::ordering`
/// (`NULLS FIRST` / `NULLS LAST`, `ASC` / `DESC`, `-0.0 == +0.0`, all `NaN`s equal and `> +inf`).
pub fn compare_sort_key_rows(a: &[ScalarValue], b: &[ScalarValue], exprs: &[SortExpr]) -> Ordering {
    for ((va, vb), se) in a.iter().zip(b.iter()).zip(exprs.iter()) {
        let ord = match (va.is_null(), vb.is_null()) {
            (true, true) => Ordering::Equal,
            (true, false) => {
                if se.nulls_first {
                    Ordering::Less
                } else {
                    Ordering::Greater
                }
            }
            (false, true) => {
                if se.nulls_first {
                    Ordering::Greater
                } else {
                    Ordering::Less
                }
            }
            (false, false) => {
                let raw = match (va, vb) {
                    (ScalarValue::Float64(x), ScalarValue::Float64(y)) => sql_cmp_f64(*x, *y),
                    (ScalarValue::Float32(x), ScalarValue::Float32(y)) => sql_cmp_f32(*x, *y),
                    _ => va.sql_partial_cmp(vb).unwrap_or(Ordering::Equal),
                };
                if se.asc { raw } else { raw.reverse() }
            }
        };
        if ord != Ordering::Equal {
            return ord;
        }
    }
    Ordering::Equal
}

/// A sampled sort key and the number of producer rows it represents.
#[derive(Debug, Clone, PartialEq, Eq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct SortSample {
    pub key: Vec<ScalarValue>,
    pub weight: u64,
}

impl std::ops::Deref for SortSample {
    type Target = [ScalarValue];

    fn deref(&self) -> &Self::Target {
        &self.key
    }
}

/// Computes up to `num_partitions - 1` strictly ordered quantile splitters from merged producer
/// reservoir samples. Returns an empty vector when all sampled keys are equal or `num_partitions`
/// is at most 1 (signaling fallback to the single-worker fast path).
pub fn compute_range_splitters(
    samples: &mut [SortSample],
    exprs: &[SortExpr],
    num_partitions: usize,
) -> Vec<Vec<ScalarValue>> {
    let target = num_partitions.min(MAX_RANGE_SPLITTERS + 1);
    if target <= 1 || samples.len() < 2 || exprs.is_empty() {
        return Vec::new();
    }
    samples.sort_unstable_by(|a, b| compare_sort_key_rows(a, b, exprs));
    let total: u128 = samples.iter().map(|s| u128::from(s.weight)).sum();
    let mut splitters: Vec<Vec<ScalarValue>> = Vec::with_capacity(target - 1);
    let mut idx = 0;
    let mut cumulative = u128::from(samples[0].weight);
    for i in 1..target {
        // Splitters are inclusive upper bounds, so take the first key reaching this rank.
        let rank = (total * i as u128).div_ceil(target as u128);
        while cumulative < rank {
            idx += 1;
            cumulative += u128::from(samples[idx].weight);
        }
        let key = &samples[idx].key;
        // A maximum splitter would leave the last partition empty.
        if compare_sort_key_rows(key, &samples[samples.len() - 1], exprs).is_eq() {
            break;
        }
        if splitters
            .last()
            .is_none_or(|prev| !compare_sort_key_rows(prev, key, exprs).is_eq())
        {
            splitters.push(key.clone());
        }
    }
    splitters
}

/// Maps one sort-key tuple to its target range partition `0..spec.num_partitions`.
///
/// Guarantees that every key in partition `i` compares strictly less than every key in
/// partition `j > i`, and that all tied keys route deterministically to the same partition.
#[cfg(feature = "test-utils")]
#[inline]
pub fn range_partition_for_key(row_key: &[ScalarValue], spec: &RangePartitionSpec) -> usize {
    let p = usize::from(spec.num_partitions).max(1);
    if p <= 1 || spec.splitters.is_empty() {
        return 0;
    }
    let idx = spec
        .splitters
        .partition_point(|s| compare_sort_key_rows(row_key, s, &spec.exprs) == Ordering::Greater);
    idx.min(p - 1)
}

/// Deterministic reservoir sampler collecting up to `capacity` sort-key tuples without
/// consuming unmanaged host entropy.
pub struct SortKeySampler {
    charge: MemoryReservation,
    capacity: usize,
    seen: u64,
    rng_state: u64,
    samples: Vec<Vec<ScalarValue>>,
}

impl SortKeySampler {
    pub fn new(capacity: usize, seed: u64, pool: &Arc<MemoryPool>) -> Self {
        Self {
            charge: MemoryReservation::new(Some(pool.clone()), "Range sort samples"),
            capacity: capacity.min(MAX_SORT_SAMPLES_PER_WORKER),
            seen: 0,
            rng_state: seed ^ 0x9e37_79b9_7f4a_7c15,
            samples: Vec::new(),
        }
    }

    #[inline]
    fn next_u64(&mut self) -> u64 {
        self.rng_state = self.rng_state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.rng_state;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    pub fn observe_batch(
        &mut self,
        batch: &RowVector,
        exprs: &[SortExpr],
    ) -> Result<(), DistributedError> {
        if self.capacity == 0 || exprs.is_empty() || batch.active_rows() == 0 {
            return Ok(());
        }
        let mut cols = Vec::with_capacity(exprs.len());
        for se in exprs {
            let col = ExprCompiler::eval_expr(&se.expr, batch).map_err(|e| (*e).clone())?;
            cols.push(col);
        }
        'rows: for row in batch.active_indices() {
            self.seen = self.seen.saturating_add(1);
            let slot = if self.samples.len() < self.capacity {
                None
            } else {
                let pick = (self.next_u64() % self.seen) as usize;
                if pick < self.capacity {
                    Some(pick)
                } else {
                    continue;
                }
            };
            let mut bytes = size_of::<Vec<ScalarValue>>() + cols.len() * size_of::<ScalarValue>();
            for col in &cols {
                let len = value_heap_bytes(col, row);
                if len > MAX_SAMPLE_SCALAR_BYTES {
                    continue 'rows;
                }
                bytes += len;
            }
            if self.charge.try_grow(bytes).is_err() {
                continue;
            }
            let key = cols.iter().map(|col| col.get_scalar(row)).collect();
            self.store(slot, key);
        }
        Ok(())
    }

    fn store(&mut self, slot: Option<usize>, key: Vec<ScalarValue>) {
        if let Some(pos) = slot {
            let old = std::mem::replace(&mut self.samples[pos], key);
            self.charge
                .shrink(size_of::<Vec<ScalarValue>>() + scalar_slice_bytes(&old));
        } else {
            self.samples.push(key);
        }
    }

    pub fn merge(&mut self, mut other: Self) {
        // Draw the number of incoming rows without replacement from the two populations
        // (hypergeometric), then take a uniform subset of each reservoir.
        let keep = self.capacity.min(self.samples.len() + other.samples.len());
        self.seen = self.seen.saturating_add(other.seen);
        let mut incoming = 0usize;
        for i in 0..keep {
            if self.next_u64() % (self.seen - i as u64) < other.seen - incoming as u64 {
                incoming += 1;
            }
        }
        // Oversized keys or refused reservations can leave a reservoir underfilled.
        let incoming = incoming.clamp(keep.saturating_sub(self.samples.len()), other.samples.len());
        while self.samples.len() > keep - incoming {
            let index = self.next_u64() as usize % self.samples.len();
            let old = self.samples.swap_remove(index);
            self.charge
                .shrink(size_of::<Vec<ScalarValue>>() + scalar_slice_bytes(&old));
        }
        for _ in 0..incoming {
            let index = self.next_u64() as usize % other.samples.len();
            let key = other.samples.swap_remove(index);
            let bytes = size_of::<Vec<ScalarValue>>() + scalar_slice_bytes(&key);
            let admitted = match (self.charge.pool(), other.charge.pool()) {
                (Some(a), Some(b)) if Arc::ptr_eq(a, b) => {
                    self.charge.take_charge(&mut other.charge, bytes)
                }
                _ => self.charge.try_grow(bytes),
            };
            if admitted.is_ok() {
                self.samples.push(key);
            }
        }
    }

    pub fn into_samples(mut self) -> Vec<SortSample> {
        let count = self.samples.len() as u64;
        if count == 0 {
            return Vec::new();
        }
        // Assign the indivisible remainder uniformly so weights sum to the exact row count.
        let extra = (self.seen % count) as usize;
        for i in 0..extra {
            let j = i + self.next_u64() as usize % (self.samples.len() - i);
            self.samples.swap(i, j);
        }
        self.samples
            .into_iter()
            .enumerate()
            .map(|(i, key)| SortSample {
                key,
                weight: self.seen / count + u64::from(i < extra),
            })
            .collect()
    }
}

/// Scatters `batch` across `0..spec.num_partitions` range buckets according to `spec`.
pub fn scatter_range_batch(
    batch: RowVector,
    spec: &RangePartitionSpec,
    check: &dyn Fn() -> Result<(), DistributedError>,
    mut emit: impl FnMut(usize, RowVector) -> Result<(), DistributedError>,
) -> Result<(), DistributedError> {
    let active = batch.active_rows();
    if active == 0 {
        return Ok(());
    }
    let n = usize::from(spec.num_partitions).max(1);
    if n <= 1 || spec.splitters.is_empty() {
        return emit(0, batch.into_compact());
    }
    check()?;
    let mut key_cols = Vec::with_capacity(spec.exprs.len());
    for se in &spec.exprs {
        let col = ExprCompiler::eval_expr(&se.expr, &batch).map_err(|e| (*e).clone())?;
        key_cols.push(col);
    }
    let mut targets = Vec::with_capacity(active);
    let mut ends = vec![0u32; n];
    for (offset, row) in batch.active_indices().enumerate() {
        if offset != 0 && offset.is_multiple_of(2048) {
            check()?;
        }
        let bucket = spec
            .splitters
            .partition_point(|splitter| {
                key_cols
                    .iter()
                    .zip(splitter)
                    .zip(&spec.exprs)
                    .map(|((col, value), expr)| compare_vector_row_to_scalar(col, row, value, expr))
                    .find(|ord| !ord.is_eq())
                    .is_some_and(Ordering::is_gt)
            })
            .min(n - 1);
        targets.push((row as u32, bucket as u16));
        ends[bucket] += 1;
    }
    let first_bucket = usize::from(targets[0].1);
    if ends[first_bucket] as usize == active {
        return emit(first_bucket, batch.into_compact());
    }
    let mut start = 0u32;
    for count in &mut ends {
        let end = start + *count;
        *count = start;
        start = end;
    }
    let mut permutation = vec![0u32; active];
    for (row, bucket) in targets {
        let pos = &mut ends[usize::from(bucket)];
        permutation[*pos as usize] = row;
        *pos += 1;
    }
    let permuted = batch.take_shared(&permutation);
    drop((permutation, batch));
    let mut start = 0usize;
    for (bucket, end) in ends.into_iter().enumerate() {
        let end = end as usize;
        if start < end {
            emit(bucket, permuted.slice(start, end - start))?;
        }
        start = end;
    }
    Ok(())
}
