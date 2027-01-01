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

//! Extrema-based witness join operator.
//!
//! For each candidate equality key, two extrema summarize all ordered witness comparisons.
//! Replaying the original candidate batches preserves their payload, duplicates and SQL NULLs.

use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering::Relaxed;

use fastant::Instant;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::BloomFilter;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::RowVector;
use goose_vector::RuntimeFilter;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

use crate::ProfileOperatorKind as Kind;
use crate::ProfileRuntimeFilterMeta as RfMeta;
use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::metrics::ExecutionProfileNode;
use crate::metrics::OperatorMetrics;
use crate::operators::hash_join::membership_budget;
use crate::operators::hash_join::rf_memory_budget_from_pool;
pub use crate::operators::witness_groups::Extrema;
use crate::operators::witness_groups::SHARDS;
pub use crate::operators::witness_groups::Sharded;
pub use crate::operators::witness_groups::WitnessGroups;
use crate::planner::WitnessSpec as Spec;
use crate::pool::MorselThreadPool;
use crate::spill_buffer::BatchStream;

/// Flat integer lanes avoid scalar construction on the two witness columns of a scan.
/// Dictionary and constant vectors retain the vector's ordinary null and index semantics.
pub fn integer(vector: &Vector, row: usize) -> Option<i64> {
    match vector {
        Vector::Flat(FlatVector::Int64 { values, nulls }) => nulls
            .as_ref()
            .is_none_or(|n| n.is_set(row))
            .then(|| values[row]),
        Vector::Flat(FlatVector::Int32 { values, nulls }) => nulls
            .as_ref()
            .is_none_or(|n| n.is_set(row))
            .then(|| i64::from(values[row])),
        _ => match vector.get_scalar(row) {
            ScalarValue::Int64(x) => Some(x),
            ScalarValue::Int32(x) => Some(i64::from(x)),
            ScalarValue::Null(_) => None,
            _ => unreachable!("validated integer vector"),
        },
    }
}

pub struct CandidateIndex {
    pub spec: Spec,
    #[cfg(feature = "test-utils")]
    pub groups: Sharded,
    #[cfg(not(feature = "test-utils"))]
    groups: Sharded,
    #[cfg(feature = "test-utils")]
    pub charge: MemoryReservation,
    #[cfg(not(feature = "test-utils"))]
    charge: MemoryReservation,
    pub metrics: Arc<OperatorMetrics>,
}

// For a frequently probed witness filter, a larger exact bitmap can avoid materializing
// Bloom false positives. Limit the extra space by both its footprint relative to Bloom
// and the headroom available to this query and its ancestors.
pub fn repeated_probes_favor_exact(
    keys: usize,
    probe_rows: u64,
    exact_bytes: usize,
    bloom_bytes: usize,
    pool: Option<&MemoryPool>,
) -> bool {
    probe_rows / 16 >= keys as u64
        && exact_bytes <= bloom_bytes.saturating_mul(8)
        && pool.is_some_and(|p| {
            p.is_bounded() && exact_bytes <= (p.limit_bytes() / 64).min(p.available_bytes() / 16)
        })
}

/// Price candidate replay and index growth against the currently free pool. The index
/// retains one key and two extrema per slot and temporarily owns both tables on growth.
pub fn admitted(spec: &Spec, has_spill: bool, memory_pool: Option<&Arc<MemoryPool>>) -> bool {
    if has_spill {
        return true;
    }
    let Some(pool) = memory_pool else {
        return true;
    };
    if !pool.is_bounded() {
        return true;
    }
    let Some(rows) = spec.candidate_rows else {
        return false;
    };
    let index = WitnessGroups::slots_for(rows)
        .unwrap_or(usize::MAX)
        .saturating_mul(size_of::<(i64, Extrema)>());
    let bytes = rows
        .saturating_mul(spec.candidate_width)
        .saturating_add(index)
        .saturating_add(index / 2);
    bytes <= pool.available_bytes() / 2
}

/// Upper bound on streaming witness-scan headroom reserved beside the candidate index.
const MAX_WITNESS_SCAN_HEADROOM_BYTES: usize = 64 * 1024 * 1024;

/// Returns `(budget, min_pool_headroom)` for building a candidate extrema index in a
/// bounded pool.
///
/// Reserves headroom for the streaming witness scan (capped at 64 MiB on large pools,
/// scaling with `limit / 4` on smaller pools) plus the advisory Bloom filter built
/// during witness observation, while keeping at least 1/4 of remaining free pool
/// memory available for upstream and sibling operators.
fn index_budget_and_headroom(
    spec: &Spec,
    rows: usize,
    memory_pool: Option<&Arc<MemoryPool>>,
) -> (usize, usize) {
    let Some(pool) = memory_pool.filter(|p| p.is_bounded()) else {
        return (usize::MAX, 0);
    };
    let available = pool.available_bytes();
    let scan_headroom = (pool.limit_bytes() / 4).min(MAX_WITNESS_SCAN_HEADROOM_BYTES);
    let filter_headroom = if spec.can_filter_scan {
        BloomFilter::estimated_bytes(rows).min(rf_memory_budget_from_pool(Some(pool)))
    } else {
        0
    };
    let min_headroom = scan_headroom.saturating_add(filter_headroom);
    let headroom = (available / 4).max(min_headroom);
    (available.saturating_sub(headroom), min_headroom)
}

impl CandidateIndex {
    pub(crate) fn len(&self) -> usize {
        self.groups.len()
    }

    pub fn create(
        spec: Spec,
        batches: &BatchStream,
        memory_pool: Option<&Arc<MemoryPool>>,
        check_cancelled: &(impl Fn() -> exn::Result<(), ExecError> + Sync),
        metrics: Arc<OperatorMetrics>,
    ) -> exn::Result<Option<Self>, ExecError> {
        let mut index = Self {
            spec,
            groups: Sharded::default(),
            metrics,
            charge: MemoryReservation::new(memory_pool.cloned(), "Candidate join index"),
        };
        // Leave headroom for the streaming witness scan, advisory Bloom filter, and
        // neighboring live state. A refusal resumes the ordinary join before its right
        // input is opened.
        let (budget, headroom) = index_budget_and_headroom(&spec, batches.num_rows(), memory_pool);
        let result = index.build(batches, budget, headroom, check_cancelled);
        match result {
            Ok(()) => Ok(Some(index)),
            Err(e) if e.code == goose_ir::ErrorCode::MemoryLimitExceeded => Ok(None),
            Err(e) => Err(e),
        }
    }

    fn build(
        &mut self,
        batches: &BatchStream,
        budget: usize,
        headroom: usize,
        check: &(impl Fn() -> exn::Result<(), ExecError> + Sync),
    ) -> exn::Result<(), ExecError> {
        let pool = MorselThreadPool::current();
        let workers = MorselThreadPool::effective_workers(
            batches.num_rows(),
            8,
            pool.num_workers().min(batches.num_batches()),
        );
        let column = self.spec.left_key;
        let memory_pool = self.charge.pool().cloned();
        // Allow for doubling of the driver-local key buffers and their minimum capacity.
        let scratch = batches
            .num_rows()
            .saturating_mul(2 * size_of::<i64>())
            .saturating_add(workers * SHARDS * (size_of::<Vec<i64>>() + 4 * size_of::<i64>()));
        let estimated_sharded = Sharded::estimated_bytes(batches.num_rows());
        let mut temp = MemoryReservation::new(memory_pool.clone(), "Candidate radix scatter");
        if workers > 1
            && scratch.saturating_add(estimated_sharded) <= budget
            && temp.try_grow_with_headroom(scratch, headroom).is_ok()
            && let Some(resident) = batches.memory_batches()
        {
            let buckets = pool
                .map(workers, workers, |w| {
                    let mut local: [Vec<i64>; SHARDS] = std::array::from_fn(|_| Vec::new());
                    for batch in resident.iter().skip(w).step_by(workers) {
                        check()?;
                        for row in batch.active_indices() {
                            if let Some(key) = integer(batch.column(column), row) {
                                local[crate::operators::witness_groups::shard(key)].push(key);
                            }
                        }
                    }
                    Ok(local)
                })
                .into_iter()
                .collect::<exn::Result<Vec<_>, ExecError>>()?;
            let sharded_budget = budget.saturating_sub(temp.bytes());
            match Sharded::build(&buckets, sharded_budget, headroom, &mut self.charge, check) {
                Ok(groups) => {
                    self.groups = groups;
                    return Ok(());
                }
                Err(e) if e.code == goose_ir::ErrorCode::MemoryLimitExceeded => {
                    // Release scatter scratch and reset the index before retrying with
                    // the zero-scratch incremental path rather than dropping the witness
                    // index and its runtime filter.
                    drop(buckets);
                    drop(temp);
                    self.groups = Sharded::default();
                    self.charge.shrink(self.charge.bytes());
                }
                Err(e) => return Err(e),
            }
        } else {
            drop(temp);
        }
        self.groups = Sharded::for_incremental(batches.num_rows());
        batches.visit_batches(memory_pool.as_ref(), |b| {
            check()?;
            for row in b.active_indices() {
                if let Some(key) = integer(b.column(column), row) {
                    self.groups
                        .insert_with_headroom(key, budget, headroom, &mut self.charge)?;
                }
            }
            Ok(())
        })
    }

    /// Build an advisory runtime filter over the candidate keys for the witness scan.
    /// Only the unchanged left side is replayed for anti output. A false-positive right
    /// key still goes through the full equality lookup and residual witness comparison.
    pub(crate) fn build_scan_filter(
        &self,
        name: &str,
        dt: &DataType,
        domain: u64,
        memory_pool: Option<&Arc<MemoryPool>>,
        charge: &mut MemoryReservation,
    ) -> Option<RuntimeFilter> {
        if !self.spec.can_filter_scan || self.groups.len() == 0 {
            return None;
        }
        let count = self.groups.len();
        if count as u64 > domain / 4 {
            return None;
        }
        let budget = membership_budget(memory_pool, charge.bytes());
        let (lo, hi) = self.groups.key_bounds();
        let selectivity = count as f64 / domain as f64;
        if !matches!(dt, DataType::Int32 | DataType::Int64) {
            return None;
        }
        if *dt == DataType::Int32 && (i32::try_from(lo).is_err() || i32::try_from(hi).is_err()) {
            return None;
        }
        let span = i128::from(hi) - i128::from(lo);
        let exact_bytes = usize::try_from(span / 64 + 1)
            .unwrap_or(usize::MAX)
            .saturating_mul(8);
        let bloom_bytes = BloomFilter::estimated_bytes(count);
        let use_exact = (exact_bytes <= budget
            && goose_vector::exact_bitset_allowed_with_budget(span, count, budget))
            || repeated_probes_favor_exact(
                count,
                self.spec.witness_rows,
                exact_bytes,
                bloom_bytes,
                memory_pool.map(Arc::as_ref),
            );
        let filter = if use_exact && charge.try_grow(exact_bytes).is_ok() {
            let mut bits = vec![0u64; exact_bytes / 8];
            let words = AtomicU64::from_mut_slice(&mut bits);
            self.groups.visit(|key| {
                let offset = key.abs_diff(lo);
                words[(offset / 64) as usize].fetch_or(1 << (offset % 64), Relaxed);
            });
            RuntimeFilter::from_int_domain(name, dt, lo, hi, Some(bits.into()), selectivity)?
        } else {
            if bloom_bytes > budget {
                return None;
            }
            charge.try_grow(bloom_bytes).ok()?;
            let mut bits = vec![0u64; BloomFilter::block_count_for(count)];
            let words = AtomicU64::from_mut_slice(&mut bits);
            self.groups.visit(|key| {
                BloomFilter::insert_block_hash_atomic(words, goose_ir::hash::hash_u64(key as u64));
            });
            RuntimeFilter::from_int_domain(name, dt, lo, hi, None, selectivity)?
                .with_bloom(BloomFilter::from_built_blocks(bits, None))?
        };
        Some(
            filter
                .with_producer_join_id(self.metrics.join_id)
                .advisory(),
        )
    }

    pub(crate) fn observe(&self, batch: &RowVector) -> exn::Result<(), ExecError> {
        let start = Instant::now();
        if let Some(sel) = &batch.selection {
            self.observe_rows(batch, sel.iter_selected());
        } else {
            self.observe_rows(batch, 0..batch.num_rows);
        }
        self.metrics.add_rows_in(batch.active_rows() as u64);
        self.metrics.add_batches_in(1);
        self.metrics.add_wall_ns(start.elapsed().as_nanos() as u64);
        Ok(())
    }

    fn observe_rows(&self, batch: &RowVector, rows: impl Iterator<Item = usize>) {
        let groups = &self.groups;
        let keys = batch.column(self.spec.right_key);
        let values = batch.column(self.spec.right_value);
        // Merge adjacent witnesses in batch-local registers before sharing their extrema
        // with other drivers. Repeated runs of the same key still merge commutatively.
        let flush = |(key, lo, hi)| {
            if let Some(group) = groups.get(&key) {
                group.observe(lo, hi);
            }
        };
        let clustered = batch.num_rows >= 32
            && crate::operators::has_clustered_prefix(
                (0..batch.num_rows).map(|r| integer(keys, r)),
            );
        if !clustered {
            for row in rows {
                if let Some(group) = integer(keys, row).and_then(|k| groups.get(&k))
                    && let Some(value) = integer(values, row)
                {
                    group.observe(value, value);
                }
            }
            return;
        }
        let mut run: Option<(i64, i64, i64)> = None;
        for row in rows {
            if let (Some(key), Some(value)) = (integer(keys, row), integer(values, row)) {
                if let Some((last, lo, hi)) = &mut run {
                    if *last == key {
                        *lo = (*lo).min(value);
                        *hi = (*hi).max(value);
                        continue;
                    }
                    flush((*last, *lo, *hi));
                }
                run = Some((key, value, value));
            }
        }
        if let Some(last) = run {
            flush(last);
        }
    }
}

pub struct CandidateJoin {
    index: CandidateIndex,
    semi: bool,
    output: Arc<Schema>,
    projection: Option<Vec<usize>>,
    pub metrics: Arc<OperatorMetrics>,
    witness: ExecutionProfileNode,
    name: String,
}

pub(crate) struct WitnessJoinSpec {
    pub(crate) index: CandidateIndex,
    pub(crate) semi: bool,
    pub(crate) output: Arc<Schema>,
    pub(crate) projection: Option<Vec<usize>>,
    pub(crate) metrics: Arc<OperatorMetrics>,
    pub(crate) witness: ExecutionProfileNode,
    pub(crate) name: String,
}

impl CandidateJoin {
    pub(crate) fn new(spec: WitnessJoinSpec) -> Self {
        Self {
            index: spec.index,
            semi: spec.semi,
            output: spec.output,
            projection: spec.projection,
            metrics: spec.metrics,
            witness: spec.witness,
            name: spec.name,
        }
    }

    pub(crate) fn filter(&self, mut batch: RowVector) -> Option<RowVector> {
        let start = Instant::now();
        let spec = &self.index.spec;
        let mut keep = MutableBitmap::with_capacity(batch.num_rows);
        for row in 0..batch.num_rows {
            let active = batch.selection.as_ref().is_none_or(|s| s.is_selected(row));
            let matches = active
                && integer(batch.column(spec.left_key), row)
                    .and_then(|key| self.index.groups.get(&key))
                    .zip(integer(batch.column(spec.left_value), row))
                    .is_some_and(|(group, value)| group.matches(value, spec.comparison));
            keep.push(active && matches == self.semi);
        }
        self.metrics.add_rows_in(batch.active_rows() as u64);
        self.metrics.add_batches_in(1);
        batch = batch.with_selection(SelectivityVector::from_bitmap(keep.freeze()));
        let n = batch.active_rows();
        if n != 0 {
            if let Some(cols) = &self.projection {
                batch.columns = cols.iter().map(|i| batch.column(*i).clone()).collect();
            }
            batch.schema = Arc::clone(&self.output);
            self.metrics.add_rows_out(n as u64);
            self.metrics.add_batches_out(1);
        }
        self.metrics.add_wall_ns(start.elapsed().as_nanos() as u64);
        (n != 0).then_some(batch)
    }

    pub(crate) fn profile(&self, child: ExecutionProfileNode) -> ExecutionProfileNode {
        ExecutionProfileNode {
            kind: Kind::HashJoin,
            rf_meta: RfMeta {
                join_id: self.metrics.join_id,
                ..Default::default()
            },
            operator: self.name.clone(),
            metrics: self.metrics.snapshot(),
            children: vec![child, self.witness.clone()],
        }
    }
}
