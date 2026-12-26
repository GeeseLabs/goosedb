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
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::BloomFilter;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::RowVector;
use goose_vector::RuntimeFilter;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

use super::witness_groups::DualWitnessValue;
pub use super::witness_groups::Extrema;
pub(crate) use super::witness_groups::NotEqState;
use super::witness_groups::SHARDS;
use super::witness_groups::Sharded;
pub use super::witness_groups::WitnessGroups;
pub use super::witness_groups::WitnessTable;
use crate::ProfileOperatorKind as Kind;
use crate::ProfileRuntimeFilterMeta as RfMeta;
use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::metrics::ExecutionProfileNode;
use crate::metrics::OperatorMetrics;
use crate::operators::exchange::PreparedFilter;
use crate::operators::hash_join::membership_budget;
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

pub struct FusedObserve {
    pub(crate) unfiltered_val: usize,
    pub(crate) filtered_val: usize,
    pub(crate) cond_pred: Option<Expr>,
    pub compact_not_eq: bool,
}

pub struct StackedFilterSpec {
    /// Extrema slot 0 check (unfiltered side).
    pub(crate) val0: usize,
    pub(crate) cmp0: BinaryOp,
    pub(crate) semi0: bool,
    /// Extrema slot 1 check (filtered side).
    pub(crate) val1: usize,
    pub(crate) cmp1: BinaryOp,
    pub(crate) semi1: bool,
}

pub struct CandidateIndex {
    pub spec: Spec,
    #[cfg(feature = "test-utils")]
    pub groups: WitnessTable,
    #[cfg(not(feature = "test-utils"))]
    groups: WitnessTable,
    #[cfg(feature = "test-utils")]
    pub fused: Option<(FusedObserve, PreparedFilter)>,
    #[cfg(not(feature = "test-utils"))]
    fused: Option<(FusedObserve, PreparedFilter)>,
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
    let index = WitnessGroups::<Extrema>::slots_for(rows)
        .unwrap_or(usize::MAX)
        .saturating_mul(size_of::<(i64, Extrema)>());
    let bytes = rows
        .saturating_mul(spec.candidate_width)
        .saturating_add(index)
        .saturating_add(index / 2);
    bytes <= pool.available_bytes() / 2
}

impl CandidateIndex {
    pub(crate) fn len(&self) -> usize {
        self.groups.len()
    }

    pub fn create(
        spec: Spec,
        fused: Option<FusedObserve>,
        batches: &BatchStream,
        memory_pool: Option<&Arc<MemoryPool>>,
        check_cancelled: &(impl Fn() -> exn::Result<(), ExecError> + Sync),
        metrics: Arc<OperatorMetrics>,
    ) -> exn::Result<Option<Self>, ExecError> {
        let groups = match &fused {
            None => WitnessTable::Single(Sharded::default()),
            Some(f) if f.compact_not_eq => WitnessTable::DualNotEq(Sharded::default()),
            Some(_) => WitnessTable::Dual(Sharded::default()),
        };
        let mut index = Self {
            spec,
            groups,
            fused: fused.map(|f| (f, PreparedFilter::new(memory_pool))),
            metrics,
            charge: MemoryReservation::new(memory_pool.cloned(), "Candidate join index"),
        };
        // Leave headroom for the witness scan and any neighboring live state. A refusal
        // resumes the ordinary join before its right input is opened.
        let budget = memory_pool.map_or(usize::MAX, |p| p.available_bytes() / 4);
        let result = index.build(batches, budget, check_cancelled);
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
        check: &(impl Fn() -> exn::Result<(), ExecError> + Sync),
    ) -> exn::Result<(), ExecError> {
        let pool = MorselThreadPool::global();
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
        let mut temp = MemoryReservation::new(memory_pool.clone(), "Candidate radix scatter");
        if workers > 1
            && scratch < budget
            && temp.try_grow(scratch).is_ok()
            && let Some(resident) = batches.memory_batches()
        {
            let buckets = pool
                .map(workers, workers, |w| {
                    let mut local: [Vec<i64>; SHARDS] = std::array::from_fn(|_| Vec::new());
                    for batch in resident.iter().skip(w).step_by(workers) {
                        check()?;
                        for row in batch.active_indices() {
                            if let Some(key) = integer(batch.column(column), row) {
                                local[super::witness_groups::shard(key)].push(key);
                            }
                        }
                    }
                    Ok(local)
                })
                .into_iter()
                .collect::<exn::Result<Vec<_>, ExecError>>()?;
            match &mut self.groups {
                WitnessTable::Single(g) => {
                    *g = Sharded::build(&buckets, budget, &mut self.charge, check)?
                }
                WitnessTable::Dual(g) => {
                    *g = Sharded::build(&buckets, budget, &mut self.charge, check)?
                }
                WitnessTable::DualNotEq(g) => {
                    *g = Sharded::build(&buckets, budget, &mut self.charge, check)?
                }
            }
            return Ok(());
        }
        drop(temp);
        batches.visit_batches(memory_pool.as_ref(), |b| {
            check()?;
            for row in b.active_indices() {
                if let Some(key) = integer(b.column(column), row) {
                    self.groups.insert(key, budget, &mut self.charge)?;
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
        match (&self.groups, &self.fused) {
            (WitnessTable::Single(groups), None) => {
                if let Some(sel) = &batch.selection {
                    self.observe_rows(groups, batch, sel.iter_selected());
                } else {
                    self.observe_rows(groups, batch, 0..batch.num_rows);
                }
            }
            (WitnessTable::Dual(groups), Some(fused)) => {
                self.observe_dual_batch(groups, fused, batch)?;
            }
            (WitnessTable::DualNotEq(groups), Some(fused)) => {
                self.observe_dual_batch(groups, fused, batch)?;
            }
            _ => unreachable!("WitnessTable variant matches fused config"),
        }
        self.metrics.add_rows_in(batch.active_rows() as u64);
        self.metrics.add_batches_in(1);
        self.metrics.add_wall_ns(start.elapsed().as_nanos() as u64);
        Ok(())
    }

    fn observe_rows(
        &self,
        groups: &Sharded<Extrema>,
        batch: &RowVector,
        rows: impl Iterator<Item = usize>,
    ) {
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

    fn observe_dual_batch<V: DualWitnessValue>(
        &self,
        groups: &Sharded<V>,
        (fused, program): &(FusedObserve, PreparedFilter),
        batch: &RowVector,
    ) -> exn::Result<(), ExecError> {
        let cond_mask = match &fused.cond_pred {
            Some(pred) => Some(program.eval(pred, batch)?),
            None => None,
        };
        if let Some(sel) = &batch.selection {
            self.observe_dual_rows(
                groups,
                fused,
                cond_mask.as_ref(),
                batch,
                sel.iter_selected(),
            );
        } else {
            self.observe_dual_rows(groups, fused, cond_mask.as_ref(), batch, 0..batch.num_rows);
        }
        Ok(())
    }

    fn observe_dual_rows<V: DualWitnessValue>(
        &self,
        groups: &Sharded<V>,
        fused: &FusedObserve,
        cond_mask: Option<&SelectivityVector>,
        batch: &RowVector,
        rows: impl Iterator<Item = usize>,
    ) {
        let keys = batch.column(self.spec.right_key);
        let vals0 = batch.column(fused.unfiltered_val);
        let vals1 = batch.column(fused.filtered_val);
        let same_val = fused.unfiltered_val == fused.filtered_val;
        let flush = |(key, lo0, hi0, lo1, hi1): (i64, i64, i64, i64, i64)| {
            if let Some(pair) = groups.get(&key) {
                pair.observe_pair(lo0, hi0, lo1, hi1);
            }
        };
        let clustered = batch.num_rows >= 32
            && crate::operators::has_clustered_prefix(
                (0..batch.num_rows).map(|r| integer(keys, r)),
            );
        if !clustered {
            for row in rows {
                let Some(pair) = integer(keys, row).and_then(|k| groups.get(&k)) else {
                    continue;
                };
                let v0 = integer(vals0, row);
                if let Some(v) = v0 {
                    pair.observe_first(v);
                }
                if cond_mask.is_none_or(|m| m.is_selected(row)) {
                    let v1 = if same_val { v0 } else { integer(vals1, row) };
                    if let Some(v) = v1 {
                        pair.observe_second(v);
                    }
                }
            }
            return;
        }
        let mut run: Option<(i64, i64, i64, i64, i64)> = None;
        for row in rows {
            let Some(key) = integer(keys, row) else {
                continue;
            };
            let v0 = integer(vals0, row);
            let cond = cond_mask.is_none_or(|m| m.is_selected(row));
            let v1 = if cond {
                if same_val { v0 } else { integer(vals1, row) }
            } else {
                None
            };
            if v0.is_none() && v1.is_none() {
                continue;
            }
            if let Some((last, lo0, hi0, lo1, hi1)) = &mut run {
                if *last == key {
                    if let Some(v) = v0 {
                        *lo0 = (*lo0).min(v);
                        *hi0 = (*hi0).max(v);
                    }
                    if let Some(v) = v1 {
                        *lo1 = (*lo1).min(v);
                        *hi1 = (*hi1).max(v);
                    }
                    continue;
                }
                flush((*last, *lo0, *hi0, *lo1, *hi1));
            }
            let (lo0, hi0) = v0.map_or((i64::MAX, i64::MIN), |v| (v, v));
            let (lo1, hi1) = v1.map_or((i64::MAX, i64::MIN), |v| (v, v));
            run = Some((key, lo0, hi0, lo1, hi1));
        }
        if let Some(last) = run {
            flush(last);
        }
    }
}

pub struct CandidateJoin {
    index: CandidateIndex,
    semi: bool,
    stacked: Option<StackedFilterSpec>,
    output: Arc<Schema>,
    projection: Option<Vec<usize>>,
    pub metrics: Arc<OperatorMetrics>,
    witness: ExecutionProfileNode,
    name: String,
}

pub(crate) struct WitnessJoinSpec {
    pub(crate) index: CandidateIndex,
    pub(crate) semi: bool,
    pub(crate) stacked: Option<StackedFilterSpec>,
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
            stacked: spec.stacked,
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
        match (&self.index.groups, &self.stacked) {
            (WitnessTable::Single(groups), None) => {
                for row in 0..batch.num_rows {
                    let active = batch.selection.as_ref().is_none_or(|s| s.is_selected(row));
                    let matches = active
                        && integer(batch.column(spec.left_key), row)
                            .and_then(|key| groups.get(&key))
                            .zip(integer(batch.column(spec.left_value), row))
                            .is_some_and(|(group, value)| group.matches(value, spec.comparison));
                    keep.push(active && matches == self.semi);
                }
            }
            (WitnessTable::Dual(groups), Some(st)) => {
                Self::filter_dual(groups, st, spec.left_key, &batch, &mut keep);
            }
            (WitnessTable::DualNotEq(groups), Some(st)) => {
                Self::filter_dual(groups, st, spec.left_key, &batch, &mut keep);
            }
            _ => unreachable!("WitnessTable variant matches stacked config"),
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

    fn filter_dual<V: DualWitnessValue>(
        groups: &Sharded<V>,
        st: &StackedFilterSpec,
        left_key: usize,
        batch: &RowVector,
        keep: &mut MutableBitmap,
    ) {
        let key_col = batch.column(left_key);
        let val0_col = batch.column(st.val0);
        let val1_col = batch.column(st.val1);
        let same_val = st.val0 == st.val1;
        for row in 0..batch.num_rows {
            let active = batch.selection.as_ref().is_none_or(|s| s.is_selected(row));
            if !active {
                keep.push(false);
                continue;
            }
            let pair = integer(key_col, row).and_then(|key| groups.get(&key));
            let v0 = integer(val0_col, row);
            let v1 = if same_val { v0 } else { integer(val1_col, row) };
            let m0 = pair
                .zip(v0)
                .is_some_and(|(p, v)| p.matches_first(v, st.cmp0));
            let m1 = pair
                .zip(v1)
                .is_some_and(|(p, v)| p.matches_second(v, st.cmp1));
            keep.push(m0 == st.semi0 && m1 == st.semi1);
        }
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
