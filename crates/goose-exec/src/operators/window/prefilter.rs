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

//! Bounded rank prefiltering and workspace/slicing helpers for window execution.

use std::cmp::Ordering;
use std::collections::BTreeSet;
use std::collections::BinaryHeap;
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;

use goose_ir::Expr;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::WindowExpr;
use goose_ir::WindowFunc;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::Vector;

use super::super::ordering::comparator;
use super::PackedCol;
use super::WindowKeys;
use super::keys;
use super::partition_sort::OrderPartitionOpts;
use super::partition_sort::order_partition;
use crate::config::FastPath;
use crate::config::FastPathSwitches;
use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::pool::MorselThreadPool;

pub(super) fn competing_partition_keys(keys: &[Expr], schema: &Schema) -> bool {
    keys.iter()
        .map(|key| super::super::sort::count_fallible_ops(key, schema))
        .sum::<usize>()
        > 1
}

/// Reduces each driver's output before the window input buffer takes ownership.
#[derive(Clone)]
pub struct RankPrefix {
    keys: Arc<WindowKeys>,
    exprs: Arc<[WindowExpr]>,
    limit: usize,
    function: WindowFunc,
}

impl RankPrefix {
    pub fn new(exprs: &[WindowExpr], limit: Option<usize>) -> Option<Self> {
        let limit = limit.filter(|&k| k > 0)?;
        if exprs.is_empty() || !exprs.iter().all(|w| w.func.is_rank()) {
            return None;
        }
        Some(Self {
            limit,
            keys: Default::default(),
            function: WindowExpr::prefix_function(exprs)?,
            exprs: exprs.into(),
        })
    }

    /// Keeps the rows of `batch` that rank within the limit among the batch's own rows.
    pub fn reduce(
        &self,
        batch: RowVector,
        pool: Option<&Arc<MemoryPool>>,
    ) -> exn::Result<RowVector, ExecError> {
        debug_assert!(batch.selection.is_none());
        let first = &self.exprs[0];
        if batch.num_rows <= self.limit
            || competing_partition_keys(&first.partition_by, &batch.schema)
        {
            return Ok(batch);
        }
        let candidates = prefilter_with_keys(
            std::slice::from_ref(&batch),
            (first, &self.keys),
            &self.exprs,
            self.limit,
            self.function,
            1,
            pool,
        )?;
        Ok(candidates
            .and_then(|mut batches| batches.pop())
            .unwrap_or(batch))
    }

    /// Creates a per-driver stateful streaming rank prefix reducer with a bounded
    /// partition Top-K threshold table.
    pub fn driver_state(
        &self,
        pool: Option<Arc<MemoryPool>>,
        fast_paths: &FastPathSwitches,
    ) -> RankPrefixState {
        RankPrefixState::new(self.clone(), pool, fast_paths)
    }
}

/// Maximum number of distinct partitions tracked in a single driver's streaming Top-K
/// threshold table; overflow partitions pass through losslessly.
const MAX_TRACKED_PARTITIONS: usize = 4_096;
/// Upper bound on memory reserved by one driver's streaming Top-K threshold table (`16 MiB`).
const MAX_CUTOFF_TABLE_BYTES: usize = 16 << 20;
const UNTRACKED_PARTITION: u32 = u32::MAX;

/// Canonical SQL-order-preserving fixed-width order key (`NULLS FIRST/LAST`, `ASC/DESC`,
/// signed/unsigned integers, dates, timestamps, floats with `-0.0 == +0.0` & `NaN`, booleans,
/// and `Decimal128`).
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct OrdKey {
    null_rank: u8,
    hi: u64,
    lo: u64,
}

enum OrdKeyValues<'a> {
    Packed(PackedCol<'a>),
    Decimal128(&'a [i128], bool),
    Boolean(&'a goose_vector::Bitmap, bool),
}

struct OrdKeyEncoder<'a> {
    values: OrdKeyValues<'a>,
    nulls: Option<&'a goose_vector::Bitmap>,
    null_key: OrdKey,
}

impl<'a> OrdKeyEncoder<'a> {
    fn try_new(col: &'a FlatVector, spec: &SortExpr) -> Option<Self> {
        let values = if let Some(packed) = PackedCol::from_flat_values(col, spec.asc) {
            OrdKeyValues::Packed(packed)
        } else {
            match col {
                FlatVector::Decimal128 { values, .. } => {
                    OrdKeyValues::Decimal128(values.as_slice(), spec.asc)
                }
                FlatVector::Boolean { values, .. } => OrdKeyValues::Boolean(values, spec.asc),
                _ => return None,
            }
        };
        Some(Self {
            values,
            nulls: col.nulls(),
            null_key: OrdKey {
                null_rank: if spec.nulls_first { 0 } else { 2 },
                hi: 0,
                lo: 0,
            },
        })
    }

    #[inline]
    fn encode(&self, row: usize) -> OrdKey {
        if self.nulls.is_some_and(|bm| !bm.is_set(row)) {
            return self.null_key;
        }
        let (hi, lo) = match self.values {
            OrdKeyValues::Packed(packed) => (0, packed.key(row)),
            OrdKeyValues::Decimal128(slice, asc) => {
                let ordered = (slice[row] as u128) ^ (1u128 << 127);
                let u = if asc { ordered } else { !ordered };
                ((u >> 64) as u64, u as u64)
            }
            OrdKeyValues::Boolean(bm, asc) => {
                let b = u64::from(bm.is_set(row));
                (0, if asc { b } else { 1 - b })
            }
        };
        OrdKey {
            null_rank: 1,
            hi,
            lo,
        }
    }
}

enum CutoffState {
    RowNumber {
        heap: BinaryHeap<(OrdKey, u64)>,
        last_gen: u64,
        boundary_quota: usize,
    },
    Rank(BinaryHeap<OrdKey>),
    DenseRank(BTreeSet<OrdKey>),
}

enum PartitionIndex {
    Global(Option<usize>),
    Int {
        null_slot: Option<usize>,
        map: goose_ir::hash::TableMap<i128, usize>,
    },
    Bytes {
        null_slot: Option<usize>,
        map: goose_ir::hash::TableMap<Box<[u8]>, usize>,
    },
}

fn scalar_int_key(col: &FlatVector, row: usize) -> Option<Option<i128>> {
    if col.nulls().is_some_and(|bm| !bm.is_set(row)) {
        return Some(None);
    }
    Some(Some(match col {
        FlatVector::Boolean { values, .. } => i128::from(values.is_set(row)),
        FlatVector::Int8 { values, .. } => i128::from(values[row]),
        FlatVector::Int16 { values, .. } => i128::from(values[row]),
        FlatVector::Int32 { values, .. } | FlatVector::Date32 { values, .. } => {
            i128::from(values[row])
        }
        FlatVector::Int64 { values, .. } | FlatVector::TimestampMicros { values, .. } => {
            i128::from(values[row])
        }
        FlatVector::UInt8 { values, .. } => i128::from(values[row]),
        FlatVector::UInt16 { values, .. } => i128::from(values[row]),
        FlatVector::UInt32 { values, .. } => i128::from(values[row]),
        FlatVector::UInt64 { values, .. } => i128::from(values[row]),
        FlatVector::Decimal128 { values, .. } => values[row],
        FlatVector::Float32 { values, .. } => {
            i128::from(goose_ir::types::canonical_f32_bits(values[row]))
        }
        FlatVector::Float64 { values, .. } => {
            i128::from(goose_ir::types::canonical_f64_bits(values[row]))
        }
        _ => return None,
    }))
}

fn supports_multi_key_col(col: &FlatVector) -> bool {
    matches!(
        col,
        FlatVector::Boolean { .. }
            | FlatVector::Int8 { .. }
            | FlatVector::Int16 { .. }
            | FlatVector::Int32 { .. }
            | FlatVector::Int64 { .. }
            | FlatVector::UInt8 { .. }
            | FlatVector::UInt16 { .. }
            | FlatVector::UInt32 { .. }
            | FlatVector::UInt64 { .. }
            | FlatVector::Date32 { .. }
            | FlatVector::TimestampMicros { .. }
            | FlatVector::Decimal128 { .. }
            | FlatVector::Float32 { .. }
            | FlatVector::Float64 { .. }
            | FlatVector::Utf8 { .. }
            | FlatVector::Binary { .. }
    )
}

fn encode_multi_key_row(cols: &[FlatVector], row: usize, out: &mut Vec<u8>) {
    out.clear();
    for col in cols {
        if col.nulls().is_some_and(|bm| !bm.is_set(row)) {
            out.push(0);
            continue;
        }
        out.push(1);
        match col {
            FlatVector::Utf8 { views, buffers, .. } => {
                let bytes = views[row].as_bytes(buffers);
                out.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
                out.extend_from_slice(bytes);
            }
            FlatVector::Binary { views, buffers, .. } => {
                let bytes = views[row].0.as_bytes(buffers);
                out.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
                out.extend_from_slice(bytes);
            }
            _ => {
                let v = scalar_int_key(col, row)
                    .expect("supported multi-key column")
                    .expect("non-null checked above");
                out.extend_from_slice(&v.to_le_bytes());
            }
        }
    }
}

/// Per-driver persistent bounded partition Top-K threshold table for streaming
/// `ROW_NUMBER / RANK / DENSE_RANK <= K` pruning across batches.
pub struct RankPrefixState {
    prefix: RankPrefix,
    fast_paths: FastPathSwitches,
    index: Option<PartitionIndex>,
    states: Vec<CutoffState>,
    key_buf: Vec<u8>,
    batch_gen: u64,
    max_bytes: usize,
    reservation: MemoryReservation,
}

impl RankPrefixState {
    fn new(
        prefix: RankPrefix,
        pool: Option<Arc<MemoryPool>>,
        fast_paths: &FastPathSwitches,
    ) -> Self {
        let max_bytes = pool
            .as_deref()
            .filter(|p| p.is_bounded())
            .map_or(MAX_CUTOFF_TABLE_BYTES, |p| {
                (p.limit_bytes() / 64).min(MAX_CUTOFF_TABLE_BYTES)
            });
        Self {
            prefix,
            fast_paths: fast_paths.clone(),
            index: None,
            states: Vec::new(),
            key_buf: Vec::new(),
            batch_gen: 0,
            max_bytes,
            reservation: MemoryReservation::new(pool, "WindowRankCutoff"),
        }
    }

    fn try_charge(&mut self, delta: usize) -> bool {
        if delta == 0 {
            return true;
        }
        if self.reservation.bytes().saturating_add(delta) > self.max_bytes {
            return false;
        }
        self.reservation.try_grow(delta).is_ok()
    }

    fn new_cutoff_state(&self, single_order_key: bool) -> CutoffState {
        match self.prefix.function {
            WindowFunc::RowNumber if single_order_key => CutoffState::RowNumber {
                heap: BinaryHeap::new(),
                last_gen: 0,
                boundary_quota: 0,
            },
            WindowFunc::DenseRank => CutoffState::DenseRank(BTreeSet::new()),
            _ => CutoffState::Rank(BinaryHeap::new()),
        }
    }

    fn init_partition_index(&mut self, part_cols: &[FlatVector]) -> bool {
        if self.index.is_some() {
            return true;
        }
        let idx = match part_cols {
            [] => PartitionIndex::Global(None),
            [FlatVector::Utf8 { .. } | FlatVector::Binary { .. }] => PartitionIndex::Bytes {
                null_slot: None,
                map: Default::default(),
            },
            [single] if supports_multi_key_col(single) => PartitionIndex::Int {
                null_slot: None,
                map: Default::default(),
            },
            cols if cols.iter().all(supports_multi_key_col) => PartitionIndex::Bytes {
                null_slot: None,
                map: Default::default(),
            },
            _ => return false,
        };
        self.index = Some(idx);
        true
    }

    fn alloc_slot(&mut self, extra_bytes: usize, single_order_key: bool) -> Option<usize> {
        if self.states.len() >= MAX_TRACKED_PARTITIONS
            || !self.try_charge(
                size_of::<CutoffState>()
                    .saturating_add(64)
                    .saturating_add(extra_bytes),
            )
        {
            return None;
        }
        let slot = self.states.len();
        self.states.push(self.new_cutoff_state(single_order_key));
        Some(slot)
    }

    fn resolve_partition(
        &mut self,
        part_cols: &[FlatVector],
        row: usize,
        single_order_key: bool,
    ) -> Option<usize> {
        match self.index.as_ref()? {
            PartitionIndex::Global(Some(slot)) => Some(*slot),
            PartitionIndex::Global(None) => {
                let slot = self.alloc_slot(0, single_order_key)?;
                self.index = Some(PartitionIndex::Global(Some(slot)));
                Some(slot)
            }
            PartitionIndex::Int { null_slot, map } => {
                let key = scalar_int_key(&part_cols[0], row)?;
                if let Some(slot) = match key {
                    None => *null_slot,
                    Some(v) => map.get(&v).copied(),
                } {
                    return Some(slot);
                }
                let slot = self.alloc_slot(0, single_order_key)?;
                if let Some(PartitionIndex::Int { null_slot, map }) = &mut self.index {
                    match key {
                        None => *null_slot = Some(slot),
                        Some(v) => {
                            map.insert(v, slot);
                        }
                    }
                }
                Some(slot)
            }
            PartitionIndex::Bytes { null_slot, map } if part_cols.len() == 1 => {
                let col = &part_cols[0];
                if col.nulls().is_some_and(|bm| !bm.is_set(row)) {
                    if let Some(slot) = *null_slot {
                        return Some(slot);
                    }
                    let slot = self.alloc_slot(0, single_order_key)?;
                    if let Some(PartitionIndex::Bytes { null_slot, .. }) = &mut self.index {
                        *null_slot = Some(slot);
                    }
                    return Some(slot);
                }
                let slice = match col {
                    FlatVector::Utf8 { views, buffers, .. } => views[row].as_bytes(buffers),
                    FlatVector::Binary { views, buffers, .. } => views[row].0.as_bytes(buffers),
                    _ => return None,
                };
                if let Some(&slot) = map.get(slice) {
                    return Some(slot);
                }
                let slot = self.alloc_slot(slice.len(), single_order_key)?;
                let owned: Box<[u8]> = slice.into();
                if let Some(PartitionIndex::Bytes { map, .. }) = &mut self.index {
                    map.insert(owned, slot);
                }
                Some(slot)
            }
            PartitionIndex::Bytes { .. } => {
                encode_multi_key_row(part_cols, row, &mut self.key_buf);
                if let Some(PartitionIndex::Bytes { map, .. }) = &self.index
                    && let Some(&slot) = map.get(self.key_buf.as_slice())
                {
                    return Some(slot);
                }
                let slot = self.alloc_slot(self.key_buf.len(), single_order_key)?;
                let owned: Box<[u8]> = self.key_buf.as_slice().into();
                if let Some(PartitionIndex::Bytes { map, .. }) = &mut self.index {
                    map.insert(owned, slot);
                }
                Some(slot)
            }
        }
    }

    fn observe_key(&mut self, slot: usize, key: OrdKey, cur_gen: u64) {
        let k = self.prefix.limit;
        enum Action {
            None,
            Grow(usize),
            Replace,
        }
        let action = match &self.states[slot] {
            CutoffState::RowNumber { heap, .. } => {
                if heap.len() < k {
                    Action::Grow(size_of::<(OrdKey, u64)>())
                } else if key < heap.peek().expect("non-empty heap").0 {
                    Action::Replace
                } else {
                    Action::None
                }
            }
            CutoffState::Rank(heap) => {
                if heap.len() < k {
                    Action::Grow(size_of::<OrdKey>())
                } else if key < *heap.peek().expect("non-empty heap") {
                    Action::Replace
                } else {
                    Action::None
                }
            }
            CutoffState::DenseRank(set) => {
                if set.contains(&key) {
                    Action::None
                } else if set.len() < k {
                    Action::Grow(size_of::<OrdKey>() * 2)
                } else if key < *set.last().expect("non-empty set") {
                    Action::Replace
                } else {
                    Action::None
                }
            }
        };
        match action {
            Action::None => {}
            Action::Grow(bytes) => {
                if self.try_charge(bytes) {
                    match &mut self.states[slot] {
                        CutoffState::RowNumber { heap, .. } => heap.push((key, cur_gen)),
                        CutoffState::Rank(heap) => heap.push(key),
                        CutoffState::DenseRank(set) => {
                            set.insert(key);
                        }
                    }
                }
            }
            Action::Replace => match &mut self.states[slot] {
                CutoffState::RowNumber { heap, .. } => {
                    heap.pop();
                    heap.push((key, cur_gen));
                }
                CutoffState::Rank(heap) => {
                    heap.pop();
                    heap.push(key);
                }
                CutoffState::DenseRank(set) => {
                    if set.insert(key) {
                        set.pop_last();
                    }
                }
            },
        }
    }

    /// Reduces `batch` against the persistent per-driver partition Top-K threshold table.
    ///
    /// When [`FastPath::WindowRankCutoff`] is disabled, returns `batch` unpruned so diagnostic
    /// and differential `Fast ≡ Slow` runs compare directly against raw `WindowExec`.
    pub fn reduce(
        &mut self,
        batch: RowVector,
        pool: Option<&Arc<MemoryPool>>,
    ) -> exn::Result<RowVector, ExecError> {
        debug_assert!(batch.selection.is_none());
        let n = batch.num_rows;
        if n == 0 || !self.fast_paths.enabled(FastPath::WindowRankCutoff) {
            return Ok(batch);
        }
        let (eligible, key_count, single_order_key) = {
            let first = &self.prefix.exprs[0];
            let eligible = !first.order_by.is_empty()
                && self.prefix.exprs.iter().all(|w| {
                    matches!(
                        w.func,
                        WindowFunc::RowNumber | WindowFunc::Rank | WindowFunc::DenseRank
                    ) && w.partition_by == first.partition_by
                        && w.order_by == first.order_by
                })
                && !competing_partition_keys(&first.partition_by, &batch.schema)
                && first.order_by[1..]
                    .iter()
                    .all(|s| super::super::sort::count_fallible_ops(&s.expr, &batch.schema) == 0);
            (
                eligible,
                first.partition_by.len() + 1,
                first.order_by.len() == 1,
            )
        };
        if !eligible {
            return self.prefix.reduce(batch, pool);
        }

        let mut eval_scratch = MemoryReservation::new(pool.cloned(), "WindowRankCutoff batch eval");
        let per_row_scratch = size_of::<u32>() + size_of::<OrdKey>() + size_of::<u32>();
        if eval_scratch
            .try_grow(n.saturating_mul(per_row_scratch))
            .is_err()
        {
            return Ok(batch);
        }
        let Some(mut keys_flat) = eval_prefix_keys(
            &batch,
            &self.prefix.exprs[0],
            &self.prefix.keys,
            key_count,
            pool,
            &mut eval_scratch,
        )?
        else {
            return Ok(batch);
        };
        let order0 = keys_flat.pop().expect("order_by non-empty");
        let part_cols = keys_flat;
        let Some(ord_enc) = OrdKeyEncoder::try_new(&order0, &self.prefix.exprs[0].order_by[0])
        else {
            return self.prefix.reduce(batch, pool);
        };
        let row_keys: Vec<OrdKey> = (0..n).map(|row| ord_enc.encode(row)).collect();
        drop(order0);
        if !self.init_partition_index(&part_cols) {
            return self.prefix.reduce(batch, pool);
        }
        self.fast_paths.record(FastPath::WindowRankCutoff);

        self.batch_gen = self.batch_gen.wrapping_add(1);
        let cur_gen = self.batch_gen;
        let k = self.prefix.limit;

        let mut row_parts = Vec::with_capacity(n);
        for (row, &ord_key) in row_keys.iter().enumerate() {
            if let Some(slot) = self.resolve_partition(&part_cols, row, single_order_key) {
                row_parts.push(slot as u32);
                self.observe_key(slot, ord_key, cur_gen);
            } else {
                row_parts.push(UNTRACKED_PARTITION);
            }
        }

        let mut kept = Vec::with_capacity(n.min(k.saturating_mul(16)));
        for row in 0..n {
            let slot = row_parts[row];
            if slot == UNTRACKED_PARTITION {
                kept.push(row as u32);
                continue;
            }
            let keep = match &mut self.states[slot as usize] {
                CutoffState::RowNumber {
                    heap,
                    last_gen,
                    boundary_quota,
                } => {
                    if heap.len() < k {
                        true
                    } else {
                        let threshold = heap.peek().expect("non-empty heap").0;
                        if *last_gen != cur_gen {
                            *last_gen = cur_gen;
                            *boundary_quota = heap
                                .iter()
                                .filter(|&&(key, g)| key == threshold && g == cur_gen)
                                .count();
                        }
                        match row_keys[row].cmp(&threshold) {
                            Ordering::Less => true,
                            Ordering::Equal => {
                                if *boundary_quota > 0 {
                                    *boundary_quota -= 1;
                                    true
                                } else {
                                    false
                                }
                            }
                            Ordering::Greater => false,
                        }
                    }
                }
                CutoffState::Rank(heap) => {
                    heap.len() < k || row_keys[row] <= *heap.peek().expect("non-empty heap")
                }
                CutoffState::DenseRank(set) => {
                    set.len() < k || row_keys[row] <= *set.last().expect("non-empty set")
                }
            };
            if keep {
                kept.push(row as u32);
            }
        }
        drop(row_parts);
        drop(row_keys);
        drop(part_cols);
        drop(eval_scratch);

        if kept.len() == n {
            Ok(batch)
        } else {
            Ok(batch.take(&kept))
        }
    }
}

/// Evaluates the first `key_count` window key expressions (`partition_by` + prefix of `order_by`)
/// with bounded-pool memory accounting, returning `Ok(None)` on `MemoryLimitExceeded`.
fn eval_prefix_keys(
    batch: &RowVector,
    first: &WindowExpr,
    programs: &WindowKeys,
    key_count: usize,
    memory_pool: Option<&Arc<MemoryPool>>,
    scratch: &mut MemoryReservation,
) -> exn::Result<Option<Vec<FlatVector>>, ExecError> {
    let mut allocations = goose_ir::hash::TableSet::default();
    batch.visit_allocations(|id, _| {
        allocations.insert(id);
    });
    let bounded = memory_pool.is_some_and(|p| p.is_bounded());
    let mut out = Vec::with_capacity(key_count);
    for index in 0..key_count {
        if bounded {
            let key_expr = WindowKeys::key_expr(first, index);
            let referenced = super::super::sort::exprs_referenced_columns(
                std::iter::once(key_expr),
                &batch.schema,
            );
            let base = scratch.bytes();
            let mut temp_seen = allocations.clone();
            let compacted = match super::super::sort::compact_dictionary_columns(
                batch,
                batch.selection.as_ref(),
                &referenced,
                scratch,
                &mut temp_seen,
                None,
            ) {
                Ok(c) => c,
                Err(err) if err.code == goose_ir::ErrorCode::MemoryLimitExceeded => {
                    return Ok(None);
                }
                Err(err) => return Err(err),
            };
            let eval_scope = scratch.pool().and_then(MemoryPool::enter_eval_memory_scope);
            let val = match programs.get(first)[index].eval_preserving_dictionaries(
                key_expr,
                &compacted,
                compacted.selection.as_ref(),
            ) {
                Ok(v) => v,
                Err(err) if err.code == goose_ir::ErrorCode::MemoryLimitExceeded => {
                    return Ok(None);
                }
                Err(err) => return Err(err),
            };
            let mut extra = 0usize;
            val.visit_allocations(&mut |id, bytes| {
                if temp_seen.insert(id) {
                    extra = extra.saturating_add(bytes);
                }
            });
            if let Err(err) = scratch.absorb_eval_scope(eval_scope, extra) {
                if err.code == goose_ir::ErrorCode::MemoryLimitExceeded {
                    return Ok(None);
                }
                return Err(err);
            }
            if let Err(err) = scratch.try_grow(flatten_workspace_bytes(&val)) {
                if err.code == goose_ir::ErrorCode::MemoryLimitExceeded {
                    return Ok(None);
                }
                return Err(err);
            }
            let flat = val.try_to_flat_shared().map_err(ExecError::from_vector)?;
            let mut retained = 0usize;
            flat.visit_allocations(&mut |id, bytes| {
                if allocations.insert(id) {
                    retained = retained.saturating_add(bytes);
                }
            });
            if let Err(err) = scratch.try_resize(base.saturating_add(retained)) {
                if err.code == goose_ir::ErrorCode::MemoryLimitExceeded {
                    return Ok(None);
                }
                return Err(err);
            }
            out.push(flat);
        } else {
            let flat = match programs.eval_one(first, index, batch) {
                Ok(v) => v,
                Err(err) if err.code == goose_ir::ErrorCode::MemoryLimitExceeded => {
                    return Ok(None);
                }
                Err(err) => return Err(err),
            };
            let mut new_bytes = 0usize;
            flat.visit_allocations(&mut |id, bytes| {
                if allocations.insert(id) {
                    new_bytes = new_bytes.saturating_add(bytes);
                }
            });
            if let Err(err) = scratch.try_grow(new_bytes) {
                if err.code == goose_ir::ErrorCode::MemoryLimitExceeded {
                    return Ok(None);
                }
                return Err(err);
            }
            out.push(flat);
        }
    }
    Ok(Some(out))
}

/// A row outside a batch's partition prefix cannot enter the global prefix. Keep
/// only local candidates and let the exact window combine them across batches.
pub fn streaming_bounded_rank_prefilter(
    batches: &[RowVector],
    first: &WindowExpr,
    exprs: &[WindowExpr],
    k: usize,
    bound_func: WindowFunc,
    workers: usize,
    memory_pool: Option<&Arc<MemoryPool>>,
) -> exn::Result<Option<Vec<RowVector>>, ExecError> {
    prefilter_with_keys(
        batches,
        (first, &WindowKeys::default()),
        exprs,
        k,
        bound_func,
        workers,
        memory_pool,
    )
}

fn constant_payload_bytes(vec: &Vector) -> usize {
    let Vector::Constant(c) = vec else {
        return 0;
    };
    match c.value() {
        ScalarValue::Utf8(s) if s.len() > 12 => s.len(),
        ScalarValue::Binary(b) if b.len() > 12 => b.len(),
        ScalarValue::Variant(v) => v.as_bytes().len(),
        _ => 0,
    }
}

pub(crate) fn peeled_constant_payload_bytes(vec: &Vector) -> usize {
    constant_payload_bytes(vec)
}

pub fn flatten_workspace_bytes(vec: &Vector) -> usize {
    match vec {
        Vector::Flat(_) => 0,
        Vector::Constant(c) => {
            let desc = super::super::sort::descriptor_bytes(&c.value().data_type(), c.len);
            let nulls = if c.value().is_null() {
                c.len.div_ceil(8)
            } else {
                0
            };
            desc.saturating_add(nulls)
                .saturating_add(constant_payload_bytes(vec))
        }
        Vector::Dictionary(_) => vec.dictionary_decode_bytes(vec.len().div_ceil(8)),
    }
}

pub fn concat_workspace_bytes(parts: &[Vector]) -> usize {
    if parts.is_empty() {
        return 0;
    }
    let total_len: usize = parts.iter().map(|p| p.len()).sum();
    let ty = parts[0].data_type();
    if let Vector::Constant(first) = &parts[0]
        && parts
            .iter()
            .all(|p| matches!(p, Vector::Constant(c) if first.same_value(c)))
    {
        return 0;
    }
    if let Vector::Dictionary(first) = &parts[0]
        && parts
            .iter()
            .all(|p| matches!(p, Vector::Dictionary(d) if Arc::ptr_eq(&first.values, &d.values)))
    {
        return total_len
            .saturating_mul(size_of::<u32>())
            .saturating_add(total_len.div_ceil(8));
    }
    let desc = super::super::sort::descriptor_bytes(&ty, total_len);
    let any_null = parts.iter().any(|p| p.may_have_nulls());
    let nulls = if any_null { total_len.div_ceil(8) } else { 0 };
    let peak_part_flat = parts
        .iter()
        .map(|p| {
            let flat = flatten_workspace_bytes(p);
            // Byte-view concat retains these copies in the output slabs
            // accounted for below. Only descriptors are temporary.
            if matches!(ty, goose_ir::DataType::Utf8 | goose_ir::DataType::Binary) {
                flat.saturating_sub(peeled_constant_payload_bytes(p))
            } else {
                flat
            }
        })
        .max()
        .unwrap_or(0);
    if ty == goose_ir::DataType::Variant {
        // `VariantVectorBuilder::finish` copies its arena once during finalization.
        let variant_payload = parts
            .iter()
            .fold(0usize, |n, p| n.saturating_add(p.decoded_bytes()));
        return desc
            .saturating_add(nulls)
            .saturating_add(variant_payload.saturating_mul(3))
            .saturating_add(peak_part_flat);
    }
    // Byte-view concatenation remaps every source buffer, even if only
    // one view in the branch is selected. Include mapping, backing Vec
    // growth and the identity table with spare buckets during a rehash.
    let mut remap = 0usize;
    if matches!(ty, goose_ir::DataType::Utf8 | goose_ir::DataType::Binary) {
        let per_buffer = size_of::<u32>()
            + 4 * size_of::<goose_vector::StringBuffer>()
            + 4 * (size_of::<((usize, usize), u32)>() + 1);
        for part in parts {
            let count = match part {
                Vector::Flat(
                    FlatVector::Utf8 { buffers, .. } | FlatVector::Binary { buffers, .. },
                ) => buffers.len(),
                Vector::Dictionary(dict) => match dict.values.as_ref() {
                    FlatVector::Utf8 { buffers, .. } | FlatVector::Binary { buffers, .. } => {
                        buffers.len()
                    }
                    _ => 0,
                },
                Vector::Constant(_) => usize::from(constant_payload_bytes(part) != 0),
                _ => 0,
            };
            remap = remap.saturating_add(count.saturating_mul(per_buffer));
        }
    }
    let const_payload: usize = parts.iter().map(peeled_constant_payload_bytes).sum();
    desc.saturating_add(nulls)
        .saturating_add(remap)
        .saturating_add(const_payload)
        .saturating_add(peak_part_flat)
}

// Keep physical column indices stable without cloning unrelated broadcasts.
pub(crate) fn slice_referenced_columns(
    batch: &RowVector,
    start: usize,
    len: usize,
    referenced: &[bool],
    memory: &mut MemoryReservation,
) -> exn::Result<RowVector, ExecError> {
    if len == batch.num_rows {
        return Ok(batch.clone());
    }
    let mut columns = Vec::with_capacity(batch.columns.len());
    for (idx, col) in batch.columns.iter().enumerate() {
        let used = referenced.get(idx).copied().unwrap_or(false);
        columns.push(if used {
            memory.try_grow(constant_payload_bytes(col))?;
            col.slice(start, len)
        } else {
            Vector::new_null(col.data_type(), len)
        });
    }
    Ok(RowVector {
        schema: batch.schema.clone(),
        columns,
        num_rows: len,
        selection: batch
            .selection
            .as_ref()
            .map(|s| s.slice(start, len))
            .filter(|s| !s.is_all_selected()),
    })
}

pub(crate) fn slice_selectivity(
    sel: &goose_vector::SelectivityVector,
    start: usize,
    len: usize,
) -> goose_vector::SelectivityVector {
    if sel.is_all_selected() {
        return goose_vector::SelectivityVector::all(len);
    }
    let mut bits = goose_vector::MutableBitmap::new_all_unset(len);
    for i in 0..len {
        if sel.is_selected(start + i) {
            bits.set(i);
        }
    }
    goose_vector::SelectivityVector::from_bitmap(bits.freeze())
}

pub fn prefilter_with_keys(
    batches: &[RowVector],
    (first, programs): (&WindowExpr, &WindowKeys),
    exprs: &[WindowExpr],
    k: usize,
    bound_func: WindowFunc,
    workers: usize,
    memory_pool: Option<&Arc<MemoryPool>>,
) -> exn::Result<Option<Vec<RowVector>>, ExecError> {
    if k == 0
        || batches.is_empty()
        || !exprs.iter().all(|w| {
            matches!(
                w.func,
                WindowFunc::RowNumber | WindowFunc::Rank | WindowFunc::DenseRank
            ) && w.partition_by == first.partition_by
                && w.order_by == first.order_by
        })
    {
        return Ok(None);
    }
    let fallback = std::sync::atomic::AtomicBool::new(false);
    let candidates = MorselThreadPool::global()
        .map(
            batches.len(),
            workers,
            |i| -> exn::Result<Option<_>, ExecError> {
                if fallback.load(Relaxed) {
                    return Ok(None);
                }
                let batch = &batches[i];
                let n = batch.num_rows;
                // Hashes, collision chains, group offsets, scatter indices, peers, and candidates.
                let mut scratch =
                    MemoryReservation::new(memory_pool.cloned(), "WindowExec top-k candidates");
                if scratch.try_grow(n.saturating_mul(128)).is_err() {
                    fallback.store(true, Relaxed);
                    return Ok(None);
                }
                let key_count = first.partition_by.len() + first.order_by.len();
                let Some(mut all_keys) =
                    eval_prefix_keys(batch, first, programs, key_count, memory_pool, &mut scratch)?
                else {
                    fallback.store(true, Relaxed);
                    return Ok(None);
                };
                let ordering = all_keys.split_off(first.partition_by.len());
                let partition = all_keys;
                let hashes = if keys::is_single_int(&partition) {
                    Vec::new()
                } else {
                    let mut h = vec![0; n];
                    for (i, v) in partition.iter().enumerate() {
                        goose_function::hash_key_column(
                            &Vector::Flat(v.clone()),
                            &mut h,
                            i,
                            partition.len(),
                        );
                    }
                    h
                };
                let (mut rows, offsets) =
                    keys::groups((0..n as u32).collect(), &hashes, &partition);
                let compare = comparator(&ordering, &first.order_by);
                let mut peers = Vec::new();
                let mut kept = Vec::new();
                let mut no_scratch = MemoryReservation::new(None, "WindowExec prefilter");
                for part in offsets.windows(2) {
                    let group = &mut rows[part[0]..part[1]];
                    let count = order_partition(
                        group,
                        OrderPartitionOpts {
                            first,
                            bound_func: Some(bound_func),
                            limit: Some(k),
                            packed: None,
                            workers: 1,
                            radix_sort: false,
                        },
                        &compare,
                        &mut peers,
                        &mut no_scratch,
                    );
                    kept.extend_from_slice(&group[..count]);
                }
                if n >= 256 && kept.len() >= n - n / 4 {
                    fallback.store(true, Relaxed);
                    return Ok(None);
                }
                kept.sort_unstable();
                scratch.try_resize(kept.capacity() * size_of::<u32>())?;
                Ok(Some((kept, scratch)))
            },
        )
        .into_iter()
        .collect::<exn::Result<Option<Vec<_>>, ExecError>>()?;
    let Some(candidates) = candidates else {
        return Ok(None);
    };
    let kept = candidates.iter().map(|(rows, _)| rows.len()).sum::<usize>();
    let total = batches.iter().map(|b| b.num_rows).sum::<usize>();
    if kept >= total - total / 4 {
        return Ok(None);
    }
    Ok(Some(
        batches
            .iter()
            .zip(candidates)
            .filter(|(_, (rows, _))| !rows.is_empty())
            .map(|(batch, (rows, _charge))| batch.take(&rows))
            .collect(),
    ))
}
