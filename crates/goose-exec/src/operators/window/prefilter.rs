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
use goose_ir::WindowExpr;
use goose_ir::WindowFunc;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::Vector;

use crate::config::FastPath;
use crate::config::FastPathSwitches;
use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::operators::hash_agg::table::KeyColReader;
use crate::operators::ordering::comparator;
use crate::operators::sort::radix::KeyLayout;
use crate::operators::window::WindowKeys;
use crate::operators::window::keys;
use crate::operators::window::partition_sort::OrderPartitionOpts;
use crate::operators::window::partition_sort::order_partition;
use crate::pool::MorselThreadPool;

pub(crate) fn competing_partition_keys(keys: &[Expr], schema: &Schema) -> bool {
    keys.iter()
        .map(|key| crate::operators::sort::count_fallible_ops(key, schema))
        .sum::<usize>()
        > 1
}

fn competing_rank_keys(expr: &WindowExpr, schema: &Schema) -> bool {
    expr.partition_by
        .iter()
        .chain(expr.order_by.iter().map(|s| &s.expr))
        .map(|key| crate::operators::sort::count_fallible_ops(key, schema))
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
        if batch.num_rows <= self.limit || competing_rank_keys(first, &batch.schema) {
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
/// Maximum normalized order-key width encoded via [`KeyLayout::plan_fixed_nullable`] (covers
/// nullable `Decimal128` plus secondary fixed-width tie-breakers without heap allocation).
const ORDER_KEY_MAX_BYTES: usize = 32;
const UNTRACKED_PARTITION: u32 = u32::MAX;

type EncodedOrdKey = [u8; ORDER_KEY_MAX_BYTES];

enum CutoffState {
    RowNumber {
        heap: BinaryHeap<(EncodedOrdKey, u64)>,
        last_gen: u64,
        boundary_quota: usize,
    },
    Rank(BinaryHeap<EncodedOrdKey>),
    DenseRank(BTreeSet<EncodedOrdKey>),
}

/// Per-driver persistent bounded partition Top-K threshold table for streaming
/// `ROW_NUMBER / RANK / DENSE_RANK <= K` pruning across batches.
pub struct RankPrefixState {
    prefix: RankPrefix,
    fast_paths: FastPathSwitches,
    order_layout: Option<KeyLayout>,
    partitions: goose_ir::hash::TableMap<Box<[u8]>, usize>,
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
            order_layout: None,
            partitions: Default::default(),
            states: Vec::new(),
            key_buf: Vec::new(),
            batch_gen: 0,
            max_bytes,
            reservation: MemoryReservation::new(pool, "WindowRankCutoff"),
        }
    }

    fn try_charge(&mut self, delta: usize) -> bool {
        delta == 0
            || (self.reservation.bytes().saturating_add(delta) <= self.max_bytes
                && self.reservation.try_grow(delta).is_ok())
    }

    fn resolve_partition(
        &mut self,
        readers: &[KeyColReader<'_>],
        row: usize,
        exact_order: bool,
    ) -> Option<usize> {
        self.key_buf.clear();
        for reader in readers {
            if !reader.encode_key_bytes(row, &mut self.key_buf) {
                return None;
            }
        }
        if let Some(&slot) = self.partitions.get(self.key_buf.as_slice()) {
            return Some(slot);
        }
        let charge = size_of::<CutoffState>()
            .saturating_add(64)
            .saturating_add(self.key_buf.len());
        if self.states.len() >= MAX_TRACKED_PARTITIONS || !self.try_charge(charge) {
            return None;
        }
        let slot = self.states.len();
        let state = match self.prefix.function {
            WindowFunc::RowNumber if exact_order => CutoffState::RowNumber {
                heap: BinaryHeap::new(),
                last_gen: 0,
                boundary_quota: 0,
            },
            WindowFunc::DenseRank => CutoffState::DenseRank(BTreeSet::new()),
            _ => CutoffState::Rank(BinaryHeap::new()),
        };
        self.states.push(state);
        self.partitions.insert(self.key_buf.as_slice().into(), slot);
        Some(slot)
    }

    fn observe_key(&mut self, slot: usize, key: EncodedOrdKey, cur_gen: u64) {
        let k = self.prefix.limit;
        enum Action {
            None,
            Grow(usize),
            Replace,
        }
        let action = match &self.states[slot] {
            CutoffState::RowNumber { heap, .. } => {
                if heap.len() < k {
                    Action::Grow(size_of::<(EncodedOrdKey, u64)>())
                } else if key < heap.peek().expect("non-empty heap").0 {
                    Action::Replace
                } else {
                    Action::None
                }
            }
            CutoffState::Rank(heap) => {
                if heap.len() < k {
                    Action::Grow(size_of::<EncodedOrdKey>())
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
                    Action::Grow(size_of::<EncodedOrdKey>() * 2)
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
        let (same_spec, competing_fallible, part_count, total_keys) = {
            let first = &self.prefix.exprs[0];
            let same_spec = !first.order_by.is_empty()
                && self.prefix.exprs.iter().all(|w| {
                    matches!(
                        w.func,
                        WindowFunc::RowNumber | WindowFunc::Rank | WindowFunc::DenseRank
                    ) && w.partition_by == first.partition_by
                        && w.order_by == first.order_by
                });
            (
                same_spec,
                competing_rank_keys(first, &batch.schema),
                first.partition_by.len(),
                first.partition_by.len() + first.order_by.len(),
            )
        };
        if competing_fallible {
            return Ok(batch);
        }
        if !same_spec {
            return self.prefix.reduce(batch, pool);
        }

        let mut eval_scratch = MemoryReservation::new(pool.cloned(), "WindowRankCutoff batch eval");
        let per_row_scratch = size_of::<u32>() + size_of::<EncodedOrdKey>() + size_of::<u32>();
        if eval_scratch
            .try_grow(n.saturating_mul(per_row_scratch))
            .is_err()
        {
            return Ok(batch);
        }
        let eval_keys = self
            .order_layout
            .as_ref()
            .map_or(total_keys, |l| part_count + l.cols.len());
        let Some(mut keys_flat) = eval_prefix_keys(
            &batch,
            &self.prefix.exprs[0],
            &self.prefix.keys,
            eval_keys,
            pool,
            &mut eval_scratch,
        )?
        else {
            return Ok(batch);
        };
        let order_cols = keys_flat.split_off(part_count);
        let part_cols = keys_flat;
        if part_cols
            .iter()
            .any(|c| matches!(c, FlatVector::Variant { .. }))
        {
            return self.prefix.reduce(batch, pool);
        }
        let layout = match &self.order_layout {
            Some(existing) => existing.clone(),
            None => {
                let Some(planned) = KeyLayout::plan_fixed_nullable(
                    &order_cols,
                    &self.prefix.exprs[0].order_by,
                    ORDER_KEY_MAX_BYTES,
                ) else {
                    return self.prefix.reduce(batch, pool);
                };
                // Never drop rows before evaluating a fallible trailing order key omitted from the
                // fixed-width prefix layout.
                if self.prefix.exprs[0].order_by[planned.cols.len()..]
                    .iter()
                    .any(|s| crate::operators::sort::count_fallible_ops(&s.expr, &batch.schema) > 0)
                {
                    return Ok(batch);
                }
                self.order_layout = Some(planned.clone());
                planned
            }
        };
        let mut row_keys = Vec::with_capacity(n);
        for row in 0..n {
            let mut key = [0u8; ORDER_KEY_MAX_BYTES];
            layout.encode_row_bytes(&order_cols, row, &mut key[..layout.total_bytes]);
            row_keys.push(key);
        }
        drop(order_cols);
        self.fast_paths.record(FastPath::WindowRankCutoff);

        self.batch_gen = self.batch_gen.wrapping_add(1);
        let cur_gen = self.batch_gen;
        let k = self.prefix.limit;
        let part_readers: Vec<_> = part_cols.iter().map(KeyColReader::from_flat).collect();

        let mut row_parts = Vec::with_capacity(n);
        for (row, &ord_key) in row_keys.iter().enumerate() {
            if let Some(slot) = self.resolve_partition(&part_readers, row, layout.exact) {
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
        drop(part_readers);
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
            let referenced = crate::operators::sort::exprs_referenced_columns(
                std::iter::once(key_expr),
                &batch.schema,
            );
            let base = scratch.bytes();
            let mut temp_seen = allocations.clone();
            let compacted = match crate::operators::sort::compact_dictionary_columns(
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
            let desc = crate::operators::sort::descriptor_bytes(&c.value().data_type(), c.len);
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
    let desc = crate::operators::sort::descriptor_bytes(&ty, total_len);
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
