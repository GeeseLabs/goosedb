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

#[cfg(feature = "test-utils")]
use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::sync::Arc;

#[cfg(feature = "test-utils")]
use goose_ir::Expr;
use goose_ir::ScalarValue;
use goose_ir::WindowExpr;
#[cfg(feature = "test-utils")]
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::RowVector;
#[cfg(feature = "test-utils")]
use goose_vector::StringView;
use goose_vector::Vector;

use super::WindowKeys;
use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;

// A bounded cache per driver. Collisions and untracked keys pass to the exact window.
#[cfg(feature = "test-utils")]
const SLOTS: usize = 64;
#[cfg(feature = "test-utils")]
pub const PROBES: usize = 4;
#[cfg(feature = "test-utils")]
const MAX_RANK: usize = 100;

#[cfg(feature = "test-utils")]
#[derive(Default)]
pub struct Boundary {
    heap: BinaryHeap<Reverse<i128>>,
    previous: Option<i128>,
}

#[cfg(feature = "test-utils")]
impl Boundary {
    pub fn keep(&mut self, score: i128, k: usize) -> bool {
        if self.previous.is_some_and(|cutoff| score < cutoff) {
            return false;
        }
        if self.heap.len() < k {
            if self.heap.is_empty() {
                self.heap = BinaryHeap::with_capacity(k);
            }
            self.heap.push(Reverse(score));
        } else if self.heap.peek().is_some_and(|least| score > least.0) {
            *self.heap.peek_mut().unwrap() = Reverse(score);
        }
        true
    }

    pub fn publish(&mut self, k: usize) {
        if self.heap.len() == k {
            self.previous = self.heap.peek().map(|v| v.0);
        }
    }
}

#[cfg(feature = "test-utils")]
#[derive(Default)]
pub struct Slot {
    key: Option<StringView>,
    pub boundary: Boundary,
}

#[cfg(feature = "test-utils")]
pub struct PartitionCutoffs {
    pub slots: [Slot; SLOTS],
    null: Boundary,
    _reservation: MemoryReservation,
}

#[cfg(feature = "test-utils")]
impl PartitionCutoffs {
    pub fn new(pool: Option<&Arc<MemoryPool>>, k: usize) -> Option<Box<Self>> {
        let mut reservation = MemoryReservation::new(pool.cloned(), "WindowExec partition cutoffs");
        reservation
            .try_grow(size_of::<Self>() + (SLOTS + 1) * k * size_of::<i128>())
            .ok()?;
        Some(Box::new(Self {
            slots: std::array::from_fn(|_| Slot::default()),
            null: Boundary::default(),
            _reservation: reservation,
        }))
    }

    pub fn keep(&mut self, key: &StringView, score: i128, k: usize) -> bool {
        if !key.is_inline() {
            return true;
        }
        // Fingerprint selects a slot; full inline equality identifies the partition.
        let hash = key
            .prefix_u32_le()
            .wrapping_add(key.len)
            .wrapping_mul(0x9e37_79b1);
        let home = (hash >> (u32::BITS - SLOTS.ilog2())) as usize;
        for offset in 0..PROBES {
            let slot = &mut self.slots[(home + offset) % SLOTS];
            if let Some(existing) = &slot.key {
                if !existing.eq_inline(key) {
                    continue;
                }
            } else {
                slot.key = Some(*key);
            }
            return slot.boundary.keep(score, k);
        }
        true
    }
}

/// A driver that already saw k better rows in the same partition can drop a
/// strictly worse row. Keeping ties, NULL sort keys and cache misses is conservative.
#[cfg(feature = "test-utils")]
pub fn filter_compiled(
    batch: RowVector,
    expr: &WindowExpr,
    programs: &WindowKeys,
    k: usize,
    pool: Option<&Arc<MemoryPool>>,
    state: &mut Option<Box<PartitionCutoffs>>,
) -> exn::Result<RowVector, ExecError> {
    let ([Expr::Column { .. }], [order]) = (expr.partition_by.as_slice(), expr.order_by.as_slice())
    else {
        return Ok(batch);
    };
    if !(1..=MAX_RANK).contains(&k)
        || order.asc
        || !matches!(order.expr, Expr::Column { .. })
        || batch.num_rows > u32::MAX as usize
    {
        return Ok(batch);
    }
    let keys = {
        let _scope = pool.and_then(MemoryPool::enter_eval_memory_scope);
        match programs.eval(expr, &batch) {
            Err(err) if err.code == goose_ir::ErrorCode::MemoryLimitExceeded => return Ok(batch),
            result => result?,
        }
    };
    let [partition_vector, score_vector] = keys.as_slice() else {
        unreachable!()
    };
    let Vector::Flat(FlatVector::Decimal128 {
        values,
        nulls: score_validity,
        ..
    }) = score_vector
    else {
        return Ok(batch);
    };
    enum PartitionKey<'a> {
        Flat {
            views: &'a [StringView],
            nulls: Option<&'a Bitmap>,
        },
        Dictionary {
            indices: &'a [u32],
            outer_nulls: Option<&'a Bitmap>,
            views: &'a [StringView],
            value_nulls: Option<&'a Bitmap>,
        },
        ConstantNull,
        ConstantInline(StringView),
    }
    let partition_key = match partition_vector {
        Vector::Flat(FlatVector::Utf8 { views, nulls, .. }) => PartitionKey::Flat {
            views: views.as_slice(),
            nulls: nulls.as_ref(),
        },
        Vector::Dictionary(dict) => {
            let FlatVector::Utf8 {
                views,
                nulls: value_nulls,
                ..
            } = dict.values.as_ref()
            else {
                return Ok(batch);
            };
            PartitionKey::Dictionary {
                indices: dict.indices.as_slice(),
                outer_nulls: dict.nulls.as_ref(),
                views: views.as_slice(),
                value_nulls: value_nulls.as_ref(),
            }
        }
        Vector::Constant(cv) if cv.value().is_null() => PartitionKey::ConstantNull,
        Vector::Constant(cv) => {
            let ScalarValue::Utf8(s) = cv.value() else {
                return Ok(batch);
            };
            if s.len() > StringView::INLINE_MAX {
                return Ok(batch);
            }
            PartitionKey::ConstantInline(StringView::new_inline(s.as_bytes()))
        }
        _ => return Ok(batch),
    };
    if state.is_none() {
        *state = PartitionCutoffs::new(pool, k);
    }
    let Some(state) = state else { return Ok(batch) };
    let n = batch.active_rows();
    let mut scratch = MemoryReservation::new(pool.cloned(), "WindowExec partition selection");
    if scratch
        .try_grow(n.saturating_mul(size_of::<u32>()))
        .is_err()
    {
        return Ok(batch);
    }
    let mut keep = Vec::with_capacity(n);
    for row in batch.active_indices() {
        let retained = if score_validity
            .as_ref()
            .is_some_and(|mask| !mask.is_set(row))
        {
            true
        } else {
            match partition_key {
                PartitionKey::Flat { views, nulls } => {
                    if nulls.is_some_and(|mask| !mask.is_set(row)) {
                        state.null.keep(values[row], k)
                    } else {
                        state.keep(&views[row], values[row], k)
                    }
                }
                PartitionKey::Dictionary {
                    indices,
                    outer_nulls,
                    views,
                    value_nulls,
                } => {
                    if outer_nulls.is_some_and(|mask| !mask.is_set(row)) {
                        state.null.keep(values[row], k)
                    } else {
                        let idx = indices[row] as usize;
                        if idx >= views.len() {
                            true
                        } else if value_nulls.is_some_and(|mask| !mask.is_set(idx)) {
                            state.null.keep(values[row], k)
                        } else {
                            state.keep(&views[idx], values[row], k)
                        }
                    }
                }
                PartitionKey::ConstantNull => state.null.keep(values[row], k),
                PartitionKey::ConstantInline(ref view) => state.keep(view, values[row], k),
            }
        };
        if retained {
            keep.push(row as u32);
        }
    }
    for slot in &mut state.slots {
        slot.boundary.publish(k);
    }
    state.null.publish(k);
    Ok(if keep.len() == n {
        batch
    } else {
        batch.take(&keep)
    })
}

// =============================================================================
// General Hash-Partitioned Top-K Streaming Evictor (`Window.partition_limit`)
// =============================================================================

use std::cmp::Ordering;
use std::collections::BTreeSet;
use std::hash::BuildHasher;
use std::hash::Hasher;

use goose_ir::SortExpr;
use goose_ir::WindowFunc;
use goose_ir::hash::TableHashState;
use goose_ir::hash::TableMap;

use crate::operators::ordering::encode_f32_ord;
use crate::operators::ordering::encode_f64_ord;
use crate::operators::sort::compare_scalars_with_sort;
use crate::operators::sort::compare_vector_row_to_scalar;

const UNTRACKED_GROUP: u32 = u32::MAX;
const DROPPED_ROW: u32 = u32::MAX - 1;
const SMALL_DENSE_VEC_LIMIT: usize = 32;

/// Schema-stable fixed-width big-endian encoder for `ORDER BY` keys (always reserves 1 null tag
/// byte per column so encoding stays identical across batches regardless of per-batch nullability).
#[derive(Clone)]
struct FixedOrderPlan {
    cols: Vec<FixedOrderCol>,
}

#[derive(Clone, Copy)]
struct FixedOrderCol {
    col_index: usize,
    offset: usize,
    asc: bool,
    nulls_first: bool,
    kind: FixedOrderKind,
}

#[derive(Clone, Copy)]
enum FixedOrderKind {
    Boolean,
    Int8,
    UInt8,
    Int16,
    UInt16,
    Int32,
    UInt32,
    Int64,
    UInt64,
    Float32,
    Float64,
    Decimal128,
}

impl FixedOrderKind {
    fn from_flat(v: &FlatVector) -> Option<Self> {
        Some(match v {
            FlatVector::Boolean { .. } => Self::Boolean,
            FlatVector::Int8 { .. } => Self::Int8,
            FlatVector::UInt8 { .. } => Self::UInt8,
            FlatVector::Int16 { .. } => Self::Int16,
            FlatVector::UInt16 { .. } => Self::UInt16,
            FlatVector::Int32 { .. } | FlatVector::Date32 { .. } => Self::Int32,
            FlatVector::UInt32 { .. } => Self::UInt32,
            FlatVector::Int64 { .. } | FlatVector::TimestampMicros { .. } => Self::Int64,
            FlatVector::UInt64 { .. } => Self::UInt64,
            FlatVector::Float32 { .. } => Self::Float32,
            FlatVector::Float64 { .. } => Self::Float64,
            FlatVector::Decimal128 { .. } => Self::Decimal128,
            _ => return None,
        })
    }

    #[inline]
    fn value_bytes(self) -> usize {
        match self {
            Self::Boolean | Self::Int8 | Self::UInt8 => 1,
            Self::Int16 | Self::UInt16 => 2,
            Self::Int32 | Self::UInt32 | Self::Float32 => 4,
            Self::Int64 | Self::UInt64 | Self::Float64 => 8,
            Self::Decimal128 => 16,
        }
    }
}

impl FixedOrderPlan {
    fn try_new(order_cols: &[FlatVector], specs: &[SortExpr], max_bytes: usize) -> Option<Self> {
        let mut cols = Vec::with_capacity(specs.len());
        let mut offset = 0usize;
        for (idx, (vec, spec)) in order_cols.iter().zip(specs).enumerate() {
            let kind = FixedOrderKind::from_flat(vec)?;
            let width = 1 + kind.value_bytes();
            if offset + width > max_bytes {
                return None;
            }
            cols.push(FixedOrderCol {
                col_index: idx,
                offset,
                asc: spec.asc,
                nulls_first: spec.nulls_first,
                kind,
            });
            offset += width;
        }
        Some(Self { cols })
    }

    #[inline]
    fn encode_bytes(&self, order_cols: &[FlatVector], row: usize, dst: &mut [u8]) {
        for col in &self.cols {
            let vec = &order_cols[col.col_index];
            let mut pos = col.offset;
            let is_null = vec.nulls().is_some_and(|m| !m.is_set(row));
            dst[pos] = if is_null {
                if col.nulls_first { 0x00 } else { 0xFF }
            } else {
                0x80
            };
            pos += 1;
            let val_len = col.kind.value_bytes();
            let slice = &mut dst[pos..pos + val_len];
            if is_null {
                slice.fill(0);
                continue;
            }
            match col.kind {
                FixedOrderKind::Boolean => {
                    let FlatVector::Boolean { values, .. } = vec else {
                        unreachable!()
                    };
                    slice[0] = u8::from(values.is_set(row));
                }
                FixedOrderKind::Int8 => {
                    let FlatVector::Int8 { values, .. } = vec else {
                        unreachable!()
                    };
                    slice[0] = (values[row] as u8) ^ 0x80;
                }
                FixedOrderKind::UInt8 => {
                    let FlatVector::UInt8 { values, .. } = vec else {
                        unreachable!()
                    };
                    slice[0] = values[row];
                }
                FixedOrderKind::Int16 => {
                    let FlatVector::Int16 { values, .. } = vec else {
                        unreachable!()
                    };
                    slice.copy_from_slice(&((values[row] as u16) ^ 0x8000).to_be_bytes());
                }
                FixedOrderKind::UInt16 => {
                    let FlatVector::UInt16 { values, .. } = vec else {
                        unreachable!()
                    };
                    slice.copy_from_slice(&values[row].to_be_bytes());
                }
                FixedOrderKind::Int32 => {
                    let v = match vec {
                        FlatVector::Int32 { values, .. } | FlatVector::Date32 { values, .. } => {
                            values[row]
                        }
                        _ => unreachable!(),
                    };
                    slice.copy_from_slice(&((v as u32) ^ 0x8000_0000).to_be_bytes());
                }
                FixedOrderKind::UInt32 => {
                    let FlatVector::UInt32 { values, .. } = vec else {
                        unreachable!()
                    };
                    slice.copy_from_slice(&values[row].to_be_bytes());
                }
                FixedOrderKind::Int64 => {
                    let v = match vec {
                        FlatVector::Int64 { values, .. }
                        | FlatVector::TimestampMicros { values, .. } => values[row],
                        _ => unreachable!(),
                    };
                    slice.copy_from_slice(&((v as u64) ^ (1u64 << 63)).to_be_bytes());
                }
                FixedOrderKind::UInt64 => {
                    let FlatVector::UInt64 { values, .. } = vec else {
                        unreachable!()
                    };
                    slice.copy_from_slice(&values[row].to_be_bytes());
                }
                FixedOrderKind::Float32 => {
                    let FlatVector::Float32 { values, .. } = vec else {
                        unreachable!()
                    };
                    slice.copy_from_slice(&encode_f32_ord(values[row]).to_be_bytes());
                }
                FixedOrderKind::Float64 => {
                    let FlatVector::Float64 { values, .. } = vec else {
                        unreachable!()
                    };
                    slice.copy_from_slice(&encode_f64_ord(values[row]).to_be_bytes());
                }
                FixedOrderKind::Decimal128 => {
                    let FlatVector::Decimal128 { values, .. } = vec else {
                        unreachable!()
                    };
                    slice.copy_from_slice(&((values[row] as u128) ^ (1u128 << 127)).to_be_bytes());
                }
            }
            if !col.asc {
                for b in slice.iter_mut() {
                    *b = !*b;
                }
            }
        }
    }

    #[inline]
    fn encode_u128(&self, order_cols: &[FlatVector], row: usize) -> u128 {
        let mut buf = [0u8; 16];
        self.encode_bytes(order_cols, row, &mut buf);
        u128::from_be_bytes(buf)
    }

    #[inline]
    fn encode_fixed24(&self, order_cols: &[FlatVector], row: usize) -> [u8; 24] {
        let mut buf = [0u8; 24];
        self.encode_bytes(order_cols, row, &mut buf);
        buf
    }
}

/// Per-partition top-K boundary for fixed `Copy + Ord` normalized keys (`u128` or `[u8; 24]`).
enum FixedGroupState<K: Copy + Ord> {
    RowNumber(BinaryHeap<(K, u64)>),
    Rank(BinaryHeap<K>),
    DenseSmall(Vec<K>),
    DenseTree(BTreeSet<K>),
}

impl<K: Copy + Ord> FixedGroupState<K> {
    fn new(func: WindowFunc, k: usize) -> Self {
        let init_cap = k.min(16);
        match func {
            WindowFunc::RowNumber => Self::RowNumber(BinaryHeap::with_capacity(init_cap)),
            WindowFunc::Rank => Self::Rank(BinaryHeap::with_capacity(init_cap)),
            WindowFunc::DenseRank if k <= SMALL_DENSE_VEC_LIMIT => {
                Self::DenseSmall(Vec::with_capacity(init_cap))
            }
            WindowFunc::DenseRank => Self::DenseTree(BTreeSet::new()),
            _ => unreachable!("only ranking functions use FixedGroupState"),
        }
    }

    fn estimated_bytes(func: WindowFunc, k: usize) -> usize {
        match func {
            WindowFunc::RowNumber => k.saturating_mul(size_of::<(K, u64)>()),
            WindowFunc::Rank => k.saturating_mul(size_of::<K>()),
            WindowFunc::DenseRank if k <= SMALL_DENSE_VEC_LIMIT => k.saturating_mul(size_of::<K>()),
            WindowFunc::DenseRank => k.saturating_mul(size_of::<K>() + 32),
            _ => 0,
        }
    }

    #[inline]
    fn offer(&mut self, key: K, seq: u64, k: usize) {
        match self {
            Self::RowNumber(heap) => {
                let entry = (key, seq);
                if heap.len() < k {
                    heap.push(entry);
                } else if let Some(mut worst) = heap.peek_mut()
                    && entry < *worst
                {
                    *worst = entry;
                }
            }
            Self::Rank(heap) => {
                if heap.len() < k {
                    heap.push(key);
                } else if let Some(mut worst) = heap.peek_mut()
                    && key < *worst
                {
                    *worst = key;
                }
            }
            Self::DenseSmall(vec) => match vec.binary_search(&key) {
                Ok(_) => {}
                Err(pos) => {
                    if vec.len() < k {
                        vec.insert(pos, key);
                    } else if pos < k {
                        vec.pop();
                        vec.insert(pos, key);
                    }
                }
            },
            Self::DenseTree(set) => {
                if set.contains(&key) {
                    return;
                }
                if set.len() < k {
                    set.insert(key);
                } else if let Some(&worst) = set.last()
                    && key < worst
                {
                    set.pop_last();
                    set.insert(key);
                }
            }
        }
    }

    #[inline]
    fn keeps(&self, key: K, seq: u64, k: usize) -> bool {
        match self {
            Self::RowNumber(heap) => {
                heap.len() < k || heap.peek().is_none_or(|&worst| (key, seq) <= worst)
            }
            Self::Rank(heap) => heap.len() < k || heap.peek().is_none_or(|&worst| key <= worst),
            Self::DenseSmall(vec) => vec.len() < k || vec.last().is_none_or(|&worst| key <= worst),
            Self::DenseTree(set) => set.len() < k || set.last().is_none_or(|&worst| key <= worst),
        }
    }
}

/// Scalar-key wrapper for arbitrary/long-string/Variant `ORDER BY` fallback.
#[derive(Clone)]
struct ScalarOrderKey {
    values: Vec<ScalarValue>,
    seq: u64,
    specs: Arc<Vec<SortExpr>>,
    use_seq: bool,
}

impl ScalarOrderKey {
    fn cmp_order_only(&self, other: &Self) -> Ordering {
        for (i, se) in self.specs.iter().enumerate() {
            let ord = compare_scalars_with_sort(&self.values[i], &other.values[i], se);
            if !ord.is_eq() {
                return ord;
            }
        }
        Ordering::Equal
    }

    fn cmp_row_order_only(&self, cols: &[Vector], row: usize) -> Ordering {
        for (i, se) in self.specs.iter().enumerate() {
            let ord = compare_vector_row_to_scalar(&cols[i], row, &self.values[i], se);
            if !ord.is_eq() {
                return ord;
            }
        }
        Ordering::Equal
    }
}

impl PartialEq for ScalarOrderKey {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for ScalarOrderKey {}

impl PartialOrd for ScalarOrderKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for ScalarOrderKey {
    fn cmp(&self, other: &Self) -> Ordering {
        let base = self.cmp_order_only(other);
        if !base.is_eq() || !self.use_seq {
            base
        } else {
            self.seq.cmp(&other.seq)
        }
    }
}

enum ScalarGroupState {
    RowNumber(BinaryHeap<ScalarOrderKey>),
    Rank(BinaryHeap<ScalarOrderKey>),
    Dense(BTreeSet<ScalarOrderKey>),
}

impl ScalarGroupState {
    fn new(func: WindowFunc) -> Self {
        match func {
            WindowFunc::RowNumber => Self::RowNumber(BinaryHeap::new()),
            WindowFunc::Rank => Self::Rank(BinaryHeap::new()),
            WindowFunc::DenseRank => Self::Dense(BTreeSet::new()),
            _ => unreachable!(),
        }
    }

    fn offer(
        &mut self,
        cols: &[Vector],
        row: usize,
        seq: u64,
        k: usize,
        specs: &Arc<Vec<SortExpr>>,
        reservation: &mut MemoryReservation,
    ) -> bool {
        let make_key = |use_seq: bool| {
            let values: Vec<ScalarValue> = cols.iter().map(|c| c.get_scalar(row)).collect();
            let bytes = crate::operators::sort::scalar_slice_bytes(&values)
                .saturating_add(size_of::<ScalarOrderKey>());
            (
                ScalarOrderKey {
                    values,
                    seq,
                    specs: Arc::clone(specs),
                    use_seq,
                },
                bytes,
            )
        };
        match self {
            Self::RowNumber(heap) => {
                if heap.len() < k {
                    let (key, bytes) = make_key(true);
                    if reservation.try_grow(bytes).is_err() {
                        return false;
                    }
                    heap.push(key);
                } else if let Some(worst) = heap.peek() {
                    let ord = worst.cmp_row_order_only(cols, row);
                    if ord.is_lt() || (ord.is_eq() && seq < worst.seq) {
                        let (key, bytes) = make_key(true);
                        let old_bytes = crate::operators::sort::scalar_slice_bytes(&worst.values)
                            .saturating_add(size_of::<ScalarOrderKey>());
                        if bytes > old_bytes && reservation.try_grow(bytes - old_bytes).is_err() {
                            return false;
                        }
                        *heap.peek_mut().unwrap() = key;
                        if old_bytes > bytes {
                            reservation.shrink(old_bytes - bytes);
                        }
                    }
                }
                true
            }
            Self::Rank(heap) => {
                if heap.len() < k {
                    let (key, bytes) = make_key(false);
                    if reservation.try_grow(bytes).is_err() {
                        return false;
                    }
                    heap.push(key);
                } else if let Some(worst) = heap.peek()
                    && worst.cmp_row_order_only(cols, row).is_lt()
                {
                    let (key, bytes) = make_key(false);
                    let old_bytes = crate::operators::sort::scalar_slice_bytes(&worst.values)
                        .saturating_add(size_of::<ScalarOrderKey>());
                    if bytes > old_bytes && reservation.try_grow(bytes - old_bytes).is_err() {
                        return false;
                    }
                    *heap.peek_mut().unwrap() = key;
                    if old_bytes > bytes {
                        reservation.shrink(old_bytes - bytes);
                    }
                }
                true
            }
            Self::Dense(set) => {
                if set.len() == k
                    && let Some(worst) = set.last()
                    && worst.cmp_row_order_only(cols, row).is_gt()
                {
                    return true;
                }
                let (key, bytes) = make_key(false);
                if set.contains(&key) {
                    return true;
                }
                if set.len() < k {
                    if reservation.try_grow(bytes).is_err() {
                        return false;
                    }
                    set.insert(key);
                } else if let Some(worst) = set.last()
                    && key < *worst
                {
                    let old_bytes = crate::operators::sort::scalar_slice_bytes(&worst.values)
                        .saturating_add(size_of::<ScalarOrderKey>());
                    if bytes > old_bytes && reservation.try_grow(bytes - old_bytes).is_err() {
                        return false;
                    }
                    set.pop_last();
                    set.insert(key);
                    if old_bytes > bytes {
                        reservation.shrink(old_bytes - bytes);
                    }
                }
                true
            }
        }
    }

    fn keeps(&self, cols: &[Vector], row: usize, seq: u64, k: usize) -> bool {
        match self {
            Self::RowNumber(heap) => {
                if heap.len() < k {
                    return true;
                }
                let Some(worst) = heap.peek() else {
                    return true;
                };
                let ord = worst.cmp_row_order_only(cols, row);
                ord.is_lt() || (ord.is_eq() && seq <= worst.seq)
            }
            Self::Rank(heap) => {
                if heap.len() < k {
                    return true;
                }
                heap.peek()
                    .is_none_or(|worst| !worst.cmp_row_order_only(cols, row).is_gt())
            }
            Self::Dense(set) => {
                if set.len() < k {
                    return true;
                }
                set.last()
                    .is_none_or(|worst| !worst.cmp_row_order_only(cols, row).is_gt())
            }
        }
    }
}

/// Contiguous flat-slab top-K tracker for single fixed-width `<= 8B` `ORDER BY` keys (`k <= 32`).
/// Eliminates per-group `BinaryHeap` allocations and rejects dominated rows with a single cache-hot
/// comparison against `worsts[gid]`.
struct FlatU64Slab {
    k: usize,
    use_seq: bool,
    asc: bool,
    worsts: Vec<(u64, u64)>,
    lens: Vec<u8>,
    slots: Vec<(u64, u64)>,
}

impl FlatU64Slab {
    fn new(k: usize, func: WindowFunc, asc: bool) -> Self {
        Self {
            k,
            use_seq: func == WindowFunc::RowNumber,
            asc,
            worsts: Vec::new(),
            lens: Vec::new(),
            slots: Vec::new(),
        }
    }

    #[inline]
    fn group_bytes(&self) -> usize {
        size_of::<(u64, u64)>()
            .saturating_mul(self.k + 1)
            .saturating_add(size_of::<u8>())
    }

    #[inline]
    fn push_group(&mut self) {
        self.worsts.push((u64::MAX, u64::MAX));
        self.lens.push(0);
        self.slots
            .resize(self.slots.len() + self.k, (u64::MAX, u64::MAX));
    }

    #[inline]
    fn offer(&mut self, gid: usize, key: u64, seq: u64) -> bool {
        let entry = if self.use_seq { (key, seq) } else { (key, 0) };
        let len = self.lens[gid] as usize;
        if len == self.k {
            if entry > self.worsts[gid] || (self.use_seq && entry == self.worsts[gid]) {
                return false;
            }
            if !self.use_seq && entry == self.worsts[gid] {
                return true;
            }
        }
        let base = gid * self.k;
        if len < self.k {
            self.slots[base + len] = entry;
            let new_len = len + 1;
            self.lens[gid] = new_len as u8;
            if new_len == self.k {
                let mut worst = self.slots[base];
                for &s in &self.slots[base + 1..base + self.k] {
                    if s > worst {
                        worst = s;
                    }
                }
                self.worsts[gid] = worst;
            }
        } else {
            // Replace the single worst element and recompute the new worst in one linear scan.
            let slice = &mut self.slots[base..base + self.k];
            let old_worst = self.worsts[gid];
            let mut replaced = false;
            let mut new_worst = entry;
            for slot in slice.iter_mut() {
                if !replaced && *slot == old_worst {
                    *slot = entry;
                    replaced = true;
                }
                if *slot > new_worst {
                    new_worst = *slot;
                }
            }
            self.worsts[gid] = new_worst;
        }
        true
    }

    #[inline]
    fn keeps(&self, gid: usize, key: u64, seq: u64) -> bool {
        if (self.lens[gid] as usize) < self.k {
            return true;
        }
        let entry = if self.use_seq { (key, seq) } else { (key, 0) };
        entry <= self.worsts[gid]
    }
}

#[inline]
fn is_single_u64_order(vec: &FlatVector) -> bool {
    matches!(
        vec,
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
            | FlatVector::Float32 { .. }
            | FlatVector::Float64 { .. }
    )
}

#[inline]
fn encode_single_u64_order(vec: &FlatVector, row: usize, asc: bool) -> u64 {
    let raw = match vec {
        FlatVector::Boolean { values, .. } => u64::from(values.is_set(row)),
        FlatVector::Int8 { values, .. } => (values[row] as i64 as u64) ^ (1u64 << 63),
        FlatVector::Int16 { values, .. } => (values[row] as i64 as u64) ^ (1u64 << 63),
        FlatVector::Int32 { values, .. } | FlatVector::Date32 { values, .. } => {
            (values[row] as i64 as u64) ^ (1u64 << 63)
        }
        FlatVector::Int64 { values, .. } | FlatVector::TimestampMicros { values, .. } => {
            (values[row] as u64) ^ (1u64 << 63)
        }
        FlatVector::UInt8 { values, .. } => u64::from(values[row]),
        FlatVector::UInt16 { values, .. } => u64::from(values[row]),
        FlatVector::UInt32 { values, .. } => u64::from(values[row]),
        FlatVector::UInt64 { values, .. } => values[row],
        FlatVector::Float32 { values, .. } => u64::from(encode_f32_ord(values[row])),
        FlatVector::Float64 { values, .. } => encode_f64_ord(values[row]),
        _ => unreachable!(),
    };
    if asc { raw } else { !raw }
}

enum GroupStore {
    FlatU64(FlatU64Slab),
    U128 {
        plan: Option<FixedOrderPlan>,
        groups: Vec<FixedGroupState<u128>>,
    },
    Fixed24 {
        plan: FixedOrderPlan,
        groups: Vec<FixedGroupState<[u8; 24]>>,
    },
    Scalar {
        specs: Arc<Vec<SortExpr>>,
        groups: Vec<ScalarGroupState>,
    },
}

/// Partition key hash index mapping arbitrary single or multi-column partition keys to compact
/// `group_id: u32` slots.
enum PartitionIndex {
    Unpartitioned,
    SingleU64 {
        map: TableMap<(bool, u64), u32>,
    },
    Arena {
        hasher: TableHashState,
        buckets: TableMap<u64, u32>,
        entries: Vec<ArenaEntry>,
        arena: Vec<u8>,
        scratch: Vec<u8>,
    },
}

struct ArenaEntry {
    offset: u32,
    len: u32,
    next: u32,
}

impl PartitionIndex {
    fn for_columns(part_cols: &[FlatVector]) -> Self {
        if part_cols.is_empty() {
            return Self::Unpartitioned;
        }
        if part_cols.len() == 1 && is_single_u64_partition(&part_cols[0]) {
            return Self::SingleU64 {
                map: TableMap::default(),
            };
        }
        Self::Arena {
            hasher: TableHashState::default(),
            buckets: TableMap::default(),
            entries: Vec::new(),
            arena: Vec::new(),
            scratch: Vec::with_capacity(64),
        }
    }

    fn lookup_or_insert(
        &mut self,
        part_cols: &[FlatVector],
        row: usize,
        sealed: &mut bool,
        new_group_bytes: usize,
        reservation: &mut MemoryReservation,
        on_new_group: impl FnOnce(),
    ) -> u32 {
        match self {
            Self::Unpartitioned => 0,
            Self::SingleU64 { map } => {
                let key = encode_single_u64_partition(&part_cols[0], row);
                if let Some(&gid) = map.get(&key) {
                    return gid;
                }
                if *sealed {
                    return UNTRACKED_GROUP;
                }
                let need = new_group_bytes.saturating_add(size_of::<((bool, u64), u32)>() * 2);
                if reservation.try_grow(need).is_err() {
                    *sealed = true;
                    return UNTRACKED_GROUP;
                }
                let gid = map.len() as u32;
                map.insert(key, gid);
                on_new_group();
                gid
            }
            Self::Arena {
                hasher,
                buckets,
                entries,
                arena,
                scratch,
            } => {
                scratch.clear();
                encode_partition_key_bytes(part_cols, row, scratch);
                let mut h = hasher.build_hasher();
                h.write(scratch);
                let hash = h.finish();
                let mut cur = buckets.get(&hash).copied().unwrap_or(u32::MAX);
                while cur != u32::MAX {
                    let e = &entries[cur as usize];
                    let off = e.offset as usize;
                    let len = e.len as usize;
                    if &arena[off..off + len] == scratch.as_slice() {
                        return cur;
                    }
                    cur = e.next;
                }
                if *sealed || arena.len().saturating_add(scratch.len()) > u32::MAX as usize {
                    *sealed = true;
                    return UNTRACKED_GROUP;
                }
                let need = new_group_bytes
                    .saturating_add(scratch.len())
                    .saturating_add(size_of::<ArenaEntry>() + size_of::<(u64, u32)>() * 2);
                if reservation.try_grow(need).is_err() {
                    *sealed = true;
                    return UNTRACKED_GROUP;
                }
                let gid = entries.len() as u32;
                let offset = arena.len() as u32;
                let len = scratch.len() as u32;
                arena.extend_from_slice(scratch);
                let prev = buckets.insert(hash, gid).unwrap_or(u32::MAX);
                entries.push(ArenaEntry {
                    offset,
                    len,
                    next: prev,
                });
                on_new_group();
                gid
            }
        }
    }
}

fn is_single_u64_partition(vec: &FlatVector) -> bool {
    matches!(
        vec,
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
            | FlatVector::Float32 { .. }
            | FlatVector::Float64 { .. }
    )
}

#[inline]
fn encode_single_u64_partition(vec: &FlatVector, row: usize) -> (bool, u64) {
    if vec.nulls().is_some_and(|m| !m.is_set(row)) {
        return (true, 0);
    }
    let val = match vec {
        FlatVector::Boolean { values, .. } => u64::from(values.is_set(row)),
        FlatVector::Int8 { values, .. } => values[row] as i64 as u64,
        FlatVector::Int16 { values, .. } => values[row] as i64 as u64,
        FlatVector::Int32 { values, .. } | FlatVector::Date32 { values, .. } => {
            values[row] as i64 as u64
        }
        FlatVector::Int64 { values, .. } | FlatVector::TimestampMicros { values, .. } => {
            values[row] as u64
        }
        FlatVector::UInt8 { values, .. } => u64::from(values[row]),
        FlatVector::UInt16 { values, .. } => u64::from(values[row]),
        FlatVector::UInt32 { values, .. } => u64::from(values[row]),
        FlatVector::UInt64 { values, .. } => values[row],
        FlatVector::Float32 { values, .. } => {
            u64::from(goose_ir::types::canonical_f32_bits(values[row]))
        }
        FlatVector::Float64 { values, .. } => goose_ir::types::canonical_f64_bits(values[row]),
        _ => unreachable!(),
    };
    (false, val)
}

fn encode_partition_key_bytes(cols: &[FlatVector], row: usize, out: &mut Vec<u8>) {
    for col in cols {
        if col.nulls().is_some_and(|m| !m.is_set(row)) {
            out.push(0);
            continue;
        }
        out.push(1);
        match col {
            FlatVector::Boolean { values, .. } => out.push(u8::from(values.is_set(row))),
            FlatVector::Int8 { values, .. } => out.push(values[row] as u8),
            FlatVector::Int16 { values, .. } => out.extend_from_slice(&values[row].to_le_bytes()),
            FlatVector::Int32 { values, .. } | FlatVector::Date32 { values, .. } => {
                out.extend_from_slice(&values[row].to_le_bytes())
            }
            FlatVector::Int64 { values, .. } | FlatVector::TimestampMicros { values, .. } => {
                out.extend_from_slice(&values[row].to_le_bytes())
            }
            FlatVector::UInt8 { values, .. } => out.push(values[row]),
            FlatVector::UInt16 { values, .. } => out.extend_from_slice(&values[row].to_le_bytes()),
            FlatVector::UInt32 { values, .. } => out.extend_from_slice(&values[row].to_le_bytes()),
            FlatVector::UInt64 { values, .. } => out.extend_from_slice(&values[row].to_le_bytes()),
            FlatVector::Float32 { values, .. } => {
                let bits = goose_ir::types::canonical_f32_bits(values[row]);
                out.extend_from_slice(&bits.to_le_bytes());
            }
            FlatVector::Float64 { values, .. } => {
                let bits = goose_ir::types::canonical_f64_bits(values[row]);
                out.extend_from_slice(&bits.to_le_bytes());
            }
            FlatVector::Decimal128 { values, .. } => {
                out.extend_from_slice(&values[row].to_le_bytes());
            }
            FlatVector::Utf8 { views, buffers, .. } => {
                let b = views[row].as_bytes(buffers);
                out.extend_from_slice(&(b.len() as u32).to_le_bytes());
                out.extend_from_slice(b);
            }
            FlatVector::Binary { views, buffers, .. } => {
                let b = views[row].0.as_bytes(buffers);
                out.extend_from_slice(&(b.len() as u32).to_le_bytes());
                out.extend_from_slice(b);
            }
            FlatVector::Variant { slices, arena, .. } => {
                // Canonical variant bytes for exact equality across numeric widths / key orders.
                let canonical = slices[row].as_variant(arena.as_slice()).to_owned();
                let b = canonical.as_bytes();
                out.extend_from_slice(&(b.len() as u32).to_le_bytes());
                out.extend_from_slice(b);
            }
        }
    }
}

/// Persistent per-driver streaming Top-K evictor for `ROW_NUMBER`, `RANK`, and `DENSE_RANK`
/// across arbitrary `PARTITION BY` and `ORDER BY` types, directions, and NULL placements.
pub struct GeneralPartitionCutoffs {
    func: WindowFunc,
    k: usize,
    index: PartitionIndex,
    store: GroupStore,
    next_seq: u64,
    sealed: bool,
    reservation: MemoryReservation,
}

impl GeneralPartitionCutoffs {
    fn new(
        func: WindowFunc,
        k: usize,
        part_cols: &[FlatVector],
        order_cols: &[FlatVector],
        order_specs: &[SortExpr],
        pool: Option<&Arc<MemoryPool>>,
    ) -> Option<Box<Self>> {
        let mut reservation = MemoryReservation::new(pool.cloned(), "WindowExec TopNRowNumber");
        if reservation.try_grow(size_of::<Self>()).is_err() {
            return None;
        }
        let index = PartitionIndex::for_columns(part_cols);
        let mut store = if order_specs.is_empty() {
            GroupStore::U128 {
                plan: None,
                groups: Vec::new(),
            }
        } else if order_specs.len() == 1
            && k <= 32
            && matches!(func, WindowFunc::RowNumber | WindowFunc::Rank)
            && order_cols[0].nulls().is_none()
            && is_single_u64_order(&order_cols[0])
        {
            GroupStore::FlatU64(FlatU64Slab::new(k, func, order_specs[0].asc))
        } else if let Some(plan) = FixedOrderPlan::try_new(order_cols, order_specs, 16) {
            GroupStore::U128 {
                plan: Some(plan),
                groups: Vec::new(),
            }
        } else if let Some(plan) = FixedOrderPlan::try_new(order_cols, order_specs, 24) {
            GroupStore::Fixed24 {
                plan,
                groups: Vec::new(),
            }
        } else {
            GroupStore::Scalar {
                specs: Arc::new(order_specs.to_vec()),
                groups: Vec::new(),
            }
        };
        if matches!(index, PartitionIndex::Unpartitioned) {
            let init_bytes = match &store {
                GroupStore::FlatU64(slab) => slab.group_bytes(),
                GroupStore::U128 { .. } => FixedGroupState::<u128>::estimated_bytes(func, k),
                GroupStore::Fixed24 { .. } => FixedGroupState::<[u8; 24]>::estimated_bytes(func, k),
                GroupStore::Scalar { .. } => size_of::<ScalarGroupState>(),
            };
            if reservation.try_grow(init_bytes).is_err() {
                return None;
            }
            match &mut store {
                GroupStore::FlatU64(slab) => slab.push_group(),
                GroupStore::U128 { groups, .. } => groups.push(FixedGroupState::new(func, k)),
                GroupStore::Fixed24 { groups, .. } => groups.push(FixedGroupState::new(func, k)),
                GroupStore::Scalar { groups, .. } => groups.push(ScalarGroupState::new(func)),
            }
        }
        Some(Box::new(Self {
            func,
            k,
            index,
            store,
            next_seq: 0,
            sealed: false,
            reservation,
        }))
    }
}

/// Filters `batch` using a persistent per-partition bounded top-K cutoff table.
///
/// Returns `(filtered_batch, all_tracked)`: when `all_tracked` is true, every partition present
/// in `batch` was pruned against its updated top-K cutoff in a 2-phase pass, so no redundant
/// intra-batch hash-sort prefilter is needed. On memory refusal, untracked partitions pass
/// through conservatively to the exact / external-spill window path.
pub fn filter_general(
    batch: RowVector,
    expr: &WindowExpr,
    programs: &WindowKeys,
    k: usize,
    func: WindowFunc,
    pool: Option<&Arc<MemoryPool>>,
    state: &mut Option<Box<GeneralPartitionCutoffs>>,
) -> exn::Result<(RowVector, bool), ExecError> {
    if k == 0 || !func.is_rank() || batch.num_rows > u32::MAX as usize || batch.active_rows() == 0 {
        return Ok((batch, false));
    }
    let part_count = expr.partition_by.len();
    let total_keys = part_count + expr.order_by.len();
    let mut flat_keys: Vec<FlatVector> = Vec::with_capacity(total_keys);
    {
        let _scope = pool.and_then(MemoryPool::enter_eval_memory_scope);
        for i in 0..total_keys {
            let val = match programs.eval_value(expr, i, &batch) {
                Err(err) if err.code == goose_ir::ErrorCode::MemoryLimitExceeded => {
                    return Ok((batch, false));
                }
                result => result?,
            };
            flat_keys.push(val.try_to_flat_shared().map_err(ExecError::from_vector)?);
        }
    }
    let (part_cols, order_cols) = flat_keys.split_at(part_count);
    if state.is_none() {
        *state = GeneralPartitionCutoffs::new(func, k, part_cols, order_cols, &expr.order_by, pool);
    }
    let Some(st) = state.as_deref_mut() else {
        return Ok((batch, false));
    };

    let active_len = batch.active_rows();
    let mut scratch = MemoryReservation::new(pool.cloned(), "WindowExec TopNRowNumber batch");
    let per_row_scratch = match &st.store {
        GroupStore::FlatU64(_) => size_of::<u32>() * 2 + size_of::<u64>(),
        GroupStore::U128 { .. } => size_of::<u32>() * 2 + size_of::<u128>(),
        GroupStore::Fixed24 { .. } => size_of::<u32>() * 2 + 24,
        GroupStore::Scalar { .. } => size_of::<u32>() * 2,
    };
    if scratch
        .try_grow(active_len.saturating_mul(per_row_scratch))
        .is_err()
    {
        return Ok((batch, false));
    }

    let mut row_groups: Vec<u32> = Vec::with_capacity(active_len);
    let mut all_tracked = true;
    let base_seq = st.next_seq;
    st.next_seq = st.next_seq.saturating_add(active_len as u64);

    let keep: Vec<u32> = match &mut st.store {
        GroupStore::FlatU64(slab) => {
            let mut order_keys: Vec<u64> = Vec::with_capacity(active_len);
            let group_bytes = slab.group_bytes();
            let order_col = &order_cols[0];
            let order_nulls = order_col.nulls();
            let asc = slab.asc;
            for (idx, row) in batch.active_indices().enumerate() {
                if order_nulls.is_some_and(|m| !m.is_set(row)) {
                    order_keys.push(0);
                    row_groups.push(UNTRACKED_GROUP);
                    all_tracked = false;
                    continue;
                }
                let ord_key = encode_single_u64_order(order_col, row, asc);
                order_keys.push(ord_key);
                let gid = st.index.lookup_or_insert(
                    part_cols,
                    row,
                    &mut st.sealed,
                    group_bytes,
                    &mut st.reservation,
                    || slab.push_group(),
                );
                if gid == UNTRACKED_GROUP {
                    row_groups.push(UNTRACKED_GROUP);
                    all_tracked = false;
                } else if slab.offer(gid as usize, ord_key, base_seq + idx as u64) {
                    row_groups.push(gid);
                } else {
                    row_groups.push(DROPPED_ROW);
                }
            }
            let mut kept = Vec::with_capacity(active_len);
            for (idx, row) in batch.active_indices().enumerate() {
                let gid = row_groups[idx];
                if gid == DROPPED_ROW {
                    continue;
                }
                if gid == UNTRACKED_GROUP
                    || slab.keeps(gid as usize, order_keys[idx], base_seq + idx as u64)
                {
                    kept.push(row as u32);
                }
            }
            kept
        }
        GroupStore::U128 { plan, groups } => {
            let mut order_keys: Vec<u128> = Vec::with_capacity(active_len);
            let group_bytes = FixedGroupState::<u128>::estimated_bytes(st.func, st.k);
            // Phase 1: insert/update per-partition top-K heaps across the batch.
            for (idx, row) in batch.active_indices().enumerate() {
                let ord_key = plan
                    .as_ref()
                    .map_or(0u128, |p| p.encode_u128(order_cols, row));
                order_keys.push(ord_key);
                let gid = st.index.lookup_or_insert(
                    part_cols,
                    row,
                    &mut st.sealed,
                    group_bytes,
                    &mut st.reservation,
                    || groups.push(FixedGroupState::new(st.func, st.k)),
                );
                row_groups.push(gid);
                if gid == UNTRACKED_GROUP {
                    all_tracked = false;
                } else {
                    groups[gid as usize].offer(ord_key, base_seq + idx as u64, st.k);
                }
            }
            // Phase 2: retain only rows that survive the updated end-of-batch cutoffs.
            let mut kept = Vec::with_capacity(active_len);
            for (idx, row) in batch.active_indices().enumerate() {
                let gid = row_groups[idx];
                if gid == UNTRACKED_GROUP
                    || groups[gid as usize].keeps(order_keys[idx], base_seq + idx as u64, st.k)
                {
                    kept.push(row as u32);
                }
            }
            kept
        }
        GroupStore::Fixed24 { plan, groups } => {
            let mut order_keys: Vec<[u8; 24]> = Vec::with_capacity(active_len);
            let group_bytes = FixedGroupState::<[u8; 24]>::estimated_bytes(st.func, st.k);
            for (idx, row) in batch.active_indices().enumerate() {
                let ord_key = plan.encode_fixed24(order_cols, row);
                order_keys.push(ord_key);
                let gid = st.index.lookup_or_insert(
                    part_cols,
                    row,
                    &mut st.sealed,
                    group_bytes,
                    &mut st.reservation,
                    || groups.push(FixedGroupState::new(st.func, st.k)),
                );
                row_groups.push(gid);
                if gid == UNTRACKED_GROUP {
                    all_tracked = false;
                } else {
                    groups[gid as usize].offer(ord_key, base_seq + idx as u64, st.k);
                }
            }
            let mut kept = Vec::with_capacity(active_len);
            for (idx, row) in batch.active_indices().enumerate() {
                let gid = row_groups[idx];
                if gid == UNTRACKED_GROUP
                    || groups[gid as usize].keeps(order_keys[idx], base_seq + idx as u64, st.k)
                {
                    kept.push(row as u32);
                }
            }
            kept
        }
        GroupStore::Scalar { specs, groups } => {
            let order_vecs: Vec<Vector> = order_cols.iter().cloned().map(Vector::Flat).collect();
            let group_bytes = size_of::<ScalarGroupState>();
            for (idx, row) in batch.active_indices().enumerate() {
                let gid = st.index.lookup_or_insert(
                    part_cols,
                    row,
                    &mut st.sealed,
                    group_bytes,
                    &mut st.reservation,
                    || groups.push(ScalarGroupState::new(st.func)),
                );
                if gid == UNTRACKED_GROUP {
                    row_groups.push(UNTRACKED_GROUP);
                    all_tracked = false;
                } else if !groups[gid as usize].offer(
                    &order_vecs,
                    row,
                    base_seq + idx as u64,
                    st.k,
                    specs,
                    &mut st.reservation,
                ) {
                    st.sealed = true;
                    row_groups.push(UNTRACKED_GROUP);
                    all_tracked = false;
                } else {
                    row_groups.push(gid);
                }
            }
            let mut kept = Vec::with_capacity(active_len);
            for (idx, row) in batch.active_indices().enumerate() {
                let gid = row_groups[idx];
                if gid == UNTRACKED_GROUP
                    || groups[gid as usize].keeps(&order_vecs, row, base_seq + idx as u64, st.k)
                {
                    kept.push(row as u32);
                }
            }
            kept
        }
    };

    let out = if keep.len() == active_len {
        batch
    } else {
        batch.take(&keep)
    };
    Ok((out, all_tracked))
}
