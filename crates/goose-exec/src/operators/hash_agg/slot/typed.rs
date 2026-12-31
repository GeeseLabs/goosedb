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

//! Flat typed columnar accumulators: one column of per-group state for each
//! aggregate, with monomorphized inner loops and no per-row dispatch.

use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_vector::FlatVector;

use crate::operators::hash_agg::count_distinct::DistinctCounts;
use crate::operators::hash_agg::count_distinct::DistinctSums;
use crate::operators::hash_agg::extended;
use crate::operators::hash_agg::numeric::NumericAcc;
use crate::operators::hash_agg::slot::AggSlot;
use crate::operators::hash_agg::slot::AggSpec;
use crate::operators::hash_agg::slot::f64_gt_sql;
use crate::operators::hash_agg::slot::f64_lt_sql;
use crate::operators::hash_agg::slot::scalar_as_f64;
use crate::operators::hash_agg::slot::scalar_heap_bytes;
use crate::operators::hash_agg::table::MergeBuffers;

/// MIN and MAX over string, binary and variant values.
pub struct ViewExtrema {
    pub values: Vec<ScalarValue>,
    is_min: bool,
}

impl ViewExtrema {
    fn improves(&self, group: usize, value: &ScalarValue) -> bool {
        let prev = &self.values[group];
        !value.is_null()
            && (prev.is_null()
                || if self.is_min {
                    value < prev
                } else {
                    value > prev
                })
    }

    pub fn add_scalar(&mut self, group: usize, value: &ScalarValue) {
        if self.improves(group, value) {
            self.values[group].clone_from(value);
        }
    }
}

/// String, binary and variant extrema with the heap bytes their values own,
/// adjusted on each update so accounting never walks the groups.
pub struct ViewExtremaCol {
    col: ViewExtrema,
    heap: usize,
}

impl ViewExtremaCol {
    pub fn new(is_min: bool) -> Self {
        Self {
            col: ViewExtrema {
                values: Vec::new(),
                is_min,
            },
            heap: 0,
        }
    }

    /// Updates string, binary, or variant extrema across `rows`, hoisting `FlatVector`
    /// dispatch outside the row loop while maintaining incremental heap accounting.
    pub fn update(&mut self, flat: &FlatVector, rows: impl Iterator<Item = (usize, usize)>) {
        let is_min = self.col.is_min;
        macro_rules! update_views {
            ($kind:ident, $get:expr) => {{
                for (group, row) in rows {
                    if flat.is_null(row) {
                        continue;
                    }
                    let value = $get(row);
                    let slot = &mut self.col.values[group];
                    if let ScalarValue::$kind(prev) = slot {
                        let order = value.cmp(&goose_vector::ConcreteDatum::as_ref(prev));
                        if !(if is_min { order.is_lt() } else { order.is_gt() }) {
                            continue;
                        }
                    }
                    let before = scalar_heap_bytes(slot);
                    *slot = ScalarValue::$kind(value.to_owned());
                    self.heap = self.heap - before + scalar_heap_bytes(slot);
                }
            }};
        }
        match flat {
            FlatVector::Utf8 { views, buffers, .. } => {
                update_views!(Utf8, |i: usize| views[i].as_str(buffers));
            }
            FlatVector::Binary { views, buffers, .. } => {
                update_views!(Binary, |i: usize| views[i].0.as_bytes(buffers));
            }
            FlatVector::Variant { slices, arena, .. } => {
                update_views!(Variant, |i: usize| slices[i].as_variant(arena.as_slice()));
            }
            _ => unreachable!(),
        }
    }

    pub fn add_scalar(&mut self, group: usize, value: &ScalarValue) {
        let before = scalar_heap_bytes(&self.col.values[group]);
        self.col.add_scalar(group, value);
        self.replaced(before, group);
    }

    // Both input reservations remain live during the merge. Exchange the
    // owned payloads so a winning value needs no additional allocation.
    pub(super) fn merge_from(&mut self, dst: usize, donor: &mut Self, src: usize) {
        if self.col.improves(dst, &donor.values[src]) {
            let old = scalar_heap_bytes(&self.values[dst]);
            let incoming = scalar_heap_bytes(&donor.values[src]);
            std::mem::swap(&mut self.col.values[dst], &mut donor.col.values[src]);
            self.replaced(old, dst);
            donor.replaced(incoming, src);
        }
    }

    fn replaced(&mut self, before: usize, group: usize) {
        self.heap = self.heap - before + scalar_heap_bytes(&self.col.values[group]);
    }

    pub fn bytes(&self) -> usize {
        self.col
            .values
            .capacity()
            .saturating_mul(size_of::<ScalarValue>())
            .saturating_add(self.heap)
    }
}

impl std::ops::Deref for ViewExtremaCol {
    type Target = ViewExtrema;

    fn deref(&self) -> &ViewExtrema {
        &self.col
    }
}

/// Row-at-a-time states with the dynamic bytes they own. Updates through this
/// column adjust the total by the change in the touched state. Writes through
/// `DerefMut` cannot report that change, so the next measurement recounts.
pub struct FallbackSlots {
    slots: Vec<AggSlot>,
    dynamic: AtomicUsize,
    pub recount: AtomicBool,
}

impl Default for FallbackSlots {
    fn default() -> Self {
        Self::new()
    }
}

impl FallbackSlots {
    pub fn new() -> Self {
        Self {
            slots: Vec::new(),
            dynamic: AtomicUsize::new(0),
            recount: AtomicBool::new(false),
        }
    }

    pub fn push(&mut self, slot: AggSlot) {
        let dynamic = self.dynamic.get_mut();
        *dynamic = dynamic.saturating_add(slot.approx_memory_bytes());
        self.slots.push(slot);
    }

    /// Applies `apply` to one group's state and adjusts the tracked total by
    /// the change in that state alone.
    pub fn update(&mut self, group: usize, apply: impl FnOnce(&mut AggSlot)) {
        let slot = &mut self.slots[group];
        let before = slot.approx_memory_bytes();
        apply(slot);
        let after = slot.approx_memory_bytes();
        let dynamic = self.dynamic.get_mut();
        *dynamic = dynamic.saturating_sub(before).saturating_add(after);
    }

    /// The tracked dynamic bytes, the bytes a full walk would count, and
    /// whether the next measurement must walk every state.
    #[cfg(feature = "test-utils")]
    pub fn accounting(&self) -> (usize, usize, bool) {
        let walked = self.slots.iter().fold(0usize, |sum, slot| {
            sum.saturating_add(slot.approx_memory_bytes())
        });
        (
            self.dynamic.load(Ordering::Relaxed),
            walked,
            self.recount.load(Ordering::Relaxed),
        )
    }

    /// Bytes the states own beyond their inline size.
    fn dynamic_bytes(&self) -> usize {
        if !self.recount.load(Ordering::Relaxed) {
            return self.dynamic.load(Ordering::Relaxed);
        }
        let total = self.slots.iter().fold(0usize, |sum, slot| {
            sum.saturating_add(slot.approx_memory_bytes())
        });
        self.dynamic.store(total, Ordering::Relaxed);
        self.recount.store(false, Ordering::Relaxed);
        total
    }
}

impl std::ops::Deref for FallbackSlots {
    type Target = Vec<AggSlot>;

    fn deref(&self) -> &Vec<AggSlot> {
        &self.slots
    }
}

impl std::ops::DerefMut for FallbackSlots {
    fn deref_mut(&mut self) -> &mut Vec<AggSlot> {
        *self.recount.get_mut() = true;
        &mut self.slots
    }
}

pub enum TypedAccCol {
    Count(Vec<u64>),
    SumI64 {
        sums: Vec<i128>,
        has_val: Vec<u8>,
    },
    SumF64 {
        sums: Vec<f64>,
        has_val: Vec<u8>,
    },
    Avg {
        sums: Vec<f64>,
        counts: Vec<u64>,
    },
    Numeric(NumericAcc),

    ExtremumI64 {
        vals: Vec<i64>,
        has_val: Vec<u8>,
        is_min: bool,
    },
    ExtremumF64 {
        vals: Vec<f64>,
        has_val: Vec<u8>,
        is_min: bool,
    },
    ViewExtrema(ViewExtremaCol),

    Distinct(DistinctCounts),
    DistinctSum(DistinctSums),

    Fallback(FallbackSlots),
}

/// Fixed-size group buffers, including those beside variable-size aggregate state.
/// Packed tables resize to the exact capacity admitted by the memory pool.
pub(in crate::operators::hash_agg) enum FixedGroups<'a> {
    Push,
    Reserve(usize),
    Width(&'a mut usize),
    Merge(&'a mut MergeBuffers),
    Resize { len: usize, capacity: usize },
}

impl FixedGroups<'_> {
    /// Reserving the outer vector never constructs a per-group state.
    #[inline]
    fn reserve<T>(&mut self, values: &mut Vec<T>) {
        match *self {
            Self::Reserve(extra) => values.reserve(extra),
            Self::Merge(ref mut buffers) => buffers.reserve(values),
            _ => unreachable!("variable-width aggregate requires its group initializer"),
        }
    }

    #[inline]
    pub(in crate::operators::hash_agg) fn apply<T: Clone>(&mut self, values: &mut Vec<T>, fill: T) {
        match *self {
            Self::Width(ref mut bytes) => **bytes += size_of::<T>(),
            Self::Push => values.push(fill),
            Self::Reserve(_) | Self::Merge(_) => self.reserve(values),
            Self::Resize { len, capacity } => {
                if capacity > values.capacity() {
                    values.reserve_exact(capacity - values.len());
                }
                values.resize(len, fill);
                debug_assert_eq!(values.capacity(), capacity);
            }
        }
    }
}

#[inline]
fn vec_bytes<T>(v: &Vec<T>) -> usize {
    v.capacity().saturating_mul(std::mem::size_of::<T>())
}

#[inline]
fn update_extremum<T: Copy>(
    vals: &mut [T],
    has_val: &mut [u8],
    gid: usize,
    v: T,
    is_min: bool,
    lt: fn(T, T) -> bool,
    gt: fn(T, T) -> bool,
) {
    if has_val[gid] == 0
        || if is_min {
            lt(v, vals[gid])
        } else {
            gt(v, vals[gid])
        }
    {
        vals[gid] = v;
        has_val[gid] = 1;
    }
}

/// Ordinary integer extrema use signed slots, including for unsigned BIGINT.
#[inline]
pub(crate) fn encode_u64_extremum(value: u64) -> i64 {
    (value as i64) ^ i64::MIN
}

#[inline]
pub(crate) fn update_integer_extremum(
    vals: &mut [i64],
    has_val: &mut [u8],
    gid: usize,
    v: impl Into<i64>,
    is_min: bool,
) {
    let v = v.into();
    update_extremum(vals, has_val, gid, v, is_min, |a, b| a < b, |a, b| a > b);
}

#[inline]
pub(crate) fn update_float_extremum(
    vals: &mut [f64],
    has_val: &mut [u8],
    gid: usize,
    v: f64,
    is_min: bool,
) {
    update_extremum(vals, has_val, gid, v, is_min, f64_lt_sql, f64_gt_sql);
}

impl TypedAccCol {
    pub fn new(spec: &AggSpec) -> Self {
        if spec.distinct {
            if spec.func == AggFunc::Count {
                return Self::Distinct(DistinctCounts::new(&spec.input_type));
            }
            if let Some(sums) = DistinctSums::try_new(spec) {
                return Self::DistinctSum(sums);
            }
            return Self::Fallback(FallbackSlots::new());
        }
        if let Some(col) = NumericAcc::new(spec) {
            return Self::Numeric(col);
        }
        match spec.func {
            AggFunc::Count => Self::Count(Vec::new()),
            AggFunc::Sum => match spec.output_type {
                DataType::Int32 | DataType::Int64 | DataType::UInt64 => Self::SumI64 {
                    sums: Vec::new(),
                    has_val: Vec::new(),
                },
                _ => Self::SumF64 {
                    sums: Vec::new(),
                    has_val: Vec::new(),
                },
            },
            AggFunc::Avg => Self::Avg {
                sums: Vec::new(),
                counts: Vec::new(),
            },
            AggFunc::Min | AggFunc::Max => {
                let is_min = spec.func == AggFunc::Min;
                match spec.output_type {
                    ref dt
                        if dt.is_integer()
                            || matches!(dt, DataType::Date32 | DataType::TimestampMicros) =>
                    {
                        Self::ExtremumI64 {
                            vals: Vec::new(),
                            has_val: Vec::new(),
                            is_min,
                        }
                    }
                    DataType::Utf8 | DataType::Binary | DataType::Variant => {
                        Self::ViewExtrema(ViewExtremaCol::new(is_min))
                    }
                    DataType::Float32 | DataType::Float64 => Self::ExtremumF64 {
                        vals: Vec::new(),
                        has_val: Vec::new(),
                        is_min,
                    },
                    _ => Self::Fallback(FallbackSlots::new()),
                }
            }
            _ => Self::Fallback(FallbackSlots::new()),
        }
    }

    /// Use the same fields for packed admission, ordinary estimates and growth.
    /// Variable-size state still needs a planning estimate from its caller.
    pub(in crate::operators::hash_agg) fn fixed_width(spec: &AggSpec) -> Option<usize> {
        let mut col = Self::new(spec);
        match col {
            Self::ViewExtrema(_) | Self::Fallback(_) | Self::Distinct(_) | Self::DistinctSum(_) => {
                None
            }
            _ => {
                let mut bytes = 0;
                col.update_fixed_groups(FixedGroups::Width(&mut bytes));
                Some(bytes)
            }
        }
    }

    /// Constant time in the number of groups, so a driver can recharge its
    /// state after every batch.
    pub fn approx_memory_bytes(&self, spec: &AggSpec) -> usize {
        match self {
            Self::Numeric(col) => col.approx_memory_bytes(),
            Self::ViewExtrema(col) => col.bytes(),
            Self::Distinct(col) => col.approx_memory_bytes(),
            Self::DistinctSum(col) => col.approx_memory_bytes(),
            Self::Count(v) => vec_bytes(v),
            Self::SumI64 { sums, has_val } => vec_bytes(sums).saturating_add(has_val.capacity()),
            Self::ExtremumI64 { vals, has_val, .. } => {
                vec_bytes(vals).saturating_add(has_val.capacity())
            }
            Self::SumF64 { sums, has_val }
            | Self::ExtremumF64 {
                vals: sums,
                has_val,
                ..
            } => vec_bytes(sums).saturating_add(has_val.capacity()),
            Self::Avg { sums, counts } => vec_bytes(sums).saturating_add(vec_bytes(counts)),
            Self::Fallback(slots) => {
                let dynamic = if spec.func.uses_moments() && !spec.distinct {
                    // Each group owns exactly one fixed-size ExtendedAgg with inline moments.
                    slots
                        .len()
                        .saturating_mul(size_of::<extended::ExtendedAgg>())
                } else {
                    slots.dynamic_bytes()
                };
                slots
                    .capacity()
                    .saturating_mul(size_of::<AggSlot>())
                    .saturating_add(dynamic)
            }
        }
    }

    #[inline]
    pub fn push_default(&mut self, spec: &AggSpec) {
        match self {
            Self::ViewExtrema(col) => col
                .col
                .values
                .push(ScalarValue::Null(spec.output_type.clone())),
            Self::Fallback(v) => v.push(AggSlot::new(spec)),
            _ => self.update_fixed_groups(FixedGroups::Push),
        }
    }

    pub(crate) fn reserve(&mut self, extra: usize) {
        self.update_fixed_groups(FixedGroups::Reserve(extra));
    }

    pub(crate) fn resize_fixed(&mut self, len: usize, capacity: usize) {
        self.update_fixed_groups(FixedGroups::Resize { len, capacity });
    }

    #[inline]
    pub(in crate::operators::hash_agg) fn update_fixed_groups(
        &mut self,
        mut groups: FixedGroups<'_>,
    ) {
        match self {
            Self::Count(v) => groups.apply(v, 0),
            Self::SumI64 { sums, has_val } => {
                groups.apply(sums, 0);
                groups.apply(has_val, 0);
            }
            Self::SumF64 { sums, has_val } => {
                groups.apply(sums, 0.0);
                groups.apply(has_val, 0);
            }
            Self::Avg { sums, counts } => {
                groups.apply(sums, 0.0);
                groups.apply(counts, 0);
            }
            Self::Numeric(col) => col.update_groups(groups),
            Self::ExtremumI64 {
                vals,
                has_val,
                is_min,
            } => {
                groups.apply(vals, if *is_min { i64::MAX } else { i64::MIN });
                groups.apply(has_val, 0);
            }
            Self::ExtremumF64 {
                vals,
                has_val,
                is_min,
            } => {
                groups.apply(
                    vals,
                    if *is_min {
                        f64::INFINITY
                    } else {
                        f64::NEG_INFINITY
                    },
                );
                groups.apply(has_val, 0);
            }
            Self::ViewExtrema(col) => groups.reserve(&mut col.col.values),
            Self::Distinct(col) => col.update_groups(groups),
            Self::DistinctSum(col) => col.update_groups(groups),
            Self::Fallback(col) => groups.reserve(&mut col.slots),
        }
    }

    #[inline]
    pub fn merge_entry_from(&mut self, dst: usize, src_col: &TypedAccCol, src: usize) {
        match (self, src_col) {
            (Self::Count(a), Self::Count(b)) => a[dst] += b[src],
            (
                Self::SumI64 {
                    sums: sa,
                    has_val: ha,
                },
                Self::SumI64 {
                    sums: sb,
                    has_val: hb,
                },
            ) if hb[src] != 0 => {
                sa[dst] = sa[dst].saturating_add(sb[src]);
                ha[dst] = 1;
            }
            (
                Self::SumF64 {
                    sums: sa,
                    has_val: ha,
                },
                Self::SumF64 {
                    sums: sb,
                    has_val: hb,
                },
            ) if hb[src] != 0 => {
                sa[dst] += sb[src];
                ha[dst] = 1;
            }
            (
                Self::Avg {
                    sums: sa,
                    counts: ca,
                },
                Self::Avg {
                    sums: sb,
                    counts: cb,
                },
            ) => {
                sa[dst] += sb[src];
                ca[dst] += cb[src];
            }
            (
                Self::ExtremumI64 {
                    vals: va,
                    has_val: ha,
                    is_min,
                },
                Self::ExtremumI64 {
                    vals: vb,
                    has_val: hb,
                    ..
                },
            ) if hb[src] != 0 => {
                update_integer_extremum(va, ha, dst, vb[src], *is_min);
            }
            (
                Self::ExtremumF64 {
                    vals: va,
                    has_val: ha,
                    is_min,
                },
                Self::ExtremumF64 {
                    vals: vb,
                    has_val: hb,
                    ..
                },
            ) if hb[src] != 0 => {
                update_float_extremum(va, ha, dst, vb[src], *is_min);
            }
            (Self::SumI64 { .. }, Self::SumI64 { .. })
            | (Self::SumF64 { .. }, Self::SumF64 { .. })
            | (Self::ExtremumI64 { .. }, Self::ExtremumI64 { .. })
            | (Self::ExtremumF64 { .. }, Self::ExtremumF64 { .. }) => {}
            (Self::Distinct(a), Self::Distinct(b)) => a.merge(dst, b, src),
            (Self::DistinctSum(a), Self::DistinctSum(b)) => a.merge(dst, b, src),
            (Self::Numeric(a), Self::Numeric(b)) => a.merge(dst, b, src),
            (Self::ViewExtrema(a), Self::ViewExtrema(b)) => a.add_scalar(dst, &b.values[src]),
            (Self::Fallback(a), Self::Fallback(b)) => a.update(dst, |slot| slot.merge(&b[src])),
            _ => unreachable!(),
        }
    }

    #[inline]
    pub fn add_scalar_at(&mut self, gid: usize, sv: &ScalarValue) {
        if sv.is_null() {
            return;
        }
        match self {
            Self::Count(c) => c[gid] += 1,
            Self::SumI64 { sums, has_val } => {
                if let Some(v) = sv.as_integer() {
                    sums[gid] = sums[gid].saturating_add(v);
                    has_val[gid] = 1;
                }
            }
            Self::SumF64 { sums, has_val } => {
                if let Some(v) = scalar_as_f64(sv) {
                    sums[gid] += v;
                    has_val[gid] = 1;
                }
            }
            Self::Avg { sums, counts } => {
                if let Some(v) = scalar_as_f64(sv) {
                    sums[gid] += v;
                    counts[gid] += 1;
                }
            }
            Self::ExtremumI64 {
                vals,
                has_val,
                is_min,
            } => {
                let v = match sv {
                    ScalarValue::Date32(x) => i64::from(*x),
                    ScalarValue::TimestampMicros(x) => *x,
                    ScalarValue::UInt64(x) => encode_u64_extremum(*x),
                    _ => match sv.as_integer() {
                        Some(v) => v as i64,
                        None => return,
                    },
                };
                update_integer_extremum(vals, has_val, gid, v, *is_min);
            }
            Self::ExtremumF64 {
                vals,
                has_val,
                is_min,
            } => {
                if let Some(v) = scalar_as_f64(sv) {
                    update_float_extremum(vals, has_val, gid, v, *is_min);
                }
            }
            Self::Distinct(col) => col.add(gid, sv),
            Self::DistinctSum(col) => col.add(gid, sv),
            Self::Numeric(col) => col.add_scalar(gid, sv),
            Self::ViewExtrema(col) => col.add_scalar(gid, sv),
            Self::Fallback(slots) => slots.update(gid, |slot| slot.add_scalar(sv)),
        }
    }
}
