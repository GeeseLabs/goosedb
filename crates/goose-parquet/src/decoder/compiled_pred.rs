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

use std::hash::Hash;

use goose_vector::runtime_filter::ExactBitset;
use goose_vector::runtime_filter::IntMembership;

use super::*;

fn eval_inset_targets<T: Copy + Eq + Hash>(
    len: usize,
    active_bm: Option<&Bitmap>,
    nulls_bm: Option<&Bitmap>,
    targets: Vec<T>,
    mut get: impl FnMut(usize) -> T,
) -> SelectivityVector {
    if targets.is_empty() {
        return SelectivityVector::empty(len);
    }
    let bm = if targets.len() <= 8 {
        eval_words_mask(len, active_bm, nulls_bm, |i| targets.contains(&get(i)))
    } else {
        let set: TableSet<T> = targets.into_iter().collect();
        eval_words_mask(len, active_bm, nulls_bm, |i| set.contains(&get(i)))
    };
    SelectivityVector::from_bitmap(bm)
}

pub(super) fn eval_inset_fast(
    vals: &[ScalarValue],
    vec: &Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<Option<SelectivityVector>, IoError> {
    let len = vec.len();
    if vals.is_empty() {
        return Ok(Some(SelectivityVector::empty(len)));
    }
    let Vector::Flat(flat) = vec else {
        return Ok(None);
    };
    let active_bm = active.and_then(|s| s.bitmap());

    match flat {
        FlatVector::Utf8 {
            views,
            buffers,
            nulls,
        } => {
            let mut targets: Vec<&str> = Vec::with_capacity(vals.len());
            for sv in vals {
                match sv {
                    ScalarValue::Utf8(s) => targets.push(s.as_str()),
                    ScalarValue::Null(_) => {}
                    _ => return Ok(None),
                }
            }
            let vs = views.as_slice();
            Ok(Some(eval_inset_targets(
                len,
                active_bm,
                nulls.as_ref(),
                targets,
                |i| vs[i].as_str(buffers),
            )))
        }
        FlatVector::Int32 { values, nulls } | FlatVector::Date32 { values, nulls } => {
            let Some(targets) = collect_int_set::<i32>(vals) else {
                return Ok(None);
            };
            let slice = values.as_slice();
            Ok(Some(eval_inset_targets(
                len,
                active_bm,
                nulls.as_ref(),
                targets,
                |i| slice[i],
            )))
        }
        FlatVector::Int64 { values, nulls } | FlatVector::TimestampMicros { values, nulls } => {
            let Some(targets) = collect_int_set::<i64>(vals) else {
                return Ok(None);
            };
            let slice = values.as_slice();
            Ok(Some(eval_inset_targets(
                len,
                active_bm,
                nulls.as_ref(),
                targets,
                |i| slice[i],
            )))
        }
        _ => Ok(None),
    }
}

#[inline]
pub(super) fn eval_words_mask(
    len: usize,
    active_bm: Option<&Bitmap>,
    nulls_bm: Option<&Bitmap>,
    mut pred: impl FnMut(usize) -> bool,
) -> Bitmap {
    let nw = len.div_ceil(64);
    let mut words = MutableBuffer::<u64>::with_capacity(nw);
    let full_chunks = len / 64;
    for w_idx in 0..full_chunks {
        let base_mask = match (active_bm, nulls_bm) {
            (Some(a), Some(n)) => a.get_word(w_idx) & n.get_word(w_idx),
            (Some(a), None) => a.get_word(w_idx),
            (None, Some(n)) => n.get_word(w_idx),
            (None, None) => u64::MAX,
        };
        if base_mask == 0 {
            words.push(0);
            continue;
        }
        let base = w_idx * 64;
        let mut word = 0u64;
        if active_bm.is_none() && nulls_bm.is_none() {
            for bit in 0..64 {
                word |= u64::from(pred(base + bit)) << bit;
            }
        } else {
            let mut rem = base_mask;
            while rem != 0 {
                let bit = rem.trailing_zeros() as usize;
                rem &= rem - 1;
                word |= u64::from(pred(base + bit)) << bit;
            }
        }
        words.push(word);
    }
    let tail = len % 64;
    if tail != 0 {
        let w_idx = full_chunks;
        let base_mask = match (active_bm, nulls_bm) {
            (Some(a), Some(n)) => a.get_word(w_idx) & n.get_word(w_idx),
            (Some(a), None) => a.get_word(w_idx),
            (None, Some(n)) => n.get_word(w_idx),
            (None, None) => (1u64 << tail) - 1,
        };
        if base_mask == 0 {
            words.push(0);
        } else {
            let base = full_chunks * 64;
            let mut word = 0u64;
            let mut rem = base_mask;
            while rem != 0 {
                let bit = rem.trailing_zeros() as usize;
                rem &= rem - 1;
                word |= u64::from(pred(base + bit)) << bit;
            }
            words.push(word);
        }
    }
    Bitmap::from_raw_words(words.freeze(), len)
}

#[inline(always)]
pub(super) fn cmp_ord<T: PartialOrd>(v: T, op: BinaryOp, lit: T) -> bool {
    match op {
        BinaryOp::Eq => v == lit,
        BinaryOp::NotEq => v != lit,
        BinaryOp::Lt => v < lit,
        BinaryOp::LtEq => v <= lit,
        BinaryOp::Gt => v > lit,
        BinaryOp::GtEq => v >= lit,
        _ => false,
    }
}

#[inline(always)]
pub(super) fn rf_bitset_i32(v: i32, min: i32, span: u32, bitset: &ExactBitset) -> bool {
    let off = (v as u32).wrapping_sub(min as u32);
    if off > span {
        return false;
    }
    bitset.might_contain_offset(u64::from(off))
}

#[inline(always)]
pub(super) fn rf_bitset_i64(v: i64, min: i64, span: u64, bitset: &ExactBitset) -> bool {
    let off = (v as u64).wrapping_sub(min as u64);
    if off > span {
        return false;
    }
    bitset.might_contain_offset(off)
}

pub trait CompiledIntKey: FixedLe + Copy + Ord + Eq + Hash {
    type Span: Copy + Ord;
    const MIN_I128: i128;
    const MAX_I128: i128;

    fn from_i128(v: i128) -> Self;
    fn try_from_i64(v: i64) -> Option<Self>;
    fn as_i64(self) -> i64;
    fn span_from_bounds(min: Self, max: Self) -> Self::Span;
    fn rf_bitset(self, min: Self, span: Self::Span, bitset: &ExactBitset) -> bool;
    fn scalar_to_i64(sv: &ScalarValue) -> Option<i64>;
}

impl CompiledIntKey for i32 {
    type Span = u32;
    const MIN_I128: i128 = i32::MIN as i128;
    const MAX_I128: i128 = i32::MAX as i128;

    #[inline(always)]
    fn from_i128(v: i128) -> Self {
        v as i32
    }
    #[inline(always)]
    fn try_from_i64(v: i64) -> Option<Self> {
        i32::try_from(v).ok()
    }
    #[inline(always)]
    fn as_i64(self) -> i64 {
        i64::from(self)
    }
    #[inline(always)]
    fn span_from_bounds(min: Self, max: Self) -> Self::Span {
        (i64::from(max) - i64::from(min)) as u32
    }
    #[inline(always)]
    fn rf_bitset(self, min: Self, span: Self::Span, bitset: &ExactBitset) -> bool {
        rf_bitset_i32(self, min, span, bitset)
    }
    #[inline(always)]
    fn scalar_to_i64(sv: &ScalarValue) -> Option<i64> {
        match sv {
            ScalarValue::Int32(x) | ScalarValue::Date32(x) => Some(i64::from(*x)),
            ScalarValue::Int64(x) => Some(*x),
            _ => None,
        }
    }
}

impl CompiledIntKey for i64 {
    type Span = u64;
    const MIN_I128: i128 = i64::MIN as i128;
    const MAX_I128: i128 = i64::MAX as i128;

    #[inline(always)]
    fn from_i128(v: i128) -> Self {
        v as i64
    }
    #[inline(always)]
    fn try_from_i64(v: i64) -> Option<Self> {
        Some(v)
    }
    #[inline(always)]
    fn as_i64(self) -> i64 {
        self
    }
    #[inline(always)]
    fn span_from_bounds(min: Self, max: Self) -> Self::Span {
        (i128::from(max) - i128::from(min)) as u64
    }
    #[inline(always)]
    fn rf_bitset(self, min: Self, span: Self::Span, bitset: &ExactBitset) -> bool {
        rf_bitset_i64(self, min, span, bitset)
    }
    #[inline(always)]
    fn scalar_to_i64(sv: &ScalarValue) -> Option<i64> {
        match sv {
            ScalarValue::Int64(x) | ScalarValue::TimestampMicros(x) => Some(*x),
            ScalarValue::Int32(x) | ScalarValue::Date32(x) => Some(i64::from(*x)),
            _ => None,
        }
    }
}

fn collect_int_set<T: CompiledIntKey>(vals: &[ScalarValue]) -> Option<Vec<T>> {
    let mut set = Vec::with_capacity(vals.len());
    for sv in vals {
        if sv.is_null() {
            continue;
        }
        let x64 = T::scalar_to_i64(sv)?;
        if let Some(x) = T::try_from_i64(x64) {
            set.push(x);
        }
    }
    Some(set)
}

pub enum IntAtom<'a, T: CompiledIntKey> {
    RfBitset {
        min: T,
        span: T::Span,
        bitset: &'a ExactBitset,
    },
    RfBloom {
        min: T,
        max: T,
        bloom: &'a BloomFilter,
    },
    RfBitsetI64 {
        min: i64,
        span: u64,
        bitset: &'a ExactBitset,
    },
    RfBloomI64 {
        min: i64,
        max: i64,
        bloom: &'a BloomFilter,
    },
    Cmp {
        op: BinaryOp,
        lit: T,
    },
    CmpI64 {
        op: BinaryOp,
        lit: i64,
    },
    Between {
        lo: T,
        hi: T,
    },
    BetweenI64 {
        lo: i64,
        hi: i64,
    },
    InSet(Vec<T>),
}

impl<'a, T: CompiledIntKey> IntAtom<'a, T> {
    #[inline(always)]
    pub(super) fn matches(&self, v: T) -> bool {
        match self {
            Self::RfBitset { min, span, bitset } => v.rf_bitset(*min, *span, bitset),
            Self::RfBloom { min, max, bloom } => {
                v >= *min && v <= *max && bloom.might_contain_i64(v.as_i64())
            }
            Self::RfBitsetI64 { min, span, bitset } => {
                rf_bitset_i64(v.as_i64(), *min, *span, bitset)
            }
            Self::RfBloomI64 { min, max, bloom } => {
                let v64 = v.as_i64();
                v64 >= *min && v64 <= *max && bloom.might_contain_i64(v64)
            }
            Self::Cmp { op, lit } => cmp_ord(v, *op, *lit),
            Self::CmpI64 { op, lit } => cmp_ord(v.as_i64(), *op, *lit),
            Self::Between { lo, hi } => v >= *lo && v <= *hi,
            Self::BetweenI64 { lo, hi } => {
                let v64 = v.as_i64();
                v64 >= *lo && v64 <= *hi
            }
            Self::InSet(vals) => vals.contains(&v),
        }
    }
}

pub enum CompiledInt<'a, T: CompiledIntKey> {
    AlwaysTrue,
    AlwaysFalse,
    SingleRfBitset {
        min: T,
        span: T::Span,
        bitset: &'a ExactBitset,
    },
    SingleRfBloom {
        min: T,
        max: T,
        bloom: &'a BloomFilter,
    },
    SingleBetween {
        lo: T,
        hi: T,
    },
    SingleCmp {
        op: BinaryOp,
        lit: T,
    },
    Multi(Vec<IntAtom<'a, T>>),
}

pub type CompiledI32<'a> = CompiledInt<'a, i32>;
pub type CompiledI64<'a> = CompiledInt<'a, i64>;

impl<'a, T: CompiledIntKey> CompiledInt<'a, T> {
    pub fn compile(preds: &'a [EarlyPredicate]) -> Option<Self> {
        if let Some((lo, hi)) = integer_bounds(preds, T::MIN_I128, T::MAX_I128, |v| {
            T::scalar_to_i64(v).map(i128::from)
        }) {
            return Some(if lo > hi {
                Self::AlwaysFalse
            } else {
                Self::SingleBetween {
                    lo: T::from_i128(lo),
                    hi: T::from_i128(hi),
                }
            });
        }
        let mut atoms = Vec::with_capacity(preds.len());
        for pred in preds {
            match pred {
                EarlyPredicate::Like(_)
                | EarlyPredicate::NotLike(_)
                | EarlyPredicate::IsNull
                | EarlyPredicate::IsNotNull => return None,
                EarlyPredicate::Runtime(rf) => {
                    let (min64, max64, membership) = match &rf.kind {
                        RuntimeFilterKind::Empty => return Some(Self::AlwaysFalse),
                        RuntimeFilterKind::Int {
                            min,
                            max,
                            membership,
                            ..
                        } => (*min, *max, membership),
                        RuntimeFilterKind::Utf8 { .. } | RuntimeFilterKind::Range { .. } => {
                            return None;
                        }
                    };
                    if min64 > max64
                        || i128::from(min64) > T::MAX_I128
                        || i128::from(max64) < T::MIN_I128
                    {
                        return Some(Self::AlwaysFalse);
                    }
                    if let (Some(lo), Some(hi)) = (T::try_from_i64(min64), T::try_from_i64(max64)) {
                        match membership {
                            IntMembership::Exact(bs) => atoms.push(IntAtom::RfBitset {
                                min: lo,
                                span: T::span_from_bounds(lo, hi),
                                bitset: bs,
                            }),
                            IntMembership::Bloom(bf) => atoms.push(IntAtom::RfBloom {
                                min: lo,
                                max: hi,
                                bloom: bf,
                            }),
                            IntMembership::RangeOnly => atoms.push(IntAtom::Between { lo, hi }),
                        }
                    } else {
                        match membership {
                            IntMembership::Exact(bs) => {
                                let span = (i128::from(max64) - i128::from(min64)) as u64;
                                atoms.push(IntAtom::RfBitsetI64 {
                                    min: min64,
                                    span,
                                    bitset: bs,
                                });
                            }
                            IntMembership::Bloom(bf) => atoms.push(IntAtom::RfBloomI64 {
                                min: min64,
                                max: max64,
                                bloom: bf,
                            }),
                            IntMembership::RangeOnly => atoms.push(IntAtom::BetweenI64 {
                                lo: min64,
                                hi: max64,
                            }),
                        }
                    }
                }
                EarlyPredicate::Cmp { op, lit } => {
                    if !op.is_comparison() {
                        return None;
                    }
                    if lit.is_null() {
                        return Some(Self::AlwaysFalse);
                    }
                    let x64 = T::scalar_to_i64(lit)?;
                    if let Some(x) = T::try_from_i64(x64) {
                        atoms.push(IntAtom::Cmp { op: *op, lit: x });
                    } else {
                        atoms.push(IntAtom::CmpI64 { op: *op, lit: x64 });
                    }
                }
                EarlyPredicate::Between { low, high } => {
                    if low.is_null() || high.is_null() {
                        return Some(Self::AlwaysFalse);
                    }
                    let lo64 = T::scalar_to_i64(low)?;
                    let hi64 = T::scalar_to_i64(high)?;
                    if lo64 > hi64 {
                        return Some(Self::AlwaysFalse);
                    }
                    if let (Some(lo), Some(hi)) = (T::try_from_i64(lo64), T::try_from_i64(hi64)) {
                        atoms.push(IntAtom::Between { lo, hi });
                    } else {
                        atoms.push(IntAtom::BetweenI64 { lo: lo64, hi: hi64 });
                    }
                }
                EarlyPredicate::InSet(vals) => {
                    if vals.is_empty() {
                        return Some(Self::AlwaysFalse);
                    }
                    let set = collect_int_set::<T>(vals)?;
                    if set.is_empty() {
                        return Some(Self::AlwaysFalse);
                    }
                    if set.len() == 1 {
                        atoms.push(IntAtom::Cmp {
                            op: BinaryOp::Eq,
                            lit: set[0],
                        });
                    } else {
                        atoms.push(IntAtom::InSet(set));
                    }
                }
            }
        }
        if atoms.is_empty() {
            return Some(Self::AlwaysTrue);
        }
        if atoms.len() == 1 {
            return Some(match atoms.pop().unwrap() {
                IntAtom::RfBitset { min, span, bitset } => {
                    Self::SingleRfBitset { min, span, bitset }
                }
                IntAtom::RfBloom { min, max, bloom } => Self::SingleRfBloom { min, max, bloom },
                IntAtom::Between { lo, hi } => Self::SingleBetween { lo, hi },
                IntAtom::Cmp { op, lit } => Self::SingleCmp { op, lit },
                other => Self::Multi(vec![other]),
            });
        }
        Some(Self::Multi(atoms))
    }
}

pub enum FloatAtom<T> {
    Cmp { op: BinaryOp, lit: T },
    Between { lo: T, hi: T },
    InSet(Vec<T>),
}

impl<T: Copy + Ord> FloatAtom<T> {
    #[inline(always)]
    pub(super) fn matches(&self, v: T) -> bool {
        match self {
            FloatAtom::Cmp { op, lit } => cmp_ord(v, *op, *lit),
            FloatAtom::Between { lo, hi } => v >= *lo && v <= *hi,
            FloatAtom::InSet(vals) => vals.contains(&v),
        }
    }
}

pub enum CompiledFloat<T> {
    AlwaysTrue,
    AlwaysFalse,
    SingleBetween { lo: T, hi: T },
    SingleCmp { op: BinaryOp, lit: T },
    Multi(Vec<FloatAtom<T>>),
}

fn compile_float<T: Ord>(
    preds: &[EarlyPredicate],
    literal: impl Fn(&ScalarValue) -> Option<T>,
) -> Option<CompiledFloat<T>> {
    let mut atoms = Vec::with_capacity(preds.len());
    for pred in preds {
        match pred {
            EarlyPredicate::Like(_)
            | EarlyPredicate::NotLike(_)
            | EarlyPredicate::IsNull
            | EarlyPredicate::IsNotNull => return None,
            EarlyPredicate::Runtime(rf) => match rf.kind {
                RuntimeFilterKind::Empty => return Some(CompiledFloat::AlwaysFalse),
                _ => return None,
            },
            EarlyPredicate::Cmp { op, lit } => {
                if !op.is_comparison() {
                    return None;
                }
                if lit.is_null() {
                    return Some(CompiledFloat::AlwaysFalse);
                }
                atoms.push(FloatAtom::Cmp {
                    op: *op,
                    lit: literal(lit)?,
                });
            }
            EarlyPredicate::Between { low, high } => {
                if low.is_null() || high.is_null() {
                    return Some(CompiledFloat::AlwaysFalse);
                }
                let (lo, hi) = (literal(low)?, literal(high)?);
                if lo > hi {
                    return Some(CompiledFloat::AlwaysFalse);
                }
                atoms.push(FloatAtom::Between { lo, hi });
            }
            EarlyPredicate::InSet(vals) => {
                let set = vals
                    .iter()
                    .filter(|v| !v.is_null())
                    .map(&literal)
                    .collect::<Option<Vec<_>>>()?;
                if set.is_empty() {
                    return Some(CompiledFloat::AlwaysFalse);
                }
                atoms.push(FloatAtom::InSet(set));
            }
        }
    }
    if atoms.is_empty() {
        return Some(CompiledFloat::AlwaysTrue);
    }
    if atoms.len() == 1 {
        return Some(match atoms.pop().unwrap() {
            FloatAtom::Between { lo, hi } => CompiledFloat::SingleBetween { lo, hi },
            FloatAtom::Cmp { op, lit } => CompiledFloat::SingleCmp { op, lit },
            other => CompiledFloat::Multi(vec![other]),
        });
    }
    Some(CompiledFloat::Multi(atoms))
}

pub enum CompiledPreds<'a> {
    I32(CompiledI32<'a>),
    I64(CompiledI64<'a>),
    F32(CompiledFloat<goose_vector::OrderedF32>),
    F64(CompiledFloat<goose_vector::OrderedF64>),
}

/// Intersect SQL bounds once, including open endpoints outside the physical
/// range. Wider arithmetic keeps `< MIN` and `> MAX` empty without overflow.
fn integer_bounds(
    preds: &[EarlyPredicate],
    mut lo: i128,
    mut hi: i128,
    literal: impl Fn(&ScalarValue) -> Option<i128>,
) -> Option<(i128, i128)> {
    if preds.len() < 2 {
        return None;
    }
    for pred in preds {
        match pred {
            EarlyPredicate::Between { low, high } => {
                lo = lo.max(literal(low)?);
                hi = hi.min(literal(high)?);
            }
            EarlyPredicate::Cmp { op, lit } => {
                let v = literal(lit)?;
                match op {
                    BinaryOp::Gt => lo = lo.max(v + 1),
                    BinaryOp::GtEq => lo = lo.max(v),
                    BinaryOp::Lt => hi = hi.min(v - 1),
                    BinaryOp::LtEq => hi = hi.min(v),
                    BinaryOp::Eq => {
                        lo = lo.max(v);
                        hi = hi.min(v);
                    }
                    _ => return None,
                }
            }
            _ => return None,
        }
    }
    Some((lo, hi))
}

impl<'a> CompiledPreds<'a> {
    pub fn compile(dt: &DataType, preds: &'a [EarlyPredicate]) -> Option<Self> {
        match dt {
            DataType::Int32 | DataType::Date32 => CompiledI32::compile(preds).map(Self::I32),
            DataType::Int64 | DataType::TimestampMicros => {
                CompiledI64::compile(preds).map(Self::I64)
            }
            DataType::Float32 => compile_float(preds, |v| match v {
                ScalarValue::Float32(x) => Some(goose_vector::OrderedF32(*x)),
                _ => None,
            })
            .map(Self::F32),
            DataType::Float64 => compile_float(preds, |v| match v {
                ScalarValue::Float64(x) => Some(goose_vector::OrderedF64(*x)),
                ScalarValue::Float32(x) => Some(goose_vector::OrderedF64(f64::from(*x))),
                ScalarValue::Int32(x) => Some(goose_vector::OrderedF64(f64::from(*x))),
                // Wider integer comparisons use the vector kernel's exact mixed-type semantics.
                _ => None,
            })
            .map(Self::F64),
            _ => None,
        }
    }

    pub(super) fn is_always_false(&self) -> bool {
        matches!(
            self,
            Self::I32(CompiledInt::AlwaysFalse)
                | Self::I64(CompiledInt::AlwaysFalse)
                | Self::F32(CompiledFloat::AlwaysFalse)
                | Self::F64(CompiledFloat::AlwaysFalse)
        )
    }
}

fn fill_raw_dict_words_const(words: &mut Vec<u64>, num_values: usize, all_true: bool) -> usize {
    words.clear();
    let nw = num_values.div_ceil(64);
    if !all_true {
        words.resize(nw, 0);
        return 0;
    }
    words.resize(nw, u64::MAX);
    if let Some(last) = words.last_mut() {
        let rem = num_values % 64;
        if rem != 0 {
            *last = (1u64 << rem) - 1;
        }
    }
    num_values
}

fn eval_raw_dict_with<T: FixedLe>(
    raw_buf: &[u8],
    num_values: usize,
    words: &mut Vec<u64>,
    mut pred: impl FnMut(T) -> bool,
) -> usize {
    let nw = num_values.div_ceil(64);
    words.clear();
    words.reserve(nw);
    let full_words = num_values / 64;
    let mut count = 0usize;
    let sz = T::SIZE;
    for w_idx in 0..full_words {
        let base = w_idx * 64 * sz;
        let mut w = 0u64;
        for bit in 0..64 {
            let off = base + bit * sz;
            let v = T::from_le_slice(&raw_buf[off..off + sz]);
            w |= u64::from(pred(v)) << bit;
        }
        count += w.count_ones() as usize;
        words.push(w);
    }
    let rem = num_values % 64;
    if rem != 0 {
        let base = full_words * 64 * sz;
        let mut w = 0u64;
        for bit in 0..rem {
            let off = base + bit * sz;
            let v = T::from_le_slice(&raw_buf[off..off + sz]);
            w |= u64::from(pred(v)) << bit;
        }
        count += w.count_ones() as usize;
        words.push(w);
    }
    count
}

fn eval_int_on_raw_dict<T: CompiledIntKey>(
    compiled: &CompiledInt<'_, T>,
    raw_buf: &[u8],
    num_values: usize,
    words: &mut Vec<u64>,
) -> usize {
    match compiled {
        CompiledInt::AlwaysFalse => fill_raw_dict_words_const(words, num_values, false),
        CompiledInt::AlwaysTrue => fill_raw_dict_words_const(words, num_values, true),
        CompiledInt::SingleRfBitset { min, span, bitset } => {
            let (min, span, bitset) = (*min, *span, *bitset);
            eval_raw_dict_with::<T>(raw_buf, num_values, words, move |v| {
                v.rf_bitset(min, span, bitset)
            })
        }
        CompiledInt::SingleRfBloom { min, max, bloom } => {
            let (min, max, bloom) = (*min, *max, *bloom);
            let blocks = bloom.blocks_slice();
            if let Some(rb) = bloom.range_block() {
                eval_raw_dict_with::<T>(raw_buf, num_values, words, move |v| {
                    if v < min || v > max {
                        return false;
                    }
                    let v64 = v.as_i64();
                    rb.block_index(v64).is_some_and(|idx| {
                        let m =
                            goose_vector::runtime_filter::probe_mask_for_hash(hash_u64(v64 as u64));
                        (blocks[idx] & m) == m
                    })
                })
            } else {
                let mask = blocks.len() - 1;
                eval_raw_dict_with::<T>(raw_buf, num_values, words, move |v| {
                    if v < min || v > max {
                        return false;
                    }
                    let h = hash_u64(v.as_i64() as u64);
                    let m = goose_vector::runtime_filter::probe_mask_for_hash(h);
                    (blocks[(h as usize) & mask] & m) == m
                })
            }
        }
        CompiledInt::SingleBetween { lo, hi } => {
            let (lo, hi) = (*lo, *hi);
            eval_raw_dict_with::<T>(raw_buf, num_values, words, move |v| v >= lo && v <= hi)
        }
        CompiledInt::SingleCmp { op, lit } => {
            let (op, lit) = (*op, *lit);
            eval_raw_dict_with::<T>(raw_buf, num_values, words, move |v| cmp_ord(v, op, lit))
        }
        CompiledInt::Multi(atoms) => eval_raw_dict_with::<T>(raw_buf, num_values, words, |v| {
            atoms.iter().all(|a| a.matches(v))
        }),
    }
}

fn eval_float_on_raw_dict<T: FixedLe, K: Copy + Ord>(
    compiled: &CompiledFloat<K>,
    raw_buf: &[u8],
    num_values: usize,
    words: &mut Vec<u64>,
    key: impl Fn(T) -> K + Copy,
) -> usize {
    match compiled {
        CompiledFloat::AlwaysFalse => fill_raw_dict_words_const(words, num_values, false),
        CompiledFloat::AlwaysTrue => fill_raw_dict_words_const(words, num_values, true),
        CompiledFloat::SingleBetween { lo, hi } => {
            let (lo, hi) = (*lo, *hi);
            eval_raw_dict_with::<T>(raw_buf, num_values, words, move |v| {
                (lo..=hi).contains(&key(v))
            })
        }
        CompiledFloat::SingleCmp { op, lit } => {
            let (op, lit) = (*op, *lit);
            eval_raw_dict_with::<T>(raw_buf, num_values, words, move |v| {
                cmp_ord(key(v), op, lit)
            })
        }
        CompiledFloat::Multi(atoms) => eval_raw_dict_with::<T>(raw_buf, num_values, words, |v| {
            atoms.iter().all(|a| a.matches(key(v)))
        }),
    }
}

/// Evaluates a compiled predicate directly over raw fixed-width little-endian dictionary bytes,
/// populating `words` (`ceil(num_values / 64)` u64 words) and returning the number of matching
/// entries.
pub fn eval_compiled_on_raw_dict(
    compiled: &CompiledPreds<'_>,
    raw_buf: &[u8],
    num_values: usize,
    words: &mut Vec<u64>,
) -> usize {
    match compiled {
        CompiledPreds::I32(c) => eval_int_on_raw_dict(c, raw_buf, num_values, words),
        CompiledPreds::I64(c) => eval_int_on_raw_dict(c, raw_buf, num_values, words),
        CompiledPreds::F32(c) => eval_float_on_raw_dict::<f32, _>(
            c,
            raw_buf,
            num_values,
            words,
            goose_vector::OrderedF32,
        ),
        CompiledPreds::F64(c) => eval_float_on_raw_dict::<f64, _>(
            c,
            raw_buf,
            num_values,
            words,
            goose_vector::OrderedF64,
        ),
    }
}

#[inline(always)]
pub fn dict_word_is_set(words: &[u64], dict_len: usize, id: u32) -> bool {
    let idx = id as usize;
    idx < dict_len && ((words[idx >> 6] >> (idx & 63)) & 1) != 0
}

// ============================================================================
// Column capabilities
// ============================================================================

#[inline(always)]
pub(super) fn dict_word_is_set_checked(words: &[u64], id: u32) -> bool {
    let idx = id as usize;
    ((words[idx >> 6] >> (idx & 63)) & 1) != 0
}
