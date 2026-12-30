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

//! Segment-tree range accumulators for non-invertible sliding window frames.

use goose_ir::AggFunc;
use goose_ir::DataType;

use crate::error::ExecError;
use crate::operators::hash_agg::moments::HigherMoments;
use crate::operators::window::AggSpec;
use crate::operators::window::FlatVector;
use crate::operators::window::ScalarValue;
use crate::operators::window::SelectivityVector;
use crate::operators::window::frames::flat_value_as_f64;

/// Iterative bottom-up segment tree for `MIN`/`MAX` over arbitrary types when frame endpoints
/// regress (for example, non-monotonic calendar-month `INTERVAL` `RANGE` frames).
pub(crate) struct ExtremumSegmentTree {
    size: usize,
    nodes: Vec<Option<u32>>,
}

impl ExtremumSegmentTree {
    pub(crate) fn build(
        rows: &[u32],
        valid: impl Fn(usize) -> bool,
        compare: &crate::operators::ordering::Compare<'_>,
    ) -> Self {
        let n = rows.len();
        let size = n.next_power_of_two().max(1);
        let mut nodes = vec![None; size * 2];
        for (i, &r) in rows.iter().enumerate() {
            if valid(r as usize) {
                nodes[size + i] = Some(r);
            }
        }
        for i in (1..size).rev() {
            nodes[i] = Self::combine(nodes[i * 2], nodes[i * 2 + 1], compare);
        }
        Self { size, nodes }
    }

    #[inline]
    fn combine(
        left: Option<u32>,
        right: Option<u32>,
        compare: &crate::operators::ordering::Compare<'_>,
    ) -> Option<u32> {
        match (left, right) {
            (None, r) => r,
            (l, None) => l,
            (Some(a), Some(b)) => {
                // `compare` orders the desired extremum strictly greater (matching `extremum`
                // deque convention where `compare(prev, cur).is_lt()` means `cur` beats `prev`).
                if compare(a as usize, b as usize).is_lt() {
                    Some(b)
                } else {
                    Some(a)
                }
            }
        }
    }

    pub(crate) fn query(
        &self,
        a: usize,
        b: usize,
        compare: &crate::operators::ordering::Compare<'_>,
    ) -> Option<u32> {
        if a >= b {
            return None;
        }
        let mut l = a + self.size;
        let mut r = b + self.size;
        let mut acc_l = None;
        let mut acc_r = None;
        while l < r {
            if (l & 1) == 1 {
                acc_l = Self::combine(acc_l, self.nodes[l], compare);
                l += 1;
            }
            if (r & 1) == 1 {
                r -= 1;
                acc_r = Self::combine(self.nodes[r], acc_r, compare);
            }
            l >>= 1;
            r >>= 1;
        }
        Self::combine(acc_l, acc_r, compare)
    }
}

/// Central sums for a window segment.
#[derive(Clone, Copy, Default)]
pub(crate) struct MomentsNode {
    count: u64,
    mean: f64,
    m2: f64,
    higher: HigherMoments,
}

impl MomentsNode {
    #[inline]
    fn single(x: f64) -> Self {
        Self {
            count: 1,
            mean: if x.is_finite() { x + 0.0 } else { x },
            higher: HigherMoments::default(),
            m2: if x.is_finite() { 0.0 } else { f64::NAN },
        }
    }

    #[inline]
    fn combine(a: Self, b: Self) -> Self {
        if a.count == 0 {
            return b;
        }
        if b.count == 0 {
            return a;
        }
        let delta = b.mean - a.mean;
        let higher = a
            .higher
            .combine(b.higher, (a.count, a.m2), (b.count, b.m2), delta);
        let (mut count, mut mean, mut m2) = (a.count, a.mean, a.m2);
        crate::operators::hash_agg::numeric::variance::merge_variance(
            &mut count, &mut mean, &mut m2, b.count, b.mean, b.m2,
        );
        Self {
            count,
            mean,
            m2,
            higher,
        }
    }
}

/// Associative float-sum node (never subtracts, preserving exact frame values).
#[derive(Clone, Copy, Default)]
struct FloatSumNode {
    count: u64,
    sum: f64,
}

impl FloatSumNode {
    #[inline]
    fn combine(a: Self, b: Self) -> Self {
        if a.count == 0 {
            b
        } else if b.count == 0 {
            a
        } else {
            Self {
                count: a.count + b.count,
                sum: a.sum + b.sum,
            }
        }
    }
}

#[derive(Clone, Copy)]
enum BitOp {
    And,
    Or,
    Xor,
}

#[derive(Clone, Copy, Default)]
struct BitNode {
    present: bool,
    bits: u128,
}

impl BitNode {
    #[inline]
    fn combine(a: Self, b: Self, op: BitOp) -> Self {
        if !a.present {
            return b;
        }
        if !b.present {
            return a;
        }
        let bits = match op {
            BitOp::And => a.bits & b.bits,
            BitOp::Or => a.bits | b.bits,
            BitOp::Xor => a.bits ^ b.bits,
        };
        Self {
            present: true,
            bits,
        }
    }
}

enum SegTreeStorage {
    Bit {
        op: BitOp,
        nodes: Vec<BitNode>,
    },
    /// Tri-state byte: `0 = empty`, `1 = false`, `2 = true`.
    Bool {
        is_and: bool,
        nodes: Vec<u8>,
    },
    Moments {
        nodes: Vec<MomentsNode>,
        scale: i8,
    },
    FloatSum(Vec<FloatSumNode>),
}

/// Columnar iterative segment tree for non-invertible associative/combinable sliding window
/// aggregates (`BIT_AND`, `BIT_OR`, `BIT_XOR`, `BOOL_AND`, `BOOL_OR`, `STDDEV_*`, `VAR_*`,
/// and non-monotonic float `SUM`/`AVG`). Builds in `O(N)` directly from a [`FlatVector`] with
/// zero `get_scalar` boxing and answers arbitrary `[a, b)` frames in `O(log W)`.
pub struct SlidingSegmentTree {
    size: usize,
    storage: SegTreeStorage,
}

impl SlidingSegmentTree {
    pub fn try_new(
        spec: &AggSpec,
        vals: &FlatVector,
        rows: &[u32],
        selected: Option<&SelectivityVector>,
    ) -> Option<Self> {
        let n = rows.len();
        let size = n.next_power_of_two().max(1);
        let nulls = vals.nulls();
        let is_valid = |r: usize| {
            selected.is_none_or(|m| m.is_selected(r)) && nulls.is_none_or(|bm| bm.is_set(r))
        };

        let storage = match spec.func {
            AggFunc::BitAndAgg | AggFunc::BitOrAgg | AggFunc::BitXorAgg => {
                let op = match spec.func {
                    AggFunc::BitAndAgg => BitOp::And,
                    AggFunc::BitOrAgg => BitOp::Or,
                    AggFunc::BitXorAgg => BitOp::Xor,
                    _ => unreachable!(),
                };
                let mut nodes = vec![BitNode::default(); size * 2];
                for (i, &row) in rows.iter().enumerate() {
                    let r = row as usize;
                    if !is_valid(r) {
                        continue;
                    }
                    let bits = match vals {
                        FlatVector::Int8 { values, .. } => values[r] as i128 as u128,
                        FlatVector::Int16 { values, .. } => values[r] as i128 as u128,
                        FlatVector::Int32 { values, .. } => values[r] as i128 as u128,
                        FlatVector::Int64 { values, .. } => values[r] as i128 as u128,
                        FlatVector::UInt8 { values, .. } => u128::from(values[r]),
                        FlatVector::UInt16 { values, .. } => u128::from(values[r]),
                        FlatVector::UInt32 { values, .. } => u128::from(values[r]),
                        FlatVector::UInt64 { values, .. } => u128::from(values[r]),
                        _ => return None,
                    };
                    nodes[size + i] = BitNode {
                        present: true,
                        bits,
                    };
                }
                for i in (1..size).rev() {
                    nodes[i] = BitNode::combine(nodes[i * 2], nodes[i * 2 + 1], op);
                }
                SegTreeStorage::Bit { op, nodes }
            }
            AggFunc::BoolAnd | AggFunc::BoolOr => {
                let FlatVector::Boolean { values, .. } = vals else {
                    return None;
                };
                let is_and = spec.func == AggFunc::BoolAnd;
                let mut nodes = vec![0u8; size * 2];
                for (i, &row) in rows.iter().enumerate() {
                    let r = row as usize;
                    if is_valid(r) {
                        nodes[size + i] = if values.is_set(r) { 2 } else { 1 };
                    }
                }
                for i in (1..size).rev() {
                    nodes[i] = combine_bool_node(nodes[i * 2], nodes[i * 2 + 1], is_and);
                }
                SegTreeStorage::Bool { is_and, nodes }
            }
            AggFunc::StddevPop
            | AggFunc::StddevSamp
            | AggFunc::StddevSampCentered
            | AggFunc::VarPop
            | AggFunc::VarSamp
            | AggFunc::SkewnessPop
            | AggFunc::SkewnessSamp
            | AggFunc::KurtosisPop
            | AggFunc::KurtosisSamp => {
                // Exact `i128` origin-centering preserves full 53-bit significand precision for
                // large `Int64`/`UInt64`/`Decimal128` inputs (e.g. `2^53 + {0, 1, 2}` or
                // `Decimal(38, 0)` around `10^20`). When the partition span exceeds `2^53`,
                // fall back to exact `AggSlot`.
                const EXACT_F64_INT_LIMIT: u128 = 1u128 << 53;
                let mut nodes = vec![MomentsNode::default(); size * 2];
                let scale = match vals {
                    FlatVector::Decimal128 { scale, .. } => *scale,
                    _ => 0,
                };
                match vals {
                    FlatVector::Int64 { values, .. } => {
                        let mut origin: Option<i128> = None;
                        for (i, &row) in rows.iter().enumerate() {
                            let r = row as usize;
                            if !is_valid(r) {
                                continue;
                            }
                            let v = i128::from(values[r]);
                            let base = *origin.get_or_insert(v);
                            let diff = v.checked_sub(base)?;
                            if diff.unsigned_abs() > EXACT_F64_INT_LIMIT {
                                return None;
                            }
                            nodes[size + i] = MomentsNode::single(diff as f64);
                        }
                    }
                    FlatVector::UInt64 { values, .. } => {
                        let mut origin: Option<i128> = None;
                        for (i, &row) in rows.iter().enumerate() {
                            let r = row as usize;
                            if !is_valid(r) {
                                continue;
                            }
                            let v = i128::from(values[r]);
                            let base = *origin.get_or_insert(v);
                            let diff = v.checked_sub(base)?;
                            if diff.unsigned_abs() > EXACT_F64_INT_LIMIT {
                                return None;
                            }
                            nodes[size + i] = MomentsNode::single(diff as f64);
                        }
                    }
                    FlatVector::Decimal128 { values, .. } => {
                        let mut origin: Option<i128> = None;
                        for (i, &row) in rows.iter().enumerate() {
                            let r = row as usize;
                            if !is_valid(r) {
                                continue;
                            }
                            let v = values[r];
                            let base = *origin.get_or_insert(v);
                            let diff = v.checked_sub(base)?;
                            if diff.unsigned_abs() > EXACT_F64_INT_LIMIT {
                                return None;
                            }
                            nodes[size + i] = MomentsNode::single(diff as f64);
                        }
                    }
                    _ => {
                        for (i, &row) in rows.iter().enumerate() {
                            let r = row as usize;
                            if !is_valid(r) {
                                continue;
                            }
                            let x = flat_value_as_f64(vals, r)?;
                            nodes[size + i] = MomentsNode::single(x);
                        }
                    }
                }
                for i in (1..size).rev() {
                    nodes[i] = MomentsNode::combine(nodes[i * 2], nodes[i * 2 + 1]);
                }
                SegTreeStorage::Moments { nodes, scale }
            }
            AggFunc::Sum | AggFunc::Avg if spec.input_type.is_float() => {
                let mut nodes = vec![FloatSumNode::default(); size * 2];
                for (i, &row) in rows.iter().enumerate() {
                    let r = row as usize;
                    if !is_valid(r) {
                        continue;
                    }
                    let x = flat_value_as_f64(vals, r)?;
                    nodes[size + i] = FloatSumNode { count: 1, sum: x };
                }
                for i in (1..size).rev() {
                    nodes[i] = FloatSumNode::combine(nodes[i * 2], nodes[i * 2 + 1]);
                }
                SegTreeStorage::FloatSum(nodes)
            }
            _ => return None,
        };
        Some(Self { size, storage })
    }

    pub fn query_scalar(
        &self,
        a: usize,
        b: usize,
        spec: &AggSpec,
    ) -> exn::Result<ScalarValue, ExecError> {
        if a >= b {
            return Ok(ScalarValue::Null(spec.output_type.clone()));
        }
        let mut l = a + self.size;
        let mut r = b + self.size;
        match &self.storage {
            SegTreeStorage::Bit { op, nodes } => {
                let mut acc_l = BitNode::default();
                let mut acc_r = BitNode::default();
                while l < r {
                    if (l & 1) == 1 {
                        acc_l = BitNode::combine(acc_l, nodes[l], *op);
                        l += 1;
                    }
                    if (r & 1) == 1 {
                        r -= 1;
                        acc_r = BitNode::combine(nodes[r], acc_r, *op);
                    }
                    l >>= 1;
                    r >>= 1;
                }
                let res = BitNode::combine(acc_l, acc_r, *op);
                if !res.present {
                    return Ok(ScalarValue::Null(spec.output_type.clone()));
                }
                Ok(match spec.output_type {
                    DataType::Int8 => ScalarValue::Int8(res.bits as i8),
                    DataType::Int16 => ScalarValue::Int16(res.bits as i16),
                    DataType::Int32 => ScalarValue::Int32(res.bits as i32),
                    DataType::Int64 => ScalarValue::Int64(res.bits as i64),
                    DataType::UInt8 => ScalarValue::UInt8(res.bits as u8),
                    DataType::UInt16 => ScalarValue::UInt16(res.bits as u16),
                    DataType::UInt32 => ScalarValue::UInt32(res.bits as u32),
                    DataType::UInt64 => ScalarValue::UInt64(res.bits as u64),
                    _ => {
                        exn::bail!(ExecError::type_mismatch(
                            "Unsupported bitwise window output type"
                        ))
                    }
                })
            }
            SegTreeStorage::Bool { is_and, nodes } => {
                let mut acc_l = 0u8;
                let mut acc_r = 0u8;
                while l < r {
                    if (l & 1) == 1 {
                        acc_l = combine_bool_node(acc_l, nodes[l], *is_and);
                        l += 1;
                    }
                    if (r & 1) == 1 {
                        r -= 1;
                        acc_r = combine_bool_node(nodes[r], acc_r, *is_and);
                    }
                    l >>= 1;
                    r >>= 1;
                }
                let res = combine_bool_node(acc_l, acc_r, *is_and);
                Ok(match res {
                    0 => ScalarValue::Null(DataType::Boolean),
                    1 => ScalarValue::Boolean(false),
                    _ => ScalarValue::Boolean(true),
                })
            }
            SegTreeStorage::Moments { nodes, scale } => {
                let mut acc_l = MomentsNode::default();
                let mut acc_r = MomentsNode::default();
                while l < r {
                    if (l & 1) == 1 {
                        acc_l = MomentsNode::combine(acc_l, nodes[l]);
                        l += 1;
                    }
                    if (r & 1) == 1 {
                        r -= 1;
                        acc_r = MomentsNode::combine(nodes[r], acc_r);
                    }
                    l >>= 1;
                    r >>= 1;
                }
                let res = MomentsNode::combine(acc_l, acc_r);
                let factor = if *scale == 0 {
                    1.0
                } else {
                    10f64.powi(i32::from(*scale))
                };
                let out = match spec.func {
                    f if f.uses_higher_moments() => res.higher.finish(f, res.count, res.m2),
                    AggFunc::VarPop => (res.count >= 1).then(|| {
                        crate::operators::hash_agg::numeric::nonnegative_variance(
                            res.m2 / res.count as f64,
                        ) / (factor * factor)
                    }),
                    AggFunc::VarSamp => (res.count >= 2).then(|| {
                        crate::operators::hash_agg::numeric::nonnegative_variance(
                            res.m2 / (res.count - 1) as f64,
                        ) / (factor * factor)
                    }),
                    AggFunc::StddevPop => (res.count >= 1).then(|| {
                        crate::operators::hash_agg::numeric::nonnegative_variance(
                            res.m2 / res.count as f64,
                        )
                        .sqrt()
                            / factor
                    }),
                    AggFunc::StddevSamp | AggFunc::StddevSampCentered => {
                        (res.count >= 2).then(|| {
                            crate::operators::hash_agg::numeric::nonnegative_variance(
                                res.m2 / (res.count - 1) as f64,
                            )
                            .sqrt()
                                / factor
                        })
                    }
                    _ => None,
                };
                Ok(out.map_or(ScalarValue::Null(DataType::Float64), ScalarValue::Float64))
            }
            SegTreeStorage::FloatSum(nodes) => {
                let mut acc_l = FloatSumNode::default();
                let mut acc_r = FloatSumNode::default();
                while l < r {
                    if (l & 1) == 1 {
                        acc_l = FloatSumNode::combine(acc_l, nodes[l]);
                        l += 1;
                    }
                    if (r & 1) == 1 {
                        r -= 1;
                        acc_r = FloatSumNode::combine(nodes[r], acc_r);
                    }
                    l >>= 1;
                    r >>= 1;
                }
                let res = FloatSumNode::combine(acc_l, acc_r);
                if res.count == 0 {
                    return Ok(ScalarValue::Null(spec.output_type.clone()));
                }
                let val = if spec.func == AggFunc::Avg {
                    res.sum / res.count as f64
                } else {
                    res.sum
                };
                Ok(ScalarValue::Float64(val))
            }
        }
    }
}

#[inline]
fn combine_bool_node(a: u8, b: u8, is_and: bool) -> u8 {
    if a == 0 {
        return b;
    }
    if b == 0 {
        return a;
    }
    if is_and { a.min(b) } else { a.max(b) }
}
