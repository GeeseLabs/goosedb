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

pub mod variance;
pub(crate) mod wide_decimal;

use std::ops::Range;

use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_vector::AlignedBuffer;
use goose_vector::Bitmap;
use goose_vector::Decimal128;
use goose_vector::Decimal128Type;
use goose_vector::FlatVector;
use goose_vector::Int64Type;
use goose_vector::MutableBitmap;
use goose_vector::Vector;
use goose_vector::VectorView;

use self::variance::CenteredVariance;
use self::variance::add_centered_i64;
use self::variance::add_centered_narrow;
pub use self::variance::add_variance;
use self::variance::merge_centered_i64;
pub use self::variance::merge_variance;
pub use self::variance::nonnegative_variance;
pub(crate) use self::variance::weighted_product;
use self::wide_decimal::DecimalGroupCounts;
use self::wide_decimal::SMALL_DECIMAL_GROUPS;
use self::wide_decimal::SUM_OVERFLOW;
use self::wide_decimal::SUM_VALID;
pub use self::wide_decimal::WideDecimal;
use self::wide_decimal::add_extreme;
use self::wide_decimal::add_sum;
use self::wide_decimal::narrow_magnitude_bound;
use self::wide_decimal::stage_decimal_pair;
use self::wide_decimal::update_small_decimal_groups;
use crate::error::ExecError;
use crate::operators::hash_agg::AggSpec;
use crate::operators::hash_agg::DecimalAverage;
use crate::operators::hash_agg::HashAggMode;
use crate::operators::hash_agg::signed_sum_from_parts;
use crate::operators::hash_agg::slot::emit::emit_count_col;
use crate::operators::hash_agg::slot::emit::emit_int_avg_partial;

pub enum NumericAcc {
    DecimalSum {
        sums: Vec<i128>,
        flags: Vec<u8>,
    },
    DecimalLimbs {
        sum: bool,
        totals: Vec<WideDecimal>,
        counts: Vec<u64>,
        scale: i8,
    },
    DecimalExtremum {
        values: Vec<i128>,
        valid: Vec<u8>,
        min: bool,
    },

    /// Exact integer AVG accumulator for Int8..Int64 and UInt8..UInt32.
    /// Up to `u64::MAX` values sum in `i128` without overflow.
    IntAvg {
        sums: Vec<i128>,
        counts: Vec<u64>,
    },
    Stddev {
        counts: Vec<u64>,
        means: Vec<f64>,
        m2s: Vec<f64>,
    },
    /// Columnar centered online variance for integer `STDDEV_SAMP` (`Int8..Int64`,
    /// `UInt8..UInt32`). Preserves exact per-group origin centering without per-group
    /// `Box<ExtendedAgg>` heap allocations or 2D covariance work.
    StddevCenteredInt {
        counts: Vec<u64>,
        origins: Vec<i64>,
        means: Vec<f64>,
        m2s: Vec<f64>,
    },
}

#[inline]
fn vec_bytes<T>(v: &Vec<T>) -> usize {
    v.capacity().saturating_mul(std::mem::size_of::<T>())
}

macro_rules! for_each_vec_field {
    ($acc:expr, |$v:ident| $body:expr) => {
        match $acc {
            Self::DecimalSum { sums, flags } => {
                let $v = sums;
                $body;
                let $v = flags;
                $body;
            }
            Self::DecimalLimbs { totals, counts, .. } => {
                let $v = totals;
                $body;
                let $v = counts;
                $body;
            }
            Self::IntAvg { sums, counts } => {
                let $v = sums;
                $body;
                let $v = counts;
                $body;
            }
            Self::Stddev { counts, means, m2s } => {
                let $v = counts;
                $body;
                let $v = means;
                $body;
                let $v = m2s;
                $body;
            }
            Self::StddevCenteredInt {
                counts,
                origins,
                means,
                m2s,
            } => {
                let $v = counts;
                $body;
                let $v = origins;
                $body;
                let $v = means;
                $body;
                let $v = m2s;
                $body;
            }
            Self::DecimalExtremum { values, valid, .. } => {
                let $v = values;
                $body;
                let $v = valid;
                $body;
            }
        }
    };
}

#[inline]
fn decimal_scalar_coeff(value: &ScalarValue) -> Option<i128> {
    match value {
        ScalarValue::Decimal128(v, ..) => Some(*v),
        // A 64-bit physical decimal carries its scale in the schema.
        ScalarValue::Int64(v) => Some(i128::from(*v)),
        _ => None,
    }
}

pub(super) enum PartialCol<'a, T> {
    Flat {
        values: &'a [T],
        nulls: Option<&'a Bitmap>,
    },
    Const(Option<T>),
}

impl<T: Copy> PartialCol<'_, T> {
    #[inline]
    pub(super) fn get(&self, r: usize) -> Option<T> {
        match self {
            Self::Flat { values, nulls } => nulls.is_none_or(|b| b.is_set(r)).then(|| values[r]),
            Self::Const(v) => *v,
        }
    }
}

pub(super) type Int64Col<'a> = PartialCol<'a, i64>;

macro_rules! decode_partial_col {
    ($kind:ident, $ty:ty) => {
        impl<'a> PartialCol<'a, $ty> {
            pub(super) fn decode(
                column: Option<&'a Vector>,
                invalid: &'static str,
                missing: &'static str,
            ) -> exn::Result<Self, ExecError> {
                match column {
                    Some(Vector::Flat(FlatVector::$kind { values, nulls })) => Ok(Self::Flat {
                        values: values.as_slice(),
                        nulls: nulls.as_ref(),
                    }),
                    Some(Vector::Constant(c)) => match c.value() {
                        ScalarValue::$kind(v) => Ok(Self::Const(Some(*v))),
                        ScalarValue::Null(DataType::$kind) => Ok(Self::Const(None)),
                        _ => Err(exn::Exn::new(ExecError::invalid_sql(invalid))),
                    },
                    Some(Vector::Flat(_)) => Err(exn::Exn::new(ExecError::invalid_sql(invalid))),
                    _ => Err(exn::Exn::new(ExecError::internal(missing))),
                }
            }
        }
    };
}

decode_partial_col!(Int64, i64);
decode_partial_col!(Float64, f64);

#[inline]
pub(super) fn non_negative_count(n: i64) -> Result<u64, ExecError> {
    u64::try_from(n).map_err(|_| ExecError::internal("Negative partial aggregate count"))
}

/// Validate a selected partial before changing either half of its AVG state.
pub(super) fn merge_avg<T: Copy, V>(
    rows: impl Iterator<Item = (usize, usize)>,
    sums: &mut [T],
    counts: &mut [u64],
    partial: impl Fn(usize) -> Option<(V, i64)>,
    add: impl Fn(T, V) -> Option<T>,
) -> exn::Result<(), ExecError> {
    for (group, row) in rows {
        let Some((sum, count)) = partial(row) else {
            continue;
        };
        let count = counts[group]
            .checked_add(non_negative_count(count)?)
            .ok_or_else(|| ExecError::overflow("AVG partial count exceeds 64 bits"))?;
        sums[group] = add(sums[group], sum)
            .ok_or_else(|| ExecError::overflow("Integer AVG partial sum exceeds 128 bits"))?;
        counts[group] = count;
    }
    Ok(())
}

pub(super) fn merge_int_avg<T: Copy>(
    cols: &[Vector],
    rows: impl Iterator<Item = (usize, usize)>,
    sums: &mut [T],
    counts: &mut [u64],
    add: impl Fn(T, i128) -> Option<T>,
) -> exn::Result<usize, ExecError> {
    let col = |index: usize| {
        Int64Col::decode(
            cols.get(index),
            "Invalid integer AVG partial state",
            "Missing numeric partial state",
        )
    };
    let (lo, hi, count) = (col(0)?, col(1)?, col(2)?);
    merge_avg(
        rows,
        sums,
        counts,
        |r| Some((signed_sum_from_parts(lo.get(r)?, hi.get(r)?), count.get(r)?)),
        add,
    )?;
    Ok(3)
}

fn decimal_column(cols: &[Vector], index: usize) -> exn::Result<&Vector, ExecError> {
    match cols.get(index) {
        Some(Vector::Constant(c)) if matches!(c.value(), ScalarValue::Null(DataType::Null)) => {
            exn::bail!(ExecError::invalid_sql("Invalid decimal partial state"))
        }
        Some(column @ (Vector::Flat(_) | Vector::Constant(_))) => Ok(column),
        _ => exn::bail!(ExecError::internal("Missing numeric partial state")),
    }
}

/// A single decimal state can carry physical i64 coefficients or full-width decimals.
pub(crate) fn visit_decimal_coefficients(
    cols: &[Vector],
    rows: impl Iterator<Item = (usize, usize)>,
    mut visit: impl FnMut(usize, i128),
) -> exn::Result<usize, ExecError> {
    let column = decimal_column(cols, 0)?;
    if let Some(values) = column.view::<Decimal128Type>() {
        for (group, row) in rows {
            if let Some(Decimal128(value)) = values.get(row) {
                visit(group, value);
            }
        }
    } else if let Some(values) = column.view::<Int64Type>() {
        for (group, row) in rows {
            if let Some(value) = values.get(row) {
                visit(group, i128::from(value.0));
            }
        }
    } else {
        exn::bail!(ExecError::invalid_sql("Invalid decimal partial state"));
    }
    Ok(1)
}

/// SUM puts the count first and AVG puts it last. Validate counts only for
/// selected rows with both limbs present, including constant columns.
pub(crate) fn visit_decimal_limbs(
    cols: &[Vector],
    rows: impl Iterator<Item = (usize, usize)>,
    sum: bool,
    mut visit: impl FnMut(usize, WideDecimal, u64) -> Result<(), ExecError>,
) -> exn::Result<usize, ExecError> {
    let (l, h, c) = if sum { (1, 2, 0) } else { (0, 1, 2) };
    let invalid = || ExecError::invalid_sql("Invalid decimal partial state");
    let low = decimal_column(cols, l)?
        .view::<Decimal128Type>()
        .ok_or_else(invalid)?;
    let high = decimal_column(cols, h)?
        .view::<Decimal128Type>()
        .ok_or_else(invalid)?;
    let count = Int64Col::decode(
        cols.get(c),
        "Invalid decimal partial state",
        "Missing numeric partial state",
    )?;
    match (low, high, count) {
        (VectorView::Const { value: None, .. }, _, _)
        | (_, VectorView::Const { value: None, .. }, _)
        | (_, _, Int64Col::Const(None)) => {}
        (
            VectorView::Flat(low),
            VectorView::Const {
                value: Some(Decimal128(0)),
                ..
            },
            count,
        ) => {
            let mut add = |group, row: usize, count| {
                let mut value = WideDecimal::default();
                value.add(low.values[row]);
                visit(group, value, count)
            };
            let selected = rows.filter(|&(_, row)| low.nulls.is_none_or(|valid| valid.is_set(row)));
            if let Int64Col::Const(Some(n)) = count {
                let mut selected = selected.peekable();
                if selected.peek().is_some() {
                    let count = non_negative_count(n)?;
                    for (group, row) in selected {
                        add(group, row, count)?;
                    }
                }
            } else {
                for (group, row) in selected {
                    if let Some(n) = count.get(row) {
                        add(group, row, non_negative_count(n)?)?;
                    }
                }
            }
        }
        (low, high, count) => {
            for (group, row) in rows {
                if let (Some(Decimal128(lo)), Some(Decimal128(hi)), Some(n)) =
                    (low.get(row), high.get(row), count.get(row))
                {
                    let count = non_negative_count(n)?;
                    visit(group, WideDecimal::from_parts(lo, hi), count)?;
                }
            }
        }
    }
    Ok(3)
}

pub(crate) fn merge_decimal_limbs(
    cols: &[Vector],
    rows: impl Iterator<Item = (usize, usize)>,
    sum: bool,
    counts: &mut [u64],
    mut add: impl FnMut(usize, WideDecimal),
) -> exn::Result<usize, ExecError> {
    visit_decimal_limbs(cols, rows, sum, |group, value, count| {
        counts[group] = counts[group]
            .checked_add(count)
            .ok_or_else(|| ExecError::overflow("Decimal partial count exceeds 64 bits"))?;
        add(group, value);
        Ok(())
    })
}

#[inline]
fn update_decimal_sum<T: Copy>(
    sums: &mut [i128],
    flags: &mut [u8],
    values: &[T],
    rows: impl Iterator<Item = (usize, usize)>,
    to_i128: fn(T) -> i128,
) {
    let mut rows = rows.peekable();
    while let Some((group, row)) = rows.next() {
        // Keep a contiguous run in registers. Accumulate in input order
        // so a wrapped prefix is visible even after later cancellation.
        let mut total = sums[group];
        let mut state = flags[group];
        add_sum(&mut total, &mut state, to_i128(values[row]));
        while let Some((_, row)) = rows.next_if(|&(next, _)| next == group) {
            add_sum(&mut total, &mut state, to_i128(values[row]));
        }
        sums[group] = total;
        flags[group] = state;
    }
}

#[inline]
fn update_decimal_limbs<T: Copy>(
    totals: &mut [WideDecimal],
    counts: &mut [u64],
    values: &[T],
    hint: (usize, Option<usize>),
    rows: impl Iterator<Item = (usize, usize)>,
    magnitude_bound: fn(&[T]) -> u128,
    to_i128: fn(T) -> i128,
) {
    let (input_rows, max_rows) = hint;
    if totals.len() <= SMALL_DECIMAL_GROUPS && input_rows >= 512 {
        // A selected row may repeat. Bound the full batch contribution
        // using physical coefficients, regardless of declared precision.
        let bound = max_rows.map_or(u128::MAX, |n| {
            magnitude_bound(values).saturating_mul(n as u128)
        });
        if bound <= i64::MAX as u128 {
            update_small_decimal_groups(
                totals,
                counts,
                values,
                rows,
                |s: &mut i64, v| *s += to_i128(v) as i64,
                |dest, v| dest.add(i128::from(v)),
            );
        } else if bound <= i128::MAX as u128 {
            update_small_decimal_groups(
                totals,
                counts,
                values,
                rows,
                |s: &mut i128, v| *s += to_i128(v),
                WideDecimal::add,
            );
        } else {
            update_small_decimal_groups(
                totals,
                counts,
                values,
                rows,
                |s: &mut WideDecimal, v| s.add(to_i128(v)),
                WideDecimal::merge,
            );
        }
        return;
    }
    for (g, r) in rows {
        totals[g].add(to_i128(values[r]));
        counts[g] += 1;
    }
}

impl NumericAcc {
    pub fn approx_memory_bytes(&self) -> usize {
        let mut bytes = 0usize;
        for_each_vec_field!(self, |v| bytes = bytes.saturating_add(vec_bytes(v)));
        bytes
    }
}

impl NumericAcc {
    pub fn new(spec: &AggSpec) -> Option<Self> {
        Some(match (&spec.func, &spec.input_type) {
            (AggFunc::Sum, DataType::Decimal(..)) if !spec.wide_decimal_sum => Self::DecimalSum {
                sums: vec![],
                flags: vec![],
            },
            (AggFunc::Sum | AggFunc::Avg, DataType::Decimal(_, scale)) => Self::DecimalLimbs {
                sum: spec.func == AggFunc::Sum,
                totals: vec![],
                counts: vec![],
                scale: *scale,
            },
            (AggFunc::Avg, _) if spec.has_int_avg_state() => Self::IntAvg {
                sums: vec![],
                counts: vec![],
            },
            (AggFunc::Min | AggFunc::Max, DataType::Decimal(..)) => Self::DecimalExtremum {
                values: vec![],
                valid: vec![],
                min: spec.func == AggFunc::Min,
            },
            (AggFunc::StddevSamp, dt) if dt.is_numeric() => Self::Stddev {
                counts: vec![],
                means: vec![],
                m2s: vec![],
            },
            (AggFunc::StddevSampCentered, _) if spec.has_int_centered_stddev_state() => {
                Self::StddevCenteredInt {
                    counts: vec![],
                    origins: vec![],
                    means: vec![],
                    m2s: vec![],
                }
            }
            _ => return None,
        })
    }

    pub fn push(&mut self) {
        for_each_vec_field!(self, |v| v.push(Default::default()));
    }

    pub(crate) fn reserve(&mut self, extra: usize) {
        for_each_vec_field!(self, |v| v.reserve(extra));
    }

    pub fn merge(&mut self, d: usize, other: &Self, s: usize) {
        match (self, other) {
            (Self::DecimalSum { sums, flags }, Self::DecimalSum { sums: b, flags: bv }) => {
                if bv[s] != 0 {
                    add_sum(&mut sums[d], &mut flags[d], b[s]);
                    flags[d] |= bv[s];
                }
            }
            (
                Self::DecimalLimbs { totals, counts, .. },
                Self::DecimalLimbs {
                    totals: b,
                    counts: c,
                    ..
                },
            ) => {
                totals[d].merge(b[s]);
                counts[d] += c[s];
            }
            (Self::IntAvg { sums, counts }, Self::IntAvg { sums: b, counts: c }) => {
                sums[d] = sums[d].wrapping_add(b[s]);
                counts[d] += c[s];
            }
            (
                Self::Stddev { counts, means, m2s },
                Self::Stddev {
                    counts: n,
                    means: m,
                    m2s: b,
                },
            ) => {
                merge_variance(&mut counts[d], &mut means[d], &mut m2s[d], n[s], m[s], b[s]);
            }
            (
                Self::StddevCenteredInt {
                    counts,
                    origins,
                    means,
                    m2s,
                },
                Self::StddevCenteredInt {
                    counts: n,
                    origins: o,
                    means: m,
                    m2s: b,
                },
            ) => {
                merge_centered_i64(
                    &mut counts[d],
                    &mut origins[d],
                    &mut means[d],
                    &mut m2s[d],
                    CenteredVariance {
                        n: n[s],
                        origin: o[s],
                        mean: m[s],
                        m2: b[s],
                    },
                );
            }
            (
                Self::DecimalExtremum { values, valid, min },
                Self::DecimalExtremum {
                    values: b,
                    valid: bv,
                    ..
                },
            ) => {
                if bv[s] != 0 {
                    add_extreme(&mut values[d], &mut valid[d], *min, b[s]);
                }
            }
            _ => unreachable!("aggregate layout must match"),
        }
    }

    pub fn add_scalar(&mut self, gid: usize, value: &ScalarValue) {
        match self {
            Self::DecimalSum { sums, flags } => {
                if let Some(v) = decimal_scalar_coeff(value) {
                    add_sum(&mut sums[gid], &mut flags[gid], v);
                }
            }
            Self::DecimalLimbs { totals, counts, .. } => {
                if let Some(v) = decimal_scalar_coeff(value) {
                    totals[gid].add(v);
                    counts[gid] += 1;
                }
            }
            Self::IntAvg { sums, counts } => {
                if let Some(x) = value.as_integer() {
                    sums[gid] = sums[gid].wrapping_add(x);
                    counts[gid] += 1;
                }
            }
            Self::DecimalExtremum { values, valid, min } => {
                if let Some(v) = decimal_scalar_coeff(value) {
                    add_extreme(&mut values[gid], &mut valid[gid], *min, v);
                }
            }
            Self::Stddev { counts, means, m2s } => {
                if let Ok(ScalarValue::Float64(x)) = value.cast_to(&DataType::Float64) {
                    add_variance(&mut counts[gid], &mut means[gid], &mut m2s[gid], x);
                }
            }
            Self::StddevCenteredInt {
                counts,
                origins,
                means,
                m2s,
            } => {
                if let Some(x) = value.as_integer().and_then(|n| i64::try_from(n).ok()) {
                    add_centered_i64(
                        &mut counts[gid],
                        &mut origins[gid],
                        &mut means[gid],
                        &mut m2s[gid],
                        x,
                    );
                }
            }
        }
    }

    /// Fold an unfiltered input into registers, updating the single group once per batch.
    pub fn update_dense_decimal(&mut self, flat: &FlatVector, len: usize) -> bool {
        if let Self::IntAvg { sums, counts } = self {
            if flat.nulls().is_some() {
                return false;
            }
            goose_vector::macroweave::splice!(Kind in [Int8, Int16, Int32, Int64, UInt8, UInt16, UInt32] {
                match flat {
                    #(FlatVector::Kind { values, .. } => {
                        let mut total = sums[0];
                        for &value in &values[..len] {
                            total = total.wrapping_add(i128::from(value));
                        }
                        sums[0] = total;
                        counts[0] += len as u64;
                        return true;
                    })*
                    _ => return false,
                }
            });
        }
        if let FlatVector::Int64 {
            values,
            nulls: None,
        } = flat
        {
            return self.update_dense_narrow_decimal(&values[..len]);
        }
        let FlatVector::Decimal128 {
            values,
            nulls: None,
            ..
        } = flat
        else {
            return false;
        };
        let input = &values[..len];
        match self {
            Self::DecimalSum { sums, flags } => {
                let mut total = sums[0];
                let mut state = flags[0];
                for &value in input {
                    add_sum(&mut total, &mut state, value);
                }
                sums[0] = total;
                flags[0] = state;
            }
            Self::DecimalLimbs { totals, counts, .. } => {
                if let Some(partial) = input.iter().try_fold(0i128, |sum, &v| sum.checked_add(v)) {
                    totals[0].add(partial);
                } else {
                    let mut total = totals[0];
                    for &value in input {
                        total.add(value);
                    }
                    totals[0] = total;
                }
                counts[0] += input.len() as u64;
            }
            _ => return false,
        }
        true
    }

    /// Fold 64-bit decimal coefficients into the single group. Fewer than 2^64
    /// such values always sum exactly in `i128`.
    fn update_dense_narrow_decimal(&mut self, input: &[i64]) -> bool {
        let partial = || input.iter().map(|&v| i128::from(v)).sum::<i128>();
        match self {
            Self::DecimalSum { sums, flags } => {
                // Every prefix stays within `n * 2^63` of the prior sum. When that
                // cannot wrap, adding the exact batch total records the same state.
                let swing = (input.len() as u128) << 63;
                if sums[0].unsigned_abs().saturating_add(swing) <= i128::MAX as u128 {
                    sums[0] += partial();
                    if !input.is_empty() {
                        flags[0] |= SUM_VALID;
                    }
                } else {
                    let mut total = sums[0];
                    let mut state = flags[0];
                    for &value in input {
                        add_sum(&mut total, &mut state, i128::from(value));
                    }
                    sums[0] = total;
                    flags[0] = state;
                }
            }
            Self::DecimalLimbs { totals, counts, .. } => {
                totals[0].add(partial());
                counts[0] += input.len() as u64;
            }
            _ => return false,
        }
        true
    }

    pub(crate) fn can_commit_small_deltas(
        &self,
        num_groups: usize,
        deltas: &[i128; SMALL_DECIMAL_GROUPS],
        counts: &[u64; SMALL_DECIMAL_GROUPS],
        max_swing: u128,
    ) -> bool {
        match self {
            Self::DecimalLimbs { totals, .. } => totals.len() >= num_groups,
            Self::DecimalSum { sums, flags } => {
                sums.len() >= num_groups
                    && (0..num_groups).all(|g| {
                        counts[g] == 0
                            || ((flags[g] & SUM_OVERFLOW) == 0
                                && sums[g].unsigned_abs().saturating_add(max_swing)
                                    < i128::MAX as u128
                                && sums[g].checked_add(deltas[g]).is_some())
                    })
            }
            _ => false,
        }
    }

    pub(crate) fn commit_small_deltas(
        &mut self,
        num_groups: usize,
        deltas: &[i128; SMALL_DECIMAL_GROUPS],
        counts: &[u64; SMALL_DECIMAL_GROUPS],
    ) {
        match self {
            Self::DecimalSum { sums, flags } => {
                for g in 0..num_groups {
                    if counts[g] != 0 {
                        sums[g] += deltas[g];
                        flags[g] |= SUM_VALID;
                    }
                }
            }
            Self::DecimalLimbs {
                totals,
                counts: dst_counts,
                ..
            } => {
                for g in 0..num_groups {
                    if counts[g] != 0 {
                        totals[g].add(deltas[g]);
                        dst_counts[g] += counts[g];
                    }
                }
            }
            _ => unreachable!("validated by can_commit_small_deltas"),
        }
    }

    /// A narrow SUM and a wide AVG of the same selected values can share a single
    /// grouped pass. The change in SUM is exactly the contribution to AVG unless
    /// a prefix wraps. In that case both original accumulators are still untouched.
    pub fn update_decimal_pair(
        &mut self,
        avg: &mut Self,
        flat: &FlatVector,
        gids: &[u32],
        rows: &[usize],
    ) -> Option<DecimalGroupCounts> {
        let (
            Self::DecimalSum { sums, flags, .. },
            Self::DecimalLimbs {
                sum: false,
                totals,
                counts,
                ..
            },
        ) = (self, avg)
        else {
            return None;
        };
        if sums.len() > SMALL_DECIMAL_GROUPS {
            return None;
        }
        let mut next = [0i128; SMALL_DECIMAL_GROUPS];
        next[..sums.len()].copy_from_slice(sums);
        let mut seen = [0u64; SMALL_DECIMAL_GROUPS];
        let wrapped = match flat {
            FlatVector::Decimal128 { values, nulls, .. } => {
                stage_decimal_pair(&mut next, &mut seen, gids, rows, nulls.as_ref(), |row| {
                    values[row]
                })
            }
            FlatVector::Int64 { values, nulls } => {
                stage_decimal_pair(&mut next, &mut seen, gids, rows, nulls.as_ref(), |row| {
                    i128::from(values[row])
                })
            }
            _ => return None,
        };
        if wrapped {
            return None;
        }
        for (g, sum) in sums.iter_mut().enumerate() {
            totals[g].sub(*sum);
            totals[g].add(next[g]);
            *sum = next[g];
            counts[g] += seen[g];
            flags[g] |= u8::from(seen[g] != 0);
        }
        Some(seen)
    }

    pub fn update(&mut self, flat: &FlatVector, rows: impl Iterator<Item = (usize, usize)>) {
        let (input_rows, max_rows) = rows.size_hint();
        match flat.nulls() {
            Some(valid) => self.update_valid(
                flat,
                input_rows,
                max_rows,
                rows.filter(|&(_, row)| valid.is_set(row)),
            ),
            None => self.update_valid(flat, input_rows, max_rows, rows),
        }
    }

    fn update_valid(
        &mut self,
        flat: &FlatVector,
        input_rows: usize,
        max_rows: Option<usize>,
        rows: impl Iterator<Item = (usize, usize)>,
    ) {
        match (self, flat) {
            (Self::DecimalSum { sums, flags }, FlatVector::Decimal128 { values, .. }) => {
                update_decimal_sum(sums, flags, values.as_slice(), rows, |v| v);
            }
            (Self::DecimalSum { sums, flags }, FlatVector::Int64 { values, .. }) => {
                update_decimal_sum(sums, flags, values.as_slice(), rows, i128::from);
            }
            (Self::DecimalLimbs { totals, counts, .. }, FlatVector::Int64 { values, .. }) => {
                update_decimal_limbs(
                    totals,
                    counts,
                    values.as_slice(),
                    (input_rows, max_rows),
                    rows,
                    narrow_magnitude_bound,
                    i128::from,
                );
            }
            (Self::DecimalLimbs { totals, counts, .. }, FlatVector::Decimal128 { values, .. }) => {
                update_decimal_limbs(
                    totals,
                    counts,
                    values.as_slice(),
                    (input_rows, max_rows),
                    rows,
                    goose_function::kernels::decimal_magnitude_bound,
                    |v| v,
                );
            }
            (Self::IntAvg { sums, counts }, input) => {
                goose_vector::macroweave::splice!(Kind in [Int8, Int16, Int32, Int64, UInt8, UInt16, UInt32] {
                    match input {
                        #(FlatVector::Kind { values, .. } => {
                            for (g, r) in rows {
                                sums[g] = sums[g].wrapping_add(i128::from(values[r]));
                                counts[g] += 1;
                            }
                        })*
                        _ => unreachable!("integer AVG argument"),
                    }
                });
            }
            (
                Self::DecimalExtremum { values, valid, min },
                FlatVector::Decimal128 { values: input, .. },
            ) => {
                for (g, r) in rows {
                    add_extreme(&mut values[g], &mut valid[g], *min, input[r]);
                }
            }
            (
                Self::DecimalExtremum { values, valid, min },
                FlatVector::Int64 { values: input, .. },
            ) => {
                for (g, r) in rows {
                    add_extreme(&mut values[g], &mut valid[g], *min, i128::from(input[r]));
                }
            }
            (Self::Stddev { counts, means, m2s }, input) => {
                let mut visit =
                    |g: usize, x| add_variance(&mut counts[g], &mut means[g], &mut m2s[g], x);
                match input {
                    FlatVector::Float32 { values, .. } => {
                        rows.for_each(|(g, r)| visit(g, f64::from(values[r])))
                    }
                    FlatVector::Float64 { values, .. } => {
                        rows.for_each(|(g, r)| visit(g, values[r]))
                    }
                    FlatVector::Decimal128 { values, scale, .. } => {
                        rows.for_each(|(g, r)| {
                            visit(g, goose_ir::decimal::to_f64(values[r], *scale))
                        });
                    }
                    other => goose_vector::for_each_int_flat!(
                        other,
                        |values, _| rows.for_each(|(g, r)| visit(g, values[r] as f64)),
                        unreachable!("numeric aggregate argument"),
                    ),
                }
            }
            (
                Self::StddevCenteredInt {
                    counts,
                    origins,
                    means,
                    m2s,
                },
                input,
            ) => {
                goose_vector::macroweave::splice!(Kind in [Int8, Int16, Int32, UInt8, UInt16, UInt32] {
                    match input {
                        #(FlatVector::Kind { values, .. } => {
                            for (g, r) in rows {
                                add_centered_narrow(
                                    &mut counts[g],
                                    &mut origins[g],
                                    &mut means[g],
                                    &mut m2s[g],
                                    i64::from(values[r]),
                                );
                            }
                        })*
                        FlatVector::Int64 { values, .. } => {
                            for (g, r) in rows {
                                add_centered_i64(
                                    &mut counts[g],
                                    &mut origins[g],
                                    &mut means[g],
                                    &mut m2s[g],
                                    values[r],
                                );
                            }
                        }
                        _ => unreachable!("centered integer STDDEV_SAMP argument"),
                    }
                });
            }
            _ => unreachable!("decimal aggregate argument"),
        }
    }

    pub fn merge_partials(
        &mut self,
        cols: &[Vector],
        rows: impl Iterator<Item = (usize, usize)>,
    ) -> exn::Result<usize, ExecError> {
        enum FlatOrOwned<'a> {
            Borrowed(&'a FlatVector),
            Owned(FlatVector),
        }
        impl<'a> FlatOrOwned<'a> {
            fn as_flat(&self) -> &FlatVector {
                match self {
                    Self::Borrowed(f) => f,
                    Self::Owned(f) => f,
                }
            }
        }
        let flat = |i: usize| -> Result<FlatOrOwned<'_>, ExecError> {
            match cols.get(i) {
                Some(Vector::Flat(f)) => Ok(FlatOrOwned::Borrowed(f)),
                Some(Vector::Constant(c)) => {
                    Ok(FlatOrOwned::Owned(Vector::Constant(c.clone()).to_flat()))
                }
                _ => Err(ExecError::internal("Missing numeric partial state")),
            }
        };
        match self {
            Self::DecimalSum { sums, flags } => {
                visit_decimal_coefficients(cols, rows, |group, value| {
                    add_sum(&mut sums[group], &mut flags[group], value)
                })
            }
            Self::DecimalExtremum { values, valid, min } => {
                visit_decimal_coefficients(cols, rows, |group, value| {
                    add_extreme(&mut values[group], &mut valid[group], *min, value)
                })
            }
            Self::DecimalLimbs {
                totals,
                counts,
                sum,
                ..
            } => merge_decimal_limbs(cols, rows, *sum, counts, |group, value| {
                totals[group].merge(value)
            }),
            Self::IntAvg { sums, counts } => {
                merge_int_avg(cols, rows, sums, counts, i128::checked_add)
            }
            Self::Stddev { counts, means, m2s } => {
                let (f0, f1, f2) = (flat(0)?, flat(1)?, flat(2)?);
                let (
                    FlatVector::Int64 { values: ns, .. },
                    FlatVector::Float64 { values: ms, .. },
                    FlatVector::Float64 { values: ss, .. },
                ) = (f0.as_flat(), f1.as_flat(), f2.as_flat())
                else {
                    return Err(exn::Exn::new(ExecError::invalid_sql(
                        "Invalid variance partial state",
                    )));
                };
                let (n, m, s) = (
                    f0.as_flat().nulls(),
                    f1.as_flat().nulls(),
                    f2.as_flat().nulls(),
                );
                for (g, r) in rows {
                    if n.is_some_and(|b| !b.is_set(r))
                        || m.is_some_and(|b| !b.is_set(r))
                        || s.is_some_and(|b| !b.is_set(r))
                    {
                        continue;
                    }
                    let count = non_negative_count(ns[r])?;
                    merge_variance(
                        &mut counts[g],
                        &mut means[g],
                        &mut m2s[g],
                        count,
                        ms[r],
                        ss[r],
                    );
                }
                Ok(3)
            }
            Self::StddevCenteredInt {
                counts,
                origins,
                means,
                m2s,
            } => {
                let (f0, f1, f2, f3) = (flat(0)?, flat(1)?, flat(2)?, flat(3)?);
                let (
                    FlatVector::Int64 { values: ns, .. },
                    FlatVector::Int64 { values: orgs, .. },
                    FlatVector::Float64 { values: ms, .. },
                    FlatVector::Float64 { values: ss, .. },
                ) = (f0.as_flat(), f1.as_flat(), f2.as_flat(), f3.as_flat())
                else {
                    return Err(exn::Exn::new(ExecError::invalid_sql(
                        "Invalid centered integer STDDEV partial state",
                    )));
                };
                let (n_nulls, o_nulls, m_nulls, s_nulls) = (
                    f0.as_flat().nulls(),
                    f1.as_flat().nulls(),
                    f2.as_flat().nulls(),
                    f3.as_flat().nulls(),
                );
                for (g, r) in rows {
                    if n_nulls.is_some_and(|b| !b.is_set(r))
                        || o_nulls.is_some_and(|b| !b.is_set(r))
                        || m_nulls.is_some_and(|b| !b.is_set(r))
                        || s_nulls.is_some_and(|b| !b.is_set(r))
                    {
                        continue;
                    }
                    let count = non_negative_count(ns[r])?;
                    merge_centered_i64(
                        &mut counts[g],
                        &mut origins[g],
                        &mut means[g],
                        &mut m2s[g],
                        CenteredVariance {
                            n: count,
                            origin: orgs[r],
                            mean: ms[r],
                            m2: ss[r],
                        },
                    );
                }
                Ok(4)
            }
        }
    }

    pub fn emit(
        &self,
        range: Range<usize>,
        spec: &AggSpec,
        mode: HashAggMode,
    ) -> exn::Result<Vec<Vector>, ExecError> {
        fn validity(valid: impl ExactSizeIterator<Item = bool>) -> Option<Bitmap> {
            let mut bits = MutableBitmap::with_capacity(valid.len());
            let mut all = true;
            for v in valid {
                bits.push(v);
                all &= v;
            }
            (!all).then(|| bits.freeze())
        }
        let dec = |vals: &[i128], precision, scale, nulls| {
            Vector::Flat(FlatVector::Decimal128 {
                values: AlignedBuffer::from_slice(vals),
                precision,
                scale,
                nulls,
            })
        };
        let doubles = |vals: &[f64], nulls| {
            Vector::Flat(FlatVector::Float64 {
                values: AlignedBuffer::from_slice(vals),
                nulls,
            })
        };
        Ok(match self {
            Self::DecimalSum { sums, flags } => {
                let DataType::Decimal(p, s) = spec.output_type else {
                    return Err(exn::Exn::new(ExecError::type_mismatch(
                        "Decimal SUM type mismatch",
                    )));
                };
                if flags[range.clone()].iter().any(|v| v & SUM_OVERFLOW != 0) {
                    return Err(exn::Exn::new(ExecError::overflow("Decimal SUM overflow")));
                }
                let limit = 10u128.pow(p.into());
                for &v in &sums[range.clone()] {
                    if v.unsigned_abs() >= limit {
                        return Err(exn::Exn::new(ExecError::overflow(format!(
                            "DECIMAL({p},{s}) overflow"
                        ))));
                    }
                }
                vec![dec(
                    &sums[range.clone()],
                    p,
                    s,
                    validity(range.map(|i| flags[i] != 0)),
                )]
            }
            Self::DecimalExtremum { values, valid, .. } => {
                let DataType::Decimal(p, s) = spec.output_type else {
                    return Err(exn::Exn::new(ExecError::type_mismatch(
                        "Decimal extremum type mismatch",
                    )));
                };
                vec![dec(
                    &values[range.clone()],
                    p,
                    s,
                    validity(range.map(|i| valid[i] != 0)),
                )]
            }
            Self::DecimalLimbs {
                totals,
                counts,
                scale,
                sum,
            } if mode == HashAggMode::Partial => {
                let slice = &totals[range.clone()];
                let mut lows = goose_vector::MutableBuffer::with_capacity(slice.len());
                let mut any_high = false;
                for t in slice {
                    let (lo, hi) = t.parts();
                    lows.push(lo);
                    any_high |= hi != 0;
                }
                let low = Vector::Flat(FlatVector::Decimal128 {
                    values: lows.freeze(),
                    precision: 38,
                    scale: *scale,
                    nulls: None,
                });
                let high = if !any_high && !slice.is_empty() {
                    Vector::new_constant(ScalarValue::Decimal128(0, 38, 0), slice.len())
                } else {
                    let mut highs = goose_vector::MutableBuffer::with_capacity(slice.len());
                    for t in slice {
                        highs.push(t.parts().1);
                    }
                    Vector::Flat(FlatVector::Decimal128 {
                        values: highs.freeze(),
                        precision: 38,
                        scale: 0,
                        nulls: None,
                    })
                };
                let count = emit_count_col(&counts[range], true);
                if *sum {
                    vec![count, low, high]
                } else {
                    vec![low, high, count]
                }
            }
            Self::DecimalLimbs {
                totals,
                counts,
                scale,
                sum: true,
            } => {
                let mut coefficients = Vec::with_capacity(range.len());
                for i in range.clone() {
                    let coefficient = totals[i].sum()?;
                    coefficients.push(coefficient);
                }
                vec![dec(
                    &coefficients,
                    38,
                    *scale,
                    validity(range.map(|i| counts[i] != 0)),
                )]
            }
            Self::DecimalLimbs {
                totals,
                counts,
                scale,
                ..
            } => {
                let vals: Vec<_> = range
                    .clone()
                    .map(|i| {
                        DecimalAverage {
                            total: totals[i],
                            count: counts[i],
                            scale: *scale,
                        }
                        .value()
                        .unwrap_or_default()
                    })
                    .collect();
                vec![doubles(&vals, validity(range.map(|i| counts[i] != 0)))]
            }
            Self::IntAvg { sums, counts } if mode == HashAggMode::Partial => {
                emit_int_avg_partial(&sums[range.clone()], &counts[range], |sum| sum)
            }
            Self::IntAvg { sums, counts } => {
                let vals: Vec<_> = range
                    .clone()
                    .map(|i| {
                        if counts[i] == 0 {
                            0.0
                        } else {
                            DecimalAverage::int_value(sums[i], counts[i])
                        }
                    })
                    .collect();
                vec![doubles(&vals, validity(range.map(|i| counts[i] != 0)))]
            }
            Self::Stddev { counts, means, m2s } if mode == HashAggMode::Partial => vec![
                emit_count_col(&counts[range.clone()], true),
                doubles(&means[range.clone()], None),
                doubles(&m2s[range], None),
            ],
            Self::Stddev { counts, m2s, .. } => {
                let vals: Vec<_> = range
                    .clone()
                    .map(|i| {
                        if counts[i] < 2 {
                            0.0
                        } else {
                            nonnegative_variance(m2s[i] / (counts[i] - 1) as f64).sqrt()
                        }
                    })
                    .collect();
                vec![doubles(&vals, validity(range.map(|i| counts[i] >= 2)))]
            }
            Self::StddevCenteredInt {
                counts,
                origins,
                means,
                m2s,
            } if mode == HashAggMode::Partial => vec![
                emit_count_col(&counts[range.clone()], true),
                Vector::Flat(FlatVector::Int64 {
                    values: AlignedBuffer::from_slice(&origins[range.clone()]),
                    nulls: None,
                }),
                doubles(&means[range.clone()], None),
                doubles(&m2s[range], None),
            ],
            Self::StddevCenteredInt { counts, m2s, .. } => {
                let vals: Vec<_> = range
                    .clone()
                    .map(|i| {
                        if counts[i] < 2 {
                            0.0
                        } else {
                            (nonnegative_variance(m2s[i]) / (counts[i] - 1) as f64).sqrt()
                        }
                    })
                    .collect();
                vec![doubles(&vals, validity(range.map(|i| counts[i] >= 2)))]
            }
        })
    }
}
