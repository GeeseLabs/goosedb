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

use std::borrow::Cow;
use std::sync::Arc;

use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_vector::bitmap::Bitmap;
use goose_vector::bitmap::combine_nulls;
use goose_vector::buffer::MutableBuffer;
use goose_vector::error::VectorError;
use goose_vector::vector::DictionaryVector;
use goose_vector::vector::FlatVector;
use goose_vector::vector::Vector;

use crate::kernels::cast::cast_vector;
use crate::kernels::cmp::FloatValues;
use crate::kernels::cmp::eval_comparison;
use crate::kernels::cmp::eval_logical;

pub(super) fn flatten_dictionary(input: &Vector) -> exn::Result<Cow<'_, Vector>, VectorError> {
    if matches!(input, Vector::Dictionary(_)) {
        Ok(Cow::Owned(Vector::Flat(input.try_to_flat()?)))
    } else {
        Ok(Cow::Borrowed(input))
    }
}

// Read native coefficients without constructing a scalar for every operand.
#[derive(Clone, Copy)]
pub(super) enum Coefficients<'a> {
    Decimal(&'a [i128]),
    I8(&'a [i8]),
    I16(&'a [i16]),
    I32(&'a [i32]),
    I64(&'a [i64]),
    U8(&'a [u8]),
    U16(&'a [u16]),
    U32(&'a [u32]),
    U64(&'a [u64]),
    Constant(i128),
    /// Dictionary codes into decimal coefficients. Every code is in range.
    DictDecimal {
        indices: &'a [u32],
        values: &'a [i128],
    },
    /// Dictionary codes into 64-bit coefficients. Every code is in range.
    DictI64 {
        indices: &'a [u32],
        values: &'a [i64],
    },
}

/// A NULL dictionary row may hold any code. Borrowing the codes requires all of
/// them to address an entry, so that reading a masked lane cannot go out of bounds.
fn codes_in_range(indices: &[u32], len: usize) -> bool {
    let max = indices.iter().fold(0u32, |max, &code| max.max(code));
    indices.is_empty() || (max as usize) < len
}

impl<'a> Coefficients<'a> {
    pub(super) fn from_vector(v: &'a Vector) -> Option<(Self, i8)> {
        Some(match v {
            Vector::Flat(FlatVector::Decimal128 { values, scale, .. }) => {
                (Self::Decimal(values.as_slice()), *scale)
            }
            Vector::Flat(FlatVector::Int8 { values, .. }) => (Self::I8(values.as_slice()), 0),
            Vector::Flat(FlatVector::Int16 { values, .. }) => (Self::I16(values.as_slice()), 0),
            Vector::Flat(FlatVector::Int32 { values, .. }) => (Self::I32(values.as_slice()), 0),
            Vector::Flat(FlatVector::Int64 { values, .. }) => (Self::I64(values.as_slice()), 0),
            Vector::Flat(FlatVector::UInt8 { values, .. }) => (Self::U8(values.as_slice()), 0),
            Vector::Flat(FlatVector::UInt16 { values, .. }) => (Self::U16(values.as_slice()), 0),
            Vector::Flat(FlatVector::UInt32 { values, .. }) => (Self::U32(values.as_slice()), 0),
            Vector::Flat(FlatVector::UInt64 { values, .. }) => (Self::U64(values.as_slice()), 0),
            Vector::Constant(c) => {
                let (v, s) = goose_ir::decimal::coefficient(c.value())?;
                (Self::Constant(v), s)
            }
            // Inner NULL entries are reported by the vector's null bitmap, which
            // callers combine before reading any lane.
            Vector::Dictionary(d) => {
                let indices = d.indices.as_slice();
                match d.values.as_ref() {
                    FlatVector::Decimal128 { values, scale, .. }
                        if codes_in_range(indices, values.len()) =>
                    {
                        (
                            Self::DictDecimal {
                                indices,
                                values: values.as_slice(),
                            },
                            *scale,
                        )
                    }
                    FlatVector::Int64 { values, .. } if codes_in_range(indices, values.len()) => (
                        Self::DictI64 {
                            indices,
                            values: values.as_slice(),
                        },
                        0,
                    ),
                    _ => return None,
                }
            }
            _ => return None,
        })
    }

    #[inline(always)]
    pub(super) fn get(&self, i: usize) -> i128 {
        match self {
            Self::Decimal(v) => v[i],
            Self::I8(v) => i128::from(v[i]),
            Self::I16(v) => i128::from(v[i]),
            Self::I32(v) => i128::from(v[i]),
            Self::I64(v) => i128::from(v[i]),
            Self::U8(v) => i128::from(v[i]),
            Self::U16(v) => i128::from(v[i]),
            Self::U32(v) => i128::from(v[i]),
            Self::U64(v) => i128::from(v[i]),
            Self::Constant(v) => *v,
            Self::DictDecimal { indices, values } => values[indices[i] as usize],
            Self::DictI64 { indices, values } => i128::from(values[indices[i] as usize]),
        }
    }

    /// Upper bound on every physical decimal coefficient, including unreferenced
    /// dictionary entries and masked lanes.
    fn decimal_bound(&self) -> Option<u128> {
        match self {
            Self::Decimal(v) | Self::DictDecimal { values: v, .. } => {
                Some(decimal_magnitude_bound(v))
            }
            Self::Constant(v) => Some(v.unsigned_abs()),
            _ => None,
        }
    }
}

/// Read a fixed-point operand, borrowing dictionary codes when their entries can be
/// read directly and otherwise materializing the dictionary.
fn decimal_coefficients<'a>(
    v: &'a Vector,
    holder: &'a mut Option<Vector>,
) -> exn::Result<Option<(Coefficients<'a>, i8)>, VectorError> {
    if let Some(found) = Coefficients::from_vector(v) {
        return Ok(Some(found));
    }
    if !matches!(v, Vector::Dictionary(_)) {
        return Ok(None);
    }
    let flat: &'a Vector = holder.insert(Vector::Flat(v.try_to_flat()?));
    Ok(Coefficients::from_vector(flat))
}

/// Evaluate a dictionary-encoded binary arithmetic operation directly on the smaller
/// dictionary values array and reuse the existing codes:
/// - `Dictionary op Constant` / `Constant op Dictionary`
/// - `Dictionary op Dictionary` sharing the identical code array (`indices.as_ptr()` and identical
///   dictionary entry count, e.g. `(d + 1) * (d - 2)`).
///
/// An entry may be unreferenced. If any entry fails (for example a zero divisor or an
/// overflow), returns `None` so the caller evaluates only the referenced rows and reports
/// exactly the errors that those rows produce.
pub fn eval_dictionary_broadcast(lhs: &Vector, op: BinaryOp, rhs: &Vector) -> Option<Vector> {
    if !op.is_arithmetic() && !op.is_bitwise() {
        return None;
    }
    if let (Vector::Dictionary(ld), Vector::Dictionary(rd)) = (lhs, rhs) {
        let entries = ld.values.len();
        if entries == 0
            || entries != rd.values.len()
            || entries >= ld.indices.len()
            || ld.indices.as_slice().as_ptr() != rd.indices.as_slice().as_ptr()
        {
            return None;
        }
        let values = eval_binary(&ld.values.to_vector(), op, &rd.values.to_vector()).ok()?;
        let Vector::Flat(flat) = values else {
            return None;
        };
        if flat.len() != entries {
            return None;
        }
        return Some(Vector::Dictionary(DictionaryVector {
            indices: ld.indices.clone(),
            values: Arc::new(flat),
            nulls: combine_nulls(ld.nulls.as_ref(), rd.nulls.as_ref()),
        }));
    }
    let (dict, constant, constant_left) = match (lhs, rhs) {
        (Vector::Dictionary(d), Vector::Constant(c)) => (d, c, false),
        (Vector::Constant(c), Vector::Dictionary(d)) => (d, c, true),
        _ => return None,
    };
    let entries = dict.values.as_ref();
    if constant.value().is_null() || entries.is_empty() || entries.len() >= dict.indices.len() {
        return None;
    }
    let entries_vec = entries.to_vector();
    let broadcast = Vector::Constant(constant.with_len(entries.len()));
    let values = if constant_left {
        eval_binary(&broadcast, op, &entries_vec)
    } else {
        eval_binary(&entries_vec, op, &broadcast)
    }
    .ok()?;
    // Each entry is computed independently, so its result equals the result of any
    // row that references it. A NULL result entry remains NULL through the codes.
    let Vector::Flat(flat) = values else {
        return None;
    };
    if flat.len() != entries.len() {
        return None;
    }
    Some(Vector::Dictionary(DictionaryVector {
        indices: dict.indices.clone(),
        values: Arc::new(flat),
        nulls: dict.nulls.clone(),
    }))
}

fn decimal_lanes(
    left: Coefficients<'_>,
    right: Coefficients<'_>,
    len: usize,
    nulls: Option<&Bitmap>,
    limit: u128,
    op: impl Fn(i128, i128) -> Option<i128>,
) -> Option<goose_vector::AlignedBuffer<i128>> {
    fn fill(
        pairs: impl ExactSizeIterator<Item = (i128, i128)>,
        nulls: Option<&Bitmap>,
        checked: impl Fn(i128, i128) -> Option<i128>,
    ) -> Option<goose_vector::AlignedBuffer<i128>> {
        let mut out = MutableBuffer::zeroed(pairs.len());
        for (i, (dst, (a, b))) in out.iter_mut().zip(pairs).enumerate() {
            if nulls.is_none_or(|valid| valid.is_set(i)) {
                *dst = checked(a, b)?;
            }
        }
        Some(out.freeze())
    }

    let checked = |a, b| op(a, b).filter(|v| v.unsigned_abs() < limit);
    // Expose plain slice iterators and broadcast constants to the optimizer.
    // Other physical integer widths still use the same checked operation.
    match (left, right) {
        (Coefficients::Decimal(a), Coefficients::Decimal(b)) => {
            fill(a.iter().copied().zip(b.iter().copied()), nulls, checked)
        }
        (Coefficients::Decimal(a), Coefficients::Constant(b)) => {
            fill(a.iter().copied().map(|v| (v, b)), nulls, checked)
        }
        (Coefficients::Constant(a), Coefficients::Decimal(b)) => {
            fill(b.iter().copied().map(|v| (a, v)), nulls, checked)
        }
        _ => fill(
            (0..len).map(|i| (left.get(i), right.get(i))),
            nulls,
            checked,
        ),
    }
}

#[inline]
fn checked_decimal_product(a: i128, b: i128) -> Option<i128> {
    match (i64::try_from(a), i64::try_from(b)) {
        (Ok(a), Ok(b)) => Some(i128::from(a) * i128::from(b)),
        _ => a.checked_mul(b),
    }
}

/// Upper bound on absolute coefficients. Sign normalization maps a negative
/// coefficient to its magnitude minus one, including at the signed minimum.
pub fn decimal_magnitude_bound(values: &[i128]) -> u128 {
    let mut lo0 = 0u64;
    let mut hi0 = 0u64;
    let mut lo1 = 0u64;
    let mut hi1 = 0u64;
    let (chunks, rem) = values.as_chunks::<2>();
    for &[x0, x1] in chunks {
        let h0 = (x0 >> 64) as i64;
        let s0 = (h0 >> 63) as u64;
        lo0 |= (x0 as u64) ^ s0;
        hi0 |= (h0 as u64) ^ s0;

        let h1 = (x1 >> 64) as i64;
        let s1 = (h1 >> 63) as u64;
        lo1 |= (x1 as u64) ^ s1;
        hi1 |= (h1 as u64) ^ s1;
    }
    for &x in rem {
        let h = (x >> 64) as i64;
        let s = (h >> 63) as u64;
        lo0 |= (x as u64) ^ s;
        hi0 |= (h as u64) ^ s;
    }
    (u128::from(lo0 | lo1) | (u128::from(hi0 | hi1) << 64)).saturating_add(1)
}

/// Evaluate a dense exact product with a literal addition or subtraction on one
/// operand. The boolean in `adjustment` identifies a left-hand literal. Any
/// unsupported scale or failed check returns to the ordinary two kernels,
/// preserving their error ordering and wide-intermediate semantics.
pub fn try_adjusted_decimal_product(
    factor: &Vector,
    input: &Vector,
    literal: &goose_ir::ScalarValue,
    adjustment: (BinaryOp, bool),
    intermediate: &DataType,
    output: &DataType,
) -> Option<Vector> {
    try_adjusted_decimal_product_selected(
        factor,
        input,
        literal,
        adjustment,
        intermediate,
        output,
        None,
    )
}

/// One operand of an adjusted product. Dictionary codes are all in range and
/// the entries have no NULLs.
#[derive(Clone, Copy)]
enum ProductOperand<'a> {
    Flat(&'a [i128]),
    Dict {
        indices: &'a [u32],
        values: &'a [i128],
    },
    Constant {
        value: i128,
        len: usize,
    },
}

impl ProductOperand<'_> {
    fn len(&self) -> usize {
        match self {
            Self::Flat(values) => values.len(),
            Self::Dict { indices, .. } => indices.len(),
            Self::Constant { len, .. } => *len,
        }
    }

    #[inline(always)]
    fn get(&self, i: usize) -> i128 {
        match self {
            Self::Flat(values) => values[i],
            Self::Dict { indices, values } => values[indices[i] as usize],
            Self::Constant { value, .. } => *value,
        }
    }
}

/// The physical lanes of one side of a narrow product. Flat rows prove their
/// magnitude during the multiply; entries and broadcasts are proved once.
enum NarrowSide<'a> {
    Rows(&'a [i128]),
    Codes(&'a [u32], Vec<i64>),
    Broadcast(i64),
}

#[inline(always)]
fn narrow_coefficient(v: i128) -> Option<i64> {
    i64::try_from(v).ok().filter(|&v| v != i64::MIN)
}

#[inline(always)]
fn track_magnitude(bits: &mut [u64; 2], v: i128) -> i64 {
    let h = (v >> 64) as i64;
    let s = (h >> 63) as u64;
    bits[0] |= (v as u64) ^ s;
    bits[1] |= (h as u64) ^ s;
    v as i64
}

#[inline]
fn tracked_bound(bits: [u64; 2]) -> u128 {
    (u128::from(bits[0]) | (u128::from(bits[1]) << 64)).saturating_add(1)
}

/// Narrow product for operands where at least one side is a dictionary or a
/// broadcast. Each dictionary entry is adjusted and checked once. `None` means
/// some lane or entry may not fit and the caller must use the checked path.
fn try_narrow_encoded_products(
    factor: ProductOperand<'_>,
    input: ProductOperand<'_>,
    constant_abs: u128,
    inner_limit: u128,
    limit: u128,
    adjust: impl Fn(i64) -> i64,
    checked_adjust: impl Fn(i128) -> Option<i128>,
) -> Option<goose_vector::AlignedBuffer<i128>> {
    let len = input.len();
    let max_abs = |entries: &[i64]| -> u128 {
        u128::from(
            entries
                .iter()
                .fold(0u64, |max, v| max.max(v.unsigned_abs())),
        )
    };
    let (factor_side, factor_entry_bound): (NarrowSide<'_>, u128) = match factor {
        ProductOperand::Flat(values) => (NarrowSide::Rows(values), 0),
        ProductOperand::Dict { indices, values } => {
            let entries = values
                .iter()
                .map(|&v| narrow_coefficient(v))
                .collect::<Option<Vec<_>>>()?;
            let bound = max_abs(&entries);
            (NarrowSide::Codes(indices, entries), bound)
        }
        ProductOperand::Constant { value, .. } => {
            let value = narrow_coefficient(value)?;
            (
                NarrowSide::Broadcast(value),
                u128::from(value.unsigned_abs()),
            )
        }
    };
    let adjust_entry = |x: i128| {
        checked_adjust(x)
            .filter(|a| a.unsigned_abs() < inner_limit)
            .and_then(narrow_coefficient)
    };
    let (input_side, input_entry_bound): (NarrowSide<'_>, u128) = match input {
        ProductOperand::Flat(values) => (NarrowSide::Rows(values), 0),
        ProductOperand::Dict { indices, values } => {
            let entries = values
                .iter()
                .map(|&x| adjust_entry(x))
                .collect::<Option<Vec<_>>>()?;
            let bound = max_abs(&entries);
            (NarrowSide::Codes(indices, entries), bound)
        }
        ProductOperand::Constant { value, .. } => {
            let value = adjust_entry(value)?;
            (
                NarrowSide::Broadcast(value),
                u128::from(value.unsigned_abs()),
            )
        }
    };
    let mut f_bits = [0u64; 2];
    let mut x_bits = [0u64; 2];
    let product = |f: i64, a: i64| i128::from(f.wrapping_mul(a));
    let out = match (&factor_side, &input_side) {
        // Both flat operands use the dedicated single-pass loop.
        (NarrowSide::Rows(_), NarrowSide::Rows(_)) => return None,
        (NarrowSide::Rows(f), NarrowSide::Codes(codes, adjusted)) => {
            goose_vector::AlignedBuffer::from_fn(len, |i| {
                product(
                    track_magnitude(&mut f_bits, f[i]),
                    adjusted[codes[i] as usize],
                )
            })
        }
        (NarrowSide::Rows(f), &NarrowSide::Broadcast(a)) => {
            goose_vector::AlignedBuffer::from_fn(len, |i| {
                product(track_magnitude(&mut f_bits, f[i]), a)
            })
        }
        (NarrowSide::Codes(codes, factors), NarrowSide::Rows(x)) => {
            goose_vector::AlignedBuffer::from_fn(len, |i| {
                product(
                    factors[codes[i] as usize],
                    adjust(track_magnitude(&mut x_bits, x[i])),
                )
            })
        }
        (NarrowSide::Codes(f_codes, factors), NarrowSide::Codes(a_codes, adjusted)) => {
            goose_vector::AlignedBuffer::from_fn(len, |i| {
                product(factors[f_codes[i] as usize], adjusted[a_codes[i] as usize])
            })
        }
        (NarrowSide::Codes(codes, factors), &NarrowSide::Broadcast(a)) => {
            goose_vector::AlignedBuffer::from_fn(len, |i| product(factors[codes[i] as usize], a))
        }
        (&NarrowSide::Broadcast(f), NarrowSide::Rows(x)) => {
            goose_vector::AlignedBuffer::from_fn(len, |i| {
                product(f, adjust(track_magnitude(&mut x_bits, x[i])))
            })
        }
        (&NarrowSide::Broadcast(f), NarrowSide::Codes(codes, adjusted)) => {
            goose_vector::AlignedBuffer::from_fn(len, |i| product(f, adjusted[codes[i] as usize]))
        }
        (&NarrowSide::Broadcast(f), &NarrowSide::Broadcast(a)) => {
            goose_vector::AlignedBuffer::new_filled(product(f, a), len)
        }
    };
    let f_bound = match factor_side {
        NarrowSide::Rows(_) => tracked_bound(f_bits),
        _ => factor_entry_bound,
    };
    let adj_bound = match input_side {
        NarrowSide::Rows(_) => tracked_bound(x_bits).saturating_add(constant_abs),
        _ => input_entry_bound,
    };
    let ok = f_bound <= i64::MAX as u128
        && adj_bound <= i64::MAX as u128
        && adj_bound < inner_limit
        && f_bound.saturating_mul(adj_bound) <= i64::MAX as u128
        && f_bound.saturating_mul(adj_bound) < limit;
    ok.then_some(out)
}

pub fn try_adjusted_decimal_product_selected(
    factor: &Vector,
    input: &Vector,
    literal: &goose_ir::ScalarValue,
    adjustment: (BinaryOp, bool),
    intermediate: &DataType,
    output: &DataType,
    active: Option<&Bitmap>,
) -> Option<Vector> {
    fn decimal(v: &Vector) -> Option<(&[i128], i8, Option<&Bitmap>)> {
        match v {
            Vector::Flat(FlatVector::Decimal128 {
                values,
                precision: p @ 1..=38,
                scale,
                nulls,
            }) if (0..=(*p as i8)).contains(scale) => {
                Some((values.as_slice(), *scale, nulls.as_ref()))
            }
            _ => None,
        }
    }
    // A NULL row must be exactly an inactive row; the output reports `active`.
    fn operand<'a>(v: &'a Vector, active: Option<&Bitmap>) -> Option<(ProductOperand<'a>, i8)> {
        let masked = |nulls: Option<&Bitmap>| nulls.is_none() || nulls == active;
        match v {
            Vector::Flat(_) => {
                let (values, scale, nulls) = decimal(v)?;
                masked(nulls).then_some((ProductOperand::Flat(values), scale))
            }
            Vector::Dictionary(d) => {
                let (values, scale, inner) = match d.values.as_ref() {
                    FlatVector::Decimal128 {
                        values,
                        scale,
                        nulls,
                        ..
                    } => (values.as_slice(), *scale, nulls.as_ref()),
                    _ => return None,
                };
                let indices = d.indices.as_slice();
                (inner.is_none()
                    && masked(d.nulls.as_ref())
                    && codes_in_range(indices, values.len()))
                .then_some((ProductOperand::Dict { indices, values }, scale))
            }
            Vector::Constant(c) => match c.value() {
                ScalarValue::Decimal128(value, p @ 1..=38, scale)
                    if (0..=(*p as i8)).contains(scale) =>
                {
                    Some((
                        ProductOperand::Constant {
                            value: *value,
                            len: c.len,
                        },
                        *scale,
                    ))
                }
                _ => None,
            },
        }
    }
    let (factor, factor_scale) = operand(factor, active)?;
    let (input, input_scale) = operand(input, active)?;
    let (DataType::Decimal(ip @ 1..=38, is), DataType::Decimal(p @ 1..=38, s)) =
        (intermediate, output)
    else {
        return None;
    };
    let (constant, cs) = goose_ir::decimal::coefficient(literal)?;
    if !(0..=(*ip as i8)).contains(is)
        || !(0..=(*p as i8)).contains(s)
        || cs < 0
        || input_scale != *is
        || cs > *is
        || i16::from(factor_scale) + i16::from(*is) != i16::from(*s)
        || input.len() != factor.len()
        || active.is_some_and(|mask| mask.len() != input.len())
        || !matches!(adjustment.0, BinaryOp::Add | BinaryOp::Sub)
    {
        return None;
    }
    let len = input.len();
    let constant = goose_ir::decimal::rescale(constant, cs, *is).ok()?;
    let inner_limit = 10u128.pow((*ip).into());
    let limit = 10u128.pow((*p).into());
    let checked_adjust = |x: i128| match adjustment {
        (BinaryOp::Add, _) => x.checked_add(constant),
        (BinaryOp::Sub, false) => x.checked_sub(constant),
        (BinaryOp::Sub, true) => constant.checked_sub(x),
        _ => None,
    };
    // Single-pass optimistic narrow i64 multiply + exact magnitude proof: avoids two
    // extra full-array scans of `factor` and `input` before the multiply loop.
    fn try_narrow_products_single_pass(
        factor: &[i128],
        input: &[i128],
        constant_abs: u128,
        inner_limit: u128,
        limit: u128,
        adjust: impl Fn(i64) -> i64,
    ) -> Option<goose_vector::AlignedBuffer<i128>> {
        let mut f_lo = 0u64;
        let mut f_hi = 0u64;
        let mut x_lo = 0u64;
        let mut x_hi = 0u64;
        let out = goose_vector::AlignedBuffer::from_fn(input.len(), |i| {
            let f = factor[i];
            let fh = (f >> 64) as i64;
            let fs = (fh >> 63) as u64;
            f_lo |= (f as u64) ^ fs;
            f_hi |= (fh as u64) ^ fs;

            let x = input[i];
            let xh = (x >> 64) as i64;
            let xs = (xh >> 63) as u64;
            x_lo |= (x as u64) ^ xs;
            x_hi |= (xh as u64) ^ xs;

            i128::from((f as i64).wrapping_mul(adjust(x as i64)))
        });
        let f_bound = (u128::from(f_lo) | (u128::from(f_hi) << 64)).saturating_add(1);
        let adj_bound = (u128::from(x_lo) | (u128::from(x_hi) << 64))
            .saturating_add(1)
            .saturating_add(constant_abs);
        let ok = f_bound <= i64::MAX as u128
            && adj_bound <= i64::MAX as u128
            && adj_bound < inner_limit
            && f_bound.saturating_mul(adj_bound) <= i64::MAX as u128
            && f_bound.saturating_mul(adj_bound) < limit;
        ok.then_some(out)
    }
    let cabs = constant.unsigned_abs();
    // Monomorphize each adjustment so the flat loop keeps a single inlined body.
    macro_rules! narrow {
        ($adjust:expr) => {
            match (factor, input) {
                (ProductOperand::Flat(f), ProductOperand::Flat(x)) => {
                    try_narrow_products_single_pass(f, x, cabs, inner_limit, limit, $adjust)
                }
                _ => try_narrow_encoded_products(
                    factor,
                    input,
                    cabs,
                    inner_limit,
                    limit,
                    $adjust,
                    checked_adjust,
                ),
            }
        };
    }
    let fast = if len >= 32 {
        i64::try_from(constant).ok().and_then(|k| match adjustment {
            (BinaryOp::Add, _) => narrow!(|x: i64| x.wrapping_add(k)),
            (BinaryOp::Sub, false) => narrow!(|x: i64| x.wrapping_sub(k)),
            (BinaryOp::Sub, true) => narrow!(|x: i64| k.wrapping_sub(x)),
            _ => None,
        })
    } else {
        None
    };
    let values = match fast {
        Some(out) => out,
        None => goose_vector::AlignedBuffer::try_from_fn(len, |i| {
            if active.is_some_and(|mask| !mask.is_set(i)) {
                return Some(0);
            }
            let adjusted =
                checked_adjust(input.get(i)).filter(|x| x.unsigned_abs() < inner_limit)?;
            checked_decimal_product(factor.get(i), adjusted).filter(|x| x.unsigned_abs() < limit)
        })?,
    };
    Some(Vector::Flat(FlatVector::Decimal128 {
        values,
        precision: *p,
        scale: *s,
        nulls: active.cloned(),
    }))
}

fn unscaled_arithmetic(
    left: &Coefficients<'_>,
    right: &Coefficients<'_>,
    scales: (i8, i8),
    op: BinaryOp,
    output: (u8, i8),
    len: usize,
    nulls: &Option<Bitmap>,
) -> Option<exn::Result<Vector, VectorError>> {
    let (precision, scale) = output;
    // Align a broadcast addend once per batch. If scaling does not fit i128,
    // leave it to fixed_arithmetic, which supports wide intermediate cancellation.
    let align = |operand, from| match operand {
        Coefficients::Constant(value)
            if from != scale && matches!(op, BinaryOp::Add | BinaryOp::Sub) =>
        {
            goose_ir::decimal::rescale(value, from, scale)
                .map_or((operand, from), |v| (Coefficients::Constant(v), scale))
        }
        _ => (operand, from),
    };
    let (left, sx) = align(*left, scales.0);
    let (right, sy) = align(*right, scales.1);
    let limit = 10u128.pow(precision.into());
    let fast_add_sub = |is_add: bool| -> Option<goose_vector::AlignedBuffer<i128>> {
        // `decimal_magnitude_bound(s)` satisfies `|s[i]| <= bound` (equality holds for negative
        // values like `-(10^38 - 1)` whose complement + 1 equals `|x|`). Strict `< limit`
        // guarantees `|a[i] ± b[i]| <= bound(a) + bound(b) < limit` on every lane.
        // A dictionary bound covers every entry, so it also covers each referenced row.
        let can_wrap = match (left.decimal_bound(), right.decimal_bound()) {
            (Some(a), Some(b))
                if !matches!(
                    (left, right),
                    (Coefficients::Constant(_), Coefficients::Constant(_))
                ) =>
            {
                a.saturating_add(b) < limit
            }
            _ => false,
        };
        if !can_wrap {
            return None;
        }
        let _phase = goose_ir::timeline::phase("decimal fast add/sub");
        Some(match (left, right, is_add) {
            (Coefficients::Decimal(a), Coefficients::Decimal(b), true) => {
                goose_vector::AlignedBuffer::from_fn(len, |i| a[i].wrapping_add(b[i]))
            }
            (Coefficients::Decimal(a), Coefficients::Decimal(b), false) => {
                goose_vector::AlignedBuffer::from_fn(len, |i| a[i].wrapping_sub(b[i]))
            }
            (Coefficients::Decimal(a), Coefficients::Constant(b), true) => {
                goose_vector::AlignedBuffer::from_fn(len, |i| a[i].wrapping_add(b))
            }
            (Coefficients::Decimal(a), Coefficients::Constant(b), false) => {
                goose_vector::AlignedBuffer::from_fn(len, |i| a[i].wrapping_sub(b))
            }
            (Coefficients::Constant(a), Coefficients::Decimal(b), true) => {
                goose_vector::AlignedBuffer::from_fn(len, |i| a.wrapping_add(b[i]))
            }
            (Coefficients::Constant(a), Coefficients::Decimal(b), false) => {
                goose_vector::AlignedBuffer::from_fn(len, |i| a.wrapping_sub(b[i]))
            }
            (_, _, true) => goose_vector::AlignedBuffer::from_fn(len, |i| {
                left.get(i).wrapping_add(right.get(i))
            }),
            (_, _, false) => goose_vector::AlignedBuffer::from_fn(len, |i| {
                left.get(i).wrapping_sub(right.get(i))
            }),
        })
    };
    let values = match op {
        BinaryOp::Add if sx == scale && sy == scale => fast_add_sub(true)
            .or_else(|| decimal_lanes(left, right, len, nulls.as_ref(), limit, i128::checked_add)),
        BinaryOp::Sub if sx == scale && sy == scale => fast_add_sub(false)
            .or_else(|| decimal_lanes(left, right, len, nulls.as_ref(), limit, i128::checked_sub)),
        BinaryOp::Mul if i16::from(sx) + i16::from(sy) == i16::from(scale) => {
            // Two signed machine words always have an exact i128 product. The
            // first pair selects a loop; every later pair still checks its width.
            if len > 0 && i64::try_from(left.get(0)).is_ok() && i64::try_from(right.get(0)).is_ok()
            {
                decimal_lanes(
                    left,
                    right,
                    len,
                    nulls.as_ref(),
                    limit,
                    checked_decimal_product,
                )
            } else {
                decimal_lanes(left, right, len, nulls.as_ref(), limit, i128::checked_mul)
            }
        }
        _ => return None,
    };
    let Some(values) = values else {
        return Some(Err(VectorError::overflow(format!(
            "DECIMAL({precision},{scale}) overflow"
        ))
        .into()));
    };
    Some(Ok(Vector::Flat(FlatVector::Decimal128 {
        values,
        precision,
        scale,
        nulls: nulls.clone(),
    })))
}

/// Vectorized binary arithmetic and comparison kernels.
macro_rules! checked_integer_op {
    ($op:expr, $a:expr, $b:expr) => {{
        let a = $a;
        let b = $b;
        let value = match $op {
            BinaryOp::Add => a.checked_add(b),
            BinaryOp::Sub => a.checked_sub(b),
            BinaryOp::Mul => a.checked_mul(b),
            BinaryOp::IntDiv | BinaryOp::Mod if b == 0 => {
                exn::bail!(VectorError::division_by_zero(if $op == BinaryOp::IntDiv {
                    "Division by zero"
                } else {
                    "Modulo by zero"
                }));
            }
            BinaryOp::IntDiv => a.checked_div(b),
            // The divisor has been checked. MIN % -1 has the representable remainder zero.
            BinaryOp::Mod => Some(a.wrapping_rem(b)),
            BinaryOp::BitAnd => Some(a & b),
            BinaryOp::BitOr => Some(a | b),
            BinaryOp::BitXor => Some(a ^ b),
            BinaryOp::ShiftLeft => u32::try_from(b)
                .ok()
                .and_then(|n| a.checked_shl(n).filter(|&res| (res >> n) == a)),
            BinaryOp::ShiftRight => u32::try_from(b).ok().and_then(|n| a.checked_shr(n)),
            _ => unreachable!(),
        };
        value.ok_or_else(|| {
            VectorError::overflow(match $op {
                BinaryOp::IntDiv => "Integer division overflow",
                _ => "Integer arithmetic overflow",
            })
        })?
    }};
}

/// Integer inputs use true division with a checked divisor. Preserve the input
/// types until this point so an explicit float divisor retains IEEE semantics.
fn integer_true_division(lhs: &Vector, rhs: &Vector) -> exn::Result<Vector, VectorError> {
    let quotient = |a: i128, b: i128| {
        if b == 0 {
            Err(VectorError::division_by_zero("Division by zero"))
        } else {
            Ok(a as f64 / b as f64)
        }
    };
    let len = lhs.len();
    if len == 0 {
        return Ok(Vector::new_null(DataType::Float64, 0));
    }
    if let (Vector::Constant(a), Vector::Constant(b)) = (lhs, rhs) {
        let value = match (a.value().as_integer(), b.value().as_integer()) {
            (Some(x), Some(y)) => ScalarValue::Float64(quotient(x, y)?),
            _ => ScalarValue::Null(DataType::Float64),
        };
        return Ok(Vector::new_constant(value, len));
    }
    let lhs = flatten_dictionary(lhs)?;
    let rhs = flatten_dictionary(rhs)?;
    let nulls = combine_nulls(lhs.null_bitmap().as_ref(), rhs.null_bitmap().as_ref());
    if nulls.as_ref().is_some_and(|valid| !valid.any_set()) {
        return Ok(Vector::new_null(DataType::Float64, len));
    }
    let (a, _) = Coefficients::from_vector(&lhs).expect("integer dividend");
    let (b, _) = Coefficients::from_vector(&rhs).expect("integer divisor");
    let mut values = MutableBuffer::zeroed(len);
    for (i, value) in values.iter_mut().enumerate() {
        if nulls.as_ref().is_none_or(|valid| valid.is_set(i)) {
            *value = quotient(a.get(i), b.get(i))?;
        }
    }
    Ok(Vector::Flat(FlatVector::Float64 {
        values: values.freeze(),
        nulls,
    }))
}

pub fn eval_binary(lhs: &Vector, op: BinaryOp, rhs: &Vector) -> exn::Result<Vector, VectorError> {
    assert_eq!(lhs.len(), rhs.len());
    let len = lhs.len();

    if op.is_logical() {
        return eval_logical(lhs, op, rhs);
    }
    if op.is_comparison() {
        return eval_comparison(lhs, op, rhs);
    }
    if let Some(out) = eval_dictionary_broadcast(lhs, op, rhs) {
        return Ok(out);
    }

    let lt = lhs.data_type();
    let rt = rhs.data_type();
    if matches!(op, BinaryOp::Div | BinaryOp::IntDiv) {
        let result = goose_ir::decimal::arithmetic_type(&lt, op, &rt).ok_or_else(|| {
            VectorError::type_mismatch(format!("Cannot apply {op} to {lt} and {rt}"))
        })?;
        if lt == DataType::Null || rt == DataType::Null {
            return Ok(Vector::new_null(result, len));
        }
        if op == BinaryOp::Div && lt.is_integer() && rt.is_integer() {
            return integer_true_division(lhs, rhs);
        }
    }
    let common = DataType::coerce(&lt, &rt);
    if op.is_bitwise()
        && !common
            .as_ref()
            .is_some_and(|dt| dt.is_integer() || *dt == DataType::Null)
    {
        exn::bail!(VectorError::type_mismatch(
            "Bitwise operations require integer operands"
        ));
    }
    if matches!(lhs.data_type(), DataType::Decimal(..))
        || matches!(rhs.data_type(), DataType::Decimal(..))
        || matches!(common, Some(DataType::Decimal(..)))
    {
        let dt = goose_ir::decimal::arithmetic_type(&lhs.data_type(), op, &rhs.data_type())
            .ok_or_else(|| VectorError::type_mismatch("Incompatible decimal operands"))?;
        if len == 0 {
            return Ok(Vector::new_null(dt, 0));
        }
        if let (Vector::Constant(a), Vector::Constant(b)) = (lhs, rhs) {
            return Ok(Vector::new_constant(
                goose_ir::decimal::arithmetic(a.value(), op, b.value())
                    .map_err(VectorError::from)?,
                len,
            ));
        }
        let nulls = combine_nulls(lhs.null_bitmap().as_ref(), rhs.null_bitmap().as_ref());
        if dt == DataType::Float64 {
            if let Vector::Constant(rhs_const) = rhs {
                let ScalarValue::Float64(y) = rhs_const
                    .value()
                    .cast_to(&DataType::Float64)
                    .map_err(VectorError::from)?
                else {
                    return Ok(Vector::new_null(dt, len));
                };
                if ((op == BinaryOp::Div && !lt.is_float() && !rt.is_float())
                    || op == BinaryOp::IntDiv)
                    && y == 0.0
                {
                    if nulls.as_ref().is_none_or(Bitmap::any_set) {
                        exn::bail!(VectorError::division_by_zero("Division by zero"));
                    }
                    return Ok(Vector::new_null(dt, len));
                }
                // Fused single-pass Decimal128 / constant -> Float64 (avoids intermediate
                // Float64 cast buffer, Constant expansion, and software i128->f64).
                // Restricted to exact-in-f64 operands (`scale == 0` or `|v| <= 2^53` with
                // `0 <= scale <= 22`) so the decimal->f64 conversion stays single-rounded and
                // bit-identical to `cast_vector(lhs, Float64) / y`.
                if op == BinaryOp::Div
                    && let Vector::Flat(FlatVector::Decimal128 { values, scale, .. }) = lhs
                {
                    let slice = values.as_slice();
                    let mag = decimal_magnitude_bound(slice);
                    if (*scale == 0 && mag <= i64::MAX as u128)
                        || ((0..=22).contains(scale) && mag <= (1u128 << 53))
                    {
                        let _phase = goose_ir::timeline::phase("decimal fused div const");
                        let d = 10f64.powi(i32::from(*scale));
                        let exact_pow2 = y.is_finite()
                                && y != 0.0
                                && (y.to_bits() & ((1u64 << 52) - 1)) == 0
                                && (0..=18).contains(scale)
                                && y.abs() >= f64::from_bits(0x39B0_0000_0000_0000) // 2^-100
                                && y.abs() <= f64::from_bits(0x4630_0000_0000_0000); // 2^100
                        let out = if exact_pow2 {
                            let denom = d * y;
                            goose_vector::AlignedBuffer::from_fn(len, |i| {
                                (slice[i] as i64) as f64 / denom
                            })
                        } else if *scale == 0 {
                            goose_vector::AlignedBuffer::from_fn(len, |i| {
                                (slice[i] as i64) as f64 / y
                            })
                        } else {
                            goose_vector::AlignedBuffer::from_fn(len, |i| {
                                ((slice[i] as i64) as f64 / d) / y
                            })
                        };
                        return Ok(Vector::Flat(FlatVector::Float64 { values: out, nulls }));
                    }
                }
                let left = cast_vector(lhs, &dt)?.to_flat();
                let FlatVector::Float64 { values: a, .. } = &left else {
                    unreachable!()
                };
                let slice = a.as_slice();
                let out = match op {
                    BinaryOp::Add => goose_vector::AlignedBuffer::from_fn(len, |i| slice[i] + y),
                    BinaryOp::Sub => goose_vector::AlignedBuffer::from_fn(len, |i| slice[i] - y),
                    BinaryOp::Mul => goose_vector::AlignedBuffer::from_fn(len, |i| slice[i] * y),
                    BinaryOp::Div => goose_vector::AlignedBuffer::from_fn(len, |i| slice[i] / y),
                    BinaryOp::IntDiv => goose_vector::AlignedBuffer::from_fn(len, |i| {
                        let q = (slice[i] / y).trunc();
                        if q == 0.0 { 0.0 } else { q }
                    }),
                    BinaryOp::Mod => goose_vector::AlignedBuffer::from_fn(len, |i| slice[i] % y),
                    _ => unreachable!(),
                };
                return Ok(Vector::Flat(FlatVector::Float64 { values: out, nulls }));
            }
            let left = cast_vector(lhs, &dt)?;
            let left = flatten_dictionary(&left)?;
            let Some(a) = FloatValues::new(&left) else {
                return Ok(Vector::new_null(dt, len));
            };
            let right = cast_vector(rhs, &dt)?.to_flat();
            let FlatVector::Float64 { values: b, .. } = &right else {
                unreachable!()
            };
            let mut out = MutableBuffer::with_capacity(len);
            for (i, &y) in b.as_slice().iter().enumerate() {
                let x = a.get(i);
                let valid = nulls.as_ref().is_none_or(|n| n.is_set(i));
                let v = if !valid {
                    0.0
                } else {
                    match op {
                        BinaryOp::Add => x + y,
                        BinaryOp::Sub => x - y,
                        BinaryOp::Mul => x * y,
                        BinaryOp::Div if !lt.is_float() && !rt.is_float() && y == 0.0 => {
                            exn::bail!(VectorError::division_by_zero("Division by zero"));
                        }
                        BinaryOp::Div => x / y,
                        BinaryOp::IntDiv if y == 0.0 => {
                            exn::bail!(VectorError::division_by_zero("Division by zero"));
                        }
                        BinaryOp::IntDiv => {
                            let q = (x / y).trunc();
                            if q == 0.0 { 0.0 } else { q }
                        }
                        BinaryOp::Mod => x % y,
                        _ => unreachable!(),
                    }
                };
                out.push(v);
            }
            return Ok(Vector::Flat(FlatVector::Float64 {
                values: out.freeze(),
                nulls,
            }));
        }
        let DataType::Decimal(precision, scale) = dt else {
            unreachable!()
        };
        if nulls.as_ref().is_some_and(|n| !n.any_set()) {
            return Ok(Vector::new_null(dt, len));
        }
        let mismatch = || VectorError::type_mismatch("Expected fixed-point operand");
        let (mut lhs_flat, mut rhs_flat) = (None, None);
        let (left, sx) = decimal_coefficients(lhs, &mut lhs_flat)?.ok_or_else(mismatch)?;
        let (right, sy) = decimal_coefficients(rhs, &mut rhs_flat)?.ok_or_else(mismatch)?;
        if let Some(result) =
            unscaled_arithmetic(&left, &right, (sx, sy), op, (precision, scale), len, &nulls)
        {
            return result;
        }
        let mut out = MutableBuffer::with_capacity(len);
        for i in 0..len {
            if nulls.as_ref().is_some_and(|valid| !valid.is_set(i)) {
                out.push(0);
                continue;
            }
            let a = (left.get(i), sx);
            let b = (right.get(i), sy);
            out.push(
                goose_ir::decimal::fixed_arithmetic(a, op, b, precision, scale)
                    .map_err(VectorError::from)?,
            );
        }
        return Ok(Vector::Flat(FlatVector::Decimal128 {
            values: out.freeze(),
            precision,
            scale,
            nulls,
        }));
    }
    let target_dt = common.ok_or_else(|| {
        VectorError::type_mismatch(format!(
            "Cannot apply {op} to {:?} and {:?}",
            lhs.data_type(),
            rhs.data_type()
        ))
    })?;
    if len == 0 {
        return Ok(Vector::new_null(target_dt, 0));
    }
    if let (Vector::Constant(lc), Vector::Constant(rc)) = (lhs, rhs) {
        let val = eval_scalar_arith(lc.value(), op, rc.value())?;
        return Ok(Vector::new_constant(val, len));
    }
    let lhs_cast = if lhs.data_type() == target_dt {
        lhs
    } else {
        &cast_vector(lhs, &target_dt)?
    };
    let rhs_cast = if rhs.data_type() == target_dt {
        rhs
    } else {
        &cast_vector(rhs, &target_dt)?
    };

    macro_rules! flat_prim_pair {
        ($variant:ident, $vector:expr) => {{
            let FlatVector::$variant { values, nulls } = $vector.to_flat() else {
                unreachable!()
            };
            (values, nulls)
        }};
    }

    // 64-lane SIMD-vectorizable two's-complement bitmask overflow accumulation for integer
    // Add/Sub (avoids scalar `overflowing_add`/`overflowing_sub` `seto` lowering so LLVM
    // emits full-width vector `vpadd*`/`vpsub*`). Nullable tiles run the identical branchless
    // hot loop and only inspect `valid` in the cold path when any lane overflowed.
    macro_rules! simd_int_add_sub_ss {
        ($a:expr, $b:expr, $nulls:expr, $out:expr, $ty:ty, $signed:expr, $is_add:expr) => {{
            const SIGN_BIT: $ty = if $signed {
                <$ty>::MIN
            } else {
                (1 as $ty) << (<$ty>::BITS - 1)
            };
            let a_s = $a;
            let b_s = $b;
            $out.resize(len, 0);
            let dst = $out.as_mut_slice();
            let (a_chunks, a_rem) = a_s.as_chunks::<64>();
            let (b_chunks, b_rem) = b_s.as_chunks::<64>();
            let (d_chunks, d_rem) = dst.as_chunks_mut::<64>();
            let full = a_chunks.len();
            for (chunk, ((aa, bb), dd)) in a_chunks.iter().zip(b_chunks).zip(d_chunks).enumerate() {
                let mut ov_acc: $ty = 0;
                for i in 0..64 {
                    let a = aa[i];
                    let b = bb[i];
                    let s = if $is_add {
                        a.wrapping_add(b)
                    } else {
                        a.wrapping_sub(b)
                    };
                    dd[i] = s;
                    ov_acc |= if $signed {
                        if $is_add {
                            (s ^ a) & (s ^ b)
                        } else {
                            (a ^ b) & (a ^ s)
                        }
                    } else if $is_add {
                        (a & b) | ((a | b) & !s)
                    } else {
                        (!a & b) | ((!a | b) & s)
                    };
                }
                if (ov_acc & SIGN_BIT) != 0 {
                    if let Some(valid) = $nulls {
                        let word = valid.get_word(chunk);
                        for (lane, (&a, &b)) in aa.iter().zip(bb).enumerate() {
                            if ((word >> lane) & 1) != 0 {
                                let ov = if $is_add {
                                    a.overflowing_add(b).1
                                } else {
                                    a.overflowing_sub(b).1
                                };
                                if ov {
                                    exn::bail!(VectorError::overflow(
                                        "Integer arithmetic overflow"
                                    ));
                                }
                            }
                        }
                    } else {
                        exn::bail!(VectorError::overflow("Integer arithmetic overflow"));
                    }
                }
            }
            let base = full * 64;
            if let Some(valid) = $nulls {
                for (offset, ((&a, &b), d)) in
                    a_rem.iter().zip(b_rem).zip(d_rem.iter_mut()).enumerate()
                {
                    if valid.is_set(base + offset) {
                        let (v, ov) = if $is_add {
                            a.overflowing_add(b)
                        } else {
                            a.overflowing_sub(b)
                        };
                        if ov {
                            exn::bail!(VectorError::overflow("Integer arithmetic overflow"));
                        }
                        *d = v;
                    }
                }
            } else {
                for ((&a, &b), d) in a_rem.iter().zip(b_rem).zip(d_rem.iter_mut()) {
                    let (v, ov) = if $is_add {
                        a.overflowing_add(b)
                    } else {
                        a.overflowing_sub(b)
                    };
                    if ov {
                        exn::bail!(VectorError::overflow("Integer arithmetic overflow"));
                    }
                    *d = v;
                }
            }
        }};
    }

    macro_rules! simd_int_add_sub_sc {
        ($a:expr, $c:expr, $nulls:expr, $out:expr, $ty:ty, $signed:expr, $is_add:expr, $const_left:expr) => {{
            const SIGN_BIT: $ty = if $signed {
                <$ty>::MIN
            } else {
                (1 as $ty) << (<$ty>::BITS - 1)
            };
            let a_s = $a;
            let c_val = $c;
            $out.resize(len, 0);
            let dst = $out.as_mut_slice();
            let (a_chunks, a_rem) = a_s.as_chunks::<64>();
            let (d_chunks, d_rem) = dst.as_chunks_mut::<64>();
            let full = a_chunks.len();
            for (chunk, (aa, dd)) in a_chunks.iter().zip(d_chunks).enumerate() {
                let mut ov_acc: $ty = 0;
                for i in 0..64 {
                    let a = aa[i];
                    let (lhs_v, rhs_v) = if $const_left { (c_val, a) } else { (a, c_val) };
                    let s = if $is_add {
                        lhs_v.wrapping_add(rhs_v)
                    } else {
                        lhs_v.wrapping_sub(rhs_v)
                    };
                    dd[i] = s;
                    ov_acc |= if $signed {
                        if $is_add {
                            (s ^ lhs_v) & (s ^ rhs_v)
                        } else {
                            (lhs_v ^ rhs_v) & (lhs_v ^ s)
                        }
                    } else if $is_add {
                        (lhs_v & rhs_v) | ((lhs_v | rhs_v) & !s)
                    } else {
                        (!lhs_v & rhs_v) | ((!lhs_v | rhs_v) & s)
                    };
                }
                if (ov_acc & SIGN_BIT) != 0 {
                    if let Some(valid) = $nulls {
                        let word = valid.get_word(chunk);
                        for (lane, &a) in aa.iter().enumerate() {
                            if ((word >> lane) & 1) != 0 {
                                let (lhs_v, rhs_v) =
                                    if $const_left { (c_val, a) } else { (a, c_val) };
                                let ov = if $is_add {
                                    lhs_v.overflowing_add(rhs_v).1
                                } else {
                                    lhs_v.overflowing_sub(rhs_v).1
                                };
                                if ov {
                                    exn::bail!(VectorError::overflow(
                                        "Integer arithmetic overflow"
                                    ));
                                }
                            }
                        }
                    } else {
                        exn::bail!(VectorError::overflow("Integer arithmetic overflow"));
                    }
                }
            }
            let base = full * 64;
            if let Some(valid) = $nulls {
                for (offset, (&a, d)) in a_rem.iter().zip(d_rem.iter_mut()).enumerate() {
                    if valid.is_set(base + offset) {
                        let (lhs_v, rhs_v) = if $const_left { (c_val, a) } else { (a, c_val) };
                        let (v, ov) = if $is_add {
                            lhs_v.overflowing_add(rhs_v)
                        } else {
                            lhs_v.overflowing_sub(rhs_v)
                        };
                        if ov {
                            exn::bail!(VectorError::overflow("Integer arithmetic overflow"));
                        }
                        *d = v;
                    }
                }
            } else {
                for (&a, d) in a_rem.iter().zip(d_rem.iter_mut()) {
                    let (lhs_v, rhs_v) = if $const_left { (c_val, a) } else { (a, c_val) };
                    let (v, ov) = if $is_add {
                        lhs_v.overflowing_add(rhs_v)
                    } else {
                        lhs_v.overflowing_sub(rhs_v)
                    };
                    if ov {
                        exn::bail!(VectorError::overflow("Integer arithmetic overflow"));
                    }
                    *d = v;
                }
            }
        }};
    }

    // 64-lane branchless overflow-flag accumulation for integer Mul.
    macro_rules! branchless_int_64_ss {
        ($a:expr, $b:expr, $nulls:expr, $out:expr, $method:ident) => {{
            let a_s = $a;
            let b_s = $b;
            $out.resize(len, 0);
            let dst = $out.as_mut_slice();
            let (a_chunks, a_rem) = a_s.as_chunks::<64>();
            let (b_chunks, b_rem) = b_s.as_chunks::<64>();
            let (d_chunks, d_rem) = dst.as_chunks_mut::<64>();
            let full = a_chunks.len();
            if let Some(valid) = $nulls {
                for (chunk, ((aa, bb), dd)) in
                    a_chunks.iter().zip(b_chunks).zip(d_chunks).enumerate()
                {
                    let word = valid.get_word(chunk);
                    let mut ov_bits = 0u64;
                    for i in 0..64 {
                        let (v, ov) = aa[i].$method(bb[i]);
                        dd[i] = v;
                        ov_bits |= u64::from(ov) << i;
                    }
                    if (ov_bits & word) != 0 {
                        exn::bail!(VectorError::overflow("Integer arithmetic overflow"));
                    }
                }
                let base = full * 64;
                for (offset, ((&a, &b), d)) in
                    a_rem.iter().zip(b_rem).zip(d_rem.iter_mut()).enumerate()
                {
                    if valid.is_set(base + offset) {
                        let (v, ov) = a.$method(b);
                        if ov {
                            exn::bail!(VectorError::overflow("Integer arithmetic overflow"));
                        }
                        *d = v;
                    }
                }
            } else {
                for ((aa, bb), dd) in a_chunks.iter().zip(b_chunks).zip(d_chunks) {
                    let mut any_ov = 0u8;
                    for i in 0..64 {
                        let (v, ov) = aa[i].$method(bb[i]);
                        dd[i] = v;
                        any_ov |= u8::from(ov);
                    }
                    if any_ov != 0 {
                        exn::bail!(VectorError::overflow("Integer arithmetic overflow"));
                    }
                }
                for ((&a, &b), d) in a_rem.iter().zip(b_rem).zip(d_rem.iter_mut()) {
                    let (v, ov) = a.$method(b);
                    if ov {
                        exn::bail!(VectorError::overflow("Integer arithmetic overflow"));
                    }
                    *d = v;
                }
            }
        }};
    }

    macro_rules! branchless_int_64_sc {
        ($a:expr, $c:expr, $nulls:expr, $out:expr, $method:ident, $const_left:expr) => {{
            let a_s = $a;
            let c_val = $c;
            $out.resize(len, 0);
            let dst = $out.as_mut_slice();
            let (a_chunks, a_rem) = a_s.as_chunks::<64>();
            let (d_chunks, d_rem) = dst.as_chunks_mut::<64>();
            let full = a_chunks.len();
            if let Some(valid) = $nulls {
                for (chunk, (aa, dd)) in a_chunks.iter().zip(d_chunks).enumerate() {
                    let word = valid.get_word(chunk);
                    let mut ov_bits = 0u64;
                    for i in 0..64 {
                        let (v, ov) = if $const_left {
                            c_val.$method(aa[i])
                        } else {
                            aa[i].$method(c_val)
                        };
                        dd[i] = v;
                        ov_bits |= u64::from(ov) << i;
                    }
                    if (ov_bits & word) != 0 {
                        exn::bail!(VectorError::overflow("Integer arithmetic overflow"));
                    }
                }
                let base = full * 64;
                for (offset, (&a, d)) in a_rem.iter().zip(d_rem.iter_mut()).enumerate() {
                    if valid.is_set(base + offset) {
                        let (v, ov) = if $const_left {
                            c_val.$method(a)
                        } else {
                            a.$method(c_val)
                        };
                        if ov {
                            exn::bail!(VectorError::overflow("Integer arithmetic overflow"));
                        }
                        *d = v;
                    }
                }
            } else {
                for (aa, dd) in a_chunks.iter().zip(d_chunks) {
                    let mut any_ov = 0u8;
                    for i in 0..64 {
                        let (v, ov) = if $const_left {
                            c_val.$method(aa[i])
                        } else {
                            aa[i].$method(c_val)
                        };
                        dd[i] = v;
                        any_ov |= u8::from(ov);
                    }
                    if any_ov != 0 {
                        exn::bail!(VectorError::overflow("Integer arithmetic overflow"));
                    }
                }
                for (&a, d) in a_rem.iter().zip(d_rem.iter_mut()) {
                    let (v, ov) = if $const_left {
                        c_val.$method(a)
                    } else {
                        a.$method(c_val)
                    };
                    if ov {
                        exn::bail!(VectorError::overflow("Integer arithmetic overflow"));
                    }
                    *d = v;
                }
            }
        }};
    }

    macro_rules! integer_arith_lanes {
        ($kind:ident, $ty:ty, $signed:expr) => {{
            let mut out = MutableBuffer::<$ty>::with_capacity(len);
            let nulls = match (lhs_cast, rhs_cast) {
                (Vector::Constant(c), _) => {
                    let ScalarValue::$kind(left) = *c.value() else {
                        return Ok(Vector::new_null(target_dt, len));
                    };
                    let (right, nulls) = flat_prim_pair!($kind, rhs_cast);
                    let r_slice = right.as_slice();
                    match op {
                        BinaryOp::Add => simd_int_add_sub_sc!(
                            r_slice,
                            left,
                            nulls.as_ref(),
                            out,
                            $ty,
                            $signed,
                            true,
                            true
                        ),
                        BinaryOp::Sub => simd_int_add_sub_sc!(
                            r_slice,
                            left,
                            nulls.as_ref(),
                            out,
                            $ty,
                            $signed,
                            false,
                            true
                        ),
                        BinaryOp::Mul => branchless_int_64_sc!(
                            r_slice,
                            left,
                            nulls.as_ref(),
                            out,
                            overflowing_mul,
                            true
                        ),
                        BinaryOp::BitAnd => out.extend_exact(r_slice.iter().map(|&r| left & r)),
                        BinaryOp::BitOr => out.extend_exact(r_slice.iter().map(|&r| left | r)),
                        BinaryOp::BitXor => out.extend_exact(r_slice.iter().map(|&r| left ^ r)),
                        _ => {
                            for (i, &r) in r_slice.iter().enumerate() {
                                out.push(if nulls.as_ref().is_none_or(|n| n.is_set(i)) {
                                    checked_integer_op!(op, left, r)
                                } else {
                                    0
                                });
                            }
                        }
                    }
                    nulls
                }
                (_, Vector::Constant(c)) => {
                    let ScalarValue::$kind(right) = *c.value() else {
                        return Ok(Vector::new_null(target_dt, len));
                    };
                    let (left, nulls) = flat_prim_pair!($kind, lhs_cast);
                    let l_slice = left.as_slice();
                    match op {
                        BinaryOp::Add => simd_int_add_sub_sc!(
                            l_slice,
                            right,
                            nulls.as_ref(),
                            out,
                            $ty,
                            $signed,
                            true,
                            false
                        ),
                        BinaryOp::Sub => simd_int_add_sub_sc!(
                            l_slice,
                            right,
                            nulls.as_ref(),
                            out,
                            $ty,
                            $signed,
                            false,
                            false
                        ),
                        BinaryOp::Mul => branchless_int_64_sc!(
                            l_slice,
                            right,
                            nulls.as_ref(),
                            out,
                            overflowing_mul,
                            false
                        ),
                        BinaryOp::BitAnd => out.extend_exact(l_slice.iter().map(|&l| l & right)),
                        BinaryOp::BitOr => out.extend_exact(l_slice.iter().map(|&l| l | right)),
                        BinaryOp::BitXor => out.extend_exact(l_slice.iter().map(|&l| l ^ right)),
                        _ => {
                            for (i, &l) in l_slice.iter().enumerate() {
                                out.push(if nulls.as_ref().is_none_or(|n| n.is_set(i)) {
                                    checked_integer_op!(op, l, right)
                                } else {
                                    0
                                });
                            }
                        }
                    }
                    nulls
                }
                _ => {
                    let (left, left_nulls) = flat_prim_pair!($kind, lhs_cast);
                    let (right, right_nulls) = flat_prim_pair!($kind, rhs_cast);
                    let nulls = combine_nulls(left_nulls.as_ref(), right_nulls.as_ref());
                    let l_slice = left.as_slice();
                    let r_slice = right.as_slice();
                    match op {
                        BinaryOp::Add => simd_int_add_sub_ss!(
                            l_slice,
                            r_slice,
                            nulls.as_ref(),
                            out,
                            $ty,
                            $signed,
                            true
                        ),
                        BinaryOp::Sub => simd_int_add_sub_ss!(
                            l_slice,
                            r_slice,
                            nulls.as_ref(),
                            out,
                            $ty,
                            $signed,
                            false
                        ),
                        BinaryOp::Mul => branchless_int_64_ss!(
                            l_slice,
                            r_slice,
                            nulls.as_ref(),
                            out,
                            overflowing_mul
                        ),
                        BinaryOp::BitAnd => {
                            out.extend_exact(l_slice.iter().zip(r_slice).map(|(&l, &r)| l & r))
                        }
                        BinaryOp::BitOr => {
                            out.extend_exact(l_slice.iter().zip(r_slice).map(|(&l, &r)| l | r))
                        }
                        BinaryOp::BitXor => {
                            out.extend_exact(l_slice.iter().zip(r_slice).map(|(&l, &r)| l ^ r))
                        }
                        _ => {
                            for (i, (&l, &r)) in l_slice.iter().zip(r_slice).enumerate() {
                                out.push(if nulls.as_ref().is_none_or(|n| n.is_set(i)) {
                                    checked_integer_op!(op, l, r)
                                } else {
                                    0
                                });
                            }
                        }
                    }
                    nulls
                }
            };
            Vector::Flat(FlatVector::$kind {
                values: out.freeze(),
                nulls,
            })
        }};
    }

    // Dispatch broadcasts once for floating-point kernels.
    macro_rules! arithmetic_lanes {
        ($kind:ident, $ty:ty, $kernel:ident) => {{
            let mut out = MutableBuffer::<$ty>::with_capacity(len);
            let nulls = match (lhs_cast, rhs_cast) {
                (Vector::Constant(c), _) => {
                    let ScalarValue::$kind(left) = *c.value() else {
                        return Ok(Vector::new_null(target_dt, len));
                    };
                    let (right, nulls) = flat_prim_pair!($kind, rhs_cast);
                    $kernel!(
                        std::iter::repeat_n(left, len).zip(right.as_slice().iter().copied()),
                        nulls.as_ref(),
                        out
                    );
                    nulls
                }
                (_, Vector::Constant(c)) => {
                    let ScalarValue::$kind(right) = *c.value() else {
                        return Ok(Vector::new_null(target_dt, len));
                    };
                    let (left, nulls) = flat_prim_pair!($kind, lhs_cast);
                    $kernel!(
                        left.as_slice()
                            .iter()
                            .copied()
                            .zip(std::iter::repeat_n(right, len)),
                        nulls.as_ref(),
                        out
                    );
                    nulls
                }
                _ => {
                    let (left, left_nulls) = flat_prim_pair!($kind, lhs_cast);
                    let (right, right_nulls) = flat_prim_pair!($kind, rhs_cast);
                    let nulls = combine_nulls(left_nulls.as_ref(), right_nulls.as_ref());
                    $kernel!(
                        left.as_slice()
                            .iter()
                            .copied()
                            .zip(right.as_slice().iter().copied()),
                        nulls.as_ref(),
                        out
                    );
                    nulls
                }
            };
            Vector::Flat(FlatVector::$kind {
                values: out.freeze(),
                nulls,
            })
        }};
    }

    macro_rules! float_lanes {
        ($pairs:expr, $nulls:expr, $out:expr) => {{
            match op {
                BinaryOp::Add => $out.extend_exact($pairs.map(|(a, b)| a + b)),
                BinaryOp::Sub => $out.extend_exact($pairs.map(|(a, b)| a - b)),
                BinaryOp::Mul => $out.extend_exact($pairs.map(|(a, b)| a * b)),
                BinaryOp::Div => $out.extend_exact($pairs.map(|(a, b)| a / b)),
                BinaryOp::IntDiv => {
                    for (i, (a, b)) in $pairs.enumerate() {
                        $out.push(if $nulls.is_some_and(|valid| !valid.is_set(i)) {
                            0.0
                        } else if b == 0.0 {
                            exn::bail!(VectorError::division_by_zero("Division by zero"));
                        } else {
                            let q = (a / b).trunc();
                            if q == 0.0 { 0.0 } else { q }
                        });
                    }
                }
                BinaryOp::Mod => {
                    for (i, (a, b)) in $pairs.enumerate() {
                        $out.push(if $nulls.is_some_and(|valid| !valid.is_set(i)) {
                            0.0
                        } else {
                            a % b
                        });
                    }
                }
                _ => unreachable!(),
            }
        }};
    }

    let out = match target_dt {
        DataType::Int8 => integer_arith_lanes!(Int8, i8, true),
        DataType::Int16 => integer_arith_lanes!(Int16, i16, true),
        DataType::Int32 => integer_arith_lanes!(Int32, i32, true),
        DataType::Int64 => integer_arith_lanes!(Int64, i64, true),
        DataType::UInt8 => integer_arith_lanes!(UInt8, u8, false),
        DataType::UInt16 => integer_arith_lanes!(UInt16, u16, false),
        DataType::UInt32 => integer_arith_lanes!(UInt32, u32, false),
        DataType::UInt64 => integer_arith_lanes!(UInt64, u64, false),
        DataType::Float32 => arithmetic_lanes!(Float32, f32, float_lanes),
        DataType::Float64 => arithmetic_lanes!(Float64, f64, float_lanes),
        DataType::Null => Vector::new_null(DataType::Null, len),
        other => exn::bail!(VectorError::type_mismatch(format!(
            "Arithmetic not supported on {other:?}"
        ))),
    };
    Ok(out)
}

fn eval_scalar_arith(
    l: &ScalarValue,
    op: BinaryOp,
    r: &ScalarValue,
) -> exn::Result<ScalarValue, VectorError> {
    if l.is_null() || r.is_null() {
        let dt = DataType::coerce(&l.data_type(), &r.data_type()).unwrap_or(DataType::Null);
        return Ok(ScalarValue::Null(dt));
    }
    let dt = DataType::coerce(&l.data_type(), &r.data_type())
        .ok_or_else(|| VectorError::type_mismatch(format!("Cannot apply {op} to {l} and {r}")))?;
    let lc = l.cast_to(&dt).map_err(VectorError::from)?;
    let rc = r.cast_to(&dt).map_err(VectorError::from)?;
    macroweave::splice!(
        Var in [Int8, Int16, Int32, Int64, UInt8, UInt16, UInt32, UInt64] {
            match (&lc, &rc) {
                #( (ScalarValue::Var(a), ScalarValue::Var(b)) =>
                    return Ok(ScalarValue::Var(checked_integer_op!(op, *a, *b))), )*
                _ => {}
            }
        }
    );
    macroweave::splice!(
        FltVar in [Float32, Float64] {
            match (lc, rc) {
                #(
                    (ScalarValue::FltVar(a), ScalarValue::FltVar(b)) => Ok(ScalarValue::FltVar(match op {
                        BinaryOp::Add => a + b,
                        BinaryOp::Sub => a - b,
                        BinaryOp::Mul => a * b,
                        BinaryOp::Div => a / b,
                        BinaryOp::IntDiv if b == 0.0 => {
                            exn::bail!(VectorError::division_by_zero("Division by zero"));
                        }
                        BinaryOp::IntDiv => {
                            let q = (a / b).trunc();
                            if q == 0.0 { 0.0 } else { q }
                        }
                        BinaryOp::Mod => a % b,
                        _ => unreachable!(),
                    })),
                )*
                _ => exn::bail!(VectorError::type_mismatch(format!(
                    "Unsupported arithmetic operands {l} {op} {r}"
                ))),
            }
        }
    )
}

#[inline]
fn eval_checked_int_slice<T: Copy + Default + Send + Sync + 'static>(
    values: &[T],
    nulls: Option<&Bitmap>,
    overflow_msg: &str,
    mut f: impl FnMut(T) -> Option<T>,
) -> exn::Result<goose_vector::buffer::AlignedBuffer<T>, VectorError> {
    let mut out = MutableBuffer::with_capacity(values.len());
    for (i, &v) in values.iter().enumerate() {
        if nulls.is_none_or(|n| n.is_set(i)) {
            let res = f(v).ok_or_else(|| VectorError::overflow(overflow_msg))?;
            out.push(res);
        } else {
            out.push(T::default());
        }
    }
    Ok(out.freeze())
}

macro_rules! eval_signed_unary {
    (
        $vec:expr,
        op_name: $op_name:literal,
        int_overflow: $int_overflow:literal,
        dec_overflow: $dec_overflow:literal,
        int_fn: $int_fn:ident,
        f32_fn: $f32_fn:expr,
        f64_fn: $f64_fn:expr
    ) => {{
        let vec = $vec;
        let f32_fn = $f32_fn;
        let f64_fn = $f64_fn;
        if let Vector::Constant(c) = vec {
            if c.value().is_null() || c.len == 0 {
                return Ok(vec.clone());
            }
            let v = match c.value() {
                ScalarValue::Int8(x) => x
                    .$int_fn()
                    .map(ScalarValue::Int8)
                    .ok_or_else(|| VectorError::overflow($int_overflow))?,
                ScalarValue::Int16(x) => x
                    .$int_fn()
                    .map(ScalarValue::Int16)
                    .ok_or_else(|| VectorError::overflow($int_overflow))?,
                ScalarValue::Int32(x) => x
                    .$int_fn()
                    .map(ScalarValue::Int32)
                    .ok_or_else(|| VectorError::overflow($int_overflow))?,
                ScalarValue::Int64(x) => x
                    .$int_fn()
                    .map(ScalarValue::Int64)
                    .ok_or_else(|| VectorError::overflow($int_overflow))?,
                ScalarValue::Decimal128(x, p, s) => x
                    .$int_fn()
                    .map(|v| ScalarValue::Decimal128(v, *p, *s))
                    .ok_or_else(|| VectorError::overflow($dec_overflow))?,
                ScalarValue::Float32(x) => ScalarValue::Float32(f32_fn(*x)),
                ScalarValue::Float64(x) => ScalarValue::Float64(f64_fn(*x)),
                other => exn::bail!(VectorError::type_mismatch(format!(
                    "{} not supported on {other}",
                    $op_name
                ))),
            };
            return Ok(Vector::new_constant(v, c.len));
        }
        if matches!(vec.data_type(), DataType::Decimal(..)) {
            let FlatVector::Decimal128 {
                values,
                precision,
                scale,
                nulls,
            } = vec.to_flat()
            else {
                unreachable!()
            };
            let frozen = eval_checked_int_slice(
                values.as_slice(),
                nulls.as_ref(),
                $dec_overflow,
                i128::$int_fn,
            )?;
            return Ok(Vector::Flat(FlatVector::Decimal128 {
                values: frozen,
                precision,
                scale,
                nulls,
            }));
        }
        let out = match vec.to_flat() {
            FlatVector::Int8 { values, nulls } => FlatVector::Int8 {
                values: eval_checked_int_slice(
                    values.as_slice(),
                    nulls.as_ref(),
                    $int_overflow,
                    i8::$int_fn,
                )?,
                nulls,
            },
            FlatVector::Int16 { values, nulls } => FlatVector::Int16 {
                values: eval_checked_int_slice(
                    values.as_slice(),
                    nulls.as_ref(),
                    $int_overflow,
                    i16::$int_fn,
                )?,
                nulls,
            },
            FlatVector::Int32 { values, nulls } => FlatVector::Int32 {
                values: eval_checked_int_slice(
                    values.as_slice(),
                    nulls.as_ref(),
                    $int_overflow,
                    i32::$int_fn,
                )?,
                nulls,
            },
            FlatVector::Int64 { values, nulls } => FlatVector::Int64 {
                values: eval_checked_int_slice(
                    values.as_slice(),
                    nulls.as_ref(),
                    $int_overflow,
                    i64::$int_fn,
                )?,
                nulls,
            },
            FlatVector::Float32 { values, nulls } => {
                let mut mb = MutableBuffer::with_capacity(values.len());
                for &v in values.as_slice() {
                    mb.push(f32_fn(v));
                }
                FlatVector::Float32 {
                    values: mb.freeze(),
                    nulls,
                }
            }
            FlatVector::Float64 { values, nulls } => {
                let mut mb = MutableBuffer::with_capacity(values.len());
                for &v in values.as_slice() {
                    mb.push(f64_fn(v));
                }
                FlatVector::Float64 {
                    values: mb.freeze(),
                    nulls,
                }
            }
            other => exn::bail!(VectorError::type_mismatch(format!(
                "{} not supported on {:?}",
                $op_name,
                other.data_type()
            ))),
        };
        Ok(Vector::Flat(out))
    }};
}

pub fn eval_unary_neg(vec: &Vector) -> exn::Result<Vector, VectorError> {
    if let Vector::Dictionary(d) = vec
        && d.values.len() < d.indices.len()
        && let Ok(Vector::Flat(flat)) = eval_unary_neg(&d.values.to_vector())
        && flat.len() == d.values.len()
    {
        return Ok(Vector::Dictionary(DictionaryVector {
            indices: d.indices.clone(),
            values: Arc::new(flat),
            nulls: d.nulls.clone(),
        }));
    }
    eval_signed_unary!(
        vec,
        op_name: "Negation",
        int_overflow: "Integer negation overflow",
        dec_overflow: "Decimal negation overflow",
        int_fn: checked_neg,
        f32_fn: |v: f32| -v,
        f64_fn: |v: f64| -v
    )
}

pub fn eval_abs(vec: &Vector) -> exn::Result<Vector, VectorError> {
    if vec.data_type().is_unsigned_integer() {
        return Ok(vec.clone());
    }
    if let Vector::Dictionary(d) = vec
        && d.values.len() < d.indices.len()
        && let Ok(Vector::Flat(flat)) = eval_abs(&d.values.to_vector())
        && flat.len() == d.values.len()
    {
        return Ok(Vector::Dictionary(DictionaryVector {
            indices: d.indices.clone(),
            values: Arc::new(flat),
            nulls: d.nulls.clone(),
        }));
    }
    eval_signed_unary!(
        vec,
        op_name: "ABS",
        int_overflow: "Integer abs overflow",
        dec_overflow: "Decimal abs overflow",
        int_fn: checked_abs,
        f32_fn: f32::abs,
        f64_fn: f64::abs
    )
}

pub fn eval_bit_not(vec: &Vector) -> exn::Result<Vector, VectorError> {
    if vec.data_type() == DataType::Null {
        return Ok(vec.clone());
    }
    if let Vector::Dictionary(d) = vec
        && d.values.len() < d.indices.len()
        && let Ok(Vector::Flat(flat)) = eval_bit_not(&d.values.to_vector())
        && flat.len() == d.values.len()
    {
        return Ok(Vector::Dictionary(DictionaryVector {
            indices: d.indices.clone(),
            values: Arc::new(flat),
            nulls: d.nulls.clone(),
        }));
    }
    macroweave::splice!(
        Var in [Int8, Int16, Int32, Int64, UInt8, UInt16, UInt32, UInt64] {{
            if let Vector::Constant(c) = vec {
                return match c.value() {
                    #(ScalarValue::Var(v) => Ok(Vector::new_constant(ScalarValue::Var(!v), c.len)),)*
                    ScalarValue::Null(dt) if dt.is_integer() => Ok(vec.clone()),
                    _ => exn::bail!(VectorError::type_mismatch("Bitwise NOT requires an integer")),
                };
            }
            match vec.try_to_flat()? {
                #(FlatVector::Var { values, nulls } => {
                    let mut out = MutableBuffer::with_capacity(values.len());
                    for value in values.iter() { out.push(!value); }
                    Ok(Vector::Flat(FlatVector::Var { values: out.freeze(), nulls }))
                },)*
                _ => exn::bail!(VectorError::type_mismatch("Bitwise NOT requires an integer")),
            }
        }}
    )
}
