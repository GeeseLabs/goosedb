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

//! Fixed-point decimal arithmetic kernels and coefficient bounds.

use std::borrow::Cow;

use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_vector::Decimal128;
use goose_vector::Decimal128Type;
use goose_vector::DecimalMeta;
use goose_vector::Int32Type;
use goose_vector::Int64Type;
use goose_vector::SelectivityVector;
use goose_vector::bitmap::Bitmap;
use goose_vector::bitmap::combine_nulls;
use goose_vector::buffer::MutableBuffer;
use goose_vector::error::VectorError;
use goose_vector::vector::FlatVector;
use goose_vector::vector::Vector;

use crate::error::FunctionError;
use crate::kernels::arith::FloatCanonical;
use crate::kernels::arith::flatten_dictionary;
use crate::kernels::cast::cast_vector;
use crate::kernels::cast::eval_cast;
use crate::kernels::cmp_words::FloatValues;
use crate::vectorize::vectorize_1;
use crate::vectorize::vectorize_2_fallible;

// Read native coefficients without constructing a scalar for every operand.
#[derive(Clone, Copy)]
pub(crate) enum Coefficients<'a> {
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
    pub(crate) fn from_vector(v: &'a Vector) -> Option<(Self, i8)> {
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
    pub(crate) fn get(&self, i: usize) -> i128 {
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
#[cfg(feature = "test-utils")]
pub fn try_adjusted_decimal_product(
    factor: &Vector,
    input: &Vector,
    literal: &ScalarValue,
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
    literal: &ScalarValue,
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

pub(crate) fn eval_decimal_binary(
    lhs: &Vector,
    op: BinaryOp,
    rhs: &Vector,
) -> exn::Result<Vector, VectorError> {
    let len = lhs.len();
    let lt = lhs.data_type();
    let rt = rhs.data_type();
    let dt = goose_ir::decimal::arithmetic_type(&lt, op, &rt)
        .ok_or_else(|| VectorError::type_mismatch("Incompatible decimal operands"))?;
    if len == 0 {
        return Ok(Vector::new_null(dt, 0));
    }
    if let (Vector::Constant(a), Vector::Constant(b)) = (lhs, rhs) {
        return Ok(Vector::new_constant(
            goose_ir::decimal::arithmetic(a.value(), op, b.value()).map_err(VectorError::from)?,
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
            if op == BinaryOp::Div && !lt.is_float() && !rt.is_float() && y == 0.0 {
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
                            ((slice[i] as i64) as f64 / denom).canonicalize_nan()
                        })
                    } else if *scale == 0 {
                        goose_vector::AlignedBuffer::from_fn(len, |i| {
                            ((slice[i] as i64) as f64 / y).canonicalize_nan()
                        })
                    } else {
                        goose_vector::AlignedBuffer::from_fn(len, |i| {
                            (((slice[i] as i64) as f64 / d) / y).canonicalize_nan()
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
                BinaryOp::Add => {
                    goose_vector::AlignedBuffer::from_fn(len, |i| (slice[i] + y).canonicalize_nan())
                }
                BinaryOp::Sub => {
                    goose_vector::AlignedBuffer::from_fn(len, |i| (slice[i] - y).canonicalize_nan())
                }
                BinaryOp::Mul => {
                    goose_vector::AlignedBuffer::from_fn(len, |i| (slice[i] * y).canonicalize_nan())
                }
                BinaryOp::Div => {
                    goose_vector::AlignedBuffer::from_fn(len, |i| (slice[i] / y).canonicalize_nan())
                }
                BinaryOp::Mod => {
                    goose_vector::AlignedBuffer::from_fn(len, |i| (slice[i] % y).canonicalize_nan())
                }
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
                    BinaryOp::Add => (x + y).canonicalize_nan(),
                    BinaryOp::Sub => (x - y).canonicalize_nan(),
                    BinaryOp::Mul => (x * y).canonicalize_nan(),
                    BinaryOp::Div if !lt.is_float() && !rt.is_float() && y == 0.0 => {
                        exn::bail!(VectorError::division_by_zero("Division by zero"));
                    }
                    BinaryOp::Div => (x / y).canonicalize_nan(),
                    BinaryOp::Mod => (x % y).canonicalize_nan(),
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
    Ok(Vector::Flat(FlatVector::Decimal128 {
        values: out.freeze(),
        precision,
        scale,
        nulls,
    }))
}

pub(crate) fn eval_fixed_decimal(
    lhs: &Vector,
    op: BinaryOp,
    rhs: &Vector,
    active: Option<&SelectivityVector>,
    p: u8,
    s: i8,
) -> exn::Result<Vector, FunctionError> {
    let l_vec = coerce_to_decimal_input(lhs, active)?;
    let r_vec = coerce_to_decimal_input(rhs, active)?;
    let l_dec = l_vec
        .view::<Decimal128Type>()
        .ok_or_else(|| FunctionError::type_mismatch("Expected Decimal128"))?;
    let r_dec = r_vec
        .view::<Decimal128Type>()
        .ok_or_else(|| FunctionError::type_mismatch("Expected Decimal128"))?;
    let l_meta = l_dec.meta();
    let r_meta = r_dec.meta();
    vectorize_2_fallible::<Decimal128Type, Decimal128Type, Decimal128Type, _>(
        l_dec,
        r_dec,
        active,
        DecimalMeta::new(p, s),
        |a, b| {
            let coeff = goose_ir::decimal::fixed_arithmetic(
                (a.0, l_meta.scale),
                op,
                (b.0, r_meta.scale),
                p,
                s,
            )
            .map_err(FunctionError::from_ir)?;
            Ok(Decimal128(coeff))
        },
    )
}

fn coerce_to_decimal_input<'a>(
    vec: &'a Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<Cow<'a, Vector>, FunctionError> {
    match vec.data_type() {
        DataType::Decimal(..) => Ok(Cow::Borrowed(vec)),
        DataType::Int32 => {
            let c = vec
                .view::<Int32Type>()
                .ok_or_else(|| FunctionError::type_mismatch("Expected Int32"))?;
            Ok(Cow::Owned(vectorize_1::<Int32Type, Decimal128Type, _>(
                c,
                active,
                DecimalMeta::new(10, 0),
                |v| Decimal128(i128::from(v.0)),
            )))
        }
        DataType::Int64 => {
            let c = vec
                .view::<Int64Type>()
                .ok_or_else(|| FunctionError::type_mismatch("Expected Int64"))?;
            Ok(Cow::Owned(vectorize_1::<Int64Type, Decimal128Type, _>(
                c,
                active,
                DecimalMeta::new(19, 0),
                |v| Decimal128(i128::from(v.0)),
            )))
        }
        ref dt if dt.is_integer() => {
            let (p, s) = goose_ir::decimal::parts(dt).expect("integer precision");
            Ok(Cow::Owned(eval_cast(
                vec,
                active,
                &DataType::Decimal(p, s),
            )?))
        }
        other => Err(exn::Exn::new(FunctionError::type_mismatch(format!(
            "Expected fixed-point numeric operand, got {other}"
        )))),
    }
}
