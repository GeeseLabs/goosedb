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

/// Evaluate a non-NULL broadcast against each dictionary entry once and reuse the
/// codes. An entry may be unreferenced. If any entry fails (for example a zero
/// divisor or an overflow), returns `None` so the caller evaluates only the
/// referenced rows and reports exactly the errors that those rows produce.
pub fn eval_dictionary_broadcast(lhs: &Vector, op: BinaryOp, rhs: &Vector) -> Option<Vector> {
    if !op.is_arithmetic() {
        return None;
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
    let lhs_cast = if lhs.data_type() != target_dt {
        cast_vector(lhs, &target_dt)?
    } else {
        lhs.clone()
    };
    let rhs_cast = if rhs.data_type() != target_dt {
        cast_vector(rhs, &target_dt)?
    } else {
        rhs.clone()
    };

    macro_rules! flat_prim_pair {
        ($variant:ident, $lvec:expr) => {{
            let l_holder;
            let (l_vals, l_nulls) = match &$lvec {
                Vector::Flat(FlatVector::$variant { values, nulls }) => {
                    (values.clone(), nulls.clone())
                }
                _ => {
                    l_holder = $lvec.to_flat();
                    let FlatVector::$variant { values, nulls } = l_holder else {
                        unreachable!()
                    };
                    (values, nulls)
                }
            };
            (l_vals, l_nulls)
        }};
    }

    macro_rules! checked_pairs {
        ($pairs:expr, $nulls:expr, $out:expr, $method:ident) => {{
            let mut overflow = false;
            if let Some(valid) = $nulls {
                $out.resize(len, 0);
                let slots = $out.as_mut_slice().iter_mut().zip($pairs);
                for (i, (slot, (a, b))) in slots.enumerate() {
                    if valid.is_set(i) {
                        let (value, failed) = a.$method(b);
                        *slot = value;
                        overflow |= failed;
                    }
                }
            } else {
                $out.extend_exact($pairs.map(|(a, b)| {
                    let (value, failed) = a.$method(b);
                    overflow |= failed;
                    value
                }));
            }
            if overflow {
                exn::bail!(VectorError::overflow("Integer arithmetic overflow"));
            }
        }};
    }

    // Dispatch broadcasts once and keep operand order for checked and
    // noncommutative operations. Only the varying operand needs a slice.
    macro_rules! arithmetic_lanes {
        ($kind:ident, $ty:ty, $kernel:ident) => {{
            let mut out = MutableBuffer::<$ty>::with_capacity(len);
            let nulls = match (&lhs_cast, &rhs_cast) {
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

    macro_rules! integer_lanes {
        ($pairs:expr, $nulls:expr, $out:expr) => {{
            match op {
                BinaryOp::Add => checked_pairs!($pairs, $nulls, $out, overflowing_add),
                BinaryOp::Sub => checked_pairs!($pairs, $nulls, $out, overflowing_sub),
                BinaryOp::Mul => checked_pairs!($pairs, $nulls, $out, overflowing_mul),
                BinaryOp::IntDiv | BinaryOp::Mod => checked_lanes!($pairs, $nulls, $out),
                _ => unreachable!(),
            }
        }};
    }

    macro_rules! float_lanes {
        ($pairs:expr, $nulls:expr, $out:expr) => {{
            match op {
                BinaryOp::Add => $out.extend_exact($pairs.map(|(a, b)| a + b)),
                BinaryOp::Sub => $out.extend_exact($pairs.map(|(a, b)| a - b)),
                BinaryOp::Mul => $out.extend_exact($pairs.map(|(a, b)| a * b)),
                BinaryOp::Div | BinaryOp::Mod => {
                    for (i, (a, b)) in $pairs.enumerate() {
                        $out.push(if $nulls.is_some_and(|valid| !valid.is_set(i)) {
                            0.0
                        } else if op == BinaryOp::Div {
                            a / b
                        } else {
                            a % b
                        });
                    }
                }
                _ => unreachable!(),
            }
        }};
    }

    macro_rules! checked_lanes {
        ($pairs:expr, $nulls:expr, $out:expr) => {{
            for (i, (a, b)) in $pairs.enumerate() {
                $out.push(if $nulls.is_none_or(|n| n.is_set(i)) {
                    checked_integer_op!(op, a, b)
                } else {
                    0
                });
            }
        }};
    }

    let out = match target_dt {
        DataType::Int8 => arithmetic_lanes!(Int8, i8, checked_lanes),
        DataType::Int16 => arithmetic_lanes!(Int16, i16, checked_lanes),
        DataType::UInt8 => arithmetic_lanes!(UInt8, u8, checked_lanes),
        DataType::UInt16 => arithmetic_lanes!(UInt16, u16, checked_lanes),
        DataType::UInt32 => arithmetic_lanes!(UInt32, u32, checked_lanes),
        DataType::UInt64 => arithmetic_lanes!(UInt64, u64, checked_lanes),
        DataType::Int32 if op.is_bitwise() => arithmetic_lanes!(Int32, i32, checked_lanes),
        DataType::Int64 if op.is_bitwise() => arithmetic_lanes!(Int64, i64, checked_lanes),
        DataType::Int32 => arithmetic_lanes!(Int32, i32, integer_lanes),
        DataType::Int64 => arithmetic_lanes!(Int64, i64, integer_lanes),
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
