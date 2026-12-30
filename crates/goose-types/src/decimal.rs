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

//! Fixed-point SQL arithmetic. SQL types require nonnegative scales. Raw coefficients can have
//! signed scales.
use std::cmp::Ordering;

use goose_common::IrError;

use crate::DataType;

/// Largest supported decimal precision and scale.
const MAX_PRECISION: u8 = 38;

/// Exclusive coefficient magnitude bound for a 38-digit decimal.
const MAX_COEFFICIENT_EXCLUSIVE: u128 = 10u128.pow(MAX_PRECISION as u32);

pub fn decimal_type(precision: i32, scale: i32) -> Result<DataType, IrError> {
    if !(1..=i32::from(MAX_PRECISION)).contains(&precision) || !(0..=precision).contains(&scale) {
        return Err(IrError::invalid_decimal(format!(
            "Invalid DECIMAL({precision},{scale})"
        )));
    }
    Ok(DataType::Decimal(precision as u8, scale as i8))
}

/// Validates a self-describing decimal whose precision is not recorded, such as a
/// `Variant` decimal: the scale lies in `0..=38` and the coefficient has at most 38 digits.
pub fn check_unbounded(value: i128, scale: i8) -> Result<(), IrError> {
    if !(0..=MAX_PRECISION as i8).contains(&scale) {
        return Err(IrError::invalid_decimal(format!(
            "Decimal scale {scale} is outside 0..={MAX_PRECISION}"
        )));
    }
    if value.unsigned_abs() >= MAX_COEFFICIENT_EXCLUSIVE {
        return Err(IrError::overflow(format!(
            "Decimal coefficient exceeds {MAX_PRECISION} digits"
        )));
    }
    Ok(())
}

pub fn checked_coefficient(value: i128, p: u8, s: i8) -> Result<i128, IrError> {
    decimal_type(p.into(), s.into())?;
    if value.unsigned_abs() >= 10u128.pow(u32::from(p)) {
        return Err(IrError::overflow(format!("DECIMAL({p},{s}) overflow")));
    }
    Ok(value)
}

pub fn rescale(value: i128, from: i8, to: i8) -> Result<i128, IrError> {
    if value == 0 || from == to {
        return Ok(value);
    }
    let factor = 10i128.checked_pow(from.abs_diff(to).into());
    if from < to {
        return factor
            .and_then(|n| value.checked_mul(n))
            .ok_or_else(|| IrError::overflow("DECIMAL overflow"));
    }
    // Every i128 magnitude is less than half of 10^39.
    let Some(divisor) = factor else { return Ok(0) };
    let rounded = (value % divisor).unsigned_abs() >= divisor as u128 / 2;
    Ok(value / divisor + if rounded { value.signum() } else { 0 })
}

pub fn normalize(mut value: i128, mut scale: i8) -> (i128, i8) {
    while scale > 0 && value % 10 == 0 {
        value /= 10;
        scale -= 1;
    }
    (value, scale)
}

pub fn compare(a: i128, sa: i8, b: i128, sb: i8) -> Ordering {
    if sa == sb {
        return a.cmp(&b);
    }
    if sa < sb {
        return compare(b, sb, a, sa).reverse();
    }
    let Some(divisor) = 10i128.checked_pow(sa.abs_diff(sb).into()) else {
        return 0.cmp(&b).then_with(|| a.cmp(&0));
    };
    (a / divisor).cmp(&b).then_with(|| (a % divisor).cmp(&0))
}

pub fn format(value: i128, scale: i8) -> String {
    let mut out = String::with_capacity(42);
    write_decimal(value, scale, &mut out).expect("write to String");
    out
}

pub fn write_decimal(
    value: i128,
    scale: i8,
    out: &mut (impl std::fmt::Write + ?Sized),
) -> std::fmt::Result {
    if scale <= 0 {
        write!(out, "{value}")?;
        if value != 0 {
            for _ in 0..scale.unsigned_abs() {
                out.write_char('0')?;
            }
        }
        return Ok(());
    }
    let mag = value.unsigned_abs();
    let Some(base) = 10u128.checked_pow(scale as u32) else {
        let sign = if value < 0 { "-" } else { "" };
        return write!(out, "{sign}0.{mag:0width$}", width = scale as usize);
    };
    write!(
        out,
        "{}{}.{:0width$}",
        if value < 0 { "-" } else { "" },
        mag / base,
        mag % base,
        width = scale as usize
    )
}

pub fn parse_coefficient(text: &str, p: u8, s: i8) -> Result<i128, IrError> {
    decimal_type(p.into(), s.into())?;
    let text = text.trim();
    let negative = text.starts_with('-');
    let unsigned = text.strip_prefix(['+', '-']).unwrap_or(text);
    let (mantissa, exp) = match unsigned.split_once(['e', 'E']) {
        Some((m, e)) => (
            m,
            parse_exponent(e).ok_or_else(|| {
                IrError::invalid_decimal(format!("Invalid decimal exponent in '{text}'"))
            })?,
        ),
        None => (unsigned, 0),
    };
    let (whole, frac) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    if (whole.is_empty() && frac.is_empty())
        || !whole
            .bytes()
            .chain(frac.bytes())
            .all(|b| b.is_ascii_digit())
    {
        return Err(IrError::invalid_decimal(format!(
            "Invalid decimal '{text}'"
        )));
    }
    let digits = whole.bytes().chain(frac.bytes());
    let Some(first) = digits.clone().position(|d| d != b'0') else {
        return checked_coefficient(0, p, s);
    };
    let keep = whole.len() as i64 + exp + i64::from(s) - first as i64;
    if keep < 0 {
        return checked_coefficient(0, p, s);
    }
    if keep > i64::from(p) {
        return Err(IrError::overflow(format!("DECIMAL({p},{s}) overflow")));
    }
    let mut significant = digits.skip(first);
    let mut value = 0i128;
    for _ in 0..keep {
        value = value * 10 + i128::from(significant.next().unwrap_or(b'0') - b'0');
    }
    if significant.next().is_some_and(|d| d >= b'5') {
        value += 1;
    }
    checked_coefficient(if negative { -value } else { value }, p, s)
}

/// Exponent magnitudes beyond this bound shift every digit of any input outside 38 digits,
/// so they saturate here and still yield an overflow error or a zero coefficient.
const MAX_EXPONENT_MAGNITUDE: i64 = 1 << 40;

/// Parses a signed decimal exponent of ASCII digits, saturating its magnitude.
fn parse_exponent(text: &str) -> Option<i64> {
    let digits = text.strip_prefix(['+', '-']).unwrap_or(text);
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let magnitude = digits
        .parse::<i64>()
        .map_or(MAX_EXPONENT_MAGNITUDE, |n| n.min(MAX_EXPONENT_MAGNITUDE));
    Some(if text.starts_with('-') {
        -magnitude
    } else {
        magnitude
    })
}

pub fn parts(dt: &DataType) -> Option<(u8, i8)> {
    match dt {
        DataType::Decimal(p, s) => Some((*p, *s)),
        DataType::Int8 | DataType::UInt8 => Some((3, 0)),
        DataType::Int16 | DataType::UInt16 => Some((5, 0)),
        DataType::Int32 | DataType::UInt32 => Some((10, 0)),
        DataType::Int64 => Some((19, 0)),
        DataType::UInt64 => Some((20, 0)),
        _ => None,
    }
}

/// Decode a signed, big-endian two's-complement coefficient used in Parquet and Iceberg.
pub fn from_be_bytes(bytes: &[u8]) -> Result<i128, IrError> {
    let first = *bytes
        .first()
        .ok_or_else(|| IrError::invalid_decimal("Empty decimal encoding"))?;
    let mut bytes = bytes;
    while bytes.len() > 16
        && ((bytes[0] == 0 && bytes[1] < 128) || (bytes[0] == 255 && bytes[1] >= 128))
    {
        bytes = &bytes[1..];
    }
    if bytes.len() > 16 {
        return Err(IrError::overflow("Encoded decimal overflows i128"));
    }
    let mut buf = if first >= 128 { [255; 16] } else { [0; 16] };
    buf[16 - bytes.len()..].copy_from_slice(bytes);
    Ok(i128::from_be_bytes(buf))
}

pub fn minimal_be_bytes(v: i128) -> Vec<u8> {
    let b = v.to_be_bytes();
    let mut i = 0;
    while i < 15 && ((b[i] == 0 && b[i + 1] < 128) || (b[i] == 255 && b[i + 1] >= 128)) {
        i += 1;
    }
    b[i..].to_vec()
}

// Absolute finite value as mantissa * 2^exponent, including subnormals.
fn binary_parts(value: f64) -> (u64, i32) {
    let bits = value.abs().to_bits();
    let exponent = (bits >> 52) as i32;
    let fraction = bits & ((1 << 52) - 1);
    if exponent == 0 {
        (fraction, -1074)
    } else {
        (fraction | (1 << 52), exponent - 1075)
    }
}

/// Compare three weighted finite doubles with an unsigned integer in units of 2^-1074.
/// Even with 128-bit weights, 1024 + 1074 + 128 + 2 bits suffice before carrying.
pub fn compare_float_sum(terms: [(f64, u128); 3], n: u128) -> Ordering {
    let mut limbs = [0i128; 35];
    let mut add = |mantissa: u128, shift: usize, factor: u128, sign: i128| {
        // The shifted 53-bit mantissa fits in u128. Keep both halves of the product.
        let (lo, hi) = (mantissa << (shift % 64)).carrying_mul(factor, 0);
        let words = [lo as u64, (lo >> 64) as u64, hi as u64, (hi >> 64) as u64];
        for (limb, word) in limbs[shift / 64..].iter_mut().zip(words) {
            *limb += sign * i128::from(word);
        }
    };
    for (value, factor) in terms {
        let (mantissa, exponent) = binary_parts(value);
        let sign = if value.is_sign_negative() { -1 } else { 1 };
        add(mantissa.into(), (exponent + 1074) as usize, factor, sign);
    }
    add(1, 1074, n, -1);

    let mut carry = 0;
    let mut remainder = 0u64;
    for limb in limbs {
        let sum = limb + carry;
        remainder |= sum as u64;
        carry = sum >> 64;
    }
    carry.cmp(&0).then(remainder.cmp(&0))
}

/// Divide a signed sum or integer by a nonzero count, rounding once to nearest even.
#[inline]
pub fn integer_ratio(value: i128, count: u64) -> f64 {
    // Both operands fit in i64 and convert exactly with a signed machine-word cast.
    if value.unsigned_abs() <= 1 << 53 && count <= 1 << 53 {
        return (value as i64) as f64 / (count as i64) as f64;
    }
    wide_integer_ratio(value, count)
}

fn wide_integer_ratio(value: i128, count: u64) -> f64 {
    if count == 0 {
        return value as f64 / count as f64;
    }
    let n = value.unsigned_abs();
    let d = u128::from(count);
    if n == 0 {
        return 0.0;
    }
    // Keep at least 55 quotient bits. The scaled numerator needs at most
    // 64 + 55 bits when shifted. Fold the remainder into the sticky bit.
    let shift = (55 + n.leading_zeros()).saturating_sub(d.leading_zeros());
    let scaled = n << shift;
    let bits = (scaled / d) | u128::from(!scaled.is_multiple_of(d));
    let magnitude = bits as f64 * 2f64.powi(-(shift as i32));
    if value < 0 { -magnitude } else { magnitude }
}

/// Round the exact binary value to a signed decimal scale, ties away from zero.
/// Negative scales round to tens, hundreds, etc. SQL cast targets are validated separately.
pub fn from_f64(value: f64, p: u8, s: i8) -> Result<i128, IrError> {
    decimal_type(p.into(), s.max(0).into())?;
    if !value.is_finite() {
        return Err(IrError::invalid_decimal(format!(
            "Invalid decimal '{value}'"
        )));
    }
    let magnitude = scaled_magnitude(value, s.into())
        .filter(|&v| v < 10u128.pow(p.into()))
        .ok_or_else(|| IrError::overflow(format!("DECIMAL({p},{s}) overflow")))?;
    let coefficient = magnitude as i128;
    Ok(if value < 0.0 {
        -coefficient
    } else {
        coefficient
    })
}

/// ROUND covers the full binary64 range, including decimal places below 10^-308.
pub fn round_f64(value: f64, digits: i64) -> f64 {
    if !value.is_finite() || digits > 323 || value == 0.0 {
        return value;
    }
    if digits < -308 {
        return 0.0f64.copysign(value);
    }
    if digits == 0 {
        return value.round();
    }
    if digits > 0 && value.fract() == 0.0 {
        return value;
    }
    let scale = digits as i32;
    // At this magnitude even half a decimal unit cannot reach the next binary midpoint.
    match scaled_magnitude(value, scale) {
        Some(n) if n < 1 << 54 => scaled_f64(n as i128, scale).copysign(value),
        _ => value,
    }
}

// Keep one extra bit. floor(2 * |value| * 10^scale) contains both the integer
// part and the half-unit decision, so no intermediate operation rounds a tie.
fn scaled_magnitude(value: f64, scale: i32) -> Option<u128> {
    let (mantissa, exponent) = binary_parts(value);
    let shift = exponent + scale + 1;
    // 5^27 fits in u64, so its product with a 53-bit mantissa fits in u128.
    let twice = if scale.unsigned_abs() <= 27 && shift <= (u128::BITS - f64::MANTISSA_DIGITS) as i32
    {
        let factor = 5u128.pow(scale.unsigned_abs());
        let n = u128::from(mantissa) << shift.max(0);
        let product = if scale < 0 {
            n / factor
        } else {
            n.checked_mul(factor)?
        };
        product.unbounded_shr((-shift).max(0) as u32)
    } else {
        wide_scaled(mantissa, shift, scale)?
    };
    Some((twice >> 1) + (twice & 1))
}

fn wide_scaled(mantissa: u64, shift: i32, scale: i32) -> Option<u128> {
    // For negative scales shift before dividing by powers of five. For positive
    // scales multiply first. The largest numerator is below 2^1025 (or 2^53 * 5^323).
    let left = shift.max(0) as usize;
    if scale > 0 && left >= 128 {
        return None;
    }
    let mut words = [0u64; 17];
    let mut len = left / 64 + 2;
    let initial = u128::from(mantissa) << (left % 64);
    words[len - 2] = initial as u64;
    words[len - 1] = (initial >> 64) as u64;
    let mut remaining = scale.unsigned_abs();
    while remaining != 0 {
        let chunk = remaining.min(27);
        remaining -= chunk;
        let factor = 5u64.pow(chunk);
        if scale > 0 {
            let mut carry = 0;
            for word in &mut words[..len] {
                (*word, carry) = word.carrying_mul(factor, carry);
            }
            if carry != 0 {
                words[len] = carry;
                len += 1;
            }
        } else {
            let mut rem = 0;
            for word in words[..len].iter_mut().rev() {
                let dividend = (rem << 64) | u128::from(*word);
                *word = (dividend / u128::from(factor)) as u64;
                rem = dividend % u128::from(factor);
            }
        }
    }
    let right = (-shift).max(0) as usize;
    let mut result = 0u128;
    let mut carry = 0;
    for &word in words[..len].iter().skip(right / 64).rev() {
        if result >> 64 != 0 {
            return None;
        }
        let bits = (right % 64) as u32;
        result = (result << 64) | u128::from((word >> bits) | carry);
        carry = word.unbounded_shl(64 - bits);
    }
    Some(result)
}

/// Exact powers of ten representable without rounding in IEEE-754 `f64` (`5^22 < 2^53`).
const EXACT_POW10_F64: [f64; 23] = [
    1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16,
    1e17, 1e18, 1e19, 1e20, 1e21, 1e22,
];

/// Exact powers of ten representable without rounding in IEEE-754 `f32` (`5^10 < 2^24`).
const EXACT_POW10_F32: [f32; 11] = [1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10];

struct DecimalFloatBuf {
    buf: [u8; 64],
    len: usize,
}

impl DecimalFloatBuf {
    fn format_sci(value: i128, scale: i32) -> Self {
        let mut out = Self {
            buf: [0; 64],
            len: 0,
        };
        let exp = -scale;
        std::fmt::Write::write_fmt(&mut out, format_args!("{value}e{exp}"))
            .expect("i128 scientific notation fits in 64 bytes");
        out
    }

    fn as_str(&self) -> &str {
        std::str::from_utf8(&self.buf[..self.len]).expect("ASCII decimal notation")
    }
}

impl std::fmt::Write for DecimalFloatBuf {
    fn write_str(&mut self, s: &str) -> std::fmt::Result {
        let bytes = s.as_bytes();
        let next = self.len + bytes.len();
        if next > self.buf.len() {
            return Err(std::fmt::Error);
        }
        self.buf[self.len..next].copy_from_slice(bytes);
        self.len = next;
        Ok(())
    }
}

/// Converts a fixed-point base-10 value `value * 10^(-scale)` to `f64` with a single
/// exact IEEE-754 round-to-nearest-even rounding (avoiding double rounding).
#[inline]
pub fn to_f64(value: i128, scale: i8) -> f64 {
    scaled_f64(value, scale.into())
}

fn scaled_f64(value: i128, scale: i32) -> f64 {
    if value == 0 {
        return 0.0;
    }
    if scale == 0 {
        return value as f64;
    }
    if scale.unsigned_abs() <= 22 && value.unsigned_abs() <= (1u128 << 53) {
        let factor = EXACT_POW10_F64[scale.unsigned_abs() as usize];
        let n = (value as i64) as f64;
        return if scale < 0 { n * factor } else { n / factor };
    }
    let buf = DecimalFloatBuf::format_sci(value, scale);
    buf.as_str().parse::<f64>().expect("valid decimal float")
}

/// Converts a fixed-point base-10 value `value * 10^(-scale)` to `f32` with a single
/// exact IEEE-754 round-to-nearest-even rounding (avoiding intermediate `f64` rounding).
#[inline]
pub fn to_f32(value: i128, scale: i8) -> f32 {
    if value == 0 {
        return 0.0;
    }
    if scale == 0 {
        return value as f32;
    }
    if (1..=10).contains(&scale) && value.unsigned_abs() <= (1u128 << 24) {
        return (value as i32) as f32 / EXACT_POW10_F32[scale as usize];
    }
    let buf = DecimalFloatBuf::format_sci(value, scale.into());
    buf.as_str().parse::<f32>().expect("valid decimal float")
}
