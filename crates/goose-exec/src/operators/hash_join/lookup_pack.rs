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

//! Key domain analysis, bit-packing, and hashing for `Lookup`.

use goose_ir::DataType;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::Vector;

use crate::pool::MorselThreadPool;

/// Per-column domain compression metadata for multi-key integer joins.
/// Every build value `v` in `[min, min + span]` maps bijectively via
/// `delta = (v as u64).wrapping_sub(min as u64)` into `0..=span`, occupying
/// `bits` bits at offset `shift` in a packed `u64` or `u128` word.
#[derive(Clone, Copy)]
pub struct DomainField {
    min: i64,
    span: u64,
    shift: u32,
}

/// Proven injective layouts for the same eight-byte probe kernel.
pub enum NarrowDomain {
    SingleInt,
    Integer(Vec<DomainField>),
}

#[inline(always)]
fn to_i64<T: Into<i64>>(v: T) -> i64 {
    v.into()
}

macro_rules! with_int_slice {
    ($key:expr, |$slice:ident| $body:expr) => {
        match $key {
            FlatVector::Int8 { values, .. } => {
                let $slice = values.as_slice();
                $body
            }
            FlatVector::Int16 { values, .. } => {
                let $slice = values.as_slice();
                $body
            }
            FlatVector::Int32 { values, .. } | FlatVector::Date32 { values, .. } => {
                let $slice = values.as_slice();
                $body
            }
            FlatVector::Int64 { values, .. } | FlatVector::TimestampMicros { values, .. } => {
                let $slice = values.as_slice();
                $body
            }
            FlatVector::UInt8 { values, .. } => {
                let $slice = values.as_slice();
                $body
            }
            FlatVector::UInt16 { values, .. } => {
                let $slice = values.as_slice();
                $body
            }
            FlatVector::UInt32 { values, .. } => {
                let $slice = values.as_slice();
                $body
            }
            _ => unreachable!(),
        }
    };
}
pub(super) use with_int_slice;

/// Returns true for every integer type whose values embed losslessly in `i64`.
#[inline]
pub(crate) fn is_i64_integer(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
    )
}

/// Returns true when `probe` can be packed directly into an `i64` build domain of type `build`
/// without precision loss or cross-domain aliasing (e.g. `Date32` stays separate from integers).
#[inline]
pub(crate) fn i64_domain_compatible(probe: &DataType, build: &DataType) -> bool {
    probe == build || (is_i64_integer(probe) && is_i64_integer(build))
}

/// Single source of truth for strictly lossless equijoin key widening across all integer widths
/// and `Float32 <-> Float64`. Returns `None` when types are already equal or have no lossless
/// primitive common type (e.g. `Int64 <-> Float64`, `Int* <-> UInt64`, `Decimal`, `Utf8 <->
/// Date32`).
pub(crate) fn lossless_common_join_key_type(left: &DataType, right: &DataType) -> Option<DataType> {
    if left == right {
        return None;
    }
    use DataType::*;
    match (left, right) {
        // Signed integer family
        (Int8, Int16) | (Int16, Int8) => Some(Int16),
        (Int8 | Int16, Int32) | (Int32, Int8 | Int16) => Some(Int32),
        (Int8 | Int16 | Int32, Int64) | (Int64, Int8 | Int16 | Int32) => Some(Int64),
        // Unsigned integer family
        (UInt8, UInt16) | (UInt16, UInt8) => Some(UInt16),
        (UInt8 | UInt16, UInt32) | (UInt32, UInt8 | UInt16) => Some(UInt32),
        (UInt8 | UInt16 | UInt32, UInt64) | (UInt64, UInt8 | UInt16 | UInt32) => Some(UInt64),
        // Strictly lossless signed + unsigned promotions
        (Int8 | Int16, UInt8) | (UInt8, Int8 | Int16) => Some(Int16),
        (Int32, UInt8) | (UInt8, Int32) => Some(Int32),
        (Int64, UInt8) | (UInt8, Int64) => Some(Int64),
        (Int8 | Int16 | Int32, UInt16) | (UInt16, Int8 | Int16 | Int32) => Some(Int32),
        (Int64, UInt16) | (UInt16, Int64) => Some(Int64),
        (Int8 | Int16 | Int32 | Int64, UInt32) | (UInt32, Int8 | Int16 | Int32 | Int64) => {
            Some(Int64)
        }
        // Floating-point family
        (Float32, Float64) | (Float64, Float32) => Some(Float64),
        _ => None,
    }
}

/// Microseconds in one calendar day, used to align `Date32` and `TimestampMicros` keys.
const MICROS_PER_DAY: i64 = 86_400_000_000;

/// Returns the build-domain integer that `probe` could equal under SQL comparison
/// against a bitset whose keys have type `build`.
fn integer_candidate(probe: &goose_ir::ScalarValue, build: &DataType) -> Option<i64> {
    use goose_ir::ScalarValue as S;
    // `i64::MAX as f64` rounds up to 2^63, so the exclusive bound keeps the cast exact.
    let from_float = |f: f64| {
        (f.is_finite() && f.fract() == 0.0 && f >= i64::MIN as f64 && f < i64::MAX as f64)
            .then_some(f as i64)
    };
    match (probe, build) {
        (S::Float64(f), _) => from_float(*f),
        (S::Float32(f), _) => from_float(f64::from(*f)),
        (S::Date32(days), DataType::TimestampMicros) => {
            i64::from(*days).checked_mul(MICROS_PER_DAY)
        }
        (S::TimestampMicros(us), DataType::Date32) => {
            (us % MICROS_PER_DAY == 0).then_some(us / MICROS_PER_DAY)
        }
        (S::Utf8(s), DataType::Date32) => goose_ir::types::parse_date32(s).ok().map(i64::from),
        _ => {
            let (value, scale) = goose_ir::decimal::coefficient(probe)?;
            let unit = 10i128.checked_pow(u32::from(scale.unsigned_abs()))?;
            let whole = if scale < 0 {
                value.checked_mul(unit)?
            } else if value % unit == 0 {
                value / unit
            } else {
                return None;
            };
            i64::try_from(whole).ok()
        }
    }
}

/// Packs a probe key whose type differs from an integer bitset's build key type.
///
/// Each non-null row that equals some value of the build domain under SQL comparison
/// is packed to that value; every other row is cleared from the returned validity,
/// so it can never match.
pub(super) fn pack_cross_type_int_probe(
    key: &FlatVector,
    build: &DataType,
    out: &mut [u64],
    valid: Option<Bitmap>,
) -> Option<Bitmap> {
    use goose_ir::ScalarValue as S;
    let rows = out.len();
    let mut representable = MutableBitmap::new_all_set(rows);
    for (row, dst) in out.iter_mut().enumerate() {
        let probe = key.get_scalar(row);
        let matched = integer_candidate(&probe, build).filter(|&v| {
            let build_value = match build {
                DataType::Int8 => i8::try_from(v).ok().map(S::Int8),
                DataType::Int16 => i16::try_from(v).ok().map(S::Int16),
                DataType::Int32 => i32::try_from(v).ok().map(S::Int32),
                DataType::Date32 => i32::try_from(v).ok().map(S::Date32),
                DataType::Int64 => Some(S::Int64(v)),
                DataType::TimestampMicros => Some(S::TimestampMicros(v)),
                DataType::UInt8 => u8::try_from(v).ok().map(S::UInt8),
                DataType::UInt16 => u16::try_from(v).ok().map(S::UInt16),
                DataType::UInt32 => u32::try_from(v).ok().map(S::UInt32),
                _ => None,
            };
            build_value.is_some_and(|b| probe.sql_partial_cmp(&b).is_some_and(|o| o.is_eq()))
        });
        match matched {
            Some(v) => *dst = v as u64,
            None => representable.unset(row),
        }
    }
    let representable = representable.freeze();
    Some(match valid {
        Some(v) => v.bitwise_and(&representable),
        None => representable,
    })
}

pub fn width(t: &DataType) -> Option<u32> {
    match t {
        DataType::Int8 | DataType::UInt8 => Some(8),
        DataType::Int16 | DataType::UInt16 => Some(16),
        DataType::Int32 | DataType::UInt32 | DataType::Date32 => Some(32),
        DataType::Int64 | DataType::TimestampMicros => Some(64),
        _ => None,
    }
}

// Append fields in build-layout order for single-key integer packing.
pub(super) fn pack_single_u64(key: &FlatVector, start: usize, out: &mut [u64]) {
    with_int_slice!(key, |s| {
        for (dst, &v) in out.iter_mut().zip(&s[start..]) {
            *dst = to_i64(v) as u64;
        }
    });
}

/// Computes per-column `(min, max)` across all rows where every key column is non-null.
/// Returns `None` when zero valid tuples exist.
pub(super) fn compute_domain_bounds(
    keys: &[FlatVector],
    valid: Option<&Bitmap>,
    rows: usize,
    workers: usize,
) -> Option<Vec<(i64, i64)>> {
    if rows == 0 {
        return None;
    }
    let k = keys.len();
    let scan_chunk = |start: usize, end: usize| -> (Vec<i64>, Vec<i64>, bool) {
        let mut mins = vec![i64::MAX; k];
        let mut maxs = vec![i64::MIN; k];
        let mut any = false;
        match valid {
            None => {
                any = start < end;
                for (ci, key) in keys.iter().enumerate() {
                    let (mut lo, mut hi) = (i64::MAX, i64::MIN);
                    with_int_slice!(key, |s| {
                        for &v in &s[start..end] {
                            let v = to_i64(v);
                            lo = lo.min(v);
                            hi = hi.max(v);
                        }
                    });
                    mins[ci] = lo;
                    maxs[ci] = hi;
                }
            }
            Some(bm) => {
                for r in start..end {
                    if !bm.is_set(r) {
                        continue;
                    }
                    any = true;
                    for (ci, key) in keys.iter().enumerate() {
                        let v = with_int_slice!(key, |s| to_i64(s[r]));
                        mins[ci] = mins[ci].min(v);
                        maxs[ci] = maxs[ci].max(v);
                    }
                }
            }
        }
        (mins, maxs, any)
    };

    if workers <= 1 {
        let (mins, maxs, any) = scan_chunk(0, rows);
        return any.then(|| mins.into_iter().zip(maxs).collect());
    }
    let chunk = rows.div_ceil(workers);
    let num_chunks = rows.div_ceil(chunk);
    let _phase = goose_ir::timeline::phase("measure key domains");
    let partials = MorselThreadPool::global().map(num_chunks, workers, |c| {
        let start = c * chunk;
        let end = (start + chunk).min(rows);
        scan_chunk(start, end)
    });
    let mut mins = vec![i64::MAX; k];
    let mut maxs = vec![i64::MIN; k];
    let mut any = false;
    for (pmin, pmax, pany) in partials {
        if !pany {
            continue;
        }
        any = true;
        for ci in 0..k {
            mins[ci] = mins[ci].min(pmin[ci]);
            maxs[ci] = maxs[ci].max(pmax[ci]);
        }
    }
    any.then(|| mins.into_iter().zip(maxs).collect())
}

pub(super) fn build_domain_fields(bounds: &[(i64, i64)]) -> (Vec<DomainField>, u32) {
    let mut fields = Vec::with_capacity(bounds.len());
    let mut shift = 0u32;
    for &(min, max) in bounds {
        let span = (max as u64).wrapping_sub(min as u64);
        let bits = if span == 0 {
            0
        } else {
            64 - span.leading_zeros()
        };
        fields.push(DomainField { min, span, shift });
        shift = shift.saturating_add(bits);
    }
    (fields, shift)
}

/// Packs build-side integer keys (all valid rows are guaranteed within `[min, min + span]`).
pub(super) fn pack_domain_build<T>(
    keys: &[FlatVector],
    fields: &[DomainField],
    start: usize,
    out: &mut [T],
) where
    T: From<u64> + Copy + std::ops::Shl<u32, Output = T> + std::ops::BitOrAssign + Default,
{
    out.fill(T::default());
    for (key, field) in keys.iter().zip(fields) {
        if field.span == 0 {
            continue;
        }
        let min = field.min as u64;
        let shift = field.shift;
        with_int_slice!(key, |s| {
            for (dst, &v) in out.iter_mut().zip(&s[start..]) {
                let delta = (to_i64(v) as u64).wrapping_sub(min);
                *dst |= T::from(delta) << shift;
            }
        });
    }
}

/// Packs probe-side integer keys and returns an optional validity bitmap excluding any
/// row whose key falls outside the build domain `[min, min + span]`.
pub(super) fn pack_domain_probe<T>(
    keys: &[FlatVector],
    fields: &[DomainField],
    out: &mut [T],
    base_valid: Option<Bitmap>,
) -> Option<Bitmap>
where
    T: From<u64> + Copy + std::ops::Shl<u32, Output = T> + std::ops::BitOrAssign + Default,
{
    let n = out.len();
    out.fill(T::default());
    let mut oob: Option<MutableBitmap> = None;
    for (key, field) in keys.iter().zip(fields) {
        let min = field.min as u64;
        let span = field.span;
        let shift = field.shift;
        with_int_slice!(key, |s| {
            let slice = &s[..n];
            if span == 0 {
                for (r, &v) in slice.iter().enumerate() {
                    if (to_i64(v) as u64).wrapping_sub(min) != 0 {
                        oob.get_or_insert_with(|| MutableBitmap::new_all_set(n))
                            .unset(r);
                    }
                }
            } else if span == u64::MAX {
                for (dst, &v) in out.iter_mut().zip(slice) {
                    let delta = (to_i64(v) as u64).wrapping_sub(min);
                    *dst |= T::from(delta) << shift;
                }
            } else {
                for (r, (dst, &v)) in out.iter_mut().zip(slice).enumerate() {
                    let delta = (to_i64(v) as u64).wrapping_sub(min);
                    if delta > span {
                        oob.get_or_insert_with(|| MutableBitmap::new_all_set(n))
                            .unset(r);
                    } else {
                        *dst |= T::from(delta) << shift;
                    }
                }
            }
        });
    }
    match (base_valid, oob.map(MutableBitmap::freeze)) {
        (Some(a), Some(b)) => Some(a.bitwise_and(&b)),
        (Some(a), None) => Some(a),
        (None, Some(b)) => Some(b),
        (None, None) => None,
    }
}
pub(super) fn hash_wide(v: u128) -> u64 {
    goose_ir::hash::hash_bytes(&v.to_le_bytes())
}

pub fn hashed(keys: &[FlatVector], start: usize, out: &mut [u64]) {
    for (i, v) in keys.iter().enumerate() {
        goose_function::hash_key_column(
            &Vector::Flat(v.slice(start, out.len())),
            out,
            i,
            keys.len(),
        );
    }
}
