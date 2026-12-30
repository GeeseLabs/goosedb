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
pub use crate::primitives::key_pack::DomainField;
use crate::primitives::key_pack::PackedWord;
pub(crate) use crate::primitives::key_pack::build_domain_fields;
use crate::primitives::key_pack::fixed_bits;
pub(crate) use crate::primitives::key_pack::i64_domain_compatible;
pub(crate) use crate::primitives::key_pack::is_i64_integer;
pub(crate) use crate::primitives::key_pack::lossless_common_join_key_type;
pub(crate) use crate::primitives::key_pack::pack_domain_build;
pub(crate) use crate::primitives::key_pack::pack_domain_probe;
pub(crate) use crate::primitives::key_pack::pack_single_u64;
use crate::primitives::key_pack::to_i64;
pub(crate) use crate::primitives::key_pack::with_i64_int_slice as with_int_slice;

/// Proven injective layouts for the same eight-byte probe kernel.
pub enum NarrowDomain {
    SingleInt,
    Integer(Vec<DomainField>),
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
pub(crate) fn pack_cross_type_int_probe(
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
    if is_i64_integer(t) || matches!(t, DataType::Date32 | DataType::TimestampMicros) {
        fixed_bits(t)
    } else {
        None
    }
}

/// Computes per-column `(min, max)` across all rows where every key column is non-null.
/// Returns `None` when zero valid tuples exist.
pub(crate) fn compute_domain_bounds(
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

#[inline]
pub(crate) fn hash_wide(v: u128) -> u64 {
    v.hash()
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
