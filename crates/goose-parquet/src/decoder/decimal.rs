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

//! A Parquet integer decimal stores an unscaled signed coefficient. Reuse the native
//! integer page kernels for dictionary selection and sparse gathering before widening.
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_vector::AlignedBuffer;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::IoError;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::Vector;
use parquet::basic::Type as PhysicalType;
use parquet::file::metadata::ColumnChunkMetaData;

use crate::decoder::CachedFilterCol;
use crate::decoder::EarlyPredicate;
use crate::decoder::plain::ParsedDataPage;

pub(crate) fn storage(meta: &ColumnChunkMetaData) -> Option<DataType> {
    match meta.column_type() {
        PhysicalType::INT32 => Some(DataType::Int32),
        PhysicalType::INT64 => Some(DataType::Int64),
        _ => None,
    }
}

pub(crate) fn predicates(
    preds: &[EarlyPredicate],
    dt: &DataType,
    storage: &DataType,
) -> Option<Vec<EarlyPredicate>> {
    let coefficient = |v: &ScalarValue| {
        if !v.data_type().is_numeric() || v.data_type().is_float() {
            return None;
        }
        let scaled = v.cast_to(dt).ok()?;
        if scaled.sql_partial_cmp(v) != Some(std::cmp::Ordering::Equal) {
            return None;
        }
        let ScalarValue::Decimal128(x, ..) = scaled else {
            return None;
        };
        match storage {
            DataType::Int32 => Some(ScalarValue::Int32(x.try_into().ok()?)),
            DataType::Int64 => Some(ScalarValue::Int64(x.try_into().ok()?)),
            _ => None,
        }
    };
    preds
        .iter()
        .map(|p| {
            Some(match p {
                EarlyPredicate::Cmp { op, lit } => EarlyPredicate::Cmp {
                    op: *op,
                    lit: coefficient(lit)?,
                },
                EarlyPredicate::Between { low, high } => EarlyPredicate::Between {
                    low: coefficient(low)?,
                    high: coefficient(high)?,
                },
                EarlyPredicate::InSet(xs) => {
                    EarlyPredicate::InSet(xs.iter().map(coefficient).collect::<Option<_>>()?)
                }
                EarlyPredicate::Runtime(rf) if rf.logical_type() == Some(dt) => {
                    EarlyPredicate::Runtime(rf.clone())
                }
                EarlyPredicate::Like(_)
                | EarlyPredicate::NotLike(_)
                | EarlyPredicate::Runtime(_)
                | EarlyPredicate::IsNull
                | EarlyPredicate::IsNotNull => return None,
            })
        })
        .collect()
}
fn flat(
    values: AlignedBuffer<i128>,
    nulls: Option<Bitmap>,
    p: u8,
    s: i8,
) -> exn::Result<Vector, IoError> {
    let limit = 10u128.pow(u32::from(p));
    if values
        .as_slice()
        .iter()
        .enumerate()
        .any(|(i, x)| x.unsigned_abs() >= limit && nulls.as_ref().is_none_or(|b| b.is_set(i)))
    {
        return Err(exn::Exn::new(IoError::data_corruption(format!(
            "Parquet DECIMAL({p},{s}) coefficient overflow"
        ))));
    }
    Ok(vector(values, nulls, p, s))
}
pub trait Coefficient:
    Copy + Ord + Into<i128> + TryFrom<i128> + std::ops::Neg<Output = Self>
{
}
impl Coefficient for i32 {}
impl Coefficient for i64 {}
fn vector(values: AlignedBuffer<i128>, nulls: Option<Bitmap>, precision: u8, scale: i8) -> Vector {
    Vector::Flat(FlatVector::Decimal128 {
        values,
        nulls,
        precision,
        scale,
    })
}
fn bit_count(bits: &Bitmap, from: usize, to: usize) -> usize {
    if from == to {
        return 0;
    }
    let first = from / 64;
    let last = (to - 1) / 64;
    let end_mask = u64::MAX >> (63 - (to - 1) % 64);
    let first_bits = bits.get_word(first) & (u64::MAX << (from % 64));
    if first == last {
        return (first_bits & end_mask).count_ones() as usize;
    }
    first_bits.count_ones() as usize
        + (first + 1..last)
            .map(|w| bits.get_word(w).count_ones() as usize)
            .sum::<usize>()
        + (bits.get_word(last) & end_mask).count_ones() as usize
}
pub(crate) fn widen(v: Vector, p: u8, s: i8) -> exn::Result<Vector, IoError> {
    match v.to_flat() {
        FlatVector::Int32 { values, nulls } => {
            project_coefficients(values.len(), |i| values[i], nulls, p, s)
        }
        FlatVector::Int64 { values, nulls } => {
            project_coefficients(values.len(), |i| values[i], nulls, p, s)
        }
        _ => Err(exn::Exn::new(IoError::data_corruption(
            "Invalid integer decimal storage",
        ))),
    }
}
/// Keep compact dictionaries encoded while later predicate stages narrow the rows.
/// A dictionary can contain unused coefficients outside the declared precision. In
/// that case, validate only passing row values as in the regular projection path.
pub fn widen_cached(
    mut cache: CachedFilterCol,
    rows: &[u32],
    storage: &DataType,
    precision: u8,
    scale: i8,
) -> exn::Result<CachedFilterCol, IoError> {
    if let CachedFilterCol::RawFixedDict {
        raw_buf,
        active_rows,
        dict_ids,
    } = &mut cache
    {
        let width = if *storage == DataType::Int32 { 4 } else { 8 };
        if raw_buf.len() / width <= rows.len() / 4 {
            let dictionary = if width == 4 {
                dense_integer(raw_buf, i32::from_le_bytes, precision, scale)
            } else {
                dense_integer(raw_buf, i64::from_le_bytes, precision, scale)
            };
            if let Ok(dictionary) = dictionary {
                return Ok(CachedFilterCol::Dict {
                    active_rows: std::mem::take(active_rows),
                    dict_vec: dictionary,
                    dict_ids: std::mem::take(dict_ids),
                });
            }
        }
    }
    let vec = widen(cache.narrow_to(rows, storage)?, precision, scale)?;
    Ok(CachedFilterCol::Values {
        active_rows: rows.to_vec(),
        vec,
    })
}

/// Widen a dense physical span directly into the final aligned coefficient buffer.
pub fn dense_integer<const WIDTH: usize, T: Coefficient>(
    bytes: &[u8],
    read: impl Fn([u8; WIDTH]) -> T,
    precision: u8,
    scale: i8,
) -> exn::Result<Vector, IoError> {
    let (chunks, tail) = bytes.as_chunks::<WIDTH>();
    debug_assert!(tail.is_empty());
    project_coefficients(chunks.len(), |i| read(chunks[i]), None, precision, scale)
}

pub fn project_coefficients<T: Coefficient>(
    len: usize,
    read: impl Fn(usize) -> T,
    nulls: Option<Bitmap>,
    precision: u8,
    scale: i8,
) -> exn::Result<Vector, IoError> {
    let mut invalid = false;
    let values = if let Ok(limit) = T::try_from(10i128.pow(precision.into())) {
        AlignedBuffer::from_fn(len, |i| {
            let v = read(i);
            invalid |= v <= -limit || v >= limit;
            v.into()
        })
    } else {
        AlignedBuffer::from_fn(len, |i| read(i).into())
    };
    if invalid {
        if nulls.is_none() {
            exn::bail!(IoError::data_corruption(
                "Parquet decimal coefficient overflow"
            ));
        }
        // The overflow may belong to an unused NULL slot.
        return flat(values, nulls, precision, scale);
    }
    Ok(vector(values, nulls, precision, scale))
}

pub(crate) fn plain(
    buf: &[u8],
    count: usize,
    meta: &ColumnChunkMetaData,
    p: u8,
    s: i8,
) -> exn::Result<Vector, IoError> {
    if let Some(dt) = storage(meta) {
        let width = if dt == DataType::Int32 { 4 } else { 8 };
        let bytes = count
            .checked_mul(width)
            .and_then(|n| buf.get(..n))
            .ok_or_else(|| IoError::data_corruption("Truncated decimal page"))?;
        return if width == 4 {
            dense_integer(bytes, i32::from_le_bytes, p, s)
        } else {
            dense_integer(bytes, i64::from_le_bytes, p, s)
        };
    }
    let width = usize::try_from(meta.column_descr().type_length())
        .ok()
        .filter(|w| *w > 0)
        .ok_or_else(|| IoError::data_corruption("Invalid fixed decimal width"))?;
    let values = buf
        .get(
            ..count
                .checked_mul(width)
                .ok_or_else(|| IoError::data_corruption("Decimal page size overflow"))?,
        )
        .ok_or_else(|| IoError::data_corruption("Truncated decimal page"))?;
    let mut out = MutableBuffer::with_capacity(count);
    for bytes in values.chunks_exact(width) {
        out.push(goose_ir::decimal::from_be_bytes(bytes).map_err(IoError::from)?);
    }
    flat(out.freeze(), None, p, s)
}

/// Decode only selected PLAIN coefficients. Definition levels address logical rows,
/// while the physical stream omits NULLs.
pub(crate) fn gather_plain(
    page: &ParsedDataPage,
    meta: &ColumnChunkMetaData,
    precision: u8,
    scale: i8,
    range: std::ops::Range<usize>,
    selected: Option<(&[u32], usize, usize)>,
) -> exn::Result<Vector, IoError> {
    let width = match meta.column_type() {
        PhysicalType::INT32 => 4,
        PhysicalType::INT64 => 8,
        PhysicalType::FIXED_LEN_BYTE_ARRAY => usize::try_from(meta.column_descr().type_length())
            .ok()
            .filter(|w| *w != 0)
            .ok_or_else(|| IoError::data_corruption("Invalid fixed decimal width"))?,
        _ => {
            return Err(exn::Exn::new(IoError::data_corruption(
                "Invalid decimal storage",
            )));
        }
    };
    let bytes = page
        .values_buf
        .get(
            ..page
                .non_null_count
                .checked_mul(width)
                .ok_or_else(|| IoError::data_corruption("Parquet decimal size overflow"))?,
        )
        .ok_or_else(|| IoError::data_corruption("Truncated decimal page"))?;
    macro_rules! integer {
        ($ty:ty,$width:literal) => {{
            let (chunks, tail) = bytes.as_chunks::<$width>();
            debug_assert!(tail.is_empty());
            if let Some(bits) = page.valid_bm.as_ref() {
                gather_nullable_integer(
                    bits,
                    chunks,
                    range,
                    selected,
                    <$ty>::from_le_bytes,
                    precision,
                    scale,
                )
            } else if let Some((rows, base, page)) = selected {
                gather_selected_integer(
                    chunks,
                    rows,
                    base,
                    page,
                    <$ty>::from_le_bytes,
                    precision,
                    scale,
                )
            } else {
                dense_integer(
                    &bytes[range.start * $width..range.end * $width],
                    <$ty>::from_le_bytes,
                    precision,
                    scale,
                )
            }
        }};
    }
    match meta.column_type() {
        PhysicalType::INT32 => integer!(i32, 4),
        PhysicalType::INT64 => integer!(i64, 8),
        _ => {
            let limit = 10u128.pow(precision.into());
            decode(
                page.valid_bm.as_ref(),
                range,
                selected,
                precision,
                scale,
                |i| {
                    let v = goose_ir::decimal::from_be_bytes(&bytes[i * width..(i + 1) * width])
                        .map_err(IoError::from)?;
                    if v.unsigned_abs() >= limit {
                        return Err(exn::Exn::new(IoError::data_corruption(
                            "Parquet decimal coefficient overflow",
                        )));
                    }
                    Ok(v)
                },
            )
        }
    }
}
pub fn gather_selected_integer<const WIDTH: usize, T: Coefficient>(
    chunks: &[[u8; WIDTH]],
    rows: &[u32],
    base: usize,
    page: usize,
    read: impl Fn([u8; WIDTH]) -> T,
    precision: u8,
    scale: i8,
) -> exn::Result<Vector, IoError> {
    let limit = T::try_from(10i128.pow(precision.into())).ok();
    let mut out = MutableBuffer::with_capacity(rows.len());
    let mut invalid = false;
    let (row_chunks, remainder) = rows.as_chunks::<8>();
    for chunk in row_chunks {
        let first = chunk[0];
        let mut buf = [0i128; 8];
        if chunk[7] == first.saturating_add(7) {
            let start = base + first as usize - page;
            let src = &chunks[start..start + 8];
            if let Some(limit) = limit {
                for (dst, &raw) in buf.iter_mut().zip(src) {
                    let v = read(raw);
                    invalid |= v <= -limit || v >= limit;
                    *dst = v.into();
                }
            } else {
                for (dst, &raw) in buf.iter_mut().zip(src) {
                    *dst = read(raw).into();
                }
            }
        } else if let Some(limit) = limit {
            for (dst, &r) in buf.iter_mut().zip(chunk) {
                let v = read(chunks[base + r as usize - page]);
                invalid |= v <= -limit || v >= limit;
                *dst = v.into();
            }
        } else {
            for (dst, &r) in buf.iter_mut().zip(chunk) {
                *dst = read(chunks[base + r as usize - page]).into();
            }
        }
        out.extend_from_slice(&buf);
    }
    for &r in remainder {
        let v = read(chunks[base + r as usize - page]);
        if let Some(limit) = limit {
            invalid |= v <= -limit || v >= limit;
        }
        out.push(v.into());
    }
    if invalid {
        exn::bail!(IoError::data_corruption(
            "Parquet decimal coefficient overflow"
        ));
    }
    Ok(vector(out.freeze(), None, precision, scale))
}

pub fn gather_nullable_integer<const WIDTH: usize, T: Coefficient>(
    bits: &Bitmap,
    chunks: &[[u8; WIDTH]],
    range: std::ops::Range<usize>,
    selected: Option<(&[u32], usize, usize)>,
    read: impl Fn([u8; WIDTH]) -> T,
    precision: u8,
    scale: i8,
) -> exn::Result<Vector, IoError> {
    let limit = T::try_from(10i128.pow(precision.into())).ok();
    let mut invalid = false;
    if let Some((rows, base, page)) = selected {
        if rows.is_empty() {
            return Ok(vector(
                MutableBuffer::with_capacity(0).freeze(),
                None,
                precision,
                scale,
            ));
        }
        debug_assert!(rows.windows(2).all(|w| w[0] < w[1]));
        let mut out = MutableBuffer::with_capacity(rows.len());
        let mut validity = MutableBitmap::with_capacity(rows.len());
        let mut nullable = false;
        let mut cur_word = 0usize;
        let mut cur_bits = bits.get_word(0);
        let mut word_val_base = 0usize;
        let mut buf = [0i128; 64];
        let mut val_word = 0u64;
        let mut used = 0usize;
        for &r in rows {
            let row = base + r as usize - page;
            let target_word = row >> 6;
            while cur_word < target_word {
                word_val_base += cur_bits.count_ones() as usize;
                cur_word += 1;
                cur_bits = bits.get_word(cur_word);
            }
            let mask = 1u64 << (row & 63);
            if cur_bits & mask != 0 {
                let idx = word_val_base + (cur_bits & (mask - 1)).count_ones() as usize;
                let v = read(chunks[idx]);
                if let Some(limit) = limit {
                    invalid |= v <= -limit || v >= limit;
                }
                buf[used] = v.into();
                val_word |= 1u64 << used;
            } else {
                buf[used] = 0;
                nullable = true;
            }
            used += 1;
            if used == 64 {
                out.extend_from_slice(&buf);
                validity.append_bits(val_word, 64);
                val_word = 0;
                used = 0;
            }
        }
        if used > 0 {
            out.extend_from_slice(&buf[..used]);
            validity.append_bits(val_word, used);
        }
        if invalid {
            exn::bail!(IoError::data_corruption(
                "Parquet decimal coefficient overflow"
            ));
        }
        return Ok(vector(
            out.freeze(),
            nullable.then(|| validity.freeze()),
            precision,
            scale,
        ));
    }

    let valid = bits.slice(range.start, range.len());
    let mut dense = if range.start > 0 {
        bits.slice(0, range.start).count_ones()
    } else {
        0
    };
    if valid.all_set() {
        return project_coefficients(
            range.len(),
            |i| read(chunks[dense + i]),
            None,
            precision,
            scale,
        );
    }
    let mut out = MutableBuffer::with_capacity(range.len());
    for w in 0..valid.num_words() {
        let rem = (range.len() - w * 64).min(64);
        let mut word = valid.get_word(w);
        if word == 0 {
            out.resize(out.len() + rem, 0);
        } else if word == u64::MAX {
            let mut buf = [0i128; 64];
            let src = &chunks[dense..dense + 64];
            if let Some(limit) = limit {
                for (dst, &raw) in buf.iter_mut().zip(src) {
                    let v = read(raw);
                    invalid |= v <= -limit || v >= limit;
                    *dst = v.into();
                }
            } else {
                for (dst, &raw) in buf.iter_mut().zip(src) {
                    *dst = read(raw).into();
                }
            }
            out.extend_from_slice(&buf);
            dense += 64;
        } else {
            let mut buf = [0i128; 64];
            while word != 0 {
                let tz = word.trailing_zeros() as usize;
                word &= word - 1;
                let v = read(chunks[dense]);
                dense += 1;
                if let Some(limit) = limit {
                    invalid |= v <= -limit || v >= limit;
                }
                buf[tz] = v.into();
            }
            out.extend_from_slice(&buf[..rem]);
        }
    }
    if invalid {
        exn::bail!(IoError::data_corruption(
            "Parquet decimal coefficient overflow"
        ));
    }
    Ok(vector(out.freeze(), Some(valid), precision, scale))
}

pub fn decode(
    valid: Option<&Bitmap>,
    range: std::ops::Range<usize>,
    selected: Option<(&[u32], usize, usize)>,
    precision: u8,
    scale: i8,
    get: impl Fn(usize) -> exn::Result<i128, IoError>,
) -> exn::Result<Vector, IoError> {
    let n = selected.map_or(range.len(), |(rows, _, _)| rows.len());
    let mut out = MutableBuffer::with_capacity(n);
    let mut validity = MutableBitmap::new_all_set(n);
    let mut nullable = false;
    let mut cursor = range.start;
    let mut dense = valid.map_or(cursor, |b| bit_count(b, 0, cursor));
    if let Some(bits) = valid {
        for i in 0..n {
            let row = if let Some((rows, base, page)) = selected {
                let row = base + rows[i] as usize - page;
                dense += bit_count(bits, cursor, row);
                cursor = row + 1;
                row
            } else {
                range.start + i
            };
            if bits.is_set(row) {
                out.push(get(dense)?);
                dense += 1;
            } else {
                out.push(0);
                validity.unset(i);
                nullable = true;
            }
        }
    } else if let Some((rows, base, page)) = selected {
        for &r in rows {
            out.push(get(base + r as usize - page)?);
        }
    } else {
        for row in range {
            out.push(get(row)?);
        }
    }
    Ok(vector(
        out.freeze(),
        nullable.then(|| validity.freeze()),
        precision,
        scale,
    ))
}
