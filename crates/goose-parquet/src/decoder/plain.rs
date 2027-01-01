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

//! PLAIN value decoding, UTF-8 scanning/compaction, and validity-bitmap null expansion.

use std::sync::Arc;

use goose_ir::DataType;
use goose_vector::AlignedBuffer;
use goose_vector::BinaryViewBuilder;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::IoError;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::StringView;
use goose_vector::StringViewBuilder;
use goose_vector::Vector;
use goose_vector::eval_memory::EvalScratchGuard;
use parquet::basic::Encoding;
use parquet::basic::Type as PhysicalType;
use parquet::file::metadata::ColumnChunkMetaData;

use crate::decoder::decimal;
use crate::decoder::decode_parquet_integer;
use crate::decoder::parquet_integer_storage;
use crate::decoder::sink::BufferedSink;
use crate::decoder::sink::FixedLe;
use crate::schema::ScalarEncoding;
use crate::schema::float16_to_f32;
use crate::schema::int96_bytes_to_micros;
use crate::schema::micros_vector;
use crate::schema::uuid_text;

pub(crate) struct ParsedDataPage<'a> {
    pub page_rows: usize,
    pub non_null_count: usize,
    pub valid_bm: Option<Bitmap>,
    pub encoding: Encoding,
    pub values_buf: &'a [u8],
}

pub fn decode_plain_values(
    buf: &[u8],
    count: usize,
    dt: &DataType,
    col_meta: &ColumnChunkMetaData,
) -> exn::Result<Vector, IoError> {
    if let Some(encoding) = crate::schema::scalar_encoding(col_meta.column_descr())? {
        return decode_converted_page(encoding, buf, count, None, count, dt);
    }
    if let Some(storage) = parquet_integer_storage(dt) {
        return decode_parquet_integer(decode_plain_values(buf, count, &storage, col_meta)?, dt);
    }
    match dt {
        DataType::Boolean => {
            let need = count.div_ceil(8);
            if buf.len() < need {
                return Err(exn::Exn::new(IoError::data_corruption(format!(
                    "Truncated PLAIN Boolean buffer: {} < {need}",
                    buf.len()
                ))));
            }
            let num_words = count.div_ceil(64);
            let mut words = MutableBuffer::<u64>::with_capacity(num_words);
            let mut off = 0usize;
            for _ in 0..num_words {
                let mut w = 0u64;
                let take = (need - off).min(8);
                for b in 0..take {
                    w |= u64::from(buf[off + b]) << (b * 8);
                }
                words.push(w);
                off += take;
            }
            Ok(Vector::Flat(FlatVector::Boolean {
                values: Bitmap::from_raw_words(words.freeze(), count),
                nulls: None,
            }))
        }
        DataType::Decimal(p, s) => decimal::plain(buf, count, col_meta, *p, *s),
        DataType::Int32 | DataType::Date32 => decode_plain_fixed::<i32>(buf, count, dt, "Int32"),
        DataType::Int64 | DataType::TimestampMicros => {
            decode_plain_fixed::<i64>(buf, count, dt, "Int64")
        }
        DataType::Float32 => decode_plain_fixed::<f32>(buf, count, dt, "Float32"),
        DataType::Float64 => decode_plain_fixed::<f64>(buf, count, dt, "Float64"),
        DataType::Binary => {
            let mut out = BinaryViewBuilder::with_capacity(count.min(buf.len()));
            if col_meta.column_type() == PhysicalType::FIXED_LEN_BYTE_ARRAY {
                let width = usize::try_from(col_meta.column_descr().type_length())
                    .ok()
                    .filter(|n| *n != 0)
                    .ok_or_else(|| IoError::data_corruption("Invalid fixed-length binary size"))?;
                let size = width
                    .checked_mul(count)
                    .ok_or_else(|| IoError::data_corruption("Fixed-length binary size overflow"))?;
                let data = buf.get(..size).ok_or_else(|| {
                    IoError::data_corruption("Truncated fixed-length binary page")
                })?;
                for value in data.chunks_exact(width) {
                    out.try_append(value).map_err(crate::from_vector)?;
                }
            } else {
                let mut pos = 0;
                for _ in 0..count {
                    let (start, end) = next_plain_byte_array_range(
                        buf,
                        &mut pos,
                        "Truncated binary length",
                        "Truncated binary payload",
                    )?;
                    out.try_append(&buf[start..end])
                        .map_err(crate::from_vector)?;
                }
            }
            Ok(Vector::Flat(out.finish()))
        }
        DataType::Utf8 => gather_plain_utf8(buf, count, None, 0..count),
        other => Err(exn::Exn::new(IoError::data_corruption(format!(
            "Unsupported PLAIN type {other:?}"
        )))),
    }
}

/// Converts whole PLAIN lanes of `encoding.width()` bytes directly into the final page vector,
/// avoiding intermediate dense buffers and double eval-memory charges on nullable pages.
pub(crate) fn decode_converted_page(
    encoding: ScalarEncoding,
    buf: &[u8],
    non_null_count: usize,
    valid_bm: Option<&Bitmap>,
    page_rows: usize,
    dt: &DataType,
) -> exn::Result<Vector, IoError> {
    encoding.check_target_type(dt)?;
    let width = encoding.width();
    let len = non_null_count
        .checked_mul(width)
        .ok_or_else(|| IoError::data_corruption("Converted Parquet PLAIN size overflow"))?;
    let bytes = buf
        .get(..len)
        .ok_or_else(|| IoError::data_corruption("Truncated converted Parquet PLAIN page"))?;
    let nulls = valid_bm.cloned();
    let micros = match encoding {
        ScalarEncoding::Uuid => {
            let mut guard = EvalScratchGuard::default();
            let bitmap_bytes = valid_bm.map_or(0, |_| page_rows.div_ceil(64).saturating_mul(8));
            let reserve = page_rows
                .saturating_mul(std::mem::size_of::<StringView>())
                .saturating_add(non_null_count.saturating_mul(36))
                .saturating_add(bitmap_bytes);
            guard
                .try_reserve_total(reserve)
                .map_err(crate::from_vector)?;
            let mut views = MutableBuffer::<StringView>::with_capacity(page_rows);
            let mut payload = Vec::with_capacity(non_null_count.saturating_mul(36));
            let mut values = bytes.chunks_exact(width);
            for row in 0..page_rows {
                if valid_bm.is_some_and(|bm| !bm.is_set(row)) {
                    views.push(StringView::default());
                    continue;
                }
                let raw = values
                    .next()
                    .ok_or_else(|| IoError::data_corruption("Missing Parquet non-NULL value"))?;
                let uuid = uuid_text(raw)?;
                let end = payload
                    .len()
                    .checked_add(uuid.len())
                    .and_then(|n| u32::try_from(n).ok())
                    .ok_or_else(|| {
                        IoError::data_corruption("Parquet UUID page exceeds 32-bit view offset")
                    })?;
                let offset = end - uuid.len() as u32;
                payload.extend_from_slice(&uuid);
                views.push(StringView::new_out_of_line(&uuid, 0, offset));
            }
            let buffers = if payload.is_empty() {
                Vec::new()
            } else {
                vec![payload.into()]
            };
            guard.transfer_to_scope();
            return Ok(Vector::Flat(FlatVector::Utf8 {
                views: views.freeze(),
                buffers: Arc::new(buffers),
                nulls,
                is_ascii: true,
            }));
        }
        ScalarEncoding::Float16 => {
            return Ok(Vector::Flat(FlatVector::Float32 {
                values: convert_lanes(bytes, valid_bm, page_rows, |lane| {
                    Ok(float16_to_f32(u16::from_le_bytes(lane)))
                })?,
                nulls,
            }));
        }
        ScalarEncoding::Int96 => convert_lanes(bytes, valid_bm, page_rows, int96_bytes_to_micros)?,
        ScalarEncoding::TimeMillis => convert_lanes(bytes, valid_bm, page_rows, |lane| {
            encoding.micros(i64::from(i32::from_le_bytes(lane)))
        })?,
        ScalarEncoding::TimestampMillis
        | ScalarEncoding::TimestampNanos
        | ScalarEncoding::TimeMicros
        | ScalarEncoding::TimeNanos => convert_lanes(bytes, valid_bm, page_rows, |lane| {
            encoding.micros(i64::from_le_bytes(lane))
        })?,
    };
    micros_vector(dt, micros, nulls)
}

fn convert_lanes<const W: usize, T: Copy + Default + Send + Sync + 'static>(
    bytes: &[u8],
    valid_bm: Option<&Bitmap>,
    page_rows: usize,
    convert: impl Fn([u8; W]) -> exn::Result<T, IoError>,
) -> exn::Result<AlignedBuffer<T>, IoError> {
    let (lanes, _) = bytes.as_chunks::<W>();
    let bitmap_bytes = valid_bm.map_or(0, |_| page_rows.div_ceil(64).saturating_mul(8));
    let mut guard = EvalScratchGuard::default();
    guard
        .try_reserve_total(
            page_rows
                .saturating_mul(std::mem::size_of::<T>())
                .saturating_add(bitmap_bytes),
        )
        .map_err(crate::from_vector)?;
    let mut out = MutableBuffer::with_capacity(page_rows);
    if let Some(bm) = valid_bm {
        let mut iter = lanes.iter();
        for row in 0..page_rows {
            if bm.is_set(row) {
                let lane = iter
                    .next()
                    .ok_or_else(|| IoError::data_corruption("Missing Parquet non-NULL value"))?;
                out.push(convert(*lane)?);
            } else {
                out.push(T::default());
            }
        }
    } else {
        for &lane in lanes {
            out.push(convert(lane)?);
        }
    }
    guard.transfer_to_scope();
    Ok(out.freeze())
}

/// PLAIN text lengths and UTF-8 must be valid even for rejected rows, but only
/// requested rows need StringViews and backing bytes. Targets are page-local.
pub fn gather_plain_utf8(
    buf: &[u8],
    rows: usize,
    valid: Option<&Bitmap>,
    targets: impl ExactSizeIterator<Item = usize>,
) -> exn::Result<Vector, IoError> {
    let mut out = StringViewBuilder::with_capacity(targets.len());
    visit_plain_utf8(buf, rows, valid, targets, |value| {
        if let Some((_, text)) = value {
            out.try_append_str(text).map_err(crate::from_vector)?;
        } else {
            out.append_null();
        }
        Ok(())
    })?;
    Ok(Vector::Flat(out.finish()))
}

#[inline(always)]
pub(crate) fn next_plain_byte_array_range(
    buf: &[u8],
    pos: &mut usize,
    len_err: &'static str,
    payload_err: &'static str,
) -> exn::Result<(usize, usize), IoError> {
    let len = buf
        .get(*pos..)
        .and_then(|s| s.first_chunk::<4>())
        .ok_or_else(|| IoError::data_corruption(len_err))?;
    let start = *pos + 4;
    let end = start
        .checked_add(u32::from_le_bytes(*len) as usize)
        .filter(|&e| e <= buf.len())
        .ok_or_else(|| IoError::data_corruption(payload_err))?;
    *pos = end;
    Ok((start, end))
}

#[inline(always)]
pub(crate) fn checked_plain_utf8<'a>(
    page: Option<&'a str>,
    bytes: &'a [u8],
    start: usize,
    end: usize,
    err_prefix: &'static str,
) -> exn::Result<&'a str, IoError> {
    if let Some(s) = page.and_then(|p| p.get(start..end)) {
        return Ok(s);
    }
    std::str::from_utf8(&bytes[start..end])
        .map_err(|e| exn::Exn::new(IoError::data_corruption(format!("{err_prefix}: {e}"))))
}

/// Validate every encoded value, including those omitted by the selection.
fn visit_plain_utf8(
    buf: &[u8],
    rows: usize,
    valid: Option<&Bitmap>,
    targets: impl ExactSizeIterator<Item = usize>,
    mut emit: impl FnMut(Option<(usize, &str)>) -> exn::Result<(), IoError>,
) -> exn::Result<(), IoError> {
    if valid.map_or(rows, Bitmap::count_ones) > buf.len() / 4 {
        exn::bail!(IoError::data_corruption(
            "Truncated PLAIN BYTE_ARRAY lengths"
        ));
    }
    let mut targets = targets.peekable();
    // Short ASCII lengths are valid UTF-8 too. One pass validates a whole page
    // in this common case; check each value boundary before borrowing its str.
    let text = std::str::from_utf8(buf).ok();
    let mut pos = 0usize;
    for row in 0..rows {
        let keep = targets.next_if_eq(&row).is_some();
        if valid.is_some_and(|mask| !mask.is_set(row)) {
            if keep {
                emit(None)?;
            }
            continue;
        }
        let (start, end) = next_plain_byte_array_range(
            buf,
            &mut pos,
            "Truncated PLAIN BYTE_ARRAY len",
            "Truncated PLAIN BYTE_ARRAY payload",
        )?;
        let s = checked_plain_utf8(text, buf, start, end, "Invalid UTF-8 in parquet PLAIN page")?;
        if keep {
            emit(Some((start, s)))?;
        }
    }
    Ok(())
}

/// Build offsets into an owned decompression buffer. Only compressed dense pages
/// whose strings occupy most of the buffer are retained in this representation.
pub(crate) fn plain_text_views(
    buf: &[u8],
    rows: usize,
    valid: Option<&Bitmap>,
    page_offset: usize,
) -> exn::Result<(MutableBuffer<StringView>, usize, bool), IoError> {
    let mut live_bytes = 0;
    let mut all_ascii = true;
    let mut views = MutableBuffer::with_capacity(rows);
    visit_plain_utf8(buf, rows, valid, 0..rows, |value| {
        let view = match value {
            Some((_, text)) if text.len() <= StringView::INLINE_MAX => {
                if all_ascii && !text.is_ascii() {
                    all_ascii = false;
                }
                StringView::new_inline(text.as_bytes())
            }
            Some((pos, text)) => {
                if all_ascii && !text.is_ascii() {
                    all_ascii = false;
                }
                live_bytes += text.len();
                let offset = u32::try_from(page_offset + pos).map_err(|_| {
                    IoError::data_corruption("Parquet string offset exceeds 32 bits")
                })?;
                StringView::try_new_out_of_line(text.as_bytes(), 0, offset)
                    .map_err(crate::from_vector)?
            }
            None => StringView::default(),
        };
        views.push(view);
        Ok(())
    })?;
    Ok((views, live_bytes, all_ascii))
}

/// Keep the decompression allocation only when at least half of its capacity
/// backs out-of-line views. Otherwise compact only the already-validated
/// out-of-line payloads into an exact-sized buffer without re-parsing UTF-8.
pub fn dense_text_page(
    page: &mut Vec<u8>,
    values: std::ops::Range<usize>,
    rows: usize,
    nulls: Option<Bitmap>,
) -> exn::Result<Vector, IoError> {
    let payload = &page[values.clone()];
    let (mut views, live_bytes, is_ascii) =
        plain_text_views(payload, rows, nulls.as_ref(), values.start)?;
    let buffers = if live_bytes == 0 {
        Vec::new()
    } else if live_bytes < page.capacity().div_ceil(2) {
        let mut compact = Vec::with_capacity(live_bytes);
        for view in views.as_mut_slice() {
            if !view.is_inline() {
                let (_, offset) = view.out_of_line_loc();
                let start = offset as usize;
                let end = start + view.len as usize;
                let bytes = &page[start..end];
                let new_off = u32::try_from(compact.len()).map_err(|_| {
                    IoError::data_corruption("Parquet string offset exceeds 32 bits")
                })?;
                compact.extend_from_slice(bytes);
                *view = StringView::new_out_of_line(bytes, 0, new_off);
            }
        }
        vec![compact.into()]
    } else {
        let mut backing = std::mem::take(page);
        backing.truncate(values.end);
        vec![backing.into()]
    };
    Ok(Vector::Flat(FlatVector::Utf8 {
        views: views.freeze(),
        buffers: Arc::new(buffers),
        nulls,
        is_ascii,
    }))
}

fn decode_plain_fixed<T: FixedLe>(
    buf: &[u8],
    count: usize,
    dt: &DataType,
    label: &str,
) -> exn::Result<Vector, IoError> {
    let need = count
        .checked_mul(T::SIZE)
        .ok_or_else(|| IoError::data_corruption("Parquet PLAIN size overflow"))?;
    if buf.len() < need {
        return Err(exn::Exn::new(IoError::data_corruption(format!(
            "Truncated PLAIN {label} buffer: {} < {need}",
            buf.len()
        ))));
    }
    let mut sink = BufferedSink::<T>::with_capacity(count);
    sink.extend_from_raw_le(buf, count);
    Ok(sink.finish(None, dt))
}

#[inline]
fn scatter_valid<T: Copy + Default + Send + Sync + 'static>(
    dense: &[T],
    valid_bm: &Bitmap,
    page_rows: usize,
) -> exn::Result<AlignedBuffer<T>, IoError> {
    let mut out = MutableBuffer::with_capacity(page_rows);
    let mut values = dense.iter();
    for row in 0..page_rows {
        out.push(if valid_bm.is_set(row) {
            *values
                .next()
                .ok_or_else(|| IoError::data_corruption("Missing Parquet non-NULL value"))?
        } else {
            T::default()
        });
    }
    Ok(out.freeze())
}

pub fn expand_plain_with_nulls(
    dense_non_null: &Vector,
    valid_bm: &Bitmap,
    page_rows: usize,
    dt: &DataType,
) -> exn::Result<Vector, IoError> {
    if dense_non_null.data_type() != *dt {
        exn::bail!(IoError::data_corruption(
            "Parquet PLAIN vector type disagrees with column type"
        ));
    }
    macro_rules! scatter_flat {
        ($values:expr, $kind:ident) => {
            Ok(Vector::Flat(FlatVector::$kind {
                values: scatter_valid($values.as_slice(), valid_bm, page_rows)?,
                nulls: Some(valid_bm.clone()),
            }))
        };
    }

    match dense_non_null {
        Vector::Flat(FlatVector::Decimal128 {
            values,
            precision,
            scale,
            ..
        }) => Ok(Vector::Flat(FlatVector::Decimal128 {
            values: scatter_valid(values.as_slice(), valid_bm, page_rows)?,
            precision: *precision,
            scale: *scale,
            nulls: Some(valid_bm.clone()),
        })),
        Vector::Flat(FlatVector::Int8 { values, .. }) => scatter_flat!(values, Int8),
        Vector::Flat(FlatVector::Int16 { values, .. }) => scatter_flat!(values, Int16),
        Vector::Flat(FlatVector::UInt8 { values, .. }) => scatter_flat!(values, UInt8),
        Vector::Flat(FlatVector::UInt16 { values, .. }) => scatter_flat!(values, UInt16),
        Vector::Flat(FlatVector::UInt32 { values, .. }) => scatter_flat!(values, UInt32),
        Vector::Flat(FlatVector::UInt64 { values, .. }) => scatter_flat!(values, UInt64),
        Vector::Flat(FlatVector::Int32 { values, .. }) => scatter_flat!(values, Int32),
        Vector::Flat(FlatVector::Date32 { values, .. }) => scatter_flat!(values, Date32),
        Vector::Flat(FlatVector::Int64 { values, .. }) => scatter_flat!(values, Int64),
        Vector::Flat(FlatVector::TimestampMicros { values, .. }) => {
            scatter_flat!(values, TimestampMicros)
        }
        Vector::Flat(FlatVector::Float32 { values, .. }) => scatter_flat!(values, Float32),
        Vector::Flat(FlatVector::Float64 { values, .. }) => scatter_flat!(values, Float64),
        Vector::Flat(FlatVector::Boolean { values, .. }) => {
            let mut out = MutableBitmap::with_capacity(page_rows);
            let mut v_idx = 0usize;
            for r in 0..page_rows {
                if valid_bm.is_set(r) {
                    if v_idx >= values.len() {
                        exn::bail!(IoError::data_corruption("Missing Parquet non-NULL value"));
                    }
                    out.push(values.is_set(v_idx));
                    v_idx += 1;
                } else {
                    out.push(false);
                }
            }
            Ok(Vector::Flat(FlatVector::Boolean {
                values: out.freeze(),
                nulls: Some(valid_bm.clone()),
            }))
        }
        Vector::Flat(FlatVector::Binary { views, buffers, .. }) => {
            Ok(Vector::Flat(FlatVector::Binary {
                views: scatter_valid(views.as_slice(), valid_bm, page_rows)?,
                buffers: Arc::clone(buffers),
                nulls: Some(valid_bm.clone()),
            }))
        }
        Vector::Flat(FlatVector::Utf8 {
            views,
            buffers,
            is_ascii,
            ..
        }) => Ok(Vector::Flat(FlatVector::Utf8 {
            views: scatter_valid(views.as_slice(), valid_bm, page_rows)?,
            buffers: Arc::clone(buffers),
            nulls: Some(valid_bm.clone()),
            is_ascii: *is_ascii,
        })),
        _ => unreachable!(),
    }
}

pub(crate) fn attach_nulls_if_any(vec: Vector, nulls: Option<Bitmap>) -> Vector {
    match (vec, nulls) {
        (Vector::Flat(flat), Some(nb)) => Vector::Flat(flat.with_validity(Some(nb))),
        (vec, _) => vec,
    }
}
