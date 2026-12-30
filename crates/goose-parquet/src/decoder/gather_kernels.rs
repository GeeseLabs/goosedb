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

//! Low-level typed page gather kernels for fixed-width, raw dictionary, and decimal streams.

use goose_ir::DataType;
use goose_vector::Bitmap;
use goose_vector::IoError;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::Vector;

use crate::decoder::PageSlice;
use crate::decoder::RleStream;
use crate::decoder::fixed_elem_size;
use crate::decoder::rle_bitpack::IdBlock;
use crate::decoder::rle_bitpack::decode_dict_ids;
use crate::decoder::rle_bitpack::visit_dict_range;
use crate::decoder::rle_bitpack::visit_rle_sparse;
use crate::decoder::sink::BufferedSink;
use crate::decoder::sink::DecimalSink;
use crate::decoder::sink::FixedLe;
use crate::decoder::sink::TypedSink;

/// Fused dense RLE/Bit-Packing unpack + raw fixed-width dictionary gather (`valid_bm.is_none()`,
/// `active_rows.is_none()`), writing directly into `sink` without touching `rle_buf`.
#[cfg(feature = "test-utils")]
pub fn gather_rle_raw_dict_dense<T: FixedLe>(
    data: &[u8],
    bit_width: u8,
    total_rows: usize,
    local_start: usize,
    local_end: usize,
    raw_buf: &[u8],
    sink: &mut BufferedSink<T>,
) -> exn::Result<(), IoError> {
    let dict_len = raw_buf.len() / T::SIZE;
    visit_dict_range(
        data,
        bit_width,
        total_rows,
        local_start,
        local_end,
        dict_len,
        |block| match block {
            IdBlock::Repeated(id, len) => {
                let v = T::read_at(raw_buf, id as usize);
                for _ in 0..len {
                    sink.push(v);
                }
            }
            IdBlock::Values(ids) => {
                for &id in ids {
                    sink.push(T::read_at(raw_buf, id as usize));
                }
            }
        },
    )
}

macro_rules! dispatch_sink {
    ($sink:expr, $s:ident => $body:expr) => {
        match $sink {
            TypedSink::I32($s) => $body,
            TypedSink::I64($s) => $body,
            TypedSink::F32($s) => $body,
            TypedSink::F64($s) => $body,
        }
    };
}

/// Borrowed raw integer-backed Parquet decimal dictionary descriptor.
#[derive(Clone, Copy)]
pub struct RawDecimalDict<'a> {
    pub raw_buf: &'a [u8],
    pub is_i64: bool,
    pub precision: u8,
    pub scale: i8,
}

trait RawDecimalInt: Copy {
    const SIZE: usize;
    const SAFE_PRECISION: u8;
    fn read_at(buf: &[u8], idx: usize) -> Self;
    fn unsigned_abs_u64(self) -> u64;
    fn to_i128(self) -> i128;
}

impl RawDecimalInt for i64 {
    const SIZE: usize = 8;
    const SAFE_PRECISION: u8 = 19;
    #[inline(always)]
    fn read_at(buf: &[u8], idx: usize) -> Self {
        let off = idx * 8;
        i64::from_le_bytes(buf[off..off + 8].try_into().unwrap())
    }
    #[inline(always)]
    fn unsigned_abs_u64(self) -> u64 {
        self.unsigned_abs()
    }
    #[inline(always)]
    fn to_i128(self) -> i128 {
        i128::from(self)
    }
}

impl RawDecimalInt for i32 {
    const SIZE: usize = 4;
    const SAFE_PRECISION: u8 = 10;
    #[inline(always)]
    fn read_at(buf: &[u8], idx: usize) -> Self {
        let off = idx * 4;
        i32::from_le_bytes(buf[off..off + 4].try_into().unwrap())
    }
    #[inline(always)]
    fn unsigned_abs_u64(self) -> u64 {
        u64::from(self.unsigned_abs())
    }
    #[inline(always)]
    fn to_i128(self) -> i128 {
        i128::from(self)
    }
}

trait RawDictSink {
    type Val: Copy + Default;
    fn push(&mut self, v: Self::Val);
    fn extend_slice(&mut self, slice: &[Self::Val]);
}

impl<T: FixedLe> RawDictSink for BufferedSink<T> {
    type Val = T;
    #[inline(always)]
    fn push(&mut self, v: T) {
        BufferedSink::push(self, v);
    }
    #[inline(always)]
    fn extend_slice(&mut self, slice: &[T]) {
        BufferedSink::extend_slice(self, slice);
    }
}

impl RawDictSink for DecimalSink {
    type Val = i128;
    #[inline(always)]
    fn push(&mut self, v: i128) {
        DecimalSink::push(self, v);
    }
    #[inline(always)]
    fn extend_slice(&mut self, slice: &[i128]) {
        DecimalSink::extend_slice(self, slice);
    }
}

fn gather_rle_raw_dict_page_generic<S: RawDictSink>(
    stream: RleStream<'_>,
    slice: PageSlice<'_>,
    rle_buf: &mut Vec<u32>,
    sink: &mut S,
    mut read: impl FnMut(u32) -> S::Val,
) -> exn::Result<(), IoError> {
    let mut tmp = [S::Val::default(); 32];
    if let Some(act) = slice
        .active
        .filter(|rows| rows.len() != stream.non_null_count)
    {
        if act.is_empty() {
            return Ok(());
        }
        if act.len().saturating_mul(4) < stream.non_null_count {
            visit_rle_sparse(
                stream,
                slice.morsel_start,
                slice.page_row_base,
                act,
                |_m_row, dict_id| sink.push(read(dict_id)),
            )?;
        } else if act.len() >= stream.non_null_count - stream.non_null_count / 4 {
            let mut rows = act;
            let mut at = 0usize;
            visit_dict_range(
                stream.data,
                stream.bit_width,
                stream.non_null_count,
                0,
                stream.non_null_count,
                stream.dict_len,
                |block| match block {
                    IdBlock::Repeated(id, len) => {
                        let kept = rows.partition_point(|&row| slice.physical_row(row) < at + len);
                        if kept > 0 {
                            let v = read(id);
                            for _ in 0..kept {
                                sink.push(v);
                            }
                            rows = &rows[kept..];
                        }
                        at += len;
                    }
                    IdBlock::Values(ids) => {
                        let end = at + ids.len();
                        if rows
                            .get(ids.len() - 1)
                            .is_some_and(|&r| slice.physical_row(r) == end - 1)
                        {
                            for (dst, &id) in tmp[..ids.len()].iter_mut().zip(ids) {
                                *dst = read(id);
                            }
                            sink.extend_slice(&tmp[..ids.len()]);
                            rows = &rows[ids.len()..];
                        } else if ids.len() >= 16 {
                            let mut chunk_at = at;
                            for chunk in ids.chunks(8) {
                                let chunk_end = chunk_at + chunk.len();
                                if rows
                                    .get(chunk.len() - 1)
                                    .is_some_and(|&r| slice.physical_row(r) == chunk_end - 1)
                                {
                                    for (dst, &id) in tmp[..chunk.len()].iter_mut().zip(chunk) {
                                        *dst = read(id);
                                    }
                                    sink.extend_slice(&tmp[..chunk.len()]);
                                    rows = &rows[chunk.len()..];
                                } else {
                                    while let Some((&row, rest)) = rows.split_first() {
                                        let index = slice.physical_row(row);
                                        if index >= chunk_end {
                                            break;
                                        }
                                        sink.push(read(chunk[index - chunk_at]));
                                        rows = rest;
                                    }
                                }
                                chunk_at = chunk_end;
                            }
                        } else {
                            while let Some((&row, rest)) = rows.split_first() {
                                let index = slice.physical_row(row);
                                if index >= end {
                                    break;
                                }
                                sink.push(read(ids[index - at]));
                                rows = rest;
                            }
                        }
                        at = end;
                    }
                },
            )?;
            if !rows.is_empty() {
                exn::bail!(IoError::data_corruption(
                    "Parquet selection exceeds page row count"
                ));
            }
        } else {
            decode_dict_ids(
                stream.data,
                stream.bit_width,
                stream.non_null_count,
                stream.dict_len,
                rle_buf,
            )?;
            for &m_row in act {
                sink.push(read(rle_buf[slice.physical_row(m_row)]));
            }
        }
    } else {
        visit_dict_range(
            stream.data,
            stream.bit_width,
            stream.non_null_count,
            slice.local_start,
            slice.local_end,
            stream.dict_len,
            |block| match block {
                IdBlock::Repeated(id, len) => {
                    let v = read(id);
                    for _ in 0..len {
                        sink.push(v);
                    }
                }
                IdBlock::Values(ids) => {
                    for (dst, &id) in tmp[..ids.len()].iter_mut().zip(ids) {
                        *dst = read(id);
                    }
                    sink.extend_slice(&tmp[..ids.len()]);
                }
            },
        )?;
    }
    Ok(())
}

pub fn gather_rle_raw_decimal_page(
    dict: RawDecimalDict<'_>,
    stream: RleStream<'_>,
    slice: PageSlice<'_>,
    rle_buf: &mut Vec<u32>,
    sink: &mut DecimalSink,
) -> exn::Result<(), IoError> {
    macro_rules! run {
        ($ty:ty, $check:literal) => {
            gather_rle_raw_decimal_typed::<$ty, $check>(dict, stream, slice, rle_buf, sink)
        };
    }
    match (dict.is_i64, dict.precision) {
        (true, p) if (i64::SAFE_PRECISION..=38).contains(&p) => run!(i64, false),
        (true, _) => run!(i64, true),
        (false, p) if (i32::SAFE_PRECISION..=38).contains(&p) => run!(i32, false),
        (false, _) => run!(i32, true),
    }
}

fn gather_rle_raw_decimal_typed<T: RawDecimalInt, const CHECK_PREC: bool>(
    dict: RawDecimalDict<'_>,
    stream: RleStream<'_>,
    slice: PageSlice<'_>,
    rle_buf: &mut Vec<u32>,
    sink: &mut DecimalSink,
) -> exn::Result<(), IoError> {
    let stream = RleStream {
        dict_len: dict.raw_buf.len() / T::SIZE,
        ..stream
    };
    let limit: u64 = if !CHECK_PREC {
        u64::MAX
    } else if dict.precision == 0 || dict.precision > 38 {
        0
    } else {
        10u64.pow(u32::from(dict.precision))
    };
    let mut bad = 0u64;
    gather_rle_raw_dict_page_generic(stream, slice, rle_buf, sink, |dict_id| {
        let raw = T::read_at(dict.raw_buf, dict_id as usize);
        if CHECK_PREC {
            bad |= u64::from(raw.unsigned_abs_u64() >= limit);
        }
        raw.to_i128()
    })?;
    if bad != 0 {
        return Err(exn::Exn::new(IoError::data_corruption(format!(
            "Parquet DECIMAL({},{}) coefficient overflow",
            dict.precision, dict.scale
        ))));
    }
    Ok(())
}

/// Decodes a dictionary-encoded numeric column chunk page into `sink`, avoiding
/// full-page `rle_buf` materialization for both sparse and high-survival selections.
pub(crate) fn gather_rle_raw_dict_page_typed(
    raw_dict_buf: &[u8],
    stream: RleStream<'_>,
    slice: PageSlice<'_>,
    rle_buf: &mut Vec<u32>,
    sink: &mut TypedSink,
) -> exn::Result<(), IoError> {
    fn run_gather<T: FixedLe>(
        raw_dict_buf: &[u8],
        stream: RleStream<'_>,
        slice: PageSlice<'_>,
        rle_buf: &mut Vec<u32>,
        sink: &mut BufferedSink<T>,
    ) -> exn::Result<(), IoError> {
        let stream = RleStream {
            dict_len: raw_dict_buf.len() / T::SIZE,
            ..stream
        };
        gather_rle_raw_dict_page_generic(stream, slice, rle_buf, sink, |dict_id| {
            T::read_at(raw_dict_buf, dict_id as usize)
        })
    }

    dispatch_sink!(sink, s => run_gather(raw_dict_buf, stream, slice, rle_buf, s))
}

pub(crate) fn gather_plain_page_typed(
    values_buf: &[u8],
    slice: PageSlice<'_>,
    sink: &mut TypedSink,
) {
    fn run_plain_gather<T: FixedLe>(
        values_buf: &[u8],
        slice: PageSlice<'_>,
        sink: &mut BufferedSink<T>,
    ) {
        if let Some(act) = slice.active {
            let sz = T::SIZE;
            let (chunks, remainder) = act.as_chunks::<8>();
            for chunk in chunks {
                let first = chunk[0];
                if chunk[7] == first.saturating_add(7) {
                    let start = slice.physical_row(first);
                    sink.extend_from_raw_le(&values_buf[start * sz..(start + 8) * sz], 8);
                } else {
                    for &m_row in chunk {
                        sink.push(T::read_at(values_buf, slice.physical_row(m_row)));
                    }
                }
            }
            for &m_row in remainder {
                sink.push(T::read_at(values_buf, slice.physical_row(m_row)));
            }
        } else {
            let count = slice.local_end - slice.local_start;
            let sz = T::SIZE;
            sink.extend_from_raw_le(
                &values_buf[slice.local_start * sz..slice.local_end * sz],
                count,
            );
        }
    }

    dispatch_sink!(sink, s => run_plain_gather(values_buf, slice, s));
}

/// Materialize a contiguous interval using the page validity bitmap directly.
/// Dictionary IDs have already been checked and are packed across valid rows only.
fn dense_nullable_dictionary<T: FixedLe>(
    raw: &[u8],
    ids: &[u32],
    validity: &Bitmap,
    start: usize,
    len: usize,
    dt: &DataType,
) -> Vector {
    let mut cursor = if start == 0 {
        0
    } else {
        validity.slice(0, start).count_ones()
    };
    let valid = validity.slice(start, len);
    let mut values = MutableBuffer::<T>::zeroed(len);
    for (word, out) in values.as_mut_slice().chunks_mut(64).enumerate() {
        let mut mask = valid.get_word(word);
        if mask.count_ones() as usize == out.len() {
            for (dst, &id) in out.iter_mut().zip(&ids[cursor..]) {
                *dst = T::read_at(raw, id as usize);
            }
            cursor += out.len();
        } else {
            while mask != 0 {
                out[mask.trailing_zeros() as usize] = T::read_at(raw, ids[cursor] as usize);
                cursor += 1;
                mask &= mask - 1;
            }
        }
    }
    T::wrap_flat(values.freeze(), Some(valid), dt)
}

fn valid_word_offsets(valid: &Bitmap, offsets: &mut Vec<u32>) {
    offsets.clear();
    let mut count = 0;
    for w in 0..valid.num_words() {
        offsets.push(count);
        count += valid.get_word(w).count_ones();
    }
}

#[inline]
fn physical_value_at(valid: &Bitmap, offsets: &[u32], row: usize) -> Option<u32> {
    let word = valid.get_word(row / 64);
    let bit = 1u64 << (row % 64);
    (word & bit != 0).then(|| offsets[row / 64] + (word & (bit - 1)).count_ones())
}

// Convert sorted logical row positions to the packed non-NULL value stream.
// Only selected dictionary IDs have to be unpacked from a sparse page.
fn sparse_nullable_ids(
    valid: &Bitmap,
    stream: RleStream<'_>,
    slice: PageSlice<'_>,
    rows: &[u32],
    offsets: &mut Vec<u32>,
    ids: &mut Vec<u32>,
) -> exn::Result<Bitmap, IoError> {
    valid_word_offsets(valid, offsets);
    let mut wanted = Vec::with_capacity(rows.len());
    let mut validity = MutableBitmap::with_capacity(rows.len());
    for &r in rows {
        let index = physical_value_at(valid, offsets, slice.physical_row(r));
        if let Some(i) = index {
            wanted.push(i);
        }
        validity.push(index.is_some());
    }
    ids.clear();
    visit_rle_sparse(stream, 0, 0, &wanted, |_, id| ids.push(id))?;
    if ids.len() != wanted.len() {
        return Err(exn::Exn::new(IoError::data_corruption(
            "Incomplete sparse Parquet dictionary IDs",
        )));
    }
    Ok(validity.freeze())
}

fn selected_nullable_dictionary<T: FixedLe>(
    raw: &[u8],
    ids: &[u32],
    valid: &Bitmap,
    slice: PageSlice<'_>,
    selected: &[u32],
    dt: &DataType,
    prefix: &mut Vec<u32>,
) -> Vector {
    valid_word_offsets(valid, prefix);
    let mut out = MutableBuffer::<T>::zeroed(selected.len());
    let mut words = MutableBuffer::<u64>::with_capacity(selected.len().div_ceil(64));
    let mut all_valid = true;
    for (targets, dest) in selected.chunks(64).zip(out.as_mut_slice().chunks_mut(64)) {
        let mut flags = 0;
        for (i, (&target, slot)) in targets.iter().zip(dest).enumerate() {
            let r = slice.physical_row(target);
            if let Some(offset) = physical_value_at(valid, prefix, r) {
                *slot = T::read_at(raw, ids[offset as usize] as usize);
                flags |= 1u64 << i;
            } else {
                all_valid = false;
            }
        }
        words.push(flags);
    }
    let nulls = (!all_valid).then(|| Bitmap::from_raw_words(words.freeze(), selected.len()));
    T::wrap_flat(out.freeze(), nulls, dt)
}

pub(crate) fn gather_nullable_raw_dict_piece(
    raw_buf: &[u8],
    storage_dt: &DataType,
    valid: &Bitmap,
    stream: RleStream<'_>,
    slice: PageSlice<'_>,
    val_idx_scratch: &mut Vec<u32>,
    rle_buf: &mut Vec<u32>,
) -> exn::Result<(Vector, usize), IoError> {
    let stream = RleStream {
        dict_len: raw_buf.len() / fixed_elem_size(storage_dt),
        ..stream
    };
    let sparse_valid = match slice.active {
        Some(rows) if rows.len().saturating_mul(8) < stream.non_null_count => Some(
            sparse_nullable_ids(valid, stream, slice, rows, val_idx_scratch, rle_buf)?,
        ),
        _ => {
            decode_dict_ids(
                stream.data,
                stream.bit_width,
                stream.non_null_count,
                stream.dict_len,
                rle_buf,
            )?;
            None
        }
    };
    let len = slice
        .active
        .map_or(slice.local_end - slice.local_start, <[u32]>::len);
    macro_rules! materialize {
        ($ty:ty) => {
            match (&sparse_valid, slice.active) {
                (Some(v), _) => {
                    dense_nullable_dictionary::<$ty>(raw_buf, rle_buf, v, 0, len, storage_dt)
                }
                (_, Some(rows)) => selected_nullable_dictionary::<$ty>(
                    raw_buf,
                    rle_buf,
                    valid,
                    slice,
                    rows,
                    storage_dt,
                    val_idx_scratch,
                ),
                (_, None) => dense_nullable_dictionary::<$ty>(
                    raw_buf,
                    rle_buf,
                    valid,
                    slice.local_start,
                    len,
                    storage_dt,
                ),
            }
        };
    }
    let piece = match storage_dt {
        DataType::Int32 | DataType::Date32 => materialize!(i32),
        DataType::Int64 | DataType::TimestampMicros => materialize!(i64),
        DataType::Float32 => materialize!(f32),
        DataType::Float64 => materialize!(f64),
        _ => unreachable!("raw fixed dictionary type"),
    };
    Ok((piece, len))
}
