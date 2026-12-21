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

use super::rle_bitpack::append_dense_dict_ids;
use super::*;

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

// ============================================================================
// Definition levels & PLAIN page decoders
// ============================================================================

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

/// Helper to push a slice of active rows from raw fixed-width PLAIN or raw fixed-width
/// RLE_DICTIONARY directly into a `TypedSink`.
/// Batched writer into `MutableBuffer<i128>` for single-pass integer-backed DECIMAL gather.
pub struct DecimalSink {
    out: MutableBuffer<i128>,
    stage: [i128; 64],
    stage_len: usize,
    precision: u8,
    scale: i8,
}

impl DecimalSink {
    pub fn with_capacity(cap: usize, precision: u8, scale: i8) -> Self {
        Self {
            out: MutableBuffer::with_capacity(cap),
            stage: [0; 64],
            stage_len: 0,
            precision,
            scale,
        }
    }

    #[inline(always)]
    fn push(&mut self, v: i128) {
        self.stage[self.stage_len] = v;
        self.stage_len += 1;
        if self.stage_len == 64 {
            self.out.extend_from_slice(&self.stage);
            self.stage_len = 0;
        }
    }

    #[inline(always)]
    fn extend_slice(&mut self, slice: &[i128]) {
        if self.stage_len > 0 {
            self.out.extend_from_slice(&self.stage[..self.stage_len]);
            self.stage_len = 0;
        }
        self.out.extend_from_slice(slice);
    }

    pub fn len(&self) -> usize {
        self.out.len() + self.stage_len
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn finish(mut self) -> Vector {
        if self.stage_len > 0 {
            self.out.extend_from_slice(&self.stage[..self.stage_len]);
            self.stage_len = 0;
        }
        Vector::Flat(FlatVector::Decimal128 {
            values: self.out.freeze(),
            precision: self.precision,
            scale: self.scale,
            nulls: None,
        })
    }
}

fn flush_decimal_sink(sink: &mut Option<DecimalSink>, plain_pieces: &mut Vec<Vector>) {
    if let Some(s) = sink.take()
        && !s.is_empty()
    {
        plain_pieces.push(s.finish());
    }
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

#[expect(
    clippy::too_many_arguments,
    reason = "Unified raw dictionary gather shares page geometry, scratch, and sink"
)]
fn gather_rle_raw_dict_page_generic<S: RawDictSink>(
    rle_data: &[u8],
    bit_width: u8,
    non_null_count: usize,
    dict_len: usize,
    morsel_start: usize,
    page_row_base: usize,
    local_start: usize,
    local_end: usize,
    act_slice: Option<&[u32]>,
    rle_buf: &mut Vec<u32>,
    sink: &mut S,
    mut read: impl FnMut(u32) -> S::Val,
) -> exn::Result<(), IoError> {
    let mut tmp = [S::Val::default(); 32];
    if let Some(act) = act_slice.filter(|rows| rows.len() != non_null_count) {
        if act.is_empty() {
            return Ok(());
        }
        if act.len().saturating_mul(4) < non_null_count {
            visit_rle_sparse(
                rle_data,
                bit_width,
                non_null_count,
                morsel_start,
                page_row_base,
                act,
                dict_len,
                |_m_row, dict_id| sink.push(read(dict_id)),
            )?;
        } else if act.len() >= non_null_count - non_null_count / 4 {
            let physical = |row: u32| morsel_start + row as usize - page_row_base;
            let mut rows = act;
            let mut at = 0usize;
            visit_dict_range(
                rle_data,
                bit_width,
                non_null_count,
                0,
                non_null_count,
                dict_len,
                |block| match block {
                    IdBlock::Repeated(id, len) => {
                        let kept = rows.partition_point(|&row| physical(row) < at + len);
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
                            .is_some_and(|&r| physical(r) == end - 1)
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
                                    .is_some_and(|&r| physical(r) == chunk_end - 1)
                                {
                                    for (dst, &id) in tmp[..chunk.len()].iter_mut().zip(chunk) {
                                        *dst = read(id);
                                    }
                                    sink.extend_slice(&tmp[..chunk.len()]);
                                    rows = &rows[chunk.len()..];
                                } else {
                                    while let Some((&row, rest)) = rows.split_first() {
                                        let index = physical(row);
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
                                let index = physical(row);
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
            decode_dict_ids(rle_data, bit_width, non_null_count, dict_len, rle_buf)?;
            for &m_row in act {
                let p_row = (morsel_start + m_row as usize) - page_row_base;
                sink.push(read(rle_buf[p_row]));
            }
        }
    } else {
        visit_dict_range(
            rle_data,
            bit_width,
            non_null_count,
            local_start,
            local_end,
            dict_len,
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

#[expect(
    clippy::too_many_arguments,
    reason = "Fused decimal dictionary gather shares page bounds and scratch buffers"
)]
pub fn gather_rle_raw_decimal_page(
    raw_dict_buf: &[u8],
    is_i64: bool,
    precision: u8,
    scale: i8,
    rle_data: &[u8],
    bit_width: u8,
    non_null_count: usize,
    morsel_start: usize,
    page_row_base: usize,
    local_start: usize,
    local_end: usize,
    act_slice: Option<&[u32]>,
    rle_buf: &mut Vec<u32>,
    sink: &mut DecimalSink,
) -> exn::Result<(), IoError> {
    macro_rules! run {
        ($ty:ty, $check:literal) => {
            gather_rle_raw_decimal_typed::<$ty, $check>(
                raw_dict_buf,
                precision,
                scale,
                rle_data,
                bit_width,
                non_null_count,
                morsel_start,
                page_row_base,
                local_start,
                local_end,
                act_slice,
                rle_buf,
                sink,
            )
        };
    }
    match (is_i64, precision) {
        (true, p) if (i64::SAFE_PRECISION..=38).contains(&p) => run!(i64, false),
        (true, _) => run!(i64, true),
        (false, p) if (i32::SAFE_PRECISION..=38).contains(&p) => run!(i32, false),
        (false, _) => run!(i32, true),
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "Fused decimal dictionary gather shares page bounds and scratch buffers"
)]
fn gather_rle_raw_decimal_typed<T: RawDecimalInt, const CHECK_PREC: bool>(
    raw_dict_buf: &[u8],
    precision: u8,
    scale: i8,
    rle_data: &[u8],
    bit_width: u8,
    non_null_count: usize,
    morsel_start: usize,
    page_row_base: usize,
    local_start: usize,
    local_end: usize,
    act_slice: Option<&[u32]>,
    rle_buf: &mut Vec<u32>,
    sink: &mut DecimalSink,
) -> exn::Result<(), IoError> {
    let dict_len = raw_dict_buf.len() / T::SIZE;
    let limit: u64 = if !CHECK_PREC {
        u64::MAX
    } else if precision == 0 || precision > 38 {
        0
    } else {
        10u64.pow(u32::from(precision))
    };
    let mut bad = 0u64;
    gather_rle_raw_dict_page_generic(
        rle_data,
        bit_width,
        non_null_count,
        dict_len,
        morsel_start,
        page_row_base,
        local_start,
        local_end,
        act_slice,
        rle_buf,
        sink,
        |dict_id| {
            let raw = T::read_at(raw_dict_buf, dict_id as usize);
            if CHECK_PREC {
                bad |= u64::from(raw.unsigned_abs_u64() >= limit);
            }
            raw.to_i128()
        },
    )?;
    if bad != 0 {
        return Err(exn::Exn::new(IoError::data_corruption(format!(
            "Parquet DECIMAL({precision},{scale}) coefficient overflow"
        ))));
    }
    Ok(())
}

/// Decodes a dictionary-encoded numeric column chunk page into `sink`, avoiding
/// full-page `rle_buf` materialization for both sparse and high-survival selections.
#[expect(
    clippy::too_many_arguments,
    reason = "The decoder passes the row window and parallel output buffers explicitly"
)]
fn gather_rle_raw_dict_page_typed(
    raw_dict_buf: &[u8],
    rle_data: &[u8],
    bit_width: u8,
    non_null_count: usize,
    morsel_start: usize,
    page_row_base: usize,
    local_start: usize,
    local_end: usize,
    act_slice: Option<&[u32]>,
    rle_buf: &mut Vec<u32>,
    sink: &mut TypedSink,
) -> exn::Result<(), IoError> {
    #[expect(
        clippy::too_many_arguments,
        reason = "The decoder passes the row window and parallel output buffers explicitly"
    )]
    fn run_gather<T: FixedLe>(
        raw_dict_buf: &[u8],
        rle_data: &[u8],
        bit_width: u8,
        non_null_count: usize,
        morsel_start: usize,
        page_row_base: usize,
        local_start: usize,
        local_end: usize,
        act_slice: Option<&[u32]>,
        rle_buf: &mut Vec<u32>,
        sink: &mut BufferedSink<T>,
    ) -> exn::Result<(), IoError> {
        gather_rle_raw_dict_page_generic(
            rle_data,
            bit_width,
            non_null_count,
            raw_dict_buf.len() / T::SIZE,
            morsel_start,
            page_row_base,
            local_start,
            local_end,
            act_slice,
            rle_buf,
            sink,
            |dict_id| T::read_at(raw_dict_buf, dict_id as usize),
        )
    }

    dispatch_sink!(sink, s => run_gather(
        raw_dict_buf,
        rle_data,
        bit_width,
        non_null_count,
        morsel_start,
        page_row_base,
        local_start,
        local_end,
        act_slice,
        rle_buf,
        s,
    ))
}

fn gather_plain_page_typed(
    values_buf: &[u8],
    morsel_start: usize,
    page_row_base: usize,
    local_start: usize,
    local_end: usize,
    act_slice: Option<&[u32]>,
    sink: &mut TypedSink,
) {
    fn run_plain_gather<T: FixedLe>(
        values_buf: &[u8],
        morsel_start: usize,
        page_row_base: usize,
        local_start: usize,
        local_end: usize,
        act_slice: Option<&[u32]>,
        sink: &mut BufferedSink<T>,
    ) {
        if let Some(act) = act_slice {
            let sz = T::SIZE;
            let (chunks, remainder) = act.as_chunks::<8>();
            for chunk in chunks {
                let first = chunk[0];
                if chunk[7] == first.saturating_add(7) {
                    let start = (morsel_start + first as usize) - page_row_base;
                    sink.extend_from_raw_le(&values_buf[start * sz..(start + 8) * sz], 8);
                } else {
                    for &m_row in chunk {
                        let p_row = (morsel_start + m_row as usize) - page_row_base;
                        sink.push(T::read_at(values_buf, p_row));
                    }
                }
            }
            for &m_row in remainder {
                let p_row = (morsel_start + m_row as usize) - page_row_base;
                sink.push(T::read_at(values_buf, p_row));
            }
        } else {
            let count = local_end - local_start;
            let sz = T::SIZE;
            sink.extend_from_raw_le(&values_buf[local_start * sz..local_end * sz], count);
        }
    }

    dispatch_sink!(sink, s => run_plain_gather(
        values_buf,
        morsel_start,
        page_row_base,
        local_start,
        local_end,
        act_slice,
        s,
    ));
}

// ============================================================================
// Native column-chunk filter & payload gather
// ============================================================================

/// Gathers ONLY the surviving `active_rows` (or dense `0..morsel_rows` when `active_rows == None`)
/// from a column chunk using a single pooled `pread` and page skipping.
pub fn gather_payload_column(
    pread: &impl ChunkRangeReader,
    rg_meta: &RowGroupMetaData,
    col_idx: usize,
    dt: &DataType,
    morsel_start: usize,
    morsel_rows: usize,
    active_rows: Option<&[u32]>,
) -> exn::Result<Option<Vector>, IoError> {
    gather_payload_column_with_loader(
        rg_meta,
        col_idx,
        dt,
        morsel_start,
        morsel_rows,
        active_rows,
        |start, len| pread.read_column_chunk(start, len),
    )
}

/// Gathers ONLY the surviving `active_rows` (or dense `0..morsel_rows` when `active_rows == None`)
/// from a column chunk provided by `load_chunk`.
pub fn gather_payload_column_with_loader<F>(
    rg_meta: &RowGroupMetaData,
    col_idx: usize,
    dt: &DataType,
    morsel_start: usize,
    morsel_rows: usize,
    active_rows: Option<&[u32]>,
    load_chunk: F,
) -> exn::Result<Option<Vector>, IoError>
where
    F: FnOnce(u64, usize) -> exn::Result<ColumnChunkSlice, IoError>,
{
    gather_payload_column_cached(
        rg_meta,
        col_idx,
        dt,
        morsel_start,
        morsel_rows,
        active_rows,
        load_chunk,
        None,
    )
}

/// The storage layer owns cache identity and admission. A hit bypasses both
/// decompression and materialization of a dense byte dictionary.
pub trait DictionaryCache {
    fn get_or_decode(
        &self,
        page: &PendingDict<'_>,
        decode: &mut dyn FnMut() -> exn::Result<Vector, IoError>,
    ) -> exn::Result<Vector, IoError>;
}

#[expect(
    clippy::too_many_arguments,
    reason = "Adds an optional dictionary cache to the chunk loader"
)]
pub fn gather_payload_column_cached<F>(
    rg_meta: &RowGroupMetaData,
    col_idx: usize,
    dt: &DataType,
    morsel_start: usize,
    morsel_rows: usize,
    active_rows: Option<&[u32]>,
    load_chunk: F,
    cache: Option<&dyn DictionaryCache>,
) -> exn::Result<Option<Vector>, IoError>
where
    F: FnOnce(u64, usize) -> exn::Result<ColumnChunkSlice, IoError>,
{
    if let Some(act) = active_rows {
        let Some(&last) = act.last() else {
            return Ok(Some(Vector::new_null(dt.clone(), 0)));
        };
        if last as usize >= morsel_rows {
            return Err(exn::Exn::new(IoError::data_corruption(
                "Parquet payload selection exceeds morsel row count",
            )));
        }
    }
    if morsel_rows == 0 {
        return Ok(Some(Vector::new_null(dt.clone(), 0)));
    }

    let col_meta = rg_meta.column(col_idx);
    if !supports_native_col(rg_meta, col_idx, dt) {
        return Ok(None);
    }
    let max_def = col_meta.column_descr().max_def_level();

    let chunk_slice = load_column_chunk_slice(col_meta, load_chunk)?;
    gather_payload_column_from_chunk(
        chunk_slice,
        rg_meta,
        col_meta,
        max_def,
        dt,
        morsel_start,
        morsel_rows,
        active_rows,
        cache,
    )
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
#[expect(
    clippy::too_many_arguments,
    reason = "The kernel borrows independent page slices, row bounds and reusable output buffers"
)]
fn sparse_nullable_ids(
    valid: &Bitmap,
    rows: &[u32],
    morsel_start: usize,
    page_start: usize,
    rle: &[u8],
    width: u8,
    count: usize,
    dict_len: usize,
    offsets: &mut Vec<u32>,
    ids: &mut Vec<u32>,
) -> exn::Result<Bitmap, IoError> {
    valid_word_offsets(valid, offsets);
    let mut wanted = Vec::with_capacity(rows.len());
    let mut validity = MutableBitmap::with_capacity(rows.len());
    for &r in rows {
        let index = physical_value_at(valid, offsets, morsel_start + r as usize - page_start);
        if let Some(i) = index {
            wanted.push(i);
        }
        validity.push(index.is_some());
    }
    ids.clear();
    visit_rle_sparse(rle, width, count, 0, 0, &wanted, dict_len, |_, id| {
        ids.push(id)
    })?;
    if ids.len() != wanted.len() {
        return Err(exn::Exn::new(IoError::data_corruption(
            "Incomplete sparse Parquet dictionary IDs",
        )));
    }
    Ok(validity.freeze())
}

#[expect(
    clippy::too_many_arguments,
    reason = "The gather kernel shares page buffers and selection bounds with the caller"
)]
fn selected_nullable_dictionary<T: FixedLe>(
    raw: &[u8],
    ids: &[u32],
    valid: &Bitmap,
    selected: &[u32],
    morsel_start: usize,
    page_start: usize,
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
            let r = morsel_start + target as usize - page_start;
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

#[expect(
    clippy::too_many_arguments,
    reason = "Nullable raw dictionary gatherer passes page geometry and reusable scratch buffers"
)]
fn gather_nullable_raw_dict_piece(
    raw_buf: &[u8],
    storage_dt: &DataType,
    valid: &Bitmap,
    rle_data: &[u8],
    bit_width: u8,
    non_null_count: usize,
    morsel_start: usize,
    page_row_base: usize,
    local_start: usize,
    local_end: usize,
    selected: Option<&[u32]>,
    val_idx_scratch: &mut Vec<u32>,
    rle_buf: &mut Vec<u32>,
) -> exn::Result<(Vector, usize), IoError> {
    let dict_len = raw_buf.len() / fixed_elem_size(storage_dt);
    let sparse_valid = match selected {
        Some(rows) if rows.len().saturating_mul(8) < non_null_count => Some(sparse_nullable_ids(
            valid,
            rows,
            morsel_start,
            page_row_base,
            rle_data,
            bit_width,
            non_null_count,
            dict_len,
            val_idx_scratch,
            rle_buf,
        )?),
        _ => {
            decode_dict_ids(rle_data, bit_width, non_null_count, dict_len, rle_buf)?;
            None
        }
    };
    let len = selected.map_or(local_end - local_start, <[u32]>::len);
    macro_rules! materialize {
        ($ty:ty) => {
            match (&sparse_valid, selected) {
                (Some(v), _) => {
                    dense_nullable_dictionary::<$ty>(raw_buf, rle_buf, v, 0, len, storage_dt)
                }
                (_, Some(rows)) => selected_nullable_dictionary::<$ty>(
                    raw_buf,
                    rle_buf,
                    valid,
                    rows,
                    morsel_start,
                    page_row_base,
                    storage_dt,
                    val_idx_scratch,
                ),
                (_, None) => dense_nullable_dictionary::<$ty>(
                    raw_buf,
                    rle_buf,
                    valid,
                    local_start,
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

#[expect(
    clippy::too_many_arguments,
    reason = "The chunk decoder accepts borrowed metadata, selections and scratch independently"
)]
fn gather_payload_column_from_chunk(
    chunk_slice: ColumnChunkSlice,
    rg_meta: &RowGroupMetaData,
    col_meta: &ColumnChunkMetaData,
    max_def: i16,
    dt: &DataType,
    morsel_start: usize,
    morsel_rows: usize,
    active_rows: Option<&[u32]>,
    cache: Option<&dyn DictionaryCache>,
) -> exn::Result<Option<Vector>, IoError> {
    if let Some(storage) = parquet_integer_storage(dt) {
        return gather_payload_column_from_chunk(
            chunk_slice,
            rg_meta,
            col_meta,
            max_def,
            &storage,
            morsel_start,
            morsel_rows,
            active_rows,
            cache,
        )?
        .map(|vector| decode_parquet_integer(vector, dt))
        .transpose();
    }
    let morsel_end = morsel_start
        .checked_add(morsel_rows)
        .ok_or_else(|| IoError::data_corruption("Parquet morsel row range overflow"))?;
    let target_start = match active_rows {
        Some(act) => morsel_start + act[0] as usize,
        None => morsel_start,
    };
    let target_end = match active_rows {
        Some(act) => morsel_start + act[act.len() - 1] as usize + 1,
        None => morsel_end,
    };
    let Some(mut cursor) = ChunkPageCursor::new(
        &chunk_slice,
        rg_meta,
        col_meta,
        morsel_start,
        target_start..target_end,
        active_rows,
        DictMode::Defer,
    )?
    else {
        return Ok(None);
    };
    let compression = cursor.compression();
    let expected_out = active_rows.map_or(morsel_rows, |a| a.len());
    let is_fixed = crate::schema::is_direct_fixed_storage(col_meta.column_descr(), dt);

    let mut scratch_guard = ScratchGuard::acquire();
    let scratch = &mut scratch_guard.0;

    let mut dict_state = GatherDictState::None;
    let mut typed_sink: Option<TypedSink> = None;
    let mut decimal_sink: Option<DecimalSink> = None;
    let mut gathered_dict_ids = MutableBuffer::<u32>::new();
    let mut null_flags: Option<MutableBitmap> = None;
    let mut emitted_so_far = 0usize;
    let mut plain_pieces: Vec<Vector> = Vec::new();

    loop {
        let page = match cursor.next_step()? {
            PageStep::Done => break,
            PageStep::Fallback => return Ok(None),
            PageStep::EagerDict(_) => unreachable!("gather defers dictionary pages"),
            PageStep::Data(page) => page,
        };
        let page_row_base = page.page_row_base;
        let local_start = page.local_start;
        let local_end = page.local_end;

        if matches!(
            page.page_enc,
            Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY
        ) && let Some(pd) = cursor.take_pending_dict()
        {
            if let Some(cache) = cache
                && matches!(dt, DataType::Utf8 | DataType::Binary)
                && col_meta.column_type() == PhysicalType::BYTE_ARRAY
                && (active_rows.is_none() || expected_out.saturating_mul(2) >= pd.num_values)
            {
                let values = cache.get_or_decode(&pd, &mut || {
                    let bytes = decompress_raw_page(
                        compression,
                        pd.compressed,
                        pd.uncompressed_size,
                        true,
                        0,
                        &mut scratch.dict_buf,
                    )?;
                    decode_plain_values(bytes, pd.num_values, dt, col_meta)
                })?;
                dict_state =
                    GatherDictState::Decoded(DictionaryValues::Vector(values), pd.num_values);
            } else {
                let decimal = match dt {
                    DataType::Decimal(p, s) => {
                        decimal::storage(col_meta).map(|storage| (storage, *p, *s))
                    }
                    _ => None,
                };
                let gather_integer = |storage: DataType, p, s| {
                    gather_payload_column_from_chunk(
                        chunk_slice.clone(),
                        rg_meta,
                        col_meta,
                        max_def,
                        &storage,
                        morsel_start,
                        morsel_rows,
                        active_rows,
                        cache,
                    )?
                    .map(|v| decimal::widen(v, p, s))
                    .transpose()
                };
                let dict_slice = decompress_raw_page(
                    compression,
                    pd.compressed,
                    pd.uncompressed_size,
                    true,
                    0,
                    &mut scratch.dict_buf,
                )?;
                let nv = pd.num_values;
                if is_fixed {
                    dict_state = GatherDictState::RawFixed(validate_raw_fixed_dict(
                        pd.compressed,
                        dict_slice,
                        nv,
                        compression,
                        dt,
                    )?);
                } else if let Some((storage, precision, scale)) = decimal {
                    if nv > expected_out / 4 {
                        // Large integer-backed decimal dictionary (e.g. TPC-H l_extendedprice):
                        // keep the raw i32/i64 dictionary and widen directly into Decimal128 in
                        // one pass instead of building an intermediate Int64 vector + widen pass.
                        let raw = validate_raw_fixed_dict(
                            pd.compressed,
                            dict_slice,
                            nv,
                            compression,
                            &storage,
                        )?;
                        let is_i64 = storage == DataType::Int64;
                        dict_state = GatherDictState::RawDecimalInt {
                            raw,
                            is_i64,
                            precision,
                            scale,
                        };
                    } else if let Ok(values) =
                        decimal::plain(dict_slice, nv, col_meta, precision, scale)
                    {
                        dict_state = GatherDictState::Decoded(DictionaryValues::Vector(values), nv);
                    } else {
                        drop(scratch_guard);
                        return gather_integer(storage, precision, scale);
                    }
                } else {
                    let sparse_offsets = if active_rows.is_some()
                        && expected_out.saturating_mul(2) < nv
                        && col_meta.column_type() == PhysicalType::BYTE_ARRAY
                        && matches!(dt, DataType::Utf8 | DataType::Binary)
                    {
                        super::dictionary_bytes::payload_offsets(
                            dict_slice,
                            nv,
                            *dt == DataType::Utf8,
                            expected_out,
                        )?
                    } else {
                        None
                    };
                    let values = if let Some(offsets) = sparse_offsets {
                        let buf = if compression == Compression::UNCOMPRESSED {
                            DictBytes::Chunk(pd.compressed)
                        } else {
                            DictBytes::Scratch(dict_slice.len())
                        };
                        DictionaryValues::Bytes { buf, offsets }
                    } else {
                        DictionaryValues::Vector(decode_plain_values(dict_slice, nv, dt, col_meta)?)
                    };
                    dict_state = GatherDictState::Decoded(values, nv);
                }
            }
        }

        let page_bytes = decompress_raw_page(
            compression,
            page.raw.compressed,
            page.raw.uncompressed_size,
            page.is_comp,
            page.v2_prefix,
            &mut scratch.page_buf,
        )?;
        let Some(parsed) = page.parse(page_bytes, max_def, &mut scratch.def_scratch)? else {
            return Ok(None);
        };

        let parsed = super::packed::unpack(parsed, col_meta, &mut scratch.plain_buf)?;
        match parsed.encoding {
            Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY => {
                let (bit_width, rle_data) = match parsed.values_buf.split_first() {
                    Some((&width, data)) => (width, data),
                    None if parsed.non_null_count == 0 => (0, &[][..]),
                    None => {
                        return Err(exn::Exn::new(IoError::data_corruption(
                            "Empty RLE_DICTIONARY data page",
                        )));
                    }
                };

                match &dict_state {
                    GatherDictState::None => {
                        return Err(exn::Exn::new(IoError::data_corruption(
                            "Dictionary-encoded Parquet data page missing dictionary page",
                        )));
                    }
                    GatherDictState::RawFixed(raw_buf_ref) => {
                        let raw_buf = raw_buf_ref.as_slice(&scratch.dict_buf);
                        if parsed.valid_bm.is_none()
                            && plain_pieces.is_empty()
                            && null_flags.is_none()
                        {
                            if typed_sink.is_none() {
                                typed_sink = TypedSink::with_capacity(dt, expected_out);
                            }
                            let sink = typed_sink.as_mut().unwrap();
                            gather_rle_raw_dict_page_typed(
                                raw_buf,
                                rle_data,
                                bit_width,
                                parsed.non_null_count,
                                morsel_start,
                                page_row_base,
                                local_start,
                                local_end,
                                page.active,
                                &mut scratch.rle_buf,
                                sink,
                            )?;
                            emitted_so_far = sink.len();
                        } else {
                            flush_typed_sink(&mut typed_sink, &mut plain_pieces, dt);
                            flush_decimal_sink(&mut decimal_sink, &mut plain_pieces);
                            let selected = page.active;
                            if let Some(valid) = &parsed.valid_bm {
                                let (piece, len) = gather_nullable_raw_dict_piece(
                                    raw_buf,
                                    dt,
                                    valid,
                                    rle_data,
                                    bit_width,
                                    parsed.non_null_count,
                                    morsel_start,
                                    page_row_base,
                                    local_start,
                                    local_end,
                                    selected,
                                    &mut scratch.val_idx_scratch,
                                    &mut scratch.rle_buf,
                                )?;
                                emitted_so_far += len;
                                plain_pieces.push(piece);
                                continue;
                            }
                            decode_dict_ids(
                                rle_data,
                                bit_width,
                                parsed.non_null_count,
                                raw_buf.len() / fixed_elem_size(dt),
                                &mut scratch.rle_buf,
                            )?;
                            let mut seg_sink = TypedSink::with_capacity(
                                dt,
                                selected.map_or(local_end - local_start, <[u32]>::len),
                            )
                            .unwrap();
                            if let Some(rows) = selected {
                                for &m_row in rows {
                                    let p_row = (morsel_start + m_row as usize) - page_row_base;
                                    seg_sink.push_raw_dict_ids(raw_buf, &[scratch.rle_buf[p_row]]);
                                }
                            } else {
                                seg_sink.push_raw_dict_ids(
                                    raw_buf,
                                    &scratch.rle_buf[local_start..local_end],
                                );
                            }

                            if !seg_sink.is_empty() {
                                emitted_so_far += seg_sink.len();
                                plain_pieces.push(seg_sink.finish(None, dt));
                            }
                        }
                    }
                    GatherDictState::Decoded(_, 0) => {
                        if parsed.non_null_count != 0 {
                            return Err(exn::Exn::new(IoError::data_corruption(
                                "Non-NULL values reference an empty Parquet dictionary",
                            )));
                        }
                        let count = page.active.map_or(local_end - local_start, <[u32]>::len);
                        emitted_so_far += count;
                        plain_pieces.push(Vector::new_null(dt.clone(), count));
                    }
                    GatherDictState::RawDecimalInt {
                        raw,
                        is_i64,
                        precision,
                        scale,
                    } => {
                        let raw_buf = raw.as_slice(&scratch.dict_buf);
                        let storage_dt = if *is_i64 {
                            DataType::Int64
                        } else {
                            DataType::Int32
                        };
                        if parsed.valid_bm.is_none()
                            && plain_pieces.is_empty()
                            && null_flags.is_none()
                        {
                            let sink = decimal_sink.get_or_insert_with(|| {
                                DecimalSink::with_capacity(expected_out, *precision, *scale)
                            });
                            gather_rle_raw_decimal_page(
                                raw_buf,
                                *is_i64,
                                *precision,
                                *scale,
                                rle_data,
                                bit_width,
                                parsed.non_null_count,
                                morsel_start,
                                page_row_base,
                                local_start,
                                local_end,
                                page.active,
                                &mut scratch.rle_buf,
                                sink,
                            )?;
                            emitted_so_far = sink.len();
                        } else {
                            flush_decimal_sink(&mut decimal_sink, &mut plain_pieces);
                            let selected = page.active;
                            if let Some(valid) = &parsed.valid_bm {
                                let (int_piece, len) = gather_nullable_raw_dict_piece(
                                    raw_buf,
                                    &storage_dt,
                                    valid,
                                    rle_data,
                                    bit_width,
                                    parsed.non_null_count,
                                    morsel_start,
                                    page_row_base,
                                    local_start,
                                    local_end,
                                    selected,
                                    &mut scratch.val_idx_scratch,
                                    &mut scratch.rle_buf,
                                )?;
                                let piece = decimal::widen(int_piece, *precision, *scale)?;
                                emitted_so_far += len;
                                plain_pieces.push(piece);
                                continue;
                            }
                            let len = selected.map_or(local_end - local_start, <[u32]>::len);
                            let mut seg_sink = DecimalSink::with_capacity(len, *precision, *scale);
                            gather_rle_raw_decimal_page(
                                raw_buf,
                                *is_i64,
                                *precision,
                                *scale,
                                rle_data,
                                bit_width,
                                parsed.non_null_count,
                                morsel_start,
                                page_row_base,
                                local_start,
                                local_end,
                                selected,
                                &mut scratch.rle_buf,
                                &mut seg_sink,
                            )?;
                            if !seg_sink.is_empty() {
                                emitted_so_far += seg_sink.len();
                                plain_pieces.push(seg_sink.finish());
                            }
                        }
                    }
                    GatherDictState::Decoded(_, dict_len) => {
                        let selected = page
                            .active
                            .filter(|rows| rows.len() != local_end - local_start);
                        let count = selected.map_or(local_end - local_start, <[u32]>::len);
                        if gathered_dict_ids.capacity() == 0 {
                            gathered_dict_ids.reserve(expected_out);
                        }
                        if let Some(mask) = &parsed.valid_bm {
                            decode_dict_ids(
                                rle_data,
                                bit_width,
                                parsed.non_null_count,
                                *dict_len,
                                &mut scratch.rle_buf,
                            )?;
                            let validity = null_flags.get_or_insert_with(|| {
                                MutableBitmap::new_all_set(gathered_dict_ids.len())
                            });
                            if let Some(rows) = selected {
                                if !rows.is_empty() {
                                    debug_assert!(rows.windows(2).all(|w| w[0] < w[1]));
                                    let mut cur_word = 0usize;
                                    let mut cur_bits = mask.get_word(0);
                                    let mut word_val_base = 0usize;
                                    let mut id_buf = [0u32; 64];
                                    let mut val_word = 0u64;
                                    let mut used = 0usize;
                                    for &r in rows {
                                        let row = morsel_start + r as usize - page_row_base;
                                        let target_word = row >> 6;
                                        while cur_word < target_word {
                                            word_val_base += cur_bits.count_ones() as usize;
                                            cur_word += 1;
                                            cur_bits = mask.get_word(cur_word);
                                        }
                                        let bit_mask = 1u64 << (row & 63);
                                        if cur_bits & bit_mask != 0 {
                                            let idx = word_val_base
                                                + (cur_bits & (bit_mask - 1)).count_ones() as usize;
                                            id_buf[used] = scratch.rle_buf[idx];
                                            val_word |= 1u64 << used;
                                        } else {
                                            id_buf[used] = 0;
                                        }
                                        used += 1;
                                        if used == 64 {
                                            gathered_dict_ids.extend_from_slice(&id_buf);
                                            validity.append_bits(val_word, 64);
                                            val_word = 0;
                                            used = 0;
                                        }
                                    }
                                    if used > 0 {
                                        gathered_dict_ids.extend_from_slice(&id_buf[..used]);
                                        validity.append_bits(val_word, used);
                                    }
                                }
                            } else {
                                let valid = mask.slice(local_start, local_end - local_start);
                                let mut next = if local_start > 0 {
                                    mask.slice(0, local_start).count_ones()
                                } else {
                                    0
                                };
                                for w in 0..valid.num_words() {
                                    let rem = (valid.len() - w * 64).min(64);
                                    let mut bits = valid.get_word(w);
                                    if bits == 0 {
                                        gathered_dict_ids.resize(gathered_dict_ids.len() + rem, 0);
                                    } else if bits == u64::MAX {
                                        gathered_dict_ids
                                            .extend_from_slice(&scratch.rle_buf[next..next + 64]);
                                        next += 64;
                                    } else {
                                        let mut id_buf = [0u32; 64];
                                        while bits != 0 {
                                            let tz = bits.trailing_zeros() as usize;
                                            bits &= bits - 1;
                                            id_buf[tz] = scratch.rle_buf[next];
                                            next += 1;
                                        }
                                        gathered_dict_ids.extend_from_slice(&id_buf[..rem]);
                                    }
                                }
                                validity.append_range(Some(&valid), valid.len());
                            }
                        } else {
                            if let Some(rows) = selected
                                .filter(|s| s.len().saturating_mul(4) < parsed.non_null_count)
                            {
                                visit_rle_sparse(
                                    rle_data,
                                    bit_width,
                                    parsed.non_null_count,
                                    morsel_start,
                                    page_row_base,
                                    rows,
                                    *dict_len,
                                    |_, id| gathered_dict_ids.push(id),
                                )?;
                            } else if let Some(rows) = selected.filter(|s| {
                                s.len() >= parsed.non_null_count - parsed.non_null_count / 4
                            }) {
                                append_dense_dict_ids(
                                    rle_data,
                                    bit_width,
                                    parsed.non_null_count,
                                    *dict_len,
                                    rows,
                                    morsel_start,
                                    page_row_base,
                                    &mut gathered_dict_ids,
                                )?;
                            } else {
                                decode_dict_ids(
                                    rle_data,
                                    bit_width,
                                    parsed.non_null_count,
                                    *dict_len,
                                    &mut scratch.rle_buf,
                                )?;
                                if let Some(rows) = selected {
                                    for &row in rows {
                                        gathered_dict_ids.push(
                                            scratch.rle_buf
                                                [morsel_start + row as usize - page_row_base],
                                        );
                                    }
                                } else {
                                    gathered_dict_ids.extend_from_slice(
                                        &scratch.rle_buf[local_start..local_end],
                                    );
                                }
                            }
                            if let Some(bits) = &mut null_flags {
                                bits.append_range(None, count);
                            }
                        }
                        emitted_so_far += count;
                    }
                }
            }
            Encoding::PLAIN | Encoding::RLE
                if parsed.encoding == Encoding::PLAIN || *dt == DataType::Boolean =>
            {
                if parsed.encoding == Encoding::PLAIN
                    && parsed.valid_bm.is_none()
                    && is_fixed
                    && plain_pieces.is_empty()
                    && null_flags.is_none()
                {
                    check_plain_fixed_len(parsed.values_buf, parsed.non_null_count, dt)?;
                    if typed_sink.is_none() {
                        typed_sink = TypedSink::with_capacity(dt, expected_out);
                    }
                    let sink = typed_sink.as_mut().unwrap();
                    gather_plain_page_typed(
                        parsed.values_buf,
                        morsel_start,
                        page_row_base,
                        local_start,
                        local_end,
                        page.active,
                        sink,
                    );
                    emitted_so_far = sink.len();
                } else {
                    flush_typed_sink(&mut typed_sink, &mut plain_pieces, dt);
                    flush_decimal_sink(&mut decimal_sink, &mut plain_pieces);
                    if !gathered_dict_ids.is_empty() {
                        if let GatherDictState::Decoded(dv, _) = &dict_state {
                            let taken = dv.take(&gathered_dict_ids, dt, &scratch.dict_buf)?;
                            let nb = null_flags.take().map(|nf| nf.freeze());
                            plain_pieces.push(attach_nulls_if_any(taken, nb));
                        }
                        gathered_dict_ids.resize(0, 0);
                    }

                    let subset = page.active.map(|rows| (rows, morsel_start, page_row_base));

                    if let DataType::Decimal(p, s) = dt {
                        let v = decimal::gather_plain(
                            &parsed,
                            col_meta,
                            *p,
                            *s,
                            local_start..local_end,
                            subset,
                        )?;
                        emitted_so_far += v.len();
                        plain_pieces.push(v);
                        continue;
                    }
                    if *dt == DataType::Utf8
                        && col_meta.column_type() == PhysicalType::BYTE_ARRAY
                        && page.page_enc == Encoding::PLAIN
                        && compression != Compression::UNCOMPRESSED
                        && page.is_comp
                        && subset.is_none()
                        && local_start == 0
                        && local_end == parsed.page_rows
                        && page.raw.uncompressed_size > page.v2_prefix
                    {
                        let offset =
                            parsed.values_buf.as_ptr() as usize - page_bytes.as_ptr() as usize;
                        let values = offset..offset + parsed.values_buf.len();
                        let rows = parsed.page_rows;
                        let nulls = parsed.valid_bm;
                        let text = super::rle_bitpack::dense_text_page(
                            &mut scratch.page_buf,
                            values,
                            rows,
                            nulls,
                        )?;
                        emitted_so_far += text.len();
                        plain_pieces.push(text);
                        continue;
                    }
                    if let Some((rows, base, page_base)) = subset.filter(|_| {
                        *dt == DataType::Utf8 && col_meta.column_type() == PhysicalType::BYTE_ARRAY
                    }) {
                        let text = super::rle_bitpack::gather_plain_utf8(
                            parsed.values_buf,
                            parsed.page_rows,
                            parsed.valid_bm.as_ref(),
                            rows.iter().map(|&r| base + r as usize - page_base),
                        )?;
                        emitted_so_far += text.len();
                        plain_pieces.push(text);
                        continue;
                    }
                    let full_page_vec =
                        decode_plain_or_rle_page(&parsed, dt, col_meta, &mut scratch.rle_buf)?;

                    if let Some(rows) = page.active {
                        let rel_idx: Vec<u32> = rows
                            .iter()
                            .map(|&m_row| ((morsel_start + m_row as usize) - page_row_base) as u32)
                            .collect();
                        emitted_so_far += rel_idx.len();
                        plain_pieces.push(full_page_vec.take(&rel_idx));
                    } else {
                        let slice = full_page_vec.slice(local_start, local_end - local_start);
                        emitted_so_far += local_end - local_start;
                        plain_pieces.push(slice);
                    }
                }
            }
            _ => return Ok(None),
        }
    }

    if cursor.page_row_base() < target_end || emitted_so_far != expected_out {
        return Err(exn::Exn::new(IoError::data_corruption(
            "Parquet column ended before all requested payload rows were read",
        )));
    }
    if let Some(sink) = typed_sink {
        return Ok(Some(sink.finish(None, dt)));
    }
    if let Some(sink) = decimal_sink {
        return Ok(Some(sink.finish()));
    }

    if !gathered_dict_ids.is_empty() {
        let GatherDictState::Decoded(dv, _) = dict_state else {
            unreachable!("only decoded dictionary pages append IDs");
        };
        let nulls = null_flags.map(|nf| nf.freeze());
        let vector = match dv {
            DictionaryValues::Vector(values) if plain_pieces.is_empty() => {
                take_dictionary(values, gathered_dict_ids.freeze(), nulls)
            }
            _ => attach_nulls_if_any(dv.take(&gathered_dict_ids, dt, &scratch.dict_buf)?, nulls),
        };
        plain_pieces.push(vector);
    }

    Ok(Some(concat_pieces(plain_pieces, dt)?))
}
