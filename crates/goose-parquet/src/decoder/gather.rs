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

//! Native column-chunk payload gathering with optional dictionary caching.

use goose_ir::DataType;
use goose_vector::IoError;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::Vector;
use parquet::basic::Compression;
use parquet::basic::Encoding;
use parquet::basic::Type as PhysicalType;
use parquet::file::metadata::ColumnChunkMetaData;
use parquet::file::metadata::RowGroupMetaData;

#[cfg(feature = "test-utils")]
use crate::ChunkRangeReader;
use crate::ColumnChunkSlice;
use crate::decoder::MorselWindow;
use crate::decoder::RleStream;
use crate::decoder::ScratchGuard;
use crate::decoder::decimal;
use crate::decoder::decode_parquet_integer;
use crate::decoder::dictionary_bytes;
use crate::decoder::fixed_elem_size;
use crate::decoder::gather_kernels::RawDecimalDict;
use crate::decoder::gather_kernels::gather_nullable_raw_dict_piece;
use crate::decoder::gather_kernels::gather_plain_page_typed;
use crate::decoder::gather_kernels::gather_rle_raw_decimal_page;
use crate::decoder::gather_kernels::gather_rle_raw_dict_page_typed;
use crate::decoder::packed;
use crate::decoder::page_cursor::ChunkPageCursor;
use crate::decoder::page_cursor::DictBytes;
use crate::decoder::page_cursor::DictMode;
use crate::decoder::page_cursor::DictionaryValues;
use crate::decoder::page_cursor::GatherDictState;
use crate::decoder::page_cursor::PageStep;
use crate::decoder::page_cursor::PendingDict;
use crate::decoder::page_cursor::check_plain_fixed_len;
use crate::decoder::page_cursor::concat_pieces;
use crate::decoder::page_cursor::decode_plain_or_rle_page;
use crate::decoder::page_cursor::flush_typed_sink;
use crate::decoder::page_cursor::load_column_chunk_slice;
use crate::decoder::page_cursor::validate_raw_fixed_dict;
use crate::decoder::parquet_integer_storage;
use crate::decoder::plain::attach_nulls_if_any;
use crate::decoder::plain::decode_plain_values;
use crate::decoder::plain::dense_text_page;
use crate::decoder::plain::gather_plain_utf8;
use crate::decoder::rle_bitpack::append_dense_dict_ids;
use crate::decoder::rle_bitpack::decode_dict_ids;
use crate::decoder::rle_bitpack::visit_rle_sparse;
use crate::decoder::sink::DecimalSink;
use crate::decoder::sink::TypedSink;
use crate::decoder::sink::flush_decimal_sink;
use crate::decoder::supports_native_col;
use crate::decoder::take_dictionary;
use crate::decoder::thrift_scan::decompress_raw_page;

/// Gathers ONLY the surviving `window.active` rows (or dense `0..window.rows` when
/// `window.active == None`) from a column chunk using a single pooled `pread` and page skipping.
#[cfg(feature = "test-utils")]
pub fn gather_payload_column(
    pread: &impl ChunkRangeReader,
    rg_meta: &RowGroupMetaData,
    col_idx: usize,
    dt: &DataType,
    window: MorselWindow<'_>,
) -> exn::Result<Option<Vector>, IoError> {
    gather_payload_column_with_loader(rg_meta, col_idx, dt, window, None, |start, len| {
        pread.read_column_chunk(start, len)
    })
}

/// Gathers ONLY the surviving `window.active` rows (or dense `0..window.rows` when
/// `window.active == None`) from a column chunk provided by `load_chunk`.
pub(crate) fn gather_payload_column_with_loader<F>(
    rg_meta: &RowGroupMetaData,
    col_idx: usize,
    dt: &DataType,
    window: MorselWindow<'_>,
    memory: Option<goose_vector::ContainerMemory>,
    load_chunk: F,
) -> exn::Result<Option<Vector>, IoError>
where
    F: FnOnce(u64, usize) -> exn::Result<ColumnChunkSlice, IoError>,
{
    gather_payload_column_cached(rg_meta, col_idx, dt, window, load_chunk, None, memory)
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

pub fn gather_payload_column_cached<F>(
    rg_meta: &RowGroupMetaData,
    col_idx: usize,
    dt: &DataType,
    window: MorselWindow<'_>,
    load_chunk: F,
    cache: Option<&dyn DictionaryCache>,
    memory: Option<goose_vector::ContainerMemory>,
) -> exn::Result<Option<Vector>, IoError>
where
    F: FnOnce(u64, usize) -> exn::Result<ColumnChunkSlice, IoError>,
{
    if let Some(act) = window.active {
        let Some(&last) = act.last() else {
            return Ok(Some(Vector::new_null(dt.clone(), 0)));
        };
        if last as usize >= window.rows {
            return Err(exn::Exn::new(IoError::data_corruption(
                "Parquet payload selection exceeds morsel row count",
            )));
        }
    }
    if window.rows == 0 {
        return Ok(Some(Vector::new_null(dt.clone(), 0)));
    }

    let col_meta = rg_meta.column(col_idx);
    if !supports_native_col(rg_meta, col_idx, dt) {
        return Ok(None);
    }

    let chunk_slice = load_column_chunk_slice(col_meta, load_chunk)?;
    gather_payload_column_from_chunk(chunk_slice, rg_meta, col_meta, dt, window, cache, memory)
}

fn gather_payload_column_from_chunk(
    chunk_slice: ColumnChunkSlice,
    rg_meta: &RowGroupMetaData,
    col_meta: &ColumnChunkMetaData,
    dt: &DataType,
    window: MorselWindow<'_>,
    cache: Option<&dyn DictionaryCache>,
    memory: Option<goose_vector::ContainerMemory>,
) -> exn::Result<Option<Vector>, IoError> {
    if let Some(storage) = parquet_integer_storage(dt) {
        return gather_payload_column_from_chunk(
            chunk_slice,
            rg_meta,
            col_meta,
            &storage,
            window,
            cache,
            memory,
        )?
        .map(|vector| decode_parquet_integer(vector, dt))
        .transpose();
    }
    let max_def = col_meta.column_descr().max_def_level();
    let morsel_start = window.start;
    let morsel_rows = window.rows;
    let active_rows = window.active;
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

    let mut scratch_guard = ScratchGuard::acquire(memory.clone());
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
        let page_slice = page.page_slice(morsel_start, page.active);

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
                        &storage,
                        window,
                        cache,
                        memory.clone(),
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
                        dictionary_bytes::payload_offsets(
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
        let Some(parsed) = page.parse(page_bytes, max_def)? else {
            return Ok(None);
        };

        let parsed = packed::unpack(parsed, col_meta, &mut scratch.plain_buf)?;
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
                        let stream = RleStream {
                            data: rle_data,
                            bit_width,
                            non_null_count: parsed.non_null_count,
                            dict_len: raw_buf.len() / fixed_elem_size(dt),
                        };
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
                                stream,
                                page_slice,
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
                                    stream,
                                    page_slice,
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
                                stream.dict_len,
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
                        let stream = RleStream {
                            data: rle_data,
                            bit_width,
                            non_null_count: parsed.non_null_count,
                            dict_len: raw_buf.len() / fixed_elem_size(&storage_dt),
                        };
                        let raw_dict = RawDecimalDict {
                            raw_buf,
                            is_i64: *is_i64,
                            precision: *precision,
                            scale: *scale,
                        };
                        if parsed.valid_bm.is_none()
                            && plain_pieces.is_empty()
                            && null_flags.is_none()
                        {
                            let sink = decimal_sink.get_or_insert_with(|| {
                                DecimalSink::with_capacity(expected_out, *precision, *scale)
                            });
                            gather_rle_raw_decimal_page(
                                raw_dict,
                                stream,
                                page_slice,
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
                                    stream,
                                    page_slice,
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
                                raw_dict,
                                stream,
                                page_slice,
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
                        let stream = RleStream {
                            data: rle_data,
                            bit_width,
                            non_null_count: parsed.non_null_count,
                            dict_len: *dict_len,
                        };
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
                                    stream,
                                    morsel_start,
                                    page_row_base,
                                    rows,
                                    |_, id| gathered_dict_ids.push(id),
                                )?;
                            } else if let Some(rows) = selected.filter(|s| {
                                s.len() >= parsed.non_null_count - parsed.non_null_count / 4
                            }) {
                                append_dense_dict_ids(
                                    stream,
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
                    gather_plain_page_typed(parsed.values_buf, page_slice, sink);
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
                        let text = dense_text_page(&mut scratch.page_buf, values, rows, nulls)?;
                        emitted_so_far += text.len();
                        plain_pieces.push(text);
                        continue;
                    }
                    if let Some((rows, base, page_base)) = subset.filter(|_| {
                        *dt == DataType::Utf8 && col_meta.column_type() == PhysicalType::BYTE_ARRAY
                    }) {
                        let text = gather_plain_utf8(
                            parsed.values_buf,
                            parsed.page_rows,
                            parsed.valid_bm.as_ref(),
                            rows.iter().map(|&r| base + r as usize - page_base),
                        )?;
                        emitted_so_far += text.len();
                        plain_pieces.push(text);
                        continue;
                    }
                    let full_page_vec = decode_plain_or_rle_page(&parsed, dt, col_meta)?;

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
