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
use crate::decoder::DecoderScratch;
use crate::decoder::MorselWindow;
use crate::decoder::PageSlice;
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
use crate::decoder::page_cursor::DataPageWindow;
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
use crate::decoder::plain::ParsedDataPage;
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

struct GatherColumnCfg<'a> {
    compression: Compression,
    col_meta: &'a ColumnChunkMetaData,
    dt: &'a DataType,
    is_fixed: bool,
    morsel_start: usize,
    expected_out: usize,
    has_active_rows: bool,
}

enum GatherDictInit<'a> {
    Ready(GatherDictState<'a>),
    DecimalIntegerFallback {
        storage: DataType,
        precision: u8,
        scale: i8,
    },
}

struct GatherColumnState<'a> {
    dict_state: GatherDictState<'a>,
    typed_sink: Option<TypedSink>,
    decimal_sink: Option<DecimalSink>,
    gathered_dict_ids: MutableBuffer<u32>,
    null_flags: Option<MutableBitmap>,
    emitted_so_far: usize,
    plain_pieces: Vec<Vector>,
}

impl GatherColumnState<'_> {
    fn new() -> Self {
        Self {
            dict_state: GatherDictState::None,
            typed_sink: None,
            decimal_sink: None,
            gathered_dict_ids: MutableBuffer::<u32>::new(),
            null_flags: None,
            emitted_so_far: 0,
            plain_pieces: Vec::new(),
        }
    }
}

fn prepare_gather_dict<'a>(
    pd: PendingDict<'a>,
    cfg: &GatherColumnCfg<'_>,
    cache: Option<&dyn DictionaryCache>,
    scratch: &mut DecoderScratch,
) -> exn::Result<GatherDictInit<'a>, IoError> {
    if let Some(cache) = cache
        && matches!(cfg.dt, DataType::Utf8 | DataType::Binary)
        && cfg.col_meta.column_type() == PhysicalType::BYTE_ARRAY
        && (!cfg.has_active_rows || cfg.expected_out.saturating_mul(2) >= pd.num_values)
    {
        let values = cache.get_or_decode(&pd, &mut || {
            let bytes = decompress_raw_page(
                cfg.compression,
                pd.compressed,
                pd.uncompressed_size,
                true,
                0,
                &mut scratch.dict_buf,
            )?;
            decode_plain_values(bytes, pd.num_values, cfg.dt, cfg.col_meta)
        })?;
        return Ok(GatherDictInit::Ready(GatherDictState::Decoded(
            DictionaryValues::Vector(values),
            pd.num_values,
        )));
    }
    let decimal = match cfg.dt {
        DataType::Decimal(p, s) => decimal::storage(cfg.col_meta).map(|storage| (storage, *p, *s)),
        _ => None,
    };
    let dict_slice = decompress_raw_page(
        cfg.compression,
        pd.compressed,
        pd.uncompressed_size,
        true,
        0,
        &mut scratch.dict_buf,
    )?;
    let nv = pd.num_values;
    if cfg.is_fixed {
        return Ok(GatherDictInit::Ready(GatherDictState::RawFixed(
            validate_raw_fixed_dict(pd.compressed, dict_slice, nv, cfg.compression, cfg.dt)?,
        )));
    }
    if let Some((storage, precision, scale)) = decimal {
        if nv > cfg.expected_out / 4 {
            // Large integer-backed decimal dictionary (e.g. TPC-H l_extendedprice):
            // keep the raw i32/i64 dictionary and widen directly into Decimal128 in
            // one pass instead of building an intermediate Int64 vector + widen pass.
            let raw =
                validate_raw_fixed_dict(pd.compressed, dict_slice, nv, cfg.compression, &storage)?;
            let is_i64 = storage == DataType::Int64;
            return Ok(GatherDictInit::Ready(GatherDictState::RawDecimalInt {
                raw,
                is_i64,
                precision,
                scale,
            }));
        }
        if let Ok(values) = decimal::plain(dict_slice, nv, cfg.col_meta, precision, scale) {
            return Ok(GatherDictInit::Ready(GatherDictState::Decoded(
                DictionaryValues::Vector(values),
                nv,
            )));
        }
        return Ok(GatherDictInit::DecimalIntegerFallback {
            storage,
            precision,
            scale,
        });
    }
    let sparse_offsets = if cfg.has_active_rows
        && cfg.expected_out.saturating_mul(2) < nv
        && cfg.col_meta.column_type() == PhysicalType::BYTE_ARRAY
        && matches!(cfg.dt, DataType::Utf8 | DataType::Binary)
    {
        dictionary_bytes::payload_offsets(
            dict_slice,
            nv,
            *cfg.dt == DataType::Utf8,
            cfg.expected_out,
        )?
    } else {
        None
    };
    let values = if let Some(offsets) = sparse_offsets {
        let buf = if cfg.compression == Compression::UNCOMPRESSED {
            DictBytes::Chunk(pd.compressed)
        } else {
            DictBytes::Scratch(dict_slice.len())
        };
        DictionaryValues::Bytes { buf, offsets }
    } else {
        DictionaryValues::Vector(decode_plain_values(dict_slice, nv, cfg.dt, cfg.col_meta)?)
    };
    Ok(GatherDictInit::Ready(GatherDictState::Decoded(values, nv)))
}

struct GatherRleScratch<'s> {
    dict_buf: &'s [u8],
    rle_buf: &'s mut Vec<u32>,
    val_idx_scratch: &'s mut Vec<u32>,
}

enum PlainGatherOutcome {
    Done,
    DenseText {
        values: std::ops::Range<usize>,
        rows: usize,
        nulls: Option<goose_vector::Bitmap>,
    },
}

struct RlePageInput<'a> {
    parsed: &'a ParsedDataPage<'a>,
    page: &'a DataPageWindow<'a>,
    page_slice: PageSlice<'a>,
    bit_width: u8,
    rle_data: &'a [u8],
}

fn gather_rle_raw_fixed_page(
    raw_buf_ref: &DictBytes<'_>,
    input: &RlePageInput<'_>,
    cfg: &GatherColumnCfg<'_>,
    state: &mut GatherColumnState<'_>,
    scratch: &mut GatherRleScratch<'_>,
) -> exn::Result<(), IoError> {
    let parsed = input.parsed;
    let page = input.page;
    let raw_buf = raw_buf_ref.as_slice(scratch.dict_buf);
    let stream = RleStream {
        data: input.rle_data,
        bit_width: input.bit_width,
        non_null_count: parsed.non_null_count,
        dict_len: raw_buf.len() / fixed_elem_size(cfg.dt),
    };
    if parsed.valid_bm.is_none() && state.plain_pieces.is_empty() && state.null_flags.is_none() {
        if state.typed_sink.is_none() {
            state.typed_sink = TypedSink::with_capacity(cfg.dt, cfg.expected_out);
        }
        let sink = state.typed_sink.as_mut().unwrap();
        gather_rle_raw_dict_page_typed(raw_buf, stream, input.page_slice, scratch.rle_buf, sink)?;
        state.emitted_so_far = sink.len();
        return Ok(());
    }
    flush_typed_sink(&mut state.typed_sink, &mut state.plain_pieces, cfg.dt);
    flush_decimal_sink(&mut state.decimal_sink, &mut state.plain_pieces);
    if let Some(valid) = &parsed.valid_bm {
        let (piece, len) = gather_nullable_raw_dict_piece(
            raw_buf,
            cfg.dt,
            valid,
            stream,
            input.page_slice,
            scratch.val_idx_scratch,
            scratch.rle_buf,
        )?;
        state.emitted_so_far += len;
        state.plain_pieces.push(piece);
        return Ok(());
    }
    decode_dict_ids(
        input.rle_data,
        input.bit_width,
        parsed.non_null_count,
        stream.dict_len,
        scratch.rle_buf,
    )?;
    let selected = page.active;
    let mut seg_sink = TypedSink::with_capacity(
        cfg.dt,
        selected.map_or(page.local_end - page.local_start, <[u32]>::len),
    )
    .unwrap();
    if let Some(rows) = selected {
        for &m_row in rows {
            let p_row = (cfg.morsel_start + m_row as usize) - page.page_row_base;
            seg_sink.push_raw_dict_ids(raw_buf, &[scratch.rle_buf[p_row]]);
        }
    } else {
        seg_sink.push_raw_dict_ids(raw_buf, &scratch.rle_buf[page.local_start..page.local_end]);
    }
    if !seg_sink.is_empty() {
        state.emitted_so_far += seg_sink.len();
        state.plain_pieces.push(seg_sink.finish(None, cfg.dt));
    }
    Ok(())
}

fn gather_rle_raw_decimal_int_page(
    raw: &DictBytes<'_>,
    spec: (bool, u8, i8),
    input: &RlePageInput<'_>,
    cfg: &GatherColumnCfg<'_>,
    state: &mut GatherColumnState<'_>,
    scratch: &mut GatherRleScratch<'_>,
) -> exn::Result<(), IoError> {
    let (is_i64, precision, scale) = spec;
    let parsed = input.parsed;
    let page = input.page;
    let raw_buf = raw.as_slice(scratch.dict_buf);
    let storage_dt = if is_i64 {
        DataType::Int64
    } else {
        DataType::Int32
    };
    let stream = RleStream {
        data: input.rle_data,
        bit_width: input.bit_width,
        non_null_count: parsed.non_null_count,
        dict_len: raw_buf.len() / fixed_elem_size(&storage_dt),
    };
    let raw_dict = RawDecimalDict {
        raw_buf,
        is_i64,
        precision,
        scale,
    };
    if parsed.valid_bm.is_none() && state.plain_pieces.is_empty() && state.null_flags.is_none() {
        let sink = state
            .decimal_sink
            .get_or_insert_with(|| DecimalSink::with_capacity(cfg.expected_out, precision, scale));
        gather_rle_raw_decimal_page(raw_dict, stream, input.page_slice, scratch.rle_buf, sink)?;
        state.emitted_so_far = sink.len();
        return Ok(());
    }
    flush_decimal_sink(&mut state.decimal_sink, &mut state.plain_pieces);
    if let Some(valid) = &parsed.valid_bm {
        let (int_piece, len) = gather_nullable_raw_dict_piece(
            raw_buf,
            &storage_dt,
            valid,
            stream,
            input.page_slice,
            scratch.val_idx_scratch,
            scratch.rle_buf,
        )?;
        let piece = decimal::widen(int_piece, precision, scale)?;
        state.emitted_so_far += len;
        state.plain_pieces.push(piece);
        return Ok(());
    }
    let len = page
        .active
        .map_or(page.local_end - page.local_start, <[u32]>::len);
    let mut seg_sink = DecimalSink::with_capacity(len, precision, scale);
    gather_rle_raw_decimal_page(
        raw_dict,
        stream,
        input.page_slice,
        scratch.rle_buf,
        &mut seg_sink,
    )?;
    if !seg_sink.is_empty() {
        state.emitted_so_far += seg_sink.len();
        state.plain_pieces.push(seg_sink.finish());
    }
    Ok(())
}

fn gather_rle_decoded_nullable_ids(
    mask: &goose_vector::Bitmap,
    selected: Option<&[u32]>,
    page: &DataPageWindow<'_>,
    morsel_start: usize,
    rle_buf: &[u32],
    gathered_dict_ids: &mut MutableBuffer<u32>,
    null_flags: &mut Option<MutableBitmap>,
) {
    let validity =
        null_flags.get_or_insert_with(|| MutableBitmap::new_all_set(gathered_dict_ids.len()));
    if let Some(rows) = selected {
        if rows.is_empty() {
            return;
        }
        debug_assert!(rows.windows(2).all(|w| w[0] < w[1]));
        let mut cur_word = 0usize;
        let mut cur_bits = mask.get_word(0);
        let mut word_val_base = 0usize;
        let mut id_buf = [0u32; 64];
        let mut val_word = 0u64;
        let mut used = 0usize;
        for &r in rows {
            let row = morsel_start + r as usize - page.page_row_base;
            let target_word = row >> 6;
            while cur_word < target_word {
                word_val_base += cur_bits.count_ones() as usize;
                cur_word += 1;
                cur_bits = mask.get_word(cur_word);
            }
            let bit_mask = 1u64 << (row & 63);
            if cur_bits & bit_mask != 0 {
                let idx = word_val_base + (cur_bits & (bit_mask - 1)).count_ones() as usize;
                id_buf[used] = rle_buf[idx];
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
    } else {
        let valid = mask.slice(page.local_start, page.local_end - page.local_start);
        let mut next = if page.local_start > 0 {
            mask.slice(0, page.local_start).count_ones()
        } else {
            0
        };
        for w in 0..valid.num_words() {
            let rem = (valid.len() - w * 64).min(64);
            let mut bits = valid.get_word(w);
            if bits == 0 {
                gathered_dict_ids.resize(gathered_dict_ids.len() + rem, 0);
            } else if bits == u64::MAX {
                gathered_dict_ids.extend_from_slice(&rle_buf[next..next + 64]);
                next += 64;
            } else {
                let mut id_buf = [0u32; 64];
                while bits != 0 {
                    let tz = bits.trailing_zeros() as usize;
                    bits &= bits - 1;
                    id_buf[tz] = rle_buf[next];
                    next += 1;
                }
                gathered_dict_ids.extend_from_slice(&id_buf[..rem]);
            }
        }
        validity.append_range(Some(&valid), valid.len());
    }
}

fn gather_rle_decoded_page(
    dict_len: usize,
    input: &RlePageInput<'_>,
    cfg: &GatherColumnCfg<'_>,
    state: &mut GatherColumnState<'_>,
    scratch: &mut GatherRleScratch<'_>,
) -> exn::Result<(), IoError> {
    let parsed = input.parsed;
    let page = input.page;
    if dict_len == 0 {
        if parsed.non_null_count != 0 {
            return Err(exn::Exn::new(IoError::data_corruption(
                "Non-NULL values reference an empty Parquet dictionary",
            )));
        }
        let count = page
            .active
            .map_or(page.local_end - page.local_start, <[u32]>::len);
        state.emitted_so_far += count;
        state
            .plain_pieces
            .push(Vector::new_null(cfg.dt.clone(), count));
        return Ok(());
    }
    let selected = page
        .active
        .filter(|rows| rows.len() != page.local_end - page.local_start);
    let count = selected.map_or(page.local_end - page.local_start, <[u32]>::len);
    let stream = RleStream {
        data: input.rle_data,
        bit_width: input.bit_width,
        non_null_count: parsed.non_null_count,
        dict_len,
    };
    if state.gathered_dict_ids.capacity() == 0 {
        state.gathered_dict_ids.reserve(cfg.expected_out);
    }
    if let Some(mask) = &parsed.valid_bm {
        decode_dict_ids(
            input.rle_data,
            input.bit_width,
            parsed.non_null_count,
            dict_len,
            scratch.rle_buf,
        )?;
        gather_rle_decoded_nullable_ids(
            mask,
            selected,
            page,
            cfg.morsel_start,
            scratch.rle_buf,
            &mut state.gathered_dict_ids,
            &mut state.null_flags,
        );
    } else {
        if let Some(rows) = selected.filter(|s| s.len().saturating_mul(4) < parsed.non_null_count) {
            visit_rle_sparse(
                stream,
                cfg.morsel_start,
                page.page_row_base,
                rows,
                |_, id| state.gathered_dict_ids.push(id),
            )?;
        } else if let Some(rows) =
            selected.filter(|s| s.len() >= parsed.non_null_count - parsed.non_null_count / 4)
        {
            append_dense_dict_ids(
                stream,
                rows,
                cfg.morsel_start,
                page.page_row_base,
                &mut state.gathered_dict_ids,
            )?;
        } else {
            decode_dict_ids(
                input.rle_data,
                input.bit_width,
                parsed.non_null_count,
                dict_len,
                scratch.rle_buf,
            )?;
            if let Some(rows) = selected {
                for &row in rows {
                    state.gathered_dict_ids.push(
                        scratch.rle_buf[cfg.morsel_start + row as usize - page.page_row_base],
                    );
                }
            } else {
                state
                    .gathered_dict_ids
                    .extend_from_slice(&scratch.rle_buf[page.local_start..page.local_end]);
            }
        }
        if let Some(bits) = &mut state.null_flags {
            bits.append_range(None, count);
        }
    }
    state.emitted_so_far += count;
    Ok(())
}

fn gather_rle_dict_data_page(
    parsed: &ParsedDataPage<'_>,
    page: &DataPageWindow<'_>,
    page_slice: PageSlice<'_>,
    cfg: &GatherColumnCfg<'_>,
    state: &mut GatherColumnState<'_>,
    scratch: &mut GatherRleScratch<'_>,
) -> exn::Result<(), IoError> {
    let (bit_width, rle_data) = match parsed.values_buf.split_first() {
        Some((&width, data)) => (width, data),
        None if parsed.non_null_count == 0 => (0, &[][..]),
        None => {
            return Err(exn::Exn::new(IoError::data_corruption(
                "Empty RLE_DICTIONARY data page",
            )));
        }
    };
    let input = RlePageInput {
        parsed,
        page,
        page_slice,
        bit_width,
        rle_data,
    };
    match &state.dict_state {
        GatherDictState::None => Err(exn::Exn::new(IoError::data_corruption(
            "Dictionary-encoded Parquet data page missing dictionary page",
        ))),
        GatherDictState::RawFixed(raw_buf_ref) => {
            let raw_buf_ref = *raw_buf_ref;
            gather_rle_raw_fixed_page(&raw_buf_ref, &input, cfg, state, scratch)
        }
        GatherDictState::RawDecimalInt {
            raw,
            is_i64,
            precision,
            scale,
        } => {
            let raw_copy = *raw;
            let spec = (*is_i64, *precision, *scale);
            gather_rle_raw_decimal_int_page(&raw_copy, spec, &input, cfg, state, scratch)
        }
        GatherDictState::Decoded(_, dict_len) => {
            let dict_len = *dict_len;
            gather_rle_decoded_page(dict_len, &input, cfg, state, scratch)
        }
    }
}

fn gather_plain_or_rle_data_page(
    parsed: ParsedDataPage<'_>,
    page_bytes_ptr: usize,
    page: &DataPageWindow<'_>,
    page_slice: PageSlice<'_>,
    cfg: &GatherColumnCfg<'_>,
    state: &mut GatherColumnState<'_>,
    dict_buf: &[u8],
) -> exn::Result<PlainGatherOutcome, IoError> {
    if parsed.encoding == Encoding::PLAIN
        && parsed.valid_bm.is_none()
        && cfg.is_fixed
        && state.plain_pieces.is_empty()
        && state.null_flags.is_none()
    {
        check_plain_fixed_len(parsed.values_buf, parsed.non_null_count, cfg.dt)?;
        if state.typed_sink.is_none() {
            state.typed_sink = TypedSink::with_capacity(cfg.dt, cfg.expected_out);
        }
        let sink = state.typed_sink.as_mut().unwrap();
        gather_plain_page_typed(parsed.values_buf, page_slice, sink);
        state.emitted_so_far = sink.len();
        return Ok(PlainGatherOutcome::Done);
    }
    flush_typed_sink(&mut state.typed_sink, &mut state.plain_pieces, cfg.dt);
    flush_decimal_sink(&mut state.decimal_sink, &mut state.plain_pieces);
    if !state.gathered_dict_ids.is_empty() {
        if let GatherDictState::Decoded(dv, _) = &state.dict_state {
            let taken = dv.take(&state.gathered_dict_ids, cfg.dt, dict_buf)?;
            let nb = state.null_flags.take().map(|nf| nf.freeze());
            state.plain_pieces.push(attach_nulls_if_any(taken, nb));
        }
        state.gathered_dict_ids.resize(0, 0);
    }

    let subset = page
        .active
        .map(|rows| (rows, cfg.morsel_start, page.page_row_base));
    if let DataType::Decimal(p, s) = cfg.dt {
        let v = decimal::gather_plain(
            &parsed,
            cfg.col_meta,
            *p,
            *s,
            page.local_start..page.local_end,
            subset,
        )?;
        state.emitted_so_far += v.len();
        state.plain_pieces.push(v);
        return Ok(PlainGatherOutcome::Done);
    }
    if *cfg.dt == DataType::Utf8
        && cfg.col_meta.column_type() == PhysicalType::BYTE_ARRAY
        && page.page_enc == Encoding::PLAIN
        && cfg.compression != Compression::UNCOMPRESSED
        && page.is_comp
        && subset.is_none()
        && page.local_start == 0
        && page.local_end == parsed.page_rows
        && page.raw.uncompressed_size > page.v2_prefix
    {
        let offset = parsed.values_buf.as_ptr() as usize - page_bytes_ptr;
        return Ok(PlainGatherOutcome::DenseText {
            values: offset..offset + parsed.values_buf.len(),
            rows: parsed.page_rows,
            nulls: parsed.valid_bm,
        });
    }
    if let Some((rows, base, page_base)) = subset.filter(|_| {
        *cfg.dt == DataType::Utf8 && cfg.col_meta.column_type() == PhysicalType::BYTE_ARRAY
    }) {
        let text = gather_plain_utf8(
            parsed.values_buf,
            parsed.page_rows,
            parsed.valid_bm.as_ref(),
            rows.iter().map(|&r| base + r as usize - page_base),
        )?;
        state.emitted_so_far += text.len();
        state.plain_pieces.push(text);
        return Ok(PlainGatherOutcome::Done);
    }
    let full_page_vec = decode_plain_or_rle_page(&parsed, cfg.dt, cfg.col_meta)?;
    if let Some(rows) = page.active {
        let rel_idx: Vec<u32> = rows
            .iter()
            .map(|&m_row| ((cfg.morsel_start + m_row as usize) - page.page_row_base) as u32)
            .collect();
        state.emitted_so_far += rel_idx.len();
        state.plain_pieces.push(full_page_vec.take(&rel_idx));
    } else {
        let slice = full_page_vec.slice(page.local_start, page.local_end - page.local_start);
        state.emitted_so_far += page.local_end - page.local_start;
        state.plain_pieces.push(slice);
    }
    Ok(PlainGatherOutcome::Done)
}

fn finalize_gathered_vector(
    mut state: GatherColumnState<'_>,
    dt: &DataType,
    dict_buf: &[u8],
) -> exn::Result<Option<Vector>, IoError> {
    if let Some(sink) = state.typed_sink {
        return Ok(Some(sink.finish(None, dt)));
    }
    if let Some(sink) = state.decimal_sink {
        return Ok(Some(sink.finish()));
    }
    if !state.gathered_dict_ids.is_empty() {
        let GatherDictState::Decoded(dv, _) = state.dict_state else {
            unreachable!("only decoded dictionary pages append IDs");
        };
        let nulls = state.null_flags.map(|nf| nf.freeze());
        let vector = match dv {
            DictionaryValues::Vector(values) if state.plain_pieces.is_empty() => {
                take_dictionary(values, state.gathered_dict_ids.freeze(), nulls)
            }
            _ => attach_nulls_if_any(dv.take(&state.gathered_dict_ids, dt, dict_buf)?, nulls),
        };
        state.plain_pieces.push(vector);
    }
    Ok(Some(concat_pieces(state.plain_pieces, dt)?))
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
    let cfg = GatherColumnCfg {
        compression: cursor.compression(),
        col_meta,
        dt,
        is_fixed: crate::schema::is_direct_fixed_storage(col_meta.column_descr(), dt),
        morsel_start,
        expected_out: active_rows.map_or(morsel_rows, |a| a.len()),
        has_active_rows: active_rows.is_some(),
    };
    let mut scratch_guard = ScratchGuard::acquire(memory.clone());
    let scratch = &mut scratch_guard.0;
    let mut state = GatherColumnState::new();

    loop {
        let page = match cursor.next_step()? {
            PageStep::Done => break,
            PageStep::Fallback => return Ok(None),
            PageStep::EagerDict(_) => unreachable!("gather defers dictionary pages"),
            PageStep::Data(page) => page,
        };
        let page_slice = page.page_slice(morsel_start, page.active);

        if matches!(
            page.page_enc,
            Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY
        ) && let Some(pd) = cursor.take_pending_dict()
        {
            match prepare_gather_dict(pd, &cfg, cache, scratch)? {
                GatherDictInit::Ready(dict) => state.dict_state = dict,
                GatherDictInit::DecimalIntegerFallback {
                    storage,
                    precision,
                    scale,
                } => {
                    drop(scratch_guard);
                    return gather_payload_column_from_chunk(
                        chunk_slice,
                        rg_meta,
                        col_meta,
                        &storage,
                        window,
                        cache,
                        memory.clone(),
                    )?
                    .map(|v| decimal::widen(v, precision, scale))
                    .transpose();
                }
            }
        }

        let dense_text = {
            let (page_bytes, Some(parsed)) =
                page.decompress_and_parse(cfg.compression, max_def, &mut scratch.page_buf)?
            else {
                return Ok(None);
            };
            let page_bytes_ptr = page_bytes.as_ptr() as usize;
            let parsed = packed::unpack(parsed, col_meta, &mut scratch.plain_buf)?;
            match parsed.encoding {
                Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY => {
                    let mut rle_scratch = GatherRleScratch {
                        dict_buf: &scratch.dict_buf,
                        rle_buf: &mut scratch.rle_buf,
                        val_idx_scratch: &mut scratch.val_idx_scratch,
                    };
                    gather_rle_dict_data_page(
                        &parsed,
                        &page,
                        page_slice,
                        &cfg,
                        &mut state,
                        &mut rle_scratch,
                    )?;
                    None
                }
                Encoding::PLAIN | Encoding::RLE
                    if parsed.encoding == Encoding::PLAIN || *dt == DataType::Boolean =>
                {
                    match gather_plain_or_rle_data_page(
                        parsed,
                        page_bytes_ptr,
                        &page,
                        page_slice,
                        &cfg,
                        &mut state,
                        &scratch.dict_buf,
                    )? {
                        PlainGatherOutcome::Done => None,
                        PlainGatherOutcome::DenseText {
                            values,
                            rows,
                            nulls,
                        } => Some((values, rows, nulls)),
                    }
                }
                _ => return Ok(None),
            }
        };
        if let Some((values, rows, nulls)) = dense_text {
            let text = dense_text_page(&mut scratch.page_buf, values, rows, nulls)?;
            state.emitted_so_far += text.len();
            state.plain_pieces.push(text);
        }
    }

    if cursor.page_row_base() < target_end || state.emitted_so_far != cfg.expected_out {
        return Err(exn::Exn::new(IoError::data_corruption(
            "Parquet column ended before all requested payload rows were read",
        )));
    }
    finalize_gathered_vector(state, dt, &scratch.dict_buf)
}
