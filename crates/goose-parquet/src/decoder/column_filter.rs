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

//! Column-chunk filter orchestration over native Parquet page cursors.

use bytes::Bytes;
use goose_function::predicate::EarlyPredicate;
use goose_function::predicate::compile_early_predicates;
use goose_function::predicate::eval_compiled_early_predicates;
use goose_function::predicate::eval_early_predicates;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_vector::IoError;
use goose_vector::MutableBitmap;
use goose_vector::SelectivityVector;
use goose_vector::Vector;
use parquet::basic::Compression;
use parquet::basic::Encoding;
use parquet::basic::Type as PhysicalType;
use parquet::file::metadata::ColumnChunkMetaData;
use parquet::file::metadata::RowGroupMetaData;

#[cfg(feature = "test-utils")]
use crate::ChunkRangeReader;
use crate::ColumnChunkSlice;
use crate::decoder::CachedFilterCol;
use crate::decoder::DecoderScratch;
use crate::decoder::FilteredColumn;
use crate::decoder::MorselWindow;
use crate::decoder::PageSlice;
use crate::decoder::RleStream;
use crate::decoder::ScratchGuard;
use crate::decoder::compiled_pred::CompiledI32;
use crate::decoder::compiled_pred::CompiledI64;
use crate::decoder::compiled_pred::CompiledPreds;
use crate::decoder::compiled_pred::dict_word_is_set;
use crate::decoder::compiled_pred::eval_compiled_on_raw_dict;
use crate::decoder::decimal;
use crate::decoder::decode_parquet_integer;
use crate::decoder::dictionary_bytes;
use crate::decoder::filter_dict::RleDictPage;
use crate::decoder::filter_dict::filter_rle_dict_page;
use crate::decoder::filter_dict::restore_packed_positions;
use crate::decoder::filter_plain::filter_plain_page_in_place;
use crate::decoder::filter_plain::filter_rle_raw_dict_lazy_active;
use crate::decoder::fixed_elem_size;
use crate::decoder::is_all_dictionary_encoded;
use crate::decoder::packed;
use crate::decoder::page_cursor::ChunkPageCursor;
use crate::decoder::page_cursor::DataPageWindow;
use crate::decoder::page_cursor::DictBytes;
use crate::decoder::page_cursor::DictMode;
use crate::decoder::page_cursor::DictionaryValues;
use crate::decoder::page_cursor::FilterDictState;
use crate::decoder::page_cursor::PageStep;
use crate::decoder::page_cursor::PendingDict;
use crate::decoder::page_cursor::check_plain_fixed_len;
use crate::decoder::page_cursor::concat_pieces;
use crate::decoder::page_cursor::decode_plain_or_rle_page;
use crate::decoder::page_cursor::flush_typed_sink;
use crate::decoder::page_cursor::load_column_chunk_slice;
use crate::decoder::page_cursor::validate_raw_fixed_dict;
use crate::decoder::plain::ParsedDataPage;
use crate::decoder::plain::decode_plain_values;
use crate::decoder::sink::TypedSink;
use crate::decoder::supports_native_col;
use crate::decoder::thrift_scan::FastPageScanner;
use crate::decoder::thrift_scan::RawPageKind;
use crate::decoder::thrift_scan::decompress_raw_page;

#[derive(Clone, Default)]
pub struct FilterColumnOptions {
    pub keep_values: bool,
    pub memory: Option<goose_vector::ContainerMemory>,
}

/// Evaluates all predicates of one filter stage natively on a single column chunk over morsel
/// `window`.
/// Returns:
/// - `Ok(None)` if this column chunk uses an unsupported encoding (caller falls back to
///   `ColumnReader`),
/// - `Ok(Some((surviving_morsel_rows, cached_column_opt)))` otherwise.
#[cfg(feature = "test-utils")]
pub fn filter_column_morsel(
    pread: &impl ChunkRangeReader,
    rg_meta: &RowGroupMetaData,
    col_idx: usize,
    dt: &DataType,
    window: MorselWindow<'_>,
    preds: &[EarlyPredicate],
    keep_values: bool,
) -> exn::Result<FilteredColumn, IoError> {
    filter_column_morsel_with_loader(
        rg_meta,
        col_idx,
        dt,
        window,
        preds,
        FilterColumnOptions {
            keep_values,
            memory: None,
        },
        |start, len| pread.read_column_chunk(start, len),
    )
}

/// Evaluates all predicates of one filter stage natively on a single column chunk provided by
/// `load_chunk`.
pub fn filter_column_morsel_with_loader<F>(
    rg_meta: &RowGroupMetaData,
    col_idx: usize,
    dt: &DataType,
    window: MorselWindow<'_>,
    preds: &[EarlyPredicate],
    options: FilterColumnOptions,
    load_chunk: F,
) -> exn::Result<FilteredColumn, IoError>
where
    F: FnOnce(u64, usize) -> exn::Result<ColumnChunkSlice, IoError>,
{
    if window.rows == 0 {
        return Ok(Some((Vec::new(), None)));
    }
    window
        .start
        .checked_add(window.rows)
        .ok_or_else(|| IoError::data_corruption("Parquet morsel row range overflow"))?;
    let col_meta = rg_meta.column(col_idx);
    if !supports_native_col(rg_meta, col_idx, dt) {
        return Ok(None);
    }

    let compiled = crate::schema::is_direct_fixed_storage(col_meta.column_descr(), dt)
        .then(|| CompiledPreds::compile(dt, preds))
        .flatten();
    if compiled
        .as_ref()
        .is_some_and(CompiledPreds::is_always_false)
    {
        return Ok(Some((Vec::new(), None)));
    }
    if let Some(act) = window.active
        && act.is_empty()
    {
        return Ok(Some((Vec::new(), None)));
    }

    let chunk_slice = load_column_chunk_slice(col_meta, load_chunk)?;
    filter_column_morsel_from_chunk(
        chunk_slice,
        rg_meta,
        col_meta,
        window,
        FilterColumnSpec {
            dt,
            preds,
            compiled,
            keep_values: options.keep_values,
        },
        options.memory,
    )
}

pub fn dictionary_may_match(
    col_meta: &ColumnChunkMetaData,
    dt: &DataType,
    preds: &[EarlyPredicate],
    bytes: &[u8],
    memory: Option<goose_vector::ContainerMemory>,
) -> exn::Result<bool, IoError> {
    // Dictionary-only probing cannot answer IS NULL on nullable columns.
    if !is_all_dictionary_encoded(col_meta)
        || preds.iter().any(|p| matches!(p, EarlyPredicate::IsNull))
    {
        return Ok(true);
    }
    let mut scanner = FastPageScanner::new(bytes);
    let raw = match scanner.next_page() {
        Ok(Some(raw)) => raw,
        _ => return Ok(true),
    };
    let RawPageKind::Dictionary { num_values } = raw.kind else {
        return Ok(true);
    };
    let mut guard = ScratchGuard::acquire(memory);
    if !matches!(
        col_meta.compression(),
        Compression::UNCOMPRESSED
            | Compression::SNAPPY
            | Compression::LZ4_RAW
            | Compression::ZSTD(_)
    ) {
        return Ok(true);
    }
    let data = decompress_raw_page(
        col_meta.compression(),
        raw.compressed,
        raw.uncompressed_size,
        true,
        0,
        &mut guard.0.dict_buf,
    )?;
    if col_meta.column_type() == PhysicalType::BYTE_ARRAY
        && let Some(pass) = dictionary_bytes::eval_plain_bytes(dt, preds, data, num_values, None)?
    {
        return Ok(pass.active_count() != 0);
    }
    let vec = decode_plain_values(data, num_values, dt, col_meta)?;
    Ok(eval_early_predicates(preds, &vec, None)?.active_count() != 0)
}

fn unsigned_equality_storage(
    dt: &DataType,
    predicates: &[EarlyPredicate],
) -> Option<(DataType, Vec<EarlyPredicate>)> {
    let storage = match dt {
        DataType::UInt32 => DataType::Int32,
        DataType::UInt64 => DataType::Int64,
        _ => return None,
    };
    let bits = |literal: &ScalarValue| match (literal, dt) {
        (ScalarValue::UInt32(value), DataType::UInt32) => Some(ScalarValue::Int32(*value as i32)),
        (ScalarValue::UInt64(value), DataType::UInt64) => Some(ScalarValue::Int64(*value as i64)),
        _ => None,
    };
    // Bit casts preserve equality, but signed order is different above the sign bit.
    // Narrower physical declarations still require their full width validation.
    let physical = predicates
        .iter()
        .map(|predicate| {
            Some(match predicate {
                EarlyPredicate::Cmp {
                    op: op @ (BinaryOp::Eq | BinaryOp::NotEq),
                    lit,
                } => EarlyPredicate::Cmp {
                    op: *op,
                    lit: bits(lit)?,
                },
                EarlyPredicate::InSet(values) => {
                    EarlyPredicate::InSet(values.iter().map(bits).collect::<Option<Vec<_>>>()?)
                }
                EarlyPredicate::IsNull | EarlyPredicate::IsNotNull => predicate.clone(),
                _ => return None,
            })
        })
        .collect::<Option<Vec<_>>>()?;
    Some((storage, physical))
}

fn non_fixed_dictionary<'a>(
    col_meta: &ColumnChunkMetaData,
    dt: &DataType,
    preds: &[EarlyPredicate],
    compressed: &'a [u8],
    raw: &[u8],
    values: usize,
    keep_values: bool,
) -> exn::Result<(DictionaryValues<'a>, SelectivityVector), IoError> {
    if col_meta.column_type() == PhysicalType::BYTE_ARRAY {
        let mut offsets = Vec::new();
        if let Some(pass) = dictionary_bytes::eval_plain_bytes(
            dt,
            preds,
            raw,
            values,
            keep_values.then_some(&mut offsets),
        )? {
            let values = if keep_values {
                let buf = if col_meta.compression() == Compression::UNCOMPRESSED {
                    DictBytes::Chunk(compressed)
                } else {
                    DictBytes::Scratch(raw.len())
                };
                DictionaryValues::Bytes { buf, offsets }
            } else {
                DictionaryValues::Omitted
            };
            return Ok((values, pass));
        }
    }
    let vector = decode_plain_values(raw, values, dt, col_meta)?;
    let pass = eval_early_predicates(preds, &vector, None)?;
    let values = if keep_values {
        DictionaryValues::Vector(vector)
    } else {
        DictionaryValues::Omitted
    };
    Ok((values, pass))
}

struct FilterColumnSpec<'a> {
    dt: &'a DataType,
    preds: &'a [EarlyPredicate],
    compiled: Option<CompiledPreds<'a>>,
    keep_values: bool,
}

struct FilterDictCfg<'c> {
    compression: Compression,
    col_meta: &'c ColumnChunkMetaData,
    dt: &'c DataType,
    compiled: Option<&'c CompiledPreds<'c>>,
    preds: &'c [EarlyPredicate],
    keep_values: bool,
}

enum StorageCoercion {
    Done(FilteredColumn),
    Continue { nulls: bool, validity_only: bool },
}

struct FilterColumnState<'a, 'p> {
    dict_state: FilterDictState<'a>,
    init_cap: usize,
    out_active: Vec<u32>,
    kept_dict_ids: Vec<u32>,
    typed_sink: Option<TypedSink>,
    plain_pieces: Vec<Vector>,
    compiled_preds: Option<Vec<goose_function::predicate::CompiledEarlyPredicate<'p>>>,
}

impl<'a, 'p> FilterColumnState<'a, 'p> {
    fn new(window: MorselWindow<'_>, preds: &[EarlyPredicate]) -> Self {
        let init_cap = match window.active {
            Some(a) => a.len(),
            None => {
                let est_sel = preds
                    .iter()
                    .filter_map(|p| match p {
                        EarlyPredicate::Runtime(rf) => Some(rf.estimated_selectivity),
                        _ => None,
                    })
                    .fold(1.0f64, f64::min);
                if est_sel < 0.99 {
                    let est = ((window.rows as f64) * est_sel * 1.15).round() as usize;
                    est.clamp(window.rows.min(4096), window.rows)
                } else {
                    window.rows.min(131_072)
                }
            }
        };
        Self {
            dict_state: FilterDictState::None,
            init_cap,
            out_active: Vec::with_capacity(init_cap),
            kept_dict_ids: Vec::new(),
            typed_sink: None,
            plain_pieces: Vec::new(),
            compiled_preds: None,
        }
    }

    fn flush_kept_dict(&mut self, dt: &DataType, dict_buf: &[u8]) -> exn::Result<(), IoError> {
        if self.kept_dict_ids.is_empty() {
            return Ok(());
        }
        match &self.dict_state {
            FilterDictState::Decoded { values, .. } => {
                self.plain_pieces
                    .push(values.take(&self.kept_dict_ids, dt, dict_buf)?);
            }
            FilterDictState::RawFixed { buf, .. } => {
                let mut sink = TypedSink::with_capacity(dt, self.kept_dict_ids.len()).unwrap();
                sink.push_raw_dict_ids(buf.as_slice(dict_buf), &self.kept_dict_ids);
                self.plain_pieces.push(sink.finish(None, dt));
            }
            FilterDictState::None => {}
        }
        self.kept_dict_ids.clear();
        Ok(())
    }
}

fn try_filter_coerced_storage(
    chunk_slice: &ColumnChunkSlice,
    rg_meta: &RowGroupMetaData,
    col_meta: &ColumnChunkMetaData,
    window: MorselWindow<'_>,
    spec: &FilterColumnSpec<'_>,
    memory: &Option<goose_vector::ContainerMemory>,
) -> exn::Result<StorageCoercion, IoError> {
    let dt = spec.dt;
    let preds = spec.preds;
    let keep_values = spec.keep_values;
    let nulls = preds.iter().any(|p| matches!(p, EarlyPredicate::IsNull));
    let non_nulls = preds.iter().any(|p| matches!(p, EarlyPredicate::IsNotNull));
    if nulls && !preds.iter().all(|p| matches!(p, EarlyPredicate::IsNull)) {
        return Ok(StorageCoercion::Done(Some((vec![], None))));
    }
    let validity_only =
        nulls || non_nulls && preds.iter().all(|p| matches!(p, EarlyPredicate::IsNotNull));
    if non_nulls && !validity_only {
        // All remaining comparison and membership predicates reject NULL.
        let rest = preds
            .iter()
            .filter(|p| !matches!(p, EarlyPredicate::IsNotNull))
            .cloned()
            .collect::<Vec<_>>();
        let rest_compiled = crate::schema::is_direct_fixed_storage(col_meta.column_descr(), dt)
            .then(|| CompiledPreds::compile(dt, &rest))
            .flatten();
        let res = filter_column_morsel_from_chunk(
            chunk_slice.clone(),
            rg_meta,
            col_meta,
            window,
            FilterColumnSpec {
                dt,
                preds: &rest,
                compiled: rest_compiled,
                keep_values,
            },
            memory.clone(),
        )?;
        return Ok(StorageCoercion::Done(res));
    }
    if let DataType::Decimal(p, s) = dt
        && let Some(storage) = decimal::storage(col_meta)
        && let Some(physical) = decimal::predicates(preds, dt, &storage)
    {
        let compiled = CompiledPreds::compile(&storage, &physical);
        let Some((rows, cache)) = filter_column_morsel_from_chunk(
            chunk_slice.clone(),
            rg_meta,
            col_meta,
            window,
            FilterColumnSpec {
                dt: &storage,
                preds: &physical,
                compiled,
                keep_values,
            },
            memory.clone(),
        )?
        else {
            return Ok(StorageCoercion::Done(None));
        };
        let cache = cache
            .map(|c| decimal::widen_cached(c, &rows, &storage, *p, *s))
            .transpose()?;
        return Ok(StorageCoercion::Done(Some((rows, cache))));
    }
    if let Some((storage, physical)) = unsigned_equality_storage(dt, preds) {
        let Some((rows, cache)) = filter_column_morsel_from_chunk(
            chunk_slice.clone(),
            rg_meta,
            col_meta,
            window,
            FilterColumnSpec {
                dt: &storage,
                preds: &physical,
                compiled: CompiledPreds::compile(&storage, &physical),
                keep_values,
            },
            memory.clone(),
        )?
        else {
            return Ok(StorageCoercion::Done(None));
        };
        let cache = cache
            .map(|cached| {
                let vector = cached.narrow_to(&rows, &storage)?;
                Ok::<_, exn::Exn<IoError>>(CachedFilterCol::Values {
                    active_rows: rows.clone(),
                    vec: decode_parquet_integer(vector, dt)?,
                })
            })
            .transpose()?;
        return Ok(StorageCoercion::Done(Some((rows, cache))));
    }
    Ok(StorageCoercion::Continue {
        nulls,
        validity_only,
    })
}

fn materialize_filter_dict<'a>(
    pd: PendingDict<'a>,
    cfg: &FilterDictCfg<'_>,
    scratch: &mut DecoderScratch,
    lazy_active: Option<&[u32]>,
    short_circuit_empty: bool,
) -> exn::Result<Option<FilterDictState<'a>>, IoError> {
    let dict_slice = decompress_raw_page(
        cfg.compression,
        pd.compressed,
        pd.uncompressed_size,
        true,
        0,
        &mut scratch.dict_buf,
    )?;
    let nv = pd.num_values;
    if let Some(comp) = cfg.compiled {
        let buf = validate_raw_fixed_dict(pd.compressed, dict_slice, nv, cfg.compression, cfg.dt)?;
        let lazy = lazy_active.is_some_and(|act| act.len().saturating_mul(2) < nv);
        let pass_count = if lazy {
            None
        } else {
            let pass_cnt =
                eval_compiled_on_raw_dict(comp, dict_slice, nv, &mut scratch.dict_pass_words);
            if pass_cnt == 0 && short_circuit_empty {
                return Ok(None);
            }
            Some(pass_cnt)
        };
        Ok(Some(FilterDictState::RawFixed {
            buf,
            num_values: nv,
            pass_count,
        }))
    } else {
        let (values, d_sel) = non_fixed_dictionary(
            cfg.col_meta,
            cfg.dt,
            cfg.preds,
            pd.compressed,
            dict_slice,
            nv,
            cfg.keep_values,
        )?;
        if d_sel.active_count() == 0 && short_circuit_empty {
            return Ok(None);
        }
        Ok(Some(FilterDictState::Decoded {
            values,
            pass: d_sel,
        }))
    }
}

fn filter_validity_only_page(
    parsed: &ParsedDataPage<'_>,
    page: &DataPageWindow<'_>,
    morsel_start: usize,
    page_active: Option<&[u32]>,
    nulls: bool,
    out_active: &mut Vec<u32>,
) {
    let lo = (page.ov_start - morsel_start) as u32;
    let hi = (page.ov_end - morsel_start) as u32;
    let valid = |row: u32| {
        parsed
            .valid_bm
            .as_ref()
            .is_none_or(|bm| bm.is_set(morsel_start + row as usize - page.page_row_base))
    };
    if let Some(rows) = page_active {
        out_active.extend(rows.iter().copied().filter(|&r| valid(r) != nulls));
    } else if let Some(bm) = &parsed.valid_bm {
        let slice = bm.slice(page.local_start, page.local_end - page.local_start);
        for word in 0..slice.num_words() {
            let mut bits = slice.get_word(word);
            if nulls {
                bits = !bits;
            }
            let remaining = (slice.len() - word * 64).min(64);
            bits &= u64::MAX >> (64 - remaining);
            while bits != 0 {
                out_active.push(lo + (word * 64 + bits.trailing_zeros() as usize) as u32);
                bits &= bits - 1;
            }
        }
    } else if !nulls {
        out_active.extend(lo..hi);
    }
}

struct FilterRleScratch<'s> {
    dict_buf: &'s [u8],
    dict_pass_words: &'s mut Vec<u64>,
    rle_buf: &'s mut Vec<u32>,
}

fn filter_rle_dict_data_page(
    parsed: &ParsedDataPage<'_>,
    page_slice: PageSlice<'_>,
    spec: &FilterColumnSpec<'_>,
    state: &mut FilterColumnState<'_, '_>,
    scratch: &mut FilterRleScratch<'_>,
) -> exn::Result<(), IoError> {
    if parsed.non_null_count == 0 {
        return Ok(());
    }
    if parsed.values_buf.is_empty() {
        return Err(exn::Exn::new(IoError::data_corruption(
            "Empty RLE_DICTIONARY data page",
        )));
    }
    let bit_width = parsed.values_buf[0];
    let rle_data = &parsed.values_buf[1..];
    let dt = spec.dt;
    let keep_values = spec.keep_values;

    match &mut state.dict_state {
        FilterDictState::None => {
            return Err(exn::Exn::new(IoError::data_corruption(
                "Dictionary-encoded Parquet data page missing dictionary page",
            )));
        }
        FilterDictState::RawFixed {
            buf: raw_buf_ref,
            num_values: dict_nv,
            pass_count,
        } => {
            let raw_buf = raw_buf_ref.as_slice(scratch.dict_buf);
            let comp = spec.compiled.as_ref().unwrap();
            let dict_len = *dict_nv;
            let stream = RleStream {
                data: rle_data,
                bit_width,
                non_null_count: parsed.non_null_count,
                dict_len,
            };
            if parsed.valid_bm.is_none()
                && page_slice.active.is_some()
                && pass_count.is_none()
                && state.plain_pieces.is_empty()
            {
                // Lazy sparse path: evaluate predicate ONLY on active rows,
                // writing surviving values directly into `typed_sink` (or discarding).
                if state.typed_sink.is_none() {
                    state.typed_sink =
                        TypedSink::with_capacity_or_discard(dt, state.init_cap, keep_values);
                }
                filter_rle_raw_dict_lazy_active(
                    comp,
                    raw_buf,
                    stream,
                    page_slice,
                    scratch.rle_buf,
                    &mut state.out_active,
                    state.typed_sink.as_mut().unwrap(),
                )?;
            } else {
                let pc = *pass_count.get_or_insert_with(|| {
                    eval_compiled_on_raw_dict(comp, raw_buf, dict_len, scratch.dict_pass_words)
                });
                let words = &*scratch.dict_pass_words;
                filter_rle_dict_page(
                    RleDictPage {
                        valid_bm: parsed.valid_bm.as_ref(),
                        stream,
                        slice: page_slice,
                        pass_count: pc,
                        init_cap: state.init_cap,
                        keep_values,
                    },
                    Some(words),
                    scratch.rle_buf,
                    &mut state.out_active,
                    &mut state.kept_dict_ids,
                    |dict_id| dict_word_is_set(words, dict_len, dict_id),
                )?;
            }
        }
        FilterDictState::Decoded { pass: d_sel, .. } => {
            let count = d_sel.active_count();
            let dict_len = d_sel.len();
            let single = (count == 1)
                .then(|| d_sel.bitmap().and_then(|b| b.iter_set_bits().next()))
                .flatten();
            let selected = |id: u32| {
                single.map_or_else(
                    || d_sel.is_selected(id as usize),
                    |value| value == id as usize,
                )
            };
            let has_dense_words = count > 0
                && count < dict_len
                && page_slice.active.is_none()
                && d_sel.bitmap().is_some();
            if has_dense_words && let Some(bm) = d_sel.bitmap() {
                let nw = bm.num_words();
                scratch.dict_pass_words.clear();
                scratch.dict_pass_words.reserve(nw);
                for w in 0..nw {
                    scratch.dict_pass_words.push(bm.get_word(w));
                }
            }
            filter_rle_dict_page(
                RleDictPage {
                    valid_bm: parsed.valid_bm.as_ref(),
                    stream: RleStream {
                        data: rle_data,
                        bit_width,
                        non_null_count: parsed.non_null_count,
                        dict_len,
                    },
                    slice: page_slice,
                    pass_count: count,
                    init_cap: state.init_cap,
                    keep_values,
                },
                has_dense_words.then_some(scratch.dict_pass_words.as_slice()),
                scratch.rle_buf,
                &mut state.out_active,
                &mut state.kept_dict_ids,
                selected,
            )?;
        }
    }
    if !state.kept_dict_ids.is_empty() {
        if let (Some(sink), FilterDictState::RawFixed { buf, .. }) =
            (&mut state.typed_sink, &state.dict_state)
        {
            sink.push_raw_dict_ids(buf.as_slice(scratch.dict_buf), &state.kept_dict_ids);
            state.kept_dict_ids.clear();
        } else if !state.plain_pieces.is_empty() {
            state.flush_kept_dict(dt, scratch.dict_buf)?;
        }
    }
    Ok(())
}

fn filter_plain_or_rle_data_page<'p>(
    parsed: &ParsedDataPage<'_>,
    page_slice: PageSlice<'_>,
    col_meta: &ColumnChunkMetaData,
    spec: &FilterColumnSpec<'p>,
    state: &mut FilterColumnState<'_, 'p>,
    dict_buf: &[u8],
) -> exn::Result<(), IoError> {
    let dt = spec.dt;
    let preds = spec.preds;
    let keep_values = spec.keep_values;
    let local_start = page_slice.local_start;
    let local_end = page_slice.local_end;

    // Only BYTE_ARRAY pages carry length-prefixed values. Fixed-width UUID and
    // binary pages hold bare values and decode through `decode_plain_values`.
    if parsed.encoding == Encoding::PLAIN
        && !keep_values
        && page_slice.active.is_none()
        && parsed.valid_bm.is_none()
        && col_meta.column_type() == PhysicalType::BYTE_ARRAY
        && let Some(pass) = dictionary_bytes::eval_plain_bytes(
            dt,
            preds,
            parsed.values_buf,
            parsed.page_rows,
            None,
        )?
    {
        state.out_active.extend(
            pass.iter_selected()
                .skip_while(|&i| i < local_start)
                .take_while(|&i| i < local_end)
                .map(|i| (page_slice.page_row_base + i - page_slice.morsel_start) as u32),
        );
        return Ok(());
    }
    if parsed.encoding == Encoding::PLAIN
        && state.plain_pieces.is_empty()
        && spec.compiled.as_ref().is_some_and(|pred| {
            parsed.valid_bm.is_none()
                || (page_slice.active.is_none()
                    && matches!(
                        pred,
                        CompiledPreds::I32(CompiledI32::SingleRfBitset { .. })
                            | CompiledPreds::I64(CompiledI64::SingleRfBitset { .. })
                    ))
        })
    {
        let predicate = spec.compiled.as_ref().unwrap();
        check_plain_fixed_len(parsed.values_buf, parsed.non_null_count, dt)?;

        if keep_values && !state.kept_dict_ids.is_empty() {
            if state.typed_sink.is_none() {
                state.typed_sink =
                    TypedSink::with_capacity(dt, state.kept_dict_ids.len().max(state.init_cap));
            }
            if let FilterDictState::RawFixed { buf, .. } = &state.dict_state {
                state
                    .typed_sink
                    .as_mut()
                    .unwrap()
                    .push_raw_dict_ids(buf.as_slice(dict_buf), &state.kept_dict_ids);
            }
            state.kept_dict_ids.clear();
        }

        if state.typed_sink.is_none() {
            state.typed_sink = TypedSink::with_capacity_or_discard(dt, state.init_cap, keep_values);
        }
        // PLAIN omits NULLs. Exact membership rejects them, so the
        // dense loop can process the packed range without expanding it.
        let before = state.out_active.len();
        let valid = parsed
            .valid_bm
            .as_ref()
            .map(|bm| bm.slice(local_start, local_end - local_start));
        let (start, end) = if let (Some(bm), Some(slice)) = (&parsed.valid_bm, &valid) {
            let start = bm.slice(0, local_start).count_ones();
            (start, start + slice.count_ones())
        } else {
            (local_start, local_end)
        };
        filter_plain_page_in_place(
            predicate,
            parsed.values_buf,
            PageSlice {
                local_start: start,
                local_end: end,
                ..page_slice
            },
            &mut state.out_active,
            state.typed_sink.as_mut().unwrap(),
        );
        if let Some(valid) = valid {
            restore_packed_positions(
                &mut state.out_active[before..],
                &valid,
                page_slice.base_morsel_row(),
            );
        }
        return Ok(());
    }

    if keep_values {
        flush_typed_sink(&mut state.typed_sink, &mut state.plain_pieces, dt);
        state.flush_kept_dict(dt, dict_buf)?;
    }

    let full_page_vec = decode_plain_or_rle_page(parsed, dt, col_meta)?;
    let slice_len = local_end - local_start;
    let ov_vec = full_page_vec.slice(local_start, slice_len);

    let init_sel = page_slice.active.map(|rows| {
        let lo_m = page_slice.base_morsel_row();
        let mut mb = MutableBitmap::new_all_unset(slice_len);
        for &m_row in rows {
            mb.set((m_row - lo_m) as usize);
        }
        SelectivityVector::from_bitmap(mb.freeze())
    });

    let compiled = state
        .compiled_preds
        .get_or_insert_with(|| compile_early_predicates(preds, dt));
    let passed_sel = eval_compiled_early_predicates(compiled, &ov_vec, init_sel.as_ref())?;
    if passed_sel.active_count() > 0 {
        let local_indices = passed_sel.to_indices();
        let base_m = page_slice.base_morsel_row();
        for &li in &local_indices {
            state.out_active.push(base_m + li);
        }
        if keep_values {
            state.plain_pieces.push(ov_vec.take(&local_indices));
        }
    }
    Ok(())
}

fn finalize_filtered_cache(
    state: FilterColumnState<'_, '_>,
    dt: &DataType,
    validity_only: bool,
    nulls: bool,
    keep_values: bool,
    dict_buf: &[u8],
) -> exn::Result<FilteredColumn, IoError> {
    if !keep_values || state.out_active.is_empty() {
        return Ok(Some((state.out_active, None)));
    }
    if validity_only {
        let cache = nulls.then(|| CachedFilterCol::Values {
            active_rows: state.out_active.clone(),
            vec: Vector::new_null(dt.clone(), state.out_active.len()),
        });
        return Ok(Some((state.out_active, cache)));
    }
    let cached = if let Some(sink) = state.typed_sink {
        Some(CachedFilterCol::Values {
            active_rows: state.out_active.clone(),
            vec: sink.finish(None, dt),
        })
    } else if state.plain_pieces.is_empty() {
        match state.dict_state {
            FilterDictState::RawFixed { buf, .. } => {
                let raw_slice = buf.as_slice(dict_buf);
                let elem_sz = fixed_elem_size(dt);
                // If dictionary is compact, copy small dict bytes and defer materialization;
                // if dictionary is large (> surviving payload), materialize only surviving
                // values directly so we never clone a 1 MiB dictionary.
                if raw_slice.len() <= state.kept_dict_ids.len().saturating_mul(elem_sz) {
                    Some(CachedFilterCol::RawFixedDict {
                        active_rows: state.out_active.clone(),
                        raw_buf: Bytes::copy_from_slice(raw_slice),
                        dict_ids: state.kept_dict_ids,
                    })
                } else {
                    let mut sink = TypedSink::with_capacity(dt, state.kept_dict_ids.len()).unwrap();
                    sink.push_raw_dict_ids(raw_slice, &state.kept_dict_ids);
                    Some(CachedFilterCol::Values {
                        active_rows: state.out_active.clone(),
                        vec: sink.finish(None, dt),
                    })
                }
            }
            FilterDictState::Decoded {
                values: DictionaryValues::Vector(dict_vec),
                ..
            } => Some(CachedFilterCol::Dict {
                active_rows: state.out_active.clone(),
                dict_vec,
                dict_ids: state.kept_dict_ids,
            }),
            FilterDictState::Decoded { values, .. } => Some(CachedFilterCol::Values {
                active_rows: state.out_active.clone(),
                vec: values.take(&state.kept_dict_ids, dt, dict_buf)?,
            }),
            FilterDictState::None => None,
        }
    } else {
        Some(CachedFilterCol::Values {
            active_rows: state.out_active.clone(),
            vec: concat_pieces(state.plain_pieces, dt)?,
        })
    };
    Ok(Some((state.out_active, cached)))
}

fn filter_column_morsel_from_chunk(
    chunk_slice: ColumnChunkSlice,
    rg_meta: &RowGroupMetaData,
    col_meta: &ColumnChunkMetaData,
    window: MorselWindow<'_>,
    spec: FilterColumnSpec<'_>,
    memory: Option<goose_vector::ContainerMemory>,
) -> exn::Result<FilteredColumn, IoError> {
    let (nulls, validity_only) = match try_filter_coerced_storage(
        &chunk_slice,
        rg_meta,
        col_meta,
        window,
        &spec,
        &memory,
    )? {
        StorageCoercion::Done(result) => return Ok(result),
        StorageCoercion::Continue {
            nulls,
            validity_only,
        } => (nulls, validity_only),
    };
    let max_def = col_meta.column_descr().max_def_level();
    let morsel_start = window.start;
    let morsel_end = morsel_start + window.rows;
    let active_in = window.active;

    let all_dict_only = is_all_dictionary_encoded(col_meta);
    let dict_mode = if validity_only {
        DictMode::Skip
    } else if active_in.is_none() && all_dict_only {
        DictMode::Eager
    } else {
        DictMode::Defer
    };
    let Some(mut cursor) = ChunkPageCursor::new(
        &chunk_slice,
        rg_meta,
        col_meta,
        morsel_start,
        morsel_start..morsel_end,
        active_in,
        dict_mode,
    )?
    else {
        return Ok(None);
    };
    let compression = cursor.compression();
    let mut scratch_guard = ScratchGuard::acquire(memory);
    let scratch = &mut scratch_guard.0;
    let mut state = FilterColumnState::new(window, spec.preds);
    let dict_cfg = FilterDictCfg {
        compression,
        col_meta,
        dt: spec.dt,
        compiled: spec.compiled.as_ref(),
        preds: spec.preds,
        keep_values: spec.keep_values,
    };

    loop {
        let page = match cursor.next_step()? {
            PageStep::Done => break,
            PageStep::Fallback => return Ok(None),
            PageStep::EagerDict(pd) => {
                let Some(dict) = materialize_filter_dict(pd, &dict_cfg, scratch, None, true)?
                else {
                    return Ok(Some((Vec::new(), None)));
                };
                state.dict_state = dict;
                continue;
            }
            PageStep::Data(page) => page,
        };
        let page_active = page.non_dense_active(morsel_start);
        let page_slice = page.page_slice(morsel_start, page_active);

        if matches!(
            page.page_enc,
            Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY
        ) && let Some(pd) = cursor.take_pending_dict()
        {
            let Some(dict) =
                materialize_filter_dict(pd, &dict_cfg, scratch, active_in, all_dict_only)?
            else {
                return Ok(Some((Vec::new(), None)));
            };
            state.dict_state = dict;
        }

        let (_, Some(parsed)) =
            page.decompress_and_parse(compression, max_def, &mut scratch.page_buf)?
        else {
            return Ok(None);
        };
        if validity_only {
            filter_validity_only_page(
                &parsed,
                &page,
                morsel_start,
                page_active,
                nulls,
                &mut state.out_active,
            );
            continue;
        }
        let parsed = packed::unpack(parsed, col_meta, &mut scratch.plain_buf)?;
        match parsed.encoding {
            Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY => {
                let mut rle_scratch = FilterRleScratch {
                    dict_buf: &scratch.dict_buf,
                    dict_pass_words: &mut scratch.dict_pass_words,
                    rle_buf: &mut scratch.rle_buf,
                };
                filter_rle_dict_data_page(
                    &parsed,
                    page_slice,
                    &spec,
                    &mut state,
                    &mut rle_scratch,
                )?;
            }
            Encoding::PLAIN | Encoding::RLE
                if parsed.encoding == Encoding::PLAIN || *spec.dt == DataType::Boolean =>
            {
                filter_plain_or_rle_data_page(
                    &parsed,
                    page_slice,
                    col_meta,
                    &spec,
                    &mut state,
                    &scratch.dict_buf,
                )?;
            }
            _ => return Ok(None),
        }
    }

    let expected_end = if cursor.has_indexed_rows() {
        active_in
            .and_then(|rows| rows.last())
            .map_or(morsel_end, |&row| morsel_start + row as usize + 1)
    } else {
        morsel_end
    };
    if cursor.page_row_base() < expected_end {
        return Err(exn::Exn::new(IoError::data_corruption(
            "Parquet column ended before the requested morsel",
        )));
    }
    finalize_filtered_cache(
        state,
        spec.dt,
        validity_only,
        nulls,
        spec.keep_values,
        &scratch.dict_buf,
    )
}
