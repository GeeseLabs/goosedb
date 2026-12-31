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

//! Vectorized `.goose` column encoder dispatching `goose_vector::Vector` over
//! `goose_format::paged`.

use std::collections::HashMap;
use std::collections::HashSet;
use std::io::Seek;
use std::io::Write;

use bytes::Bytes;
use exn::Result;
use goose_format::catalog::EncoderProfile;
use goose_format::encoding::CodecChoice;
use goose_format::encoding::DEFAULT_ZSTD_LEVEL;
use goose_format::encoding::EncodingChoice;
use goose_format::paged::FL_BLOCK;
use goose_format::paged::MAX_DICT_CARD;
use goose_format::paged::PageCodec;
use goose_format::paged::PageEncoding;
use goose_format::paged::PageMinMax;
use goose_format::paged::PagePayload;
use goose_format::paged::PageSink;
use goose_format::paged::PagedColumnMeta;
use goose_format::paged::codec_choice_to_page_codec;
use goose_format::paged::compress_page;
use goose_format::paged::encode_byte_stream_split_body;
use goose_format::paged::encode_dict_codes_body;
use goose_format::paged::sample_page_ranges;
use goose_format::paged::write_block_span;
use goose_format::paged::zstd_level;
use goose_format::schema::TableHll;
use goose_format::schema::micros_to_nanos;
use goose_format::schema::micros_to_nanos_i128;
use goose_format::skip_index::build_stripe_bloom;
use goose_format::stripe::DistinctCount;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::hash::hash_bytes;
use goose_vector::AlignedBuffer;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::StringView;
use goose_vector::Vector;

use crate::IoError;
use crate::goose_db::codec::bitpack::encode_i64_delta_body;
use crate::goose_db::codec::bitpack::encode_i64_for_body;
use crate::goose_db::codec::bitpack::encode_i64_rle_body;
use crate::goose_db::codec::bitpack::encode_null_header;
use crate::goose_db::codec::bitpack::encode_pfor_body;
use crate::goose_db::codec::encode_bytes::write_bytes_column;
use crate::goose_db::codec::encode_scalar::WideI128Kind;
use crate::goose_db::codec::encode_scalar::write_bool_column;
use crate::goose_db::codec::encode_scalar::write_f32_column;
use crate::goose_db::codec::encode_scalar::write_f64_column;
use crate::goose_db::codec::encode_scalar::write_null_column;
use crate::goose_db::codec::encode_scalar::write_u64_column;
use crate::goose_db::codec::encode_scalar::write_variant_column;
use crate::goose_db::codec::encode_scalar::write_wide_i128_column;
use crate::goose_db::codec::error::FormatResultExt as _;
use crate::goose_db::codec::int_like::IntLikeKind;
use crate::goose_db::codec::schema::fixed_bytes;
use crate::goose_db::codec::skip_index::build_flat_bloom;
use crate::goose_db::codec::skip_index::build_page_dict_masks;

fn scalar_payload(value: &ScalarValue) -> usize {
    match value {
        ScalarValue::Utf8(s) if s.len() > StringView::INLINE_MAX => s.len(),
        ScalarValue::Binary(b) if b.len() > StringView::INLINE_MAX => b.len(),
        ScalarValue::Variant(v) => v.as_bytes().len(),
        _ => 0,
    }
}

pub(crate) fn lane_payload(vector: &Vector, row: usize) -> usize {
    match vector.decoded_row(row) {
        None => 0,
        Some(goose_vector::DecodedRow::Constant(v)) => scalar_payload(v),
        Some(goose_vector::DecodedRow::Flat(FlatVector::Utf8 { views, .. }, i)) => {
            if views[i].is_inline() {
                0
            } else {
                views[i].len as usize
            }
        }
        Some(goose_vector::DecodedRow::Flat(FlatVector::Binary { views, .. }, i)) => {
            let view = views[i].0;
            if view.is_inline() {
                0
            } else {
                view.len as usize
            }
        }
        Some(goose_vector::DecodedRow::Flat(FlatVector::Variant { slices, .. }, i)) => {
            slices[i].len as usize
        }
        Some(goose_vector::DecodedRow::Flat(_, _)) => 0,
    }
}

pub struct PagedColumnWriteResult {
    pub meta: PagedColumnMeta,
    pub page_index_bytes: Vec<u8>,
    pub uncompressed_len: u64,
    pub logical_bytes: u64,
    pub null_count: u64,
    pub distinct_count: Option<DistinctCount>,
    pub min: Option<ScalarValue>,
    pub max: Option<ScalarValue>,
    pub hll: Option<TableHll>,
    /// Optional page-level dictionary inverted bitmap, written immediately after `page_index`.
    pub page_dict_masks: Option<Bytes>,
    /// Optional stripe Bloom filter, written in the stripe's trailing filter region.
    pub bloom_filter: Option<Bytes>,
}

#[derive(Clone, Copy)]
pub struct WriteColOpts {
    pub logical_bytes: u64,
    pub encoding_choice: EncodingChoice,
    pub codec_choice: CodecChoice,
    pub profile: EncoderProfile,
    pub page_rows: usize,
}

/// Writes a single column of a stripe using the `.goose` paged format (configurable `page_rows`,
/// default `4,096`, with extensible `PGI1` per-page zone maps, Pareto-3page adaptive encoding,
/// byte-capped `SubBlocks` for large binary/string pages, and optional Dict/FSST/PFOR/ALP).
pub fn write_paged_column(
    out: &mut (impl Seek + Write),
    field: &Field,
    vector: &Vector,
    encoding_choice: EncodingChoice,
    codec_choice: CodecChoice,
    profile: EncoderProfile,
    page_rows: usize,
) -> Result<PagedColumnWriteResult, IoError> {
    let page_rows = page_rows.max(1);
    let num_rows = vector.len();
    let flat = vector.to_flat();
    let nulls = flat.nulls().cloned();

    // Validate non-nullable constraint upfront.
    if !field.nullable
        && let Some(bm) = &nulls
        && bm.count_ones() < num_rows
    {
        exn::bail!(IoError::type_mismatch(format!(
            "Null in Goose column '{}'",
            field.name
        )));
    }

    let logical_bytes = compute_logical_bytes(field, vector, &nulls);
    let opts = WriteColOpts {
        logical_bytes,
        encoding_choice,
        codec_choice,
        profile,
        page_rows,
    };

    if field.data_type == DataType::Null {
        return write_null_column(out, vector.len(), opts);
    }
    fn write_widened_i64<T: Copy + Default + Send + Sync + 'static + Into<i64>>(
        out: &mut (impl Seek + Write),
        kind: IntLikeKind,
        values: &AlignedBuffer<T>,
        nulls: Option<&Bitmap>,
        opts: WriteColOpts,
    ) -> Result<PagedColumnWriteResult, IoError> {
        let vals: Vec<i64> = values.as_slice().iter().map(|&v| v.into()).collect();
        write_int_like_column(out, kind, &vals, nulls, opts)
    }

    // Dispatch by flat storage family.
    let mut res = match &flat {
        FlatVector::Int8 { values, .. } => {
            write_widened_i64(out, IntLikeKind::Int8, values, nulls.as_ref(), opts)
        }
        FlatVector::Int16 { values, .. } => {
            write_widened_i64(out, IntLikeKind::Int16, values, nulls.as_ref(), opts)
        }
        FlatVector::Int32 { values, .. } => {
            write_widened_i64(out, IntLikeKind::Int32, values, nulls.as_ref(), opts)
        }
        FlatVector::Date32 { values, .. } => {
            write_widened_i64(out, IntLikeKind::Date32, values, nulls.as_ref(), opts)
        }
        FlatVector::Int64 { values, .. } => write_int_like_column(
            out,
            IntLikeKind::Int64,
            values.as_slice(),
            nulls.as_ref(),
            opts,
        ),
        FlatVector::TimestampMicros { values, .. } => {
            let slice = values.as_slice();
            let fits_i64 = slice.iter().enumerate().all(|(i, &v)| {
                nulls.as_ref().is_some_and(|b| !b.is_set(i)) || micros_to_nanos(v).is_ok()
            });
            if fits_i64 {
                let mut nanos = Vec::with_capacity(slice.len());
                if let Some(bm) = nulls.as_ref() {
                    for (i, &v) in slice.iter().enumerate() {
                        if bm.is_set(i) {
                            nanos.push(micros_to_nanos(v).into_io()?);
                        } else {
                            nanos.push(0);
                        }
                    }
                } else {
                    for &v in slice {
                        nanos.push(micros_to_nanos(v).into_io()?);
                    }
                }
                write_int_like_column(
                    out,
                    IntLikeKind::TimestampMicros,
                    &nanos,
                    nulls.as_ref(),
                    opts,
                )
            } else {
                let nanos_i128: Vec<i128> = slice
                    .iter()
                    .enumerate()
                    .map(|(i, &v)| {
                        if nulls.as_ref().is_none_or(|b| b.is_set(i)) {
                            micros_to_nanos_i128(v)
                        } else {
                            0
                        }
                    })
                    .collect();
                write_wide_i128_column(
                    out,
                    &nanos_i128,
                    WideI128Kind::TimestampNanos,
                    nulls.as_ref(),
                    opts,
                )
            }
        }
        FlatVector::UInt8 { values, .. } => {
            write_widened_i64(out, IntLikeKind::UInt8, values, nulls.as_ref(), opts)
        }
        FlatVector::UInt16 { values, .. } => {
            write_widened_i64(out, IntLikeKind::UInt16, values, nulls.as_ref(), opts)
        }
        FlatVector::UInt32 { values, .. } => {
            write_widened_i64(out, IntLikeKind::UInt32, values, nulls.as_ref(), opts)
        }
        FlatVector::Decimal128 {
            values,
            precision,
            scale,
            ..
        } => {
            // The chunk's values decide its physical type, whatever the declared precision:
            // a `DECIMAL(38, s)` chunk whose non-null values fit in `i64` takes the integer
            // encodings, and readers widen it back to `i128`.
            let slice = values.as_slice();
            let fits_i64 = slice.iter().enumerate().all(|(i, &v)| {
                nulls.as_ref().is_some_and(|b| !b.is_set(i)) || i64::try_from(v).is_ok()
            });
            if fits_i64 {
                let vals: Vec<i64> = slice.iter().map(|&v| v as i64).collect();
                write_int_like_column(
                    out,
                    IntLikeKind::NarrowDecimal(*precision, *scale),
                    &vals,
                    nulls.as_ref(),
                    opts,
                )
            } else {
                write_wide_i128_column(
                    out,
                    slice,
                    WideI128Kind::Decimal {
                        precision: *precision,
                        scale: *scale,
                    },
                    nulls.as_ref(),
                    opts,
                )
            }
        }
        FlatVector::UInt64 { values, .. } => {
            write_u64_column(out, values.as_slice(), nulls.as_ref(), opts)
        }
        FlatVector::Float32 { values, .. } => {
            write_f32_column(out, values.as_slice(), nulls.as_ref(), opts)
        }
        FlatVector::Float64 { values, .. } => {
            write_f64_column(out, values.as_slice(), nulls.as_ref(), opts)
        }
        FlatVector::Boolean { values, .. } => {
            write_bool_column(out, values, values.len(), nulls.as_ref(), opts)
        }
        FlatVector::Utf8 { views, buffers, .. } => write_bytes_column(
            out,
            views.len(),
            |i| views.as_slice()[i].as_bytes(buffers),
            true,
            nulls.as_ref(),
            opts,
        ),
        FlatVector::Binary { views, buffers, .. } => write_bytes_column(
            out,
            views.len(),
            |i| views.as_slice()[i].0.as_bytes(buffers),
            false,
            nulls.as_ref(),
            opts,
        ),
        FlatVector::Variant { slices, arena, .. } => write_variant_column(
            out,
            vector,
            slices.as_slice(),
            arena.as_slice(),
            nulls.as_ref(),
            opts,
        ),
    }?;
    if res.meta.dict.is_none() {
        res.bloom_filter = build_flat_bloom(&field.data_type, &flat, nulls.as_ref());
    }
    Ok(res)
}

fn compute_logical_bytes(field: &Field, vector: &Vector, nulls: &Option<Bitmap>) -> u64 {
    let n = vector.len();
    let mut bytes = fixed_bytes(&field.data_type, n);
    let has_nulls = nulls.as_ref().is_some_and(|bm| bm.count_ones() < n);
    if has_nulls {
        bytes += n.div_ceil(8);
    }
    if matches!(
        field.data_type,
        DataType::Utf8 | DataType::Binary | DataType::Variant
    ) {
        for i in 0..n {
            if !vector.is_null(i) {
                bytes += lane_payload(vector, i);
            }
        }
    }
    bytes as u64
}

pub(crate) fn page_ord_bounds<T: Copy + Ord>(
    slice: &[T],
    nulls: Option<&Bitmap>,
    page_start: usize,
    stripe_min: &mut Option<T>,
    stripe_max: &mut Option<T>,
) -> Option<(T, T)> {
    let mut bounds: Option<(T, T)> = None;
    for (i, &v) in slice.iter().enumerate() {
        if nulls.is_none_or(|b| b.is_set(page_start + i)) {
            bounds = Some(match bounds {
                None => (v, v),
                Some((lo, hi)) => (lo.min(v), hi.max(v)),
            });
        }
    }
    if let Some((pmin, pmax)) = bounds {
        *stripe_min = Some(stripe_min.map_or(pmin, |m| m.min(pmin)));
        *stripe_max = Some(stripe_max.map_or(pmax, |m| m.max(pmax)));
    }
    bounds
}

pub(crate) fn exact_distinct_from_bounds<T: PartialEq>(
    non_null: u64,
    stripe_min: Option<T>,
    stripe_max: Option<T>,
) -> Option<DistinctCount> {
    if non_null == 0 {
        Some(DistinctCount::Exact(0))
    } else if stripe_min.is_some() && stripe_min == stripe_max {
        Some(DistinctCount::Exact(1))
    } else {
        None
    }
}

pub(crate) fn build_hll_for_slice<T: Copy>(
    vals: &[T],
    nulls: Option<&Bitmap>,
    non_null: u64,
    hash_val: impl Fn(T) -> u64,
) -> Option<TableHll> {
    if non_null == 0 {
        return None;
    }
    let mut h = TableHll::new();
    if let Some(bm) = nulls {
        for (i, &v) in vals.iter().enumerate() {
            if bm.is_set(i) {
                h.add_u64(hash_val(v));
            }
        }
    } else {
        for &v in vals {
            h.add_u64(hash_val(v));
        }
    }
    Some(h)
}

fn write_int_like_column(
    out: &mut (impl Seek + Write),
    kind: IntLikeKind,
    vals: &[i64],
    nulls: Option<&Bitmap>,
    opts: WriteColOpts,
) -> Result<PagedColumnWriteResult, IoError> {
    let WriteColOpts {
        logical_bytes,
        encoding_choice,
        codec_choice,
        profile,
        page_rows,
    } = opts;
    let num_rows = vals.len();
    // Patched frame-of-reference is a candidate once a page holds a full 1,024-value transposed
    // block; smaller chunks use sequential FOR/Delta/RLE/Dict pages.
    let pfor_allowed = num_rows.min(page_rows) >= FL_BLOCK;
    let sample_ranges = sample_page_ranges(num_rows, page_rows);
    let explicit_codec = match codec_choice {
        CodecChoice::Explicit(_) => Some(codec_choice_to_page_codec(codec_choice, PageCodec::None)),
        CodecChoice::Auto => None,
    };

    // Quick low-cardinality pre-check before building a full stripe dictionary.
    let mut dict_vals: Option<Vec<i64>> = None;
    let mut dict_codes: Option<Vec<u32>> = None;
    let try_dict = matches!(
        encoding_choice,
        EncodingChoice::Auto | EncodingChoice::Dictionary
    ) && num_rows >= 32;
    if try_dict {
        let low_card = if encoding_choice == EncodingChoice::Dictionary {
            true
        } else {
            let mut seen = HashSet::with_capacity(512);
            let mut ok = true;
            let mut sample_n = 0usize;
            for &(st, ln) in &sample_ranges {
                for (i, &val) in vals.iter().enumerate().skip(st).take(ln) {
                    if nulls.is_none_or(|b| b.is_set(i)) {
                        sample_n += 1;
                        seen.insert(val);
                        if seen.len() > MAX_DICT_CARD
                            || (sample_n >= 256 && seen.len() * 2 > sample_n)
                        {
                            ok = false;
                            break;
                        }
                    }
                }
                if !ok {
                    break;
                }
            }
            ok && !seen.is_empty() && seen.len() * 4 <= num_rows.max(1)
        };
        if low_card {
            let mut map: HashMap<i64, u32> = HashMap::with_capacity(256);
            let mut dv: Vec<i64> = Vec::with_capacity(256);
            let mut codes = Vec::with_capacity(num_rows);
            let mut fits = true;
            for (i, &v) in vals.iter().enumerate() {
                if nulls.is_none_or(|b| b.is_set(i)) {
                    let c = if let Some(&existing) = map.get(&v) {
                        existing
                    } else {
                        if dv.len() >= MAX_DICT_CARD {
                            fits = false;
                            break;
                        }
                        let id = dv.len() as u32;
                        dv.push(v);
                        map.insert(v, id);
                        id
                    };
                    codes.push(c);
                } else {
                    codes.push(0);
                }
            }
            if fits && !dv.is_empty() {
                dict_vals = Some(dv);
                dict_codes = Some(codes);
            }
        }
    }

    // Choose stripe encoding via Pareto-3page sampling.
    let (chosen_enc, chosen_codec) = match encoding_choice {
        EncodingChoice::Plain => (
            PageEncoding::Plain,
            explicit_codec.unwrap_or(PageCodec::None),
        ),
        EncodingChoice::ForBitPack => (
            PageEncoding::ForBitPack,
            explicit_codec.unwrap_or(PageCodec::None),
        ),
        EncodingChoice::DeltaBitPack => (
            PageEncoding::DeltaBitPack,
            explicit_codec.unwrap_or(PageCodec::None),
        ),
        EncodingChoice::Rle => (PageEncoding::Rle, explicit_codec.unwrap_or(PageCodec::None)),
        EncodingChoice::ByteStreamSplit => (
            PageEncoding::ByteStreamSplit,
            explicit_codec.unwrap_or(PageCodec::Lz4),
        ),
        EncodingChoice::Dictionary if dict_codes.is_some() => (
            PageEncoding::DictBitPack,
            explicit_codec.unwrap_or(PageCodec::None),
        ),
        _ => {
            let mut candidates: Vec<(PageEncoding, PageCodec)> = vec![
                (
                    PageEncoding::ForBitPack,
                    explicit_codec.unwrap_or(PageCodec::None),
                ),
                (
                    PageEncoding::PforFastLanes1024,
                    explicit_codec.unwrap_or(PageCodec::None),
                ),
                (
                    PageEncoding::DeltaBitPack,
                    explicit_codec.unwrap_or(PageCodec::None),
                ),
                (PageEncoding::Rle, explicit_codec.unwrap_or(PageCodec::None)),
            ];
            if !pfor_allowed {
                candidates.retain(|&(enc, _)| enc != PageEncoding::PforFastLanes1024);
            }
            if dict_codes.is_some() {
                candidates.push((
                    PageEncoding::DictBitPack,
                    explicit_codec.unwrap_or(PageCodec::None),
                ));
            }
            let mut best = (
                PageEncoding::ForBitPack,
                explicit_codec.unwrap_or(PageCodec::None),
            );
            let mut best_score = u64::MAX;
            let dict_overhead = dict_vals.as_ref().map_or(0u64, |dv| {
                (dv.len() * 8) as u64 * sample_ranges.len() as u64
                    / num_rows.div_ceil(page_rows).max(1) as u64
            });
            let mut buf = Vec::with_capacity(16 * 1024);
            for &(enc, codec) in &candidates {
                let mut total = if enc == PageEncoding::DictBitPack {
                    dict_overhead
                } else {
                    0
                };
                for &(st, ln) in &sample_ranges {
                    buf.clear();
                    encode_null_header(ln, nulls, st, &mut buf);
                    match enc {
                        PageEncoding::ForBitPack => {
                            encode_i64_for_body(&vals[st..st + ln], nulls, st, &mut buf)
                        }
                        PageEncoding::PforFastLanes1024 => {
                            encode_pfor_body(&vals[st..st + ln], nulls, st, &mut buf)
                        }
                        PageEncoding::DeltaBitPack => {
                            encode_i64_delta_body(&vals[st..st + ln], nulls, st, &mut buf)
                        }
                        PageEncoding::Rle => {
                            encode_i64_rle_body(&vals[st..st + ln], nulls, st, &mut buf)
                        }
                        PageEncoding::DictBitPack => encode_dict_codes_body(
                            &dict_codes.as_ref().unwrap()[st..st + ln],
                            &mut buf,
                        ),
                        _ => {}
                    }
                    let sz = if codec == PageCodec::None {
                        buf.len()
                    } else {
                        compress_page(&buf, codec, DEFAULT_ZSTD_LEVEL, None)
                            .into_io()?
                            .len()
                    };
                    total += sz as u64;
                }
                // Slight tie-break preferences for the frame-of-reference encodings, strongest
                // for PFOR: its 1,024-lane decode vectorizes and outliers only cost patches.
                let score = if enc == PageEncoding::PforFastLanes1024 {
                    total.saturating_mul(97) / 100
                } else if enc == PageEncoding::ForBitPack {
                    total.saturating_mul(98) / 100
                } else if enc == PageEncoding::Rle && profile == EncoderProfile::FastQuery {
                    total.saturating_mul(103) / 100
                } else {
                    total
                };
                if score < best_score {
                    best_score = score;
                    best = (enc, codec);
                }
            }
            best
        }
    };

    if chosen_enc != PageEncoding::DictBitPack {
        dict_vals = None;
        dict_codes = None;
    }

    let mut sink = PageSink::new(out, num_rows, page_rows, zstd_level(codec_choice)).into_io()?;
    let mut stripe_min: Option<i64> = None;
    let mut stripe_max: Option<i64> = None;
    let mut raw = Vec::with_capacity(32 * 1024);

    for page_start in (0..num_rows).step_by(page_rows) {
        let len = (num_rows - page_start).min(page_rows);
        let slice = &vals[page_start..page_start + len];
        let bounds = page_ord_bounds(slice, nulls, page_start, &mut stripe_min, &mut stripe_max);
        let min_max = match bounds {
            Some((pmin, pmax)) => match kind {
                IntLikeKind::NarrowDecimal(..) => {
                    PageMinMax::I128(i128::from(pmin), i128::from(pmax))
                }
                _ => PageMinMax::I64(pmin, pmax),
            },
            None => PageMinMax::None,
        };

        raw.clear();
        let pnulls = encode_null_header(len, nulls, page_start, &mut raw);
        let all_null = pnulls as usize == len;
        let (page_enc, page_codec) = if all_null {
            (PageEncoding::Constant, PageCodec::None)
        } else if let Some((pmin, pmax)) = bounds
            && pmin == pmax
        {
            raw.extend_from_slice(&pmin.to_le_bytes());
            (PageEncoding::Constant, PageCodec::None)
        } else {
            match chosen_enc {
                PageEncoding::Plain => {
                    for &v in slice {
                        raw.extend_from_slice(&v.to_le_bytes());
                    }
                }
                PageEncoding::ForBitPack => encode_i64_for_body(slice, nulls, page_start, &mut raw),
                PageEncoding::PforFastLanes1024 => {
                    encode_pfor_body(slice, nulls, page_start, &mut raw)
                }
                PageEncoding::DeltaBitPack => {
                    encode_i64_delta_body(slice, nulls, page_start, &mut raw)
                }
                PageEncoding::Rle => encode_i64_rle_body(slice, nulls, page_start, &mut raw),
                PageEncoding::ByteStreamSplit => {
                    encode_byte_stream_split_body(slice.iter().map(|v| v.to_le_bytes()), &mut raw)
                }
                PageEncoding::DictBitPack => encode_dict_codes_body(
                    &dict_codes.as_ref().unwrap()[page_start..page_start + len],
                    &mut raw,
                ),
                _ => encode_i64_for_body(slice, nulls, page_start, &mut raw),
            }
            (chosen_enc, chosen_codec)
        };

        sink.push(
            out,
            PagePayload {
                raw: &raw,
                encoding: page_enc,
                num_rows: len,
                null_count: pnulls,
                min_max,
            },
            page_codec,
        )
        .into_io()?;
    }

    let non_null = num_rows as u64 - sink.total_nulls;
    let distinct_count = dict_vals
        .as_ref()
        .map(|dv| DistinctCount::Exact(dv.len() as u64))
        .or_else(|| exact_distinct_from_bounds(non_null, stripe_min, stripe_max));
    let hll = if let Some(dv) = dict_vals.as_ref().filter(|_| non_null > 0) {
        build_hll_for_slice(dv, None, non_null, |v| v as u64)
    } else {
        build_hll_for_slice(vals, nulls, non_null, |v| v as u64)
    };
    let page_dict_masks = dict_vals
        .as_ref()
        .zip(dict_codes.as_ref())
        .and_then(|(dv, codes)| build_page_dict_masks(codes, nulls, page_rows, dv.len()));
    let bloom_filter = dict_vals.as_ref().and_then(|values| match kind {
        IntLikeKind::Int32 | IntLikeKind::Int64 | IntLikeKind::Date32 => build_stripe_bloom(
            non_null,
            values.iter().map(|v| hash_bytes(&v.to_le_bytes())),
        ),
        IntLikeKind::NarrowDecimal(..) => build_stripe_bloom(
            non_null,
            values
                .iter()
                .map(|&v| hash_bytes(&i128::from(v).to_le_bytes())),
        ),
        _ => None,
    });
    let dict_span = if let Some(dv) = dict_vals {
        let mut dict_bytes = Vec::with_capacity(4 + dv.len() * 8);
        dict_bytes.extend_from_slice(&(dv.len() as u32).to_le_bytes());
        for v in dv {
            dict_bytes.extend_from_slice(&v.to_le_bytes());
        }
        Some(write_block_span(out, &dict_bytes).into_io()?)
    } else {
        None
    };

    let summary = sink.finish().into_io()?;
    Ok(PagedColumnWriteResult {
        meta: PagedColumnMeta {
            dict: dict_span,
            ..summary.meta(kind.physical_type())
        },
        page_index_bytes: summary.page_index_bytes,
        uncompressed_len: summary.uncompressed_len,
        logical_bytes,
        null_count: summary.null_count,
        distinct_count,
        min: stripe_min.map(|v| kind.to_scalar(v)),
        max: stripe_max.map(|v| kind.to_scalar(v)),
        hll,
        page_dict_masks,
        bloom_filter,
    })
}

#[cfg(feature = "test-utils")]
pub fn write_paged_column_with_pgi(
    out: &mut (impl Seek + Write),
    field: &Field,
    vector: &Vector,
    encoding_choice: EncodingChoice,
    codec_choice: CodecChoice,
    profile: EncoderProfile,
    page_rows: usize,
) -> Result<PagedColumnWriteResult, IoError> {
    let mut res = write_paged_column(
        out,
        field,
        vector,
        encoding_choice,
        codec_choice,
        profile,
        page_rows,
    )?;
    res.meta.page_index = write_block_span(out, &res.page_index_bytes).into_io()?;
    Ok(res)
}
