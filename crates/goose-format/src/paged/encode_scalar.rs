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

//! Pure `.goose` column encoders for wide `i128` (decimal / wide timestamp), `u64`, `f32`/`f64`,
//! `bool`, `null`, and `Variant` columns.

use std::io::Seek;
use std::io::Write;

use exn::Result;

use crate::FormatError;
use crate::encoding::EncodingChoice;
use crate::io_error;
use crate::paged::MAX_PAGE_SUB_BLOCK_BYTES;
use crate::paged::PageCodec;
use crate::paged::PageEncoding;
use crate::paged::alp::try_encode_alp_f32_body;
use crate::paged::alp::try_encode_alp_f64_body;
use crate::paged::bitpack::bit_width_u64;
use crate::paged::bitpack::compress_page;
use crate::paged::bitpack::encode_null_header_with;
use crate::paged::column_input::BitSlice;
use crate::paged::column_input::VariantPageShredder;
use crate::paged::column_input::WideI128Kind;
use crate::paged::encode::PageCompressionPolicy;
use crate::paged::encode::PagePayload;
use crate::paged::encode::PageSink;
use crate::paged::encode::PagedColumnWriteResult;
use crate::paged::encode::WriteColOpts;
use crate::paged::encode::build_hll_for_slice;
use crate::paged::encode::codec_choice_to_page_codec;
use crate::paged::encode::encode_byte_stream_split_body;
use crate::paged::encode::exact_distinct_from_bounds;
use crate::paged::encode::page_len;
use crate::paged::encode::page_ord_bounds;
#[cfg(feature = "test-utils")]
use crate::paged::encode::write_block_span;
use crate::paged::encode::zstd_level;
use crate::paged::encode_bytes::encode_utf8_plain_body;
use crate::paged::index::PageEntry;
use crate::paged::index::PageLayout;
use crate::paged::index::PageMinMax;
use crate::paged::index::SubBlockEntry;
use crate::paged::int_like::encode_u64_for_body;
use crate::schema::FormatScalar;
use crate::schema::PhysicalType;
use crate::stripe::DistinctCount;

#[inline]
fn encode_nulls(
    num_rows: usize,
    nulls: Option<BitSlice<'_>>,
    start: usize,
    out: &mut Vec<u8>,
) -> u32 {
    encode_null_header_with(
        num_rows,
        nulls.is_some(),
        |i| nulls.is_none_or(|bm| bm.is_set(start + i)),
        out,
    )
}

pub fn write_wide_i128_column(
    out: &mut (impl Seek + Write),
    vals: &[i128],
    kind: WideI128Kind,
    nulls: Option<BitSlice<'_>>,
    opts: WriteColOpts,
) -> Result<PagedColumnWriteResult, FormatError> {
    let WriteColOpts {
        logical_bytes,
        encoding_choice,
        codec_choice,
        profile,
        page_rows,
    } = opts;
    let num_rows = vals.len();
    let page_codec = codec_choice_to_page_codec(codec_choice, PageCodec::Lz4);
    let split = encoding_choice == EncodingChoice::ByteStreamSplit;
    let mut sink = PageSink::new(out, num_rows, page_rows, zstd_level(codec_choice))?
        .with_compression_policy(PageCompressionPolicy::from_options(codec_choice, profile));
    let mut stripe_min: Option<i128> = None;
    let mut stripe_max: Option<i128> = None;
    let mut raw = Vec::with_capacity(64 * 1024);

    for page_start in (0..num_rows).step_by(page_rows) {
        let len = (num_rows - page_start).min(page_rows);
        let slice = &vals[page_start..page_start + len];
        let bounds = page_ord_bounds(slice, nulls, page_start, &mut stripe_min, &mut stripe_max);
        let min_max = bounds.map_or(PageMinMax::None, |(lo, hi)| PageMinMax::I128(lo, hi));
        raw.clear();
        let pnulls = encode_nulls(len, nulls, page_start, &mut raw);
        let (enc, codec) = if pnulls as usize == len {
            (PageEncoding::Constant, PageCodec::None)
        } else if let Some((pmin, pmax)) = bounds
            && pmin == pmax
        {
            raw.extend_from_slice(&pmin.to_le_bytes());
            (PageEncoding::Constant, PageCodec::None)
        } else if split {
            encode_byte_stream_split_body(slice.iter().map(|v| v.to_le_bytes()), &mut raw);
            (PageEncoding::ByteStreamSplit, page_codec)
        } else {
            for &v in slice {
                raw.extend_from_slice(&v.to_le_bytes());
            }
            (PageEncoding::Plain, page_codec)
        };
        sink.push(
            out,
            PagePayload {
                raw: &raw,
                encoding: enc,
                num_rows: len,
                null_count: pnulls,
                min_max,
                length_range: None,
            },
            codec,
        )?;
    }
    let summary = sink.finish()?;
    let non_null = vals.len() as u64 - summary.null_count;
    let hll = build_hll_for_slice(vals, nulls, non_null, |v| {
        (v as u64) ^ ((v >> 64) as u64).rotate_left(29)
    });
    let distinct_count = exact_distinct_from_bounds(non_null, stripe_min, stripe_max);
    Ok(PagedColumnWriteResult {
        meta: summary.meta(PhysicalType::Int128),
        page_index_bytes: summary.page_index_bytes,
        uncompressed_len: summary.uncompressed_len,
        logical_bytes,
        null_count: summary.null_count,
        distinct_count,
        min: stripe_min.map(|v| kind.to_format_scalar(v)).transpose()?,
        max: stripe_max.map(|v| kind.to_format_scalar(v)).transpose()?,
        hll,
        page_dict_masks: None,
        bloom_filter: None,
        length_range: None,
    })
}

/// Writes a `UInt64` column as `Constant`, frame-of-reference bit-packed, `Plain`, or
/// `ByteStreamSplit` pages.
pub fn write_u64_column(
    out: &mut (impl Seek + Write),
    vals: &[u64],
    nulls: Option<BitSlice<'_>>,
    opts: WriteColOpts,
) -> Result<PagedColumnWriteResult, FormatError> {
    let WriteColOpts {
        logical_bytes,
        encoding_choice,
        codec_choice,
        page_rows,
        ..
    } = opts;
    let num_rows = vals.len();
    let plain = encoding_choice == EncodingChoice::Plain;
    let split = encoding_choice == EncodingChoice::ByteStreamSplit;
    let page_codec = codec_choice_to_page_codec(
        codec_choice,
        if split {
            PageCodec::Lz4
        } else {
            PageCodec::None
        },
    );
    let mut sink =
        PageSink::new(out, num_rows, page_rows, zstd_level(codec_choice))?.with_compression_policy(
            PageCompressionPolicy::from_options(codec_choice, opts.profile),
        );
    let mut stripe_min: Option<u64> = None;
    let mut stripe_max: Option<u64> = None;
    let mut raw = Vec::with_capacity(32 * 1024);

    for page_start in (0..num_rows).step_by(page_rows) {
        let len = (num_rows - page_start).min(page_rows);
        let slice = &vals[page_start..page_start + len];
        let bounds = page_ord_bounds(slice, nulls, page_start, &mut stripe_min, &mut stripe_max);
        let min_max = bounds.map_or(PageMinMax::None, |(lo, hi)| PageMinMax::U64(lo, hi));
        raw.clear();
        let pnulls = encode_nulls(len, nulls, page_start, &mut raw);
        let (enc, codec) = if pnulls as usize == len {
            (PageEncoding::Constant, PageCodec::None)
        } else if let Some((pmin, pmax)) = bounds
            && pmin == pmax
        {
            raw.extend_from_slice(&pmin.to_le_bytes());
            (PageEncoding::Constant, PageCodec::None)
        } else if split {
            encode_byte_stream_split_body(slice.iter().map(|v| v.to_le_bytes()), &mut raw);
            (PageEncoding::ByteStreamSplit, page_codec)
        } else if plain || bounds.is_none_or(|(pmin, pmax)| bit_width_u64(pmax - pmin) == 64) {
            for &v in slice {
                raw.extend_from_slice(&v.to_le_bytes());
            }
            (PageEncoding::Plain, page_codec)
        } else {
            encode_u64_for_body(
                slice,
                |i| nulls.is_none_or(|b| b.is_set(page_start + i)),
                &mut raw,
            );
            (PageEncoding::ForBitPack, page_codec)
        };
        sink.push(
            out,
            PagePayload {
                raw: &raw,
                encoding: enc,
                num_rows: len,
                null_count: pnulls,
                min_max,
                length_range: None,
            },
            codec,
        )?;
    }
    let summary = sink.finish()?;
    let non_null = vals.len() as u64 - summary.null_count;
    let hll = build_hll_for_slice(vals, nulls, non_null, |v| v);
    let distinct_count = exact_distinct_from_bounds(non_null, stripe_min, stripe_max);
    Ok(PagedColumnWriteResult {
        meta: summary.meta(PhysicalType::UInt64),
        page_index_bytes: summary.page_index_bytes,
        uncompressed_len: summary.uncompressed_len,
        logical_bytes,
        null_count: summary.null_count,
        distinct_count,
        min: stripe_min.map(FormatScalar::UInt64),
        max: stripe_max.map(FormatScalar::UInt64),
        hll,
        page_dict_masks: None,
        bloom_filter: None,
        length_range: None,
    })
}

pub fn write_f32_column(
    out: &mut (impl Seek + Write),
    vals: &[f32],
    nulls: Option<BitSlice<'_>>,
    opts: WriteColOpts,
) -> Result<PagedColumnWriteResult, FormatError> {
    let WriteColOpts {
        logical_bytes,
        encoding_choice,
        codec_choice,
        profile,
        page_rows,
    } = opts;
    let split = encoding_choice == EncodingChoice::ByteStreamSplit;
    let try_alp = encoding_choice == EncodingChoice::Auto;
    let num_rows = vals.len();
    let page_codec = codec_choice_to_page_codec(codec_choice, PageCodec::Lz4);
    let alp_codec = codec_choice_to_page_codec(codec_choice, PageCodec::None);
    let mut sink = PageSink::new(out, num_rows, page_rows, zstd_level(codec_choice))?
        .with_compression_policy(PageCompressionPolicy::from_options(codec_choice, profile));
    let mut stripe_min: Option<f32> = None;
    let mut stripe_max: Option<f32> = None;
    let mut stripe_has_nan = false;
    let mut raw = Vec::with_capacity(16 * 1024);

    for page_start in (0..num_rows).step_by(page_rows) {
        let len = (num_rows - page_start).min(page_rows);
        let slice = &vals[page_start..page_start + len];
        let mut pmin = f32::INFINITY;
        let mut pmax = f32::NEG_INFINITY;
        let mut any = false;
        let mut has_nan = false;
        let mut first_bits: Option<u32> = None;
        let mut all_same_bits = true;
        for (i, &v) in slice.iter().enumerate() {
            if nulls.is_none_or(|b| b.is_set(page_start + i)) {
                any = true;
                let bits = v.to_bits();
                if let Some(fb) = first_bits {
                    if fb != bits {
                        all_same_bits = false;
                    }
                } else {
                    first_bits = Some(bits);
                }
                if v.is_nan() {
                    has_nan = true;
                    stripe_has_nan = true;
                } else {
                    if v < pmin {
                        pmin = v;
                    }
                    if v > pmax {
                        pmax = v;
                    }
                }
            }
        }
        let min_max = if any && !has_nan {
            stripe_min = Some(stripe_min.map_or(pmin, |m| m.min(pmin)));
            stripe_max = Some(stripe_max.map_or(pmax, |m| m.max(pmax)));
            PageMinMax::F64(f64::from(pmin), f64::from(pmax))
        } else {
            PageMinMax::None
        };
        raw.clear();
        let pnulls = encode_nulls(len, nulls, page_start, &mut raw);
        let (enc, codec) = if pnulls as usize == len {
            (PageEncoding::Constant, PageCodec::None)
        } else if any && all_same_bits {
            raw.extend_from_slice(&first_bits.unwrap().to_le_bytes());
            (PageEncoding::Constant, PageCodec::None)
        } else if split {
            encode_byte_stream_split_body(slice.iter().map(|v| v.to_le_bytes()), &mut raw);
            (PageEncoding::ByteStreamSplit, page_codec)
        } else if try_alp
            && nulls.is_none_or(|b| {
                page_start
                    .checked_add(slice.len())
                    .is_some_and(|end| b.len() >= end)
            })
            && try_encode_alp_f32_body(
                slice,
                |i| nulls.is_none_or(|b| b.is_set(page_start + i)),
                &mut raw,
            )
        {
            (PageEncoding::AlpFloat, alp_codec)
        } else {
            for &v in slice {
                raw.extend_from_slice(&v.to_bits().to_le_bytes());
            }
            (PageEncoding::Plain, page_codec)
        };
        sink.push(
            out,
            PagePayload {
                raw: &raw,
                encoding: enc,
                num_rows: len,
                null_count: pnulls,
                min_max,
                length_range: None,
            },
            codec,
        )?;
    }
    let summary = sink.finish()?;
    Ok(PagedColumnWriteResult {
        meta: summary.meta(PhysicalType::Float64),
        page_index_bytes: summary.page_index_bytes,
        uncompressed_len: summary.uncompressed_len,
        logical_bytes,
        null_count: summary.null_count,
        distinct_count: None,
        min: (!stripe_has_nan)
            .then_some(stripe_min)
            .flatten()
            .map(FormatScalar::Float32),
        max: (!stripe_has_nan)
            .then_some(stripe_max)
            .flatten()
            .map(FormatScalar::Float32),
        hll: None,
        page_dict_masks: None,
        bloom_filter: None,
        length_range: None,
    })
}

pub fn write_f64_column(
    out: &mut (impl Seek + Write),
    vals: &[f64],
    nulls: Option<BitSlice<'_>>,
    opts: WriteColOpts,
) -> Result<PagedColumnWriteResult, FormatError> {
    let WriteColOpts {
        logical_bytes,
        encoding_choice,
        codec_choice,
        profile,
        page_rows,
    } = opts;
    let split = encoding_choice == EncodingChoice::ByteStreamSplit;
    let try_alp = encoding_choice == EncodingChoice::Auto;
    let num_rows = vals.len();
    let page_codec = codec_choice_to_page_codec(codec_choice, PageCodec::Lz4);
    let alp_codec = codec_choice_to_page_codec(codec_choice, PageCodec::None);
    let mut sink = PageSink::new(out, num_rows, page_rows, zstd_level(codec_choice))?
        .with_compression_policy(PageCompressionPolicy::from_options(codec_choice, profile));
    let mut stripe_min: Option<f64> = None;
    let mut stripe_max: Option<f64> = None;
    let mut stripe_has_nan = false;
    let mut raw = Vec::with_capacity(32 * 1024);

    for page_start in (0..num_rows).step_by(page_rows) {
        let len = (num_rows - page_start).min(page_rows);
        let slice = &vals[page_start..page_start + len];
        let mut pmin = f64::INFINITY;
        let mut pmax = f64::NEG_INFINITY;
        let mut any = false;
        let mut has_nan = false;
        let mut first_bits: Option<u64> = None;
        let mut all_same_bits = true;
        for (i, &v) in slice.iter().enumerate() {
            if nulls.is_none_or(|b| b.is_set(page_start + i)) {
                any = true;
                let bits = v.to_bits();
                if let Some(fb) = first_bits {
                    if fb != bits {
                        all_same_bits = false;
                    }
                } else {
                    first_bits = Some(bits);
                }
                if v.is_nan() {
                    has_nan = true;
                    stripe_has_nan = true;
                } else {
                    if v < pmin {
                        pmin = v;
                    }
                    if v > pmax {
                        pmax = v;
                    }
                }
            }
        }
        let min_max = if any && !has_nan {
            stripe_min = Some(stripe_min.map_or(pmin, |m| m.min(pmin)));
            stripe_max = Some(stripe_max.map_or(pmax, |m| m.max(pmax)));
            PageMinMax::F64(pmin, pmax)
        } else {
            PageMinMax::None
        };
        raw.clear();
        let pnulls = encode_nulls(len, nulls, page_start, &mut raw);
        let (enc, codec) = if pnulls as usize == len {
            (PageEncoding::Constant, PageCodec::None)
        } else if any && all_same_bits {
            raw.extend_from_slice(&first_bits.unwrap().to_le_bytes());
            (PageEncoding::Constant, PageCodec::None)
        } else if split {
            encode_byte_stream_split_body(slice.iter().map(|v| v.to_le_bytes()), &mut raw);
            (PageEncoding::ByteStreamSplit, page_codec)
        } else if try_alp
            && nulls.is_none_or(|b| {
                page_start
                    .checked_add(slice.len())
                    .is_some_and(|end| b.len() >= end)
            })
            && try_encode_alp_f64_body(
                slice,
                |i| nulls.is_none_or(|b| b.is_set(page_start + i)),
                &mut raw,
            )
        {
            (PageEncoding::AlpFloat, alp_codec)
        } else {
            for &v in slice {
                raw.extend_from_slice(&v.to_bits().to_le_bytes());
            }
            (PageEncoding::Plain, page_codec)
        };
        sink.push(
            out,
            PagePayload {
                raw: &raw,
                encoding: enc,
                num_rows: len,
                null_count: pnulls,
                min_max,
                length_range: None,
            },
            codec,
        )?;
    }
    let summary = sink.finish()?;
    Ok(PagedColumnWriteResult {
        meta: summary.meta(PhysicalType::Float64),
        page_index_bytes: summary.page_index_bytes,
        uncompressed_len: summary.uncompressed_len,
        logical_bytes,
        null_count: summary.null_count,
        distinct_count: None,
        min: (!stripe_has_nan)
            .then_some(stripe_min)
            .flatten()
            .map(FormatScalar::Float64),
        max: (!stripe_has_nan)
            .then_some(stripe_max)
            .flatten()
            .map(FormatScalar::Float64),
        hll: None,
        page_dict_masks: None,
        bloom_filter: None,
        length_range: None,
    })
}

pub fn write_bool_column(
    out: &mut (impl Seek + Write),
    values: BitSlice<'_>,
    nulls: Option<BitSlice<'_>>,
    opts: WriteColOpts,
) -> Result<PagedColumnWriteResult, FormatError> {
    let WriteColOpts {
        logical_bytes,
        codec_choice,
        profile,
        page_rows,
        ..
    } = opts;
    let num_rows = values.len();
    let page_codec = codec_choice_to_page_codec(codec_choice, PageCodec::None);
    let mut sink = PageSink::new(out, num_rows, page_rows, zstd_level(codec_choice))?
        .with_compression_policy(PageCompressionPolicy::from_options(codec_choice, profile));
    let mut stripe_min: Option<bool> = None;
    let mut stripe_max: Option<bool> = None;
    let mut raw = Vec::with_capacity(1024);

    for page_start in (0..num_rows).step_by(page_rows) {
        let len = (num_rows - page_start).min(page_rows);
        let mut pmin = true;
        let mut pmax = false;
        let mut any = false;
        for i in 0..len {
            if nulls.is_none_or(|b| b.is_set(page_start + i)) {
                let v = values.is_set(page_start + i);
                pmin &= v;
                pmax |= v;
                any = true;
            }
        }
        let min_max = if any {
            stripe_min = Some(stripe_min.map_or(pmin, |m| m & pmin));
            stripe_max = Some(stripe_max.map_or(pmax, |m| m | pmax));
            PageMinMax::Bool(pmin, pmax)
        } else {
            PageMinMax::None
        };
        raw.clear();
        let pnulls = encode_nulls(len, nulls, page_start, &mut raw);
        let (enc, codec) = if pnulls as usize == len {
            (PageEncoding::Constant, PageCodec::None)
        } else if any && pmin == pmax {
            raw.push(u8::from(pmin));
            (PageEncoding::Constant, PageCodec::None)
        } else {
            let nbytes = len.div_ceil(8);
            let base = raw.len();
            raw.resize(base + nbytes, 0);
            let dst = &mut raw[base..];
            for i in 0..len {
                if values.is_set(page_start + i) {
                    dst[i >> 3] |= 1u8 << (i & 7);
                }
            }
            (PageEncoding::Plain, page_codec)
        };
        sink.push(
            out,
            PagePayload {
                raw: &raw,
                encoding: enc,
                num_rows: len,
                null_count: pnulls,
                min_max,
                length_range: None,
            },
            codec,
        )?;
    }
    let summary = sink.finish()?;
    Ok(PagedColumnWriteResult {
        meta: summary.meta(PhysicalType::Boolean),
        page_index_bytes: summary.page_index_bytes,
        uncompressed_len: summary.uncompressed_len,
        logical_bytes,
        null_count: summary.null_count,
        distinct_count: match (stripe_min, stripe_max) {
            (Some(a), Some(b)) => Some(DistinctCount::Exact(if a == b { 1 } else { 2 })),
            _ => Some(DistinctCount::Exact(0)),
        },
        min: stripe_min.map(FormatScalar::Boolean),
        max: stripe_max.map(FormatScalar::Boolean),
        hll: None,
        page_dict_masks: None,
        bloom_filter: None,
        length_range: None,
    })
}

/// Writes a `PhysicalType::Null` column as 1-byte all-null `Constant` pages.
pub fn write_null_column(
    out: &mut (impl Seek + Write),
    num_rows: usize,
    opts: WriteColOpts,
) -> Result<PagedColumnWriteResult, FormatError> {
    let WriteColOpts {
        logical_bytes,
        codec_choice,
        profile,
        page_rows,
        ..
    } = opts;
    let mut sink = PageSink::new(out, num_rows, page_rows, zstd_level(codec_choice))?
        .with_compression_policy(PageCompressionPolicy::from_options(codec_choice, profile));
    let all_null_header = [1u8];
    for page_start in (0..num_rows).step_by(page_rows) {
        let len = (num_rows - page_start).min(page_rows);
        sink.push(
            out,
            PagePayload {
                raw: &all_null_header,
                encoding: PageEncoding::Constant,
                num_rows: len,
                null_count: len as u32,
                min_max: PageMinMax::None,
                length_range: None,
            },
            PageCodec::None,
        )?;
    }
    let summary = sink.finish()?;
    Ok(PagedColumnWriteResult {
        meta: summary.meta(PhysicalType::Null),
        page_index_bytes: summary.page_index_bytes,
        uncompressed_len: summary.uncompressed_len,
        logical_bytes,
        null_count: summary.null_count,
        distinct_count: Some(DistinctCount::Exact(0)),
        min: None,
        max: None,
        hll: None,
        page_dict_masks: None,
        bloom_filter: None,
        length_range: None,
    })
}

/// Writes a `Variant` column using `Constant`, `Plain`, `SubBlocks` (for oversized pages),
/// or `VariantShredded` (when `EncodingChoice::Auto` and `shred_page` produces a smaller page).
pub fn write_variant_column<'a>(
    out: &mut (impl Seek + Write),
    num_rows: usize,
    get_row: impl Fn(usize) -> &'a [u8],
    nulls: Option<BitSlice<'_>>,
    shred_page: Option<VariantPageShredder<'_>>,
    opts: WriteColOpts,
) -> Result<PagedColumnWriteResult, FormatError> {
    let WriteColOpts {
        logical_bytes,
        codec_choice,
        profile,
        page_rows,
        encoding_choice,
    } = opts;
    let page_codec = codec_choice_to_page_codec(codec_choice, PageCodec::Lz4);
    let mut sink = PageSink::new(out, num_rows, page_rows, zstd_level(codec_choice))?
        .with_compression_policy(PageCompressionPolicy::from_options(codec_choice, profile));
    let mut raw = Vec::with_capacity(16 * 1024);

    for page_start in (0..num_rows).step_by(page_rows) {
        let len = (num_rows - page_start).min(page_rows);
        let mut pnulls = 0u32;
        let mut first_val: Option<&[u8]> = None;
        let mut all_same = true;
        let mut page_payload_bytes = 0usize;
        for i in 0..len {
            let idx = page_start + i;
            if nulls.is_none_or(|b| b.is_set(idx)) {
                let bytes = get_row(idx);
                page_payload_bytes = page_payload_bytes.saturating_add(bytes.len());
                if let Some(first) = first_val {
                    if first != bytes {
                        all_same = false;
                    }
                } else {
                    first_val = Some(bytes);
                }
            } else {
                pnulls += 1;
            }
        }
        let is_const = first_val.is_some() && all_same;
        if pnulls as usize == len {
            raw.clear();
            let _ = encode_nulls(len, nulls, page_start, &mut raw);
            sink.push(
                out,
                PagePayload {
                    raw: &raw,
                    encoding: PageEncoding::Constant,
                    num_rows: len,
                    null_count: pnulls,
                    min_max: PageMinMax::None,
                    length_range: None,
                },
                PageCodec::None,
            )?;
            continue;
        }
        if is_const {
            raw.clear();
            let _ = encode_nulls(len, nulls, page_start, &mut raw);
            let bytes = first_val.unwrap();
            raw.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
            raw.extend_from_slice(bytes);
            sink.push(
                out,
                PagePayload {
                    raw: &raw,
                    encoding: PageEncoding::Constant,
                    num_rows: len,
                    null_count: pnulls,
                    min_max: PageMinMax::None,
                    length_range: None,
                },
                PageCodec::None,
            )?;
            continue;
        }
        if len > 1 && page_payload_bytes > MAX_PAGE_SUB_BLOCK_BYTES {
            let mut sub_blocks = Vec::new();
            let mut sub_rel = 0u32;
            let mut page_ulen = 0u64;
            let mut page_hasher = crc32fast::Hasher::new();
            let mut pos_in_page = 0usize;
            while pos_in_page < len {
                let mut sub_len = 0usize;
                let mut sub_bytes = 0usize;
                while pos_in_page + sub_len < len {
                    let row_idx = page_start + pos_in_page + sub_len;
                    let rlen = if nulls.is_none_or(|b| b.is_set(row_idx)) {
                        get_row(row_idx).len().saturating_add(4)
                    } else {
                        4
                    };
                    if sub_len > 0 && sub_bytes.saturating_add(rlen) > MAX_PAGE_SUB_BLOCK_BYTES {
                        break;
                    }
                    sub_bytes = sub_bytes.saturating_add(rlen);
                    sub_len += 1;
                }
                raw.clear();
                let _ = encode_nulls(sub_len, nulls, page_start + pos_in_page, &mut raw);
                encode_utf8_plain_body(
                    sub_len,
                    |i| {
                        nulls
                            .is_none_or(|b| b.is_set(page_start + pos_in_page + i))
                            .then(|| get_row(page_start + pos_in_page + i))
                    },
                    &mut raw,
                );
                let compressed = compress_page(&raw, page_codec, sink.zstd_level, None)?;
                let (final_bytes, final_codec) =
                    if page_codec != PageCodec::None && compressed.len() >= raw.len() {
                        (raw.as_slice(), PageCodec::None)
                    } else {
                        (compressed.as_slice(), page_codec)
                    };
                let sb_crc = crc32fast::hash(final_bytes);
                page_hasher.update(final_bytes);
                out.write_all(final_bytes).map_err(io_error)?;
                let sb_comp = page_len(final_bytes.len())?;
                let sb_uncomp = page_len(raw.len())?;
                sub_blocks.push(SubBlockEntry {
                    rel_offset: sub_rel,
                    compressed_len: sb_comp,
                    uncompressed_len: sb_uncomp,
                    crc32: sb_crc,
                    num_rows: sub_len as u32,
                    codec: final_codec,
                });
                sub_rel = sub_rel
                    .checked_add(sb_comp)
                    .ok_or_else(|| FormatError::overflow("Goose sub-block page exceeds 4 GiB"))?;
                page_ulen = page_ulen.saturating_add(u64::from(sb_uncomp));
                pos_in_page += sub_len;
            }
            sink.record(PageEntry {
                rel_offset: sink.rel_offset,
                compressed_len: sub_rel,
                uncompressed_len: u32::try_from(page_ulen).unwrap_or(u32::MAX),
                crc32: page_hasher.finalize(),
                num_rows: len as u32,
                null_count: pnulls,
                layout: PageLayout::SubBlocks(sub_blocks.into_boxed_slice()),
                min_max: PageMinMax::None,
                length_range: None,
            })?;
            continue;
        }

        raw.clear();
        let _ = encode_nulls(len, nulls, page_start, &mut raw);
        encode_utf8_plain_body(
            len,
            |i| {
                nulls
                    .is_none_or(|b| b.is_set(page_start + i))
                    .then(|| get_row(page_start + i))
            },
            &mut raw,
        );
        let mut best = sink.compress(&raw, PageEncoding::Plain, page_codec)?;
        let candidate;
        if encoding_choice == EncodingChoice::Auto
            && let Some(shred) = shred_page
            && let Some(bytes) = shred(page_start, len)?
        {
            candidate = bytes;
            let shredded = sink.compress(&candidate, PageEncoding::VariantShredded, page_codec)?;
            if shredded.bytes.len() < best.bytes.len() {
                best = shredded;
            }
        }
        sink.push_stored(out, best, len, pnulls, PageMinMax::None, None)?;
    }
    let summary = sink.finish()?;
    Ok(PagedColumnWriteResult {
        meta: summary.meta(PhysicalType::Binary),
        page_index_bytes: summary.page_index_bytes,
        uncompressed_len: summary.uncompressed_len,
        logical_bytes,
        null_count: summary.null_count,
        distinct_count: None,
        min: None,
        max: None,
        hll: None,
        page_dict_masks: None,
        bloom_filter: None,
        length_range: None,
    })
}

#[cfg(feature = "test-utils")]
pub fn write_u64_column_with_pgi(
    out: &mut (impl Seek + Write),
    vals: &[u64],
    nulls: Option<BitSlice<'_>>,
    opts: WriteColOpts,
) -> Result<PagedColumnWriteResult, FormatError> {
    let mut res = write_u64_column(out, vals, nulls, opts)?;
    res.meta.page_index = write_block_span(out, &res.page_index_bytes)?;
    Ok(res)
}
