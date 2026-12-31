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

use std::borrow::Cow;
use std::collections::HashMap;
use std::collections::HashSet;
use std::io::Seek;
use std::io::Write;

use bytes::Bytes;
use exn::Result;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::hash::hash_bytes;
use goose_vector::AlignedBuffer;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::Vector;

use crate::IoError;
use crate::catalog::EncoderProfile;
use crate::encoding::CodecChoice;
use crate::encoding::ColumnCodec;
use crate::encoding::DEFAULT_ZSTD_LEVEL;
use crate::encoding::EncodingChoice;
use crate::encoding::fixed_bytes;
use crate::encoding::lane_payload;
use crate::io_error;
use crate::paged::MAX_DICT_CARD;
use crate::paged::MAX_PAGE_SUB_BLOCK_BYTES;
use crate::paged::PageCodec;
use crate::paged::PageEncoding;
use crate::paged::PagedColumnMeta;
use crate::paged::alp::try_encode_alp_f32_body;
use crate::paged::alp::try_encode_alp_f64_body;
use crate::paged::bitpack::bit_width_u64;
use crate::paged::bitpack::compress_page;
use crate::paged::bitpack::encode_null_header;
use crate::paged::encode_bytes::encode_dict_codes_body;
use crate::paged::encode_bytes::encode_utf8_plain_body;
use crate::paged::encode_bytes::write_bytes_column;
use crate::paged::fastlanes::FL_BLOCK;
use crate::paged::index::PageEntry;
use crate::paged::index::PageIndex;
use crate::paged::index::PageLayout;
use crate::paged::index::PageMinMax;
use crate::paged::index::SubBlockEntry;
use crate::paged::int_like::IntLikeKind;
use crate::paged::int_like::encode_i64_delta_body;
use crate::paged::int_like::encode_i64_for_body;
use crate::paged::int_like::encode_i64_rle_body;
use crate::paged::int_like::encode_u64_for_body;
use crate::paged::pfor::encode_pfor_body;
use crate::schema::PhysicalType;
use crate::schema::TableHll;
use crate::schema::micros_to_nanos;
use crate::schema::micros_to_nanos_i128;
use crate::schema::nanos_i128_to_micros;
use crate::skip_index::build_flat_bloom;
use crate::skip_index::build_page_dict_masks;
use crate::skip_index::build_stripe_bloom;
use crate::stripe::BlockSpan;
use crate::stripe::DistinctCount;

pub(crate) fn write_block_span(
    out: &mut (impl Seek + Write),
    bytes: &[u8],
) -> Result<BlockSpan, IoError> {
    let offset = out.stream_position().map_err(io_error)?;
    let len = u32::try_from(bytes.len())
        .map_err(|_| IoError::overflow("Goose metadata block exceeds 4 GiB"))?;
    let crc32 = crc32fast::hash(bytes);
    out.write_all(bytes).map_err(io_error)?;
    Ok(BlockSpan {
        offset,
        compressed_len: len,
        uncompressed_len: len,
        crc32,
    })
}

/// Uncompressed page payload plus per-page metadata handed to [`PageSink::push`] and
/// [`crate::paged::zstd_dict::ZstdDictPageCompressor::push_page`].
pub(crate) struct PagePayload<'a> {
    pub(crate) raw: &'a [u8],
    pub(crate) encoding: PageEncoding,
    pub(crate) num_rows: usize,
    pub(crate) null_count: u32,
    pub(crate) min_max: PageMinMax,
}

/// Appends the compressed, checksummed pages of one column chunk and builds its `PGI1` index.
pub struct PageSink {
    data_offset: u64,
    pages: Vec<PageEntry>,
    pub rel_offset: u32,
    total_uncompressed: u64,
    pub total_nulls: u64,
    pub zstd_level: i32,
    pub split_offsets: bool,
}

/// Byte layout of a finished paged column chunk (with deferred `PGI1` bytes written at file tail).
pub struct PageSinkSummary {
    data_offset: u64,
    data_len: u64,
    page_index: BlockSpan,
    pub page_index_bytes: Vec<u8>,
    page_count: u32,
    pub uncompressed_len: u64,
    pub null_count: u64,
}

struct StoredPage<'a> {
    bytes: Cow<'a, [u8]>,
    raw_len: usize,
    encoding: PageEncoding,
    codec: PageCodec,
}

impl PageSink {
    fn compress<'a>(
        &self,
        raw: &'a [u8],
        encoding: PageEncoding,
        codec: PageCodec,
    ) -> Result<StoredPage<'a>, IoError> {
        if codec != PageCodec::None {
            let compressed = compress_page(raw, codec, self.zstd_level, None)?;
            if compressed.len() < raw.len() {
                return Ok(StoredPage {
                    bytes: Cow::Owned(compressed),
                    raw_len: raw.len(),
                    encoding,
                    codec,
                });
            }
        }
        Ok(StoredPage {
            bytes: Cow::Borrowed(raw),
            raw_len: raw.len(),
            encoding,
            codec: PageCodec::None,
        })
    }

    pub fn new(
        out: &mut impl Seek,
        num_rows: usize,
        page_rows: usize,
        zstd_level: i32,
    ) -> Result<Self, IoError> {
        Ok(Self {
            data_offset: out.stream_position().map_err(io_error)?,
            pages: Vec::with_capacity(num_rows.div_ceil(page_rows.max(1))),
            rel_offset: 0,
            total_uncompressed: 0,
            total_nulls: 0,
            zstd_level,
            split_offsets: false,
        })
    }

    /// Compresses `payload.raw` with `codec`, keeping it uncompressed when compression does not
    /// shrink it, and appends it as one page.
    pub(crate) fn push(
        &mut self,
        out: &mut impl Write,
        payload: PagePayload<'_>,
        codec: PageCodec,
    ) -> Result<(), IoError> {
        let page = self.compress(payload.raw, payload.encoding, codec)?;
        self.push_stored(
            out,
            page,
            payload.num_rows,
            payload.null_count,
            payload.min_max,
        )
    }

    fn push_stored(
        &mut self,
        out: &mut impl Write,
        page: StoredPage<'_>,
        num_rows: usize,
        null_count: u32,
        min_max: PageMinMax,
    ) -> Result<(), IoError> {
        let StoredPage {
            bytes,
            raw_len,
            encoding,
            codec,
        } = page;
        let bytes = bytes.as_ref();
        out.write_all(bytes).map_err(io_error)?;
        self.record(PageEntry {
            rel_offset: self.rel_offset,
            compressed_len: page_len(bytes.len())?,
            uncompressed_len: page_len(raw_len)?,
            crc32: crc32fast::hash(bytes),
            num_rows: num_rows as u32,
            null_count,
            layout: PageLayout::Single { encoding, codec },
            min_max,
        })
    }

    /// Records an entry whose bytes the caller already wrote at `rel_offset`.
    pub fn record(&mut self, entry: PageEntry) -> Result<(), IoError> {
        self.rel_offset = self
            .rel_offset
            .checked_add(entry.compressed_len)
            .ok_or_else(|| IoError::overflow("Goose stripe column exceeds 4 GiB"))?;
        self.total_uncompressed += u64::from(entry.uncompressed_len);
        self.total_nulls += u64::from(entry.null_count);
        self.pages.push(entry);
        Ok(())
    }

    pub fn finish(self) -> Result<PageSinkSummary, IoError> {
        let page_count = self.pages.len() as u32;
        let page_index_bytes = PageIndex {
            pages: self.pages,
            split_offsets: self.split_offsets,
        }
        .encode()?;
        let len = page_len(page_index_bytes.len())?;
        let page_index = BlockSpan {
            offset: 0,
            compressed_len: len,
            uncompressed_len: len,
            crc32: crc32fast::hash(&page_index_bytes),
        };
        Ok(PageSinkSummary {
            data_offset: self.data_offset,
            data_len: u64::from(self.rel_offset),
            page_index,
            page_index_bytes,
            page_count,
            uncompressed_len: self.total_uncompressed.max(1),
            null_count: self.total_nulls,
        })
    }
}

pub fn page_len(len: usize) -> Result<u32, IoError> {
    u32::try_from(len).map_err(|_| IoError::overflow("Goose page exceeds 4 GiB").into())
}

impl PageSinkSummary {
    pub fn meta(&self, physical_type: PhysicalType) -> PagedColumnMeta {
        PagedColumnMeta {
            data_offset: self.data_offset,
            data_len: self.data_len,
            page_index: self.page_index,
            dict: None,
            fsst: None,
            zstd_dict: None,
            offsets: None,
            page_count: self.page_count,
            physical_type,
        }
    }
}

pub fn sample_page_ranges(num_rows: usize, page_rows: usize) -> Vec<(usize, usize)> {
    let num_pages = num_rows.div_ceil(page_rows);
    if num_pages == 0 {
        return Vec::new();
    }
    let indices: Vec<usize> = if num_pages <= 4 {
        vec![0]
    } else {
        vec![0, num_pages / 2, num_pages - 1]
    };
    indices
        .into_iter()
        .map(|p| {
            let start = p * page_rows;
            (start, (num_rows - start).min(page_rows))
        })
        .collect()
}

pub fn codec_choice_to_page_codec(choice: CodecChoice, default_codec: PageCodec) -> PageCodec {
    match choice {
        CodecChoice::Auto => default_codec,
        CodecChoice::Explicit(ColumnCodec::Uncompressed) => PageCodec::None,
        CodecChoice::Explicit(ColumnCodec::Lz4) => PageCodec::Lz4,
        CodecChoice::Explicit(ColumnCodec::Snappy) => PageCodec::Snappy,
        CodecChoice::Explicit(ColumnCodec::Zstd { .. }) => PageCodec::Zstd,
    }
}

/// Zstd level for `PageCodec::Zstd` pages: the explicit `zstd(N)` level, else the default.
pub fn zstd_level(choice: CodecChoice) -> i32 {
    match choice {
        CodecChoice::Explicit(ColumnCodec::Zstd { level }) => level,
        _ => DEFAULT_ZSTD_LEVEL,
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
                            nanos.push(micros_to_nanos(v)?);
                        } else {
                            nanos.push(0);
                        }
                    }
                } else {
                    for &v in slice {
                        nanos.push(micros_to_nanos(v)?);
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

fn page_ord_bounds<T: Copy + Ord>(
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

fn exact_distinct_from_bounds<T: PartialEq>(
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

fn build_hll_for_slice<T: Copy>(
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
                        compress_page(&buf, codec, DEFAULT_ZSTD_LEVEL, None)?.len()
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

    let mut sink = PageSink::new(out, num_rows, page_rows, zstd_level(codec_choice))?;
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
        )?;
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
        Some(write_block_span(out, &dict_bytes)?)
    } else {
        None
    };

    let summary = sink.finish()?;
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

#[derive(Clone, Copy)]
enum WideI128Kind {
    Decimal { precision: u8, scale: i8 },
    TimestampNanos,
}

impl WideI128Kind {
    fn to_scalar(self, v: i128) -> Result<ScalarValue, IoError> {
        Ok(match self {
            Self::Decimal { precision, scale } => ScalarValue::Decimal128(v, precision, scale),
            Self::TimestampNanos => ScalarValue::TimestampMicros(nanos_i128_to_micros(v)?),
        })
    }
}

fn write_wide_i128_column(
    out: &mut (impl Seek + Write),
    vals: &[i128],
    kind: WideI128Kind,
    nulls: Option<&Bitmap>,
    opts: WriteColOpts,
) -> Result<PagedColumnWriteResult, IoError> {
    let WriteColOpts {
        logical_bytes,
        encoding_choice,
        codec_choice,
        page_rows,
        ..
    } = opts;
    let num_rows = vals.len();
    let page_codec = codec_choice_to_page_codec(codec_choice, PageCodec::Lz4);
    let split = encoding_choice == EncodingChoice::ByteStreamSplit;
    let mut sink = PageSink::new(out, num_rows, page_rows, zstd_level(codec_choice))?;
    let mut stripe_min: Option<i128> = None;
    let mut stripe_max: Option<i128> = None;
    let mut raw = Vec::with_capacity(64 * 1024);

    for page_start in (0..num_rows).step_by(page_rows) {
        let len = (num_rows - page_start).min(page_rows);
        let slice = &vals[page_start..page_start + len];
        let bounds = page_ord_bounds(slice, nulls, page_start, &mut stripe_min, &mut stripe_max);
        let min_max = bounds.map_or(PageMinMax::None, |(lo, hi)| PageMinMax::I128(lo, hi));
        raw.clear();
        let pnulls = encode_null_header(len, nulls, page_start, &mut raw);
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
        min: stripe_min.map(|v| kind.to_scalar(v)).transpose()?,
        max: stripe_max.map(|v| kind.to_scalar(v)).transpose()?,
        hll,
        page_dict_masks: None,
        bloom_filter: None,
    })
}

/// Writes a `UInt64` column as `Constant`, frame-of-reference bit-packed, `Plain`, or
/// `ByteStreamSplit` pages. `Plain` stores each row as 8 little-endian bytes; it is used when
/// requested and whenever a page's value range needs all 64 bits, where bit packing saves
/// nothing. `ByteStreamSplit` is used only when requested.
pub fn write_u64_column(
    out: &mut (impl Seek + Write),
    vals: &[u64],
    nulls: Option<&Bitmap>,
    opts: WriteColOpts,
) -> Result<PagedColumnWriteResult, IoError> {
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
    let mut sink = PageSink::new(out, num_rows, page_rows, zstd_level(codec_choice))?;
    let mut stripe_min: Option<u64> = None;
    let mut stripe_max: Option<u64> = None;
    let mut raw = Vec::with_capacity(32 * 1024);

    for page_start in (0..num_rows).step_by(page_rows) {
        let len = (num_rows - page_start).min(page_rows);
        let slice = &vals[page_start..page_start + len];
        let bounds = page_ord_bounds(slice, nulls, page_start, &mut stripe_min, &mut stripe_max);
        let min_max = bounds.map_or(PageMinMax::None, |(lo, hi)| PageMinMax::U64(lo, hi));
        raw.clear();
        let pnulls = encode_null_header(len, nulls, page_start, &mut raw);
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
            // FOR bitpack in unsigned domain.
            encode_u64_for_body(slice, nulls, page_start, &mut raw);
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
        min: stripe_min.map(ScalarValue::UInt64),
        max: stripe_max.map(ScalarValue::UInt64),
        hll,
        page_dict_masks: None,
        bloom_filter: None,
    })
}

fn write_f32_column(
    out: &mut (impl Seek + Write),
    vals: &[f32],
    nulls: Option<&Bitmap>,
    opts: WriteColOpts,
) -> Result<PagedColumnWriteResult, IoError> {
    let WriteColOpts {
        logical_bytes,
        encoding_choice,
        codec_choice,
        page_rows,
        ..
    } = opts;
    let split = encoding_choice == EncodingChoice::ByteStreamSplit;
    let try_alp = encoding_choice == EncodingChoice::Auto;
    let num_rows = vals.len();
    let page_codec = codec_choice_to_page_codec(codec_choice, PageCodec::Lz4);
    let alp_codec = codec_choice_to_page_codec(codec_choice, PageCodec::None);
    let mut sink = PageSink::new(out, num_rows, page_rows, zstd_level(codec_choice))?;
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
        let pnulls = encode_null_header(len, nulls, page_start, &mut raw);
        let (enc, codec) = if pnulls as usize == len {
            (PageEncoding::Constant, PageCodec::None)
        } else if any && all_same_bits {
            raw.extend_from_slice(&first_bits.unwrap().to_le_bytes());
            (PageEncoding::Constant, PageCodec::None)
        } else if split {
            encode_byte_stream_split_body(slice.iter().map(|v| v.to_le_bytes()), &mut raw);
            (PageEncoding::ByteStreamSplit, page_codec)
        } else if try_alp && try_encode_alp_f32_body(slice, nulls, page_start, &mut raw) {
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
            .map(ScalarValue::Float32),
        max: (!stripe_has_nan)
            .then_some(stripe_max)
            .flatten()
            .map(ScalarValue::Float32),
        hll: None,
        page_dict_masks: None,
        bloom_filter: None,
    })
}

fn write_f64_column(
    out: &mut (impl Seek + Write),
    vals: &[f64],
    nulls: Option<&Bitmap>,
    opts: WriteColOpts,
) -> Result<PagedColumnWriteResult, IoError> {
    let WriteColOpts {
        logical_bytes,
        encoding_choice,
        codec_choice,
        page_rows,
        ..
    } = opts;
    let split = encoding_choice == EncodingChoice::ByteStreamSplit;
    let try_alp = encoding_choice == EncodingChoice::Auto;
    let num_rows = vals.len();
    let page_codec = codec_choice_to_page_codec(codec_choice, PageCodec::Lz4);
    let alp_codec = codec_choice_to_page_codec(codec_choice, PageCodec::None);
    let mut sink = PageSink::new(out, num_rows, page_rows, zstd_level(codec_choice))?;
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
        let pnulls = encode_null_header(len, nulls, page_start, &mut raw);
        let (enc, codec) = if pnulls as usize == len {
            (PageEncoding::Constant, PageCodec::None)
        } else if any && all_same_bits {
            raw.extend_from_slice(&first_bits.unwrap().to_le_bytes());
            (PageEncoding::Constant, PageCodec::None)
        } else if split {
            encode_byte_stream_split_body(slice.iter().map(|v| v.to_le_bytes()), &mut raw);
            (PageEncoding::ByteStreamSplit, page_codec)
        } else if try_alp && try_encode_alp_f64_body(slice, nulls, page_start, &mut raw) {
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
            .map(ScalarValue::Float64),
        max: (!stripe_has_nan)
            .then_some(stripe_max)
            .flatten()
            .map(ScalarValue::Float64),
        hll: None,
        page_dict_masks: None,
        bloom_filter: None,
    })
}

fn write_bool_column(
    out: &mut (impl Seek + Write),
    values: &Bitmap,
    num_rows: usize,
    nulls: Option<&Bitmap>,
    opts: WriteColOpts,
) -> Result<PagedColumnWriteResult, IoError> {
    let WriteColOpts {
        logical_bytes,
        codec_choice,
        page_rows,
        ..
    } = opts;
    let page_codec = codec_choice_to_page_codec(codec_choice, PageCodec::None);
    let mut sink = PageSink::new(out, num_rows, page_rows, zstd_level(codec_choice))?;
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
        let pnulls = encode_null_header(len, nulls, page_start, &mut raw);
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
        min: stripe_min.map(ScalarValue::Boolean),
        max: stripe_max.map(ScalarValue::Boolean),
        hll: None,
        page_dict_masks: None,
        bloom_filter: None,
    })
}

/// Writes a `DataType::Null` column as 1-byte all-null `Constant` pages.
fn write_null_column(
    out: &mut (impl Seek + Write),
    num_rows: usize,
    opts: WriteColOpts,
) -> Result<PagedColumnWriteResult, IoError> {
    let WriteColOpts {
        logical_bytes,
        codec_choice,
        page_rows,
        ..
    } = opts;
    let mut sink = PageSink::new(out, num_rows, page_rows, zstd_level(codec_choice))?;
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
    })
}

/// Writes a `DataType::Variant` column using `Constant`, `Plain`, `SubBlocks` (for oversized
/// pages), or `VariantShredded` (when `EncodingChoice::Auto` produces a smaller compressed page).
fn write_variant_column(
    out: &mut (impl Seek + Write),
    vector: &Vector,
    slices: &[goose_vector::VariantSlice],
    buffer: &[u8],
    nulls: Option<&Bitmap>,
    opts: WriteColOpts,
) -> Result<PagedColumnWriteResult, IoError> {
    let WriteColOpts {
        logical_bytes,
        codec_choice,
        page_rows,
        encoding_choice,
        ..
    } = opts;
    let num_rows = slices.len();
    let page_codec = codec_choice_to_page_codec(codec_choice, PageCodec::Lz4);
    let mut sink = PageSink::new(out, num_rows, page_rows, zstd_level(codec_choice))?;
    let mut raw = Vec::with_capacity(16 * 1024);
    let get_row = |i: usize| -> &[u8] {
        let s = slices[i];
        let start = s.offset as usize;
        &buffer[start..start + s.len as usize]
    };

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
            let _ = encode_null_header(len, nulls, page_start, &mut raw);
            sink.push(
                out,
                PagePayload {
                    raw: &raw,
                    encoding: PageEncoding::Constant,
                    num_rows: len,
                    null_count: pnulls,
                    min_max: PageMinMax::None,
                },
                PageCodec::None,
            )?;
            continue;
        }
        if is_const {
            raw.clear();
            let _ = encode_null_header(len, nulls, page_start, &mut raw);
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
                let _ = encode_null_header(sub_len, nulls, page_start + pos_in_page, &mut raw);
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
                    .ok_or_else(|| IoError::overflow("Goose sub-block page exceeds 4 GiB"))?;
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
            })?;
            continue;
        }

        raw.clear();
        let _ = encode_null_header(len, nulls, page_start, &mut raw);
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
            && let Some(bytes) = crate::paged::variant::encode(&vector.slice(page_start, len))?
        {
            candidate = bytes;
            let shredded = sink.compress(&candidate, PageEncoding::VariantShredded, page_codec)?;
            if shredded.bytes.len() < best.bytes.len() {
                best = shredded;
            }
        }
        sink.push_stored(out, best, len, pnulls, PageMinMax::None)?;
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
    })
}

// =============================================================================
// Dictionary decoding & per-stripe reader state
// =============================================================================

/// Appends `ByteStreamSplit` lanes after the null header: byte `b` of row `r` is stored at
/// `b * rows + r`, so each of the `W` lanes holds one byte position of every row.
fn encode_byte_stream_split_body<const W: usize>(
    values: impl ExactSizeIterator<Item = [u8; W]>,
    out: &mut Vec<u8>,
) {
    let rows = values.len();
    let base = out.len();
    out.resize(base + rows * W, 0);
    let lanes = &mut out[base..];
    for (row, bytes) in values.enumerate() {
        for (lane, byte) in bytes.into_iter().enumerate() {
            lanes[lane * rows + row] = byte;
        }
    }
}
