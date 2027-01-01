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

//! Pure page sink, block-span writer, and sampling/codec helpers for `.goose` columns.

use std::borrow::Cow;
use std::collections::HashMap;
use std::collections::HashSet;
use std::io::Seek;
use std::io::Write;

use bytes::Bytes;
use exn::Result;
use hashcrew::xxhash::xxh3_64;

use crate::FormatError;
use crate::catalog::EncoderProfile;
use crate::encoding::CodecChoice;
use crate::encoding::ColumnCodec;
use crate::encoding::DEFAULT_ZSTD_LEVEL;
use crate::encoding::EncodingChoice;
use crate::io_error;
use crate::length_stats::LengthRange;
use crate::paged::MAX_DICT_CARD;
use crate::paged::PageCodec;
use crate::paged::PageEncoding;
use crate::paged::PagedColumnMeta;
use crate::paged::bitpack::bit_width_u64;
use crate::paged::bitpack::compress_page;
use crate::paged::bitpack::encode_null_header_with;
use crate::paged::column_input::BitSlice;
use crate::paged::column_input::ColumnInput;
use crate::paged::column_input::IntKind;
use crate::paged::column_input::WideI128Kind;
use crate::paged::column_input::compute_logical_bytes;
use crate::paged::dict_rle::try_encode_dict_rle_body;
use crate::paged::encode_bytes::encode_dict_codes_body;
use crate::paged::encode_bytes::write_bytes_column;
use crate::paged::encode_scalar::write_bool_column;
use crate::paged::encode_scalar::write_f32_column;
use crate::paged::encode_scalar::write_f64_column;
use crate::paged::encode_scalar::write_null_column;
use crate::paged::encode_scalar::write_u64_column;
use crate::paged::encode_scalar::write_variant_column;
use crate::paged::encode_scalar::write_wide_i128_column;
use crate::paged::fastlanes::FL_BLOCK;
use crate::paged::index::PageEntry;
use crate::paged::index::PageIndex;
use crate::paged::index::PageLayout;
use crate::paged::index::PageMinMax;
use crate::paged::int_like::encode_i64_delta_body;
use crate::paged::int_like::encode_i64_for_body;
use crate::paged::int_like::encode_i64_rle_body;
use crate::paged::pfor::encode_pfor_body;
use crate::schema::FormatScalar;
use crate::schema::GooseField;
use crate::schema::PhysicalType;
use crate::schema::TableHll;
use crate::schema::micros_to_nanos;
use crate::schema::micros_to_nanos_i128;
use crate::skip_index::build_column_bloom;
use crate::skip_index::build_page_dict_masks_with;
use crate::skip_index::build_stripe_bloom;
use crate::stripe::BlockSpan;
use crate::stripe::DistinctCount;

pub fn write_block_span(
    out: &mut (impl Seek + Write),
    bytes: &[u8],
) -> Result<BlockSpan, FormatError> {
    let offset = out.stream_position().map_err(io_error)?;
    let len = u32::try_from(bytes.len())
        .map_err(|_| FormatError::overflow("Goose metadata block exceeds 4 GiB"))?;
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
pub struct PagePayload<'a> {
    pub raw: &'a [u8],
    pub encoding: PageEncoding,
    pub num_rows: usize,
    pub null_count: u32,
    pub min_max: PageMinMax,
    pub length_range: Option<LengthRange>,
}

/// Policy deciding whether outer block compression (Lz4 / Zstd / Snappy / ZstdDict) is kept on
/// an encoded page or `GOF1` offsets record.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum PageCompressionPolicy {
    /// Explicit codec or `EncoderProfile::CompactArchive`: keep outer compression whenever it
    /// strictly shrinks the encoded bytes.
    #[default]
    Aggressive,
    /// `CodecChoice::Auto` under `FastQuery` / `Balanced`: preserve `PageCodec::None` on
    /// random-access algebraic encodings (`Constant`, `ForBitPack`, `DictBitPack`, `Fsst`,
    /// `PforFastLanes1024`, `AlpFloat`, `GOF1`) unless outer compression saves at least 20% and
    /// at least 512 bytes; gate streaming byte encodings (`Plain`, `DeltaBitPack`, `Rle`,
    /// `ByteStreamSplit`, `VariantShredded`, `SubBlocks`) at 5% and 128 bytes.
    AlgebraicFirst,
}

impl PageCompressionPolicy {
    #[inline]
    pub const fn from_options(codec_choice: CodecChoice, profile: EncoderProfile) -> Self {
        match (codec_choice, profile) {
            (CodecChoice::Auto, EncoderProfile::FastQuery | EncoderProfile::Balanced) => {
                Self::AlgebraicFirst
            }
            _ => Self::Aggressive,
        }
    }

    #[inline]
    pub const fn should_accept(
        self,
        raw_len: usize,
        compressed_len: usize,
        random_access_algebraic: bool,
    ) -> bool {
        if compressed_len >= raw_len {
            return false;
        }
        match self {
            Self::Aggressive => true,
            Self::AlgebraicFirst => {
                let saved = raw_len - compressed_len;
                if random_access_algebraic {
                    saved >= 512 && compressed_len.saturating_mul(100) <= raw_len.saturating_mul(80)
                } else {
                    saved >= 128 && compressed_len.saturating_mul(100) <= raw_len.saturating_mul(95)
                }
            }
        }
    }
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
    pub compression_policy: PageCompressionPolicy,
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

pub struct StoredPage<'a> {
    pub bytes: Cow<'a, [u8]>,
    pub raw_len: usize,
    pub encoding: PageEncoding,
    pub codec: PageCodec,
}

impl PageSink {
    #[inline]
    pub fn with_compression_policy(mut self, policy: PageCompressionPolicy) -> Self {
        self.compression_policy = policy;
        self
    }

    #[inline]
    pub fn accept_compressed(
        &self,
        raw_len: usize,
        compressed_len: usize,
        encoding: PageEncoding,
    ) -> bool {
        self.compression_policy.should_accept(
            raw_len,
            compressed_len,
            encoding.is_random_access_algebraic(),
        )
    }

    pub fn compress<'a>(
        &self,
        raw: &'a [u8],
        encoding: PageEncoding,
        codec: PageCodec,
    ) -> Result<StoredPage<'a>, FormatError> {
        if codec != PageCodec::None {
            let compressed = compress_page(raw, codec, self.zstd_level, None)?;
            if self.accept_compressed(raw.len(), compressed.len(), encoding) {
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
    ) -> Result<Self, FormatError> {
        Ok(Self {
            data_offset: out.stream_position().map_err(io_error)?,
            pages: Vec::with_capacity(num_rows.div_ceil(page_rows.max(1))),
            rel_offset: 0,
            total_uncompressed: 0,
            total_nulls: 0,
            zstd_level,
            split_offsets: false,
            compression_policy: PageCompressionPolicy::Aggressive,
        })
    }

    /// Compresses `payload.raw` with `codec`, keeping it uncompressed when compression does not
    /// shrink it, and appends it as one page.
    pub fn push(
        &mut self,
        out: &mut impl Write,
        payload: PagePayload<'_>,
        codec: PageCodec,
    ) -> Result<(), FormatError> {
        let page = self.compress(payload.raw, payload.encoding, codec)?;
        self.push_stored(
            out,
            page,
            payload.num_rows,
            payload.null_count,
            payload.min_max,
            payload.length_range,
        )
    }

    pub fn push_stored(
        &mut self,
        out: &mut impl Write,
        page: StoredPage<'_>,
        num_rows: usize,
        null_count: u32,
        min_max: PageMinMax,
        length_range: Option<LengthRange>,
    ) -> Result<(), FormatError> {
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
            length_range,
        })
    }

    /// Records an entry whose bytes the caller already wrote at `rel_offset`.
    pub fn record(&mut self, entry: PageEntry) -> Result<(), FormatError> {
        self.rel_offset = self
            .rel_offset
            .checked_add(entry.compressed_len)
            .ok_or_else(|| FormatError::overflow("Goose stripe column exceeds 4 GiB"))?;
        self.total_uncompressed += u64::from(entry.uncompressed_len);
        self.total_nulls += u64::from(entry.null_count);
        self.pages.push(entry);
        Ok(())
    }

    pub fn finish(self) -> Result<PageSinkSummary, FormatError> {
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

pub fn page_len(len: usize) -> Result<u32, FormatError> {
    u32::try_from(len).map_err(|_| FormatError::overflow("Goose page exceeds 4 GiB").into())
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

/// Appends `ByteStreamSplit` lanes after the null header: byte `b` of row `r` is stored at
/// `b * rows + r`, so each of the `W` lanes holds one byte position of every row.
pub fn encode_byte_stream_split_body<const W: usize>(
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

pub struct PagedColumnWriteResult {
    pub meta: PagedColumnMeta,
    pub page_index_bytes: Vec<u8>,
    pub uncompressed_len: u64,
    pub logical_bytes: u64,
    pub null_count: u64,
    pub distinct_count: Option<DistinctCount>,
    pub min: Option<FormatScalar>,
    pub max: Option<FormatScalar>,
    pub hll: Option<TableHll>,
    /// Optional page-level dictionary inverted bitmap, written immediately after `page_index`.
    pub page_dict_masks: Option<Bytes>,
    /// Optional stripe Bloom filter, written in the stripe's trailing filter region.
    pub bloom_filter: Option<Bytes>,
    /// Exact stripe-level byte/char length range for `Utf8` and `Binary` columns.
    pub length_range: Option<LengthRange>,
}

#[derive(Clone, Copy)]
pub struct WriteColOpts {
    pub logical_bytes: u64,
    pub encoding_choice: EncodingChoice,
    pub codec_choice: CodecChoice,
    pub profile: EncoderProfile,
    pub page_rows: usize,
}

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

pub(crate) fn page_ord_bounds<T: Copy + Ord>(
    slice: &[T],
    nulls: Option<BitSlice<'_>>,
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
    nulls: Option<BitSlice<'_>>,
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

/// Writes a single column of a stripe using the `.goose` paged format (configurable `page_rows`,
/// default `4,096`, with extensible `PGI1` per-page zone maps, Pareto-3page adaptive encoding,
/// byte-capped `SubBlocks`, and optional Dict/FSST/PFOR/ALP/VarlenOffsets/Bloom/PageDictMask).
pub fn write_paged_column(
    out: &mut (impl Seek + Write),
    field: &GooseField,
    input: &ColumnInput<'_>,
    encoding_choice: EncodingChoice,
    codec_choice: CodecChoice,
    profile: EncoderProfile,
    page_rows: usize,
) -> Result<PagedColumnWriteResult, FormatError> {
    let page_rows = page_rows.max(1);
    let num_rows = input.len();
    let nulls = input.nulls();

    if !field.nullable
        && let Some(bm) = nulls
        && bm.count_ones() < num_rows
    {
        exn::bail!(FormatError::invalid_input(format!(
            "Null in Goose column '{}'",
            field.name
        )));
    }

    let logical_bytes = compute_logical_bytes(field, input);
    let opts = WriteColOpts {
        logical_bytes,
        encoding_choice,
        codec_choice,
        profile,
        page_rows,
    };

    if field.physical_type == PhysicalType::Null {
        return write_null_column(out, num_rows, opts);
    }

    fn write_widened_i64<T: Copy + Into<i64>>(
        out: &mut (impl Seek + Write),
        kind: IntKind,
        values: &[T],
        nulls: Option<BitSlice<'_>>,
        opts: WriteColOpts,
    ) -> Result<PagedColumnWriteResult, FormatError> {
        let vals: Vec<i64> = values.iter().map(|&v| v.into()).collect();
        write_int_like_column(out, kind, &vals, nulls, opts)
    }

    let mut res = match input {
        ColumnInput::Null { len } => write_null_column(out, *len, opts),
        ColumnInput::Int8 { values, nulls } => {
            write_widened_i64(out, IntKind::Int8, values, *nulls, opts)
        }
        ColumnInput::Int16 { values, nulls } => {
            write_widened_i64(out, IntKind::Int16, values, *nulls, opts)
        }
        ColumnInput::Int32 { values, nulls } => {
            write_widened_i64(out, IntKind::Int32, values, *nulls, opts)
        }
        ColumnInput::Date32 { values, nulls } => {
            write_widened_i64(out, IntKind::Date32, values, *nulls, opts)
        }
        ColumnInput::Int64 { values, nulls } => {
            write_int_like_column(out, IntKind::Int64, values, *nulls, opts)
        }
        ColumnInput::TimestampMicros { values, nulls } => {
            let fits_i64 = values
                .iter()
                .enumerate()
                .all(|(i, &v)| nulls.is_some_and(|b| !b.is_set(i)) || micros_to_nanos(v).is_ok());
            if fits_i64 {
                let mut nanos = Vec::with_capacity(values.len());
                if let Some(bm) = nulls {
                    for (i, &v) in values.iter().enumerate() {
                        if bm.is_set(i) {
                            nanos.push(micros_to_nanos(v)?);
                        } else {
                            nanos.push(0);
                        }
                    }
                } else {
                    for &v in *values {
                        nanos.push(micros_to_nanos(v)?);
                    }
                }
                write_int_like_column(out, IntKind::TimestampMicros, &nanos, *nulls, opts)
            } else {
                let nanos_i128: Vec<i128> = values
                    .iter()
                    .enumerate()
                    .map(|(i, &v)| {
                        if nulls.is_none_or(|b| b.is_set(i)) {
                            micros_to_nanos_i128(v)
                        } else {
                            0
                        }
                    })
                    .collect();
                write_wide_i128_column(out, &nanos_i128, WideI128Kind::TimestampNanos, *nulls, opts)
            }
        }
        ColumnInput::UInt8 { values, nulls } => {
            write_widened_i64(out, IntKind::UInt8, values, *nulls, opts)
        }
        ColumnInput::UInt16 { values, nulls } => {
            write_widened_i64(out, IntKind::UInt16, values, *nulls, opts)
        }
        ColumnInput::UInt32 { values, nulls } => {
            write_widened_i64(out, IntKind::UInt32, values, *nulls, opts)
        }
        ColumnInput::Decimal128 {
            values,
            precision,
            scale,
            nulls,
        } => {
            let fits_i64 = values
                .iter()
                .enumerate()
                .all(|(i, &v)| nulls.is_some_and(|b| !b.is_set(i)) || i64::try_from(v).is_ok());
            if fits_i64 {
                let vals: Vec<i64> = values.iter().map(|&v| v as i64).collect();
                write_int_like_column(
                    out,
                    IntKind::NarrowDecimal {
                        precision: *precision,
                        scale: *scale,
                    },
                    &vals,
                    *nulls,
                    opts,
                )
            } else {
                write_wide_i128_column(
                    out,
                    values,
                    WideI128Kind::Decimal {
                        precision: *precision,
                        scale: *scale,
                    },
                    *nulls,
                    opts,
                )
            }
        }
        ColumnInput::UInt64 { values, nulls } => write_u64_column(out, values, *nulls, opts),
        ColumnInput::Float32 { values, nulls } => write_f32_column(out, values, *nulls, opts),
        ColumnInput::Float64 { values, nulls } => write_f64_column(out, values, *nulls, opts),
        ColumnInput::Bool { values, nulls } => write_bool_column(out, *values, *nulls, opts),
        ColumnInput::Utf8 { len, nulls, get } => {
            write_bytes_column(out, *len, |i| get.get(i), true, *nulls, opts)
        }
        ColumnInput::Binary { len, nulls, get } => {
            write_bytes_column(out, *len, |i| get.get(i), false, *nulls, opts)
        }
        ColumnInput::Variant {
            len,
            nulls,
            get,
            shred_page,
        } => write_variant_column(out, *len, |i| get.get(i), *nulls, *shred_page, opts),
    }?;
    if res.meta.dict.is_none() {
        res.bloom_filter = build_column_bloom(input);
    }
    Ok(res)
}

fn write_int_like_column(
    out: &mut (impl Seek + Write),
    kind: IntKind,
    vals: &[i64],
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
    let pfor_allowed = num_rows.min(page_rows) >= FL_BLOCK;
    let sample_ranges = sample_page_ranges(num_rows, page_rows);
    let explicit_codec = match codec_choice {
        CodecChoice::Explicit(_) => Some(codec_choice_to_page_codec(codec_choice, PageCodec::None)),
        CodecChoice::Auto => None,
    };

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
                    encode_nulls(ln, nulls, st, &mut buf);
                    let valid = |i: usize| nulls.is_none_or(|b| b.is_set(st + i));
                    match enc {
                        PageEncoding::ForBitPack => {
                            encode_i64_for_body(&vals[st..st + ln], valid, &mut buf)
                        }
                        PageEncoding::PforFastLanes1024 => {
                            encode_pfor_body(&vals[st..st + ln], valid, &mut buf)
                        }
                        PageEncoding::DeltaBitPack => {
                            encode_i64_delta_body(&vals[st..st + ln], valid, &mut buf)
                        }
                        PageEncoding::Rle => {
                            encode_i64_rle_body(&vals[st..st + ln], valid, &mut buf)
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

    let mut sink = PageSink::new(out, num_rows, page_rows, zstd_level(codec_choice))?
        .with_compression_policy(PageCompressionPolicy::from_options(codec_choice, profile));
    let mut stripe_min: Option<i64> = None;
    let mut stripe_max: Option<i64> = None;
    let mut raw = Vec::with_capacity(32 * 1024);

    for page_start in (0..num_rows).step_by(page_rows) {
        let len = (num_rows - page_start).min(page_rows);
        let slice = &vals[page_start..page_start + len];
        let bounds = page_ord_bounds(slice, nulls, page_start, &mut stripe_min, &mut stripe_max);
        let min_max = match bounds {
            Some((pmin, pmax)) => match kind {
                IntKind::NarrowDecimal { .. } => {
                    PageMinMax::I128(i128::from(pmin), i128::from(pmax))
                }
                _ => PageMinMax::I64(pmin, pmax),
            },
            None => PageMinMax::None,
        };

        raw.clear();
        let pnulls = encode_nulls(len, nulls, page_start, &mut raw);
        let all_null = pnulls as usize == len;
        let (page_enc, page_codec) = if all_null {
            (PageEncoding::Constant, PageCodec::None)
        } else if let Some((pmin, pmax)) = bounds
            && pmin == pmax
        {
            raw.extend_from_slice(&pmin.to_le_bytes());
            (PageEncoding::Constant, PageCodec::None)
        } else {
            let valid = |i: usize| nulls.is_none_or(|b| b.is_set(page_start + i));
            let mut emitted_enc = chosen_enc;
            match chosen_enc {
                PageEncoding::Plain => {
                    for &v in slice {
                        raw.extend_from_slice(&v.to_le_bytes());
                    }
                }
                PageEncoding::ForBitPack => encode_i64_for_body(slice, valid, &mut raw),
                PageEncoding::PforFastLanes1024 => encode_pfor_body(slice, valid, &mut raw),
                PageEncoding::DeltaBitPack => encode_i64_delta_body(slice, valid, &mut raw),
                PageEncoding::Rle => encode_i64_rle_body(slice, valid, &mut raw),
                PageEncoding::ByteStreamSplit => {
                    encode_byte_stream_split_body(slice.iter().map(|v| v.to_le_bytes()), &mut raw)
                }
                PageEncoding::DictBitPack => {
                    let page_codes = &dict_codes.as_ref().unwrap()[page_start..page_start + len];
                    let max_code = page_codes.iter().copied().max().unwrap_or(0);
                    let bw = bit_width_u64(u64::from(max_code));
                    let bp_bytes = 1 + (len * usize::from(bw)).div_ceil(8);
                    if try_encode_dict_rle_body(
                        page_codes,
                        nulls.is_some(),
                        valid,
                        bp_bytes,
                        &mut raw,
                    ) {
                        emitted_enc = PageEncoding::DictRle;
                    } else {
                        encode_dict_codes_body(page_codes, &mut raw);
                    }
                }
                _ => encode_i64_for_body(slice, valid, &mut raw),
            }
            (emitted_enc, chosen_codec)
        };

        sink.push(
            out,
            PagePayload {
                raw: &raw,
                encoding: page_enc,
                num_rows: len,
                null_count: pnulls,
                min_max,
                length_range: None,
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
        .and_then(|(dv, codes)| {
            build_page_dict_masks_with(
                codes,
                |row| nulls.is_none_or(|b| b.is_set(row)),
                page_rows,
                dv.len(),
            )
        });
    let bloom_filter = dict_vals.as_ref().and_then(|values| match kind {
        IntKind::Int32 | IntKind::Int64 | IntKind::Date32 => {
            build_stripe_bloom(non_null, values.iter().map(|v| xxh3_64(&v.to_le_bytes())))
        }
        IntKind::NarrowDecimal { .. } => build_stripe_bloom(
            non_null,
            values
                .iter()
                .map(|&v| xxh3_64(&i128::from(v).to_le_bytes())),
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
        min: stripe_min.map(|v| kind.to_format_scalar(v)),
        max: stripe_max.map(|v| kind.to_format_scalar(v)),
        hll,
        page_dict_masks,
        bloom_filter,
        length_range: None,
    })
}

#[cfg(feature = "test-utils")]
pub fn write_paged_column_with_pgi(
    out: &mut (impl Seek + Write),
    field: &GooseField,
    input: &ColumnInput<'_>,
    encoding_choice: EncodingChoice,
    codec_choice: CodecChoice,
    profile: EncoderProfile,
    page_rows: usize,
) -> Result<PagedColumnWriteResult, FormatError> {
    let mut res = write_paged_column(
        out,
        field,
        input,
        encoding_choice,
        codec_choice,
        profile,
        page_rows,
    )?;
    res.meta.page_index = write_block_span(out, &res.page_index_bytes)?;
    Ok(res)
}
