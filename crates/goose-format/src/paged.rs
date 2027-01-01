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

//! Paged column layout for `.goose` files (`FILE_VERSION = 1`): 4,096-row pages, extensible `PGI1`
//! binary per-page zone-map directory, pure wire-level page encoders & decoders (FOR, Delta, RLE,
//! PFOR-FastLanes-1024, ALP, BitPack, Plain, Dictionary, FSST, ZstdDict, Snappy, and `GOF1`
//! split-stream offsets).

mod alp;
mod bitpack;
mod column_input;
mod decode;
mod decode_bytes;
mod decode_page;
mod dict_rle;
mod encode;
mod encode_bytes;
mod encode_scalar;
mod fastlanes;
mod fetch_plan;
mod index;
mod int_like;
mod offsets;
mod offsets_view;
mod pfor;
mod snappy;
mod variant;
mod zstd_dict;

use exn::Result;

pub use self::alp::decode_alp_f32_into;
pub use self::alp::decode_alp_f32_selected_into;
pub use self::alp::decode_alp_f64_into;
pub use self::alp::decode_alp_f64_selected_into;
pub use self::alp::try_encode_alp_f32_body;
pub use self::alp::try_encode_alp_f64_body;
pub use self::bitpack::NullHeaderRaw;
pub use self::bitpack::PageDecompressor;
pub use self::bitpack::StripeDecomp;
pub use self::bitpack::ValidityMask;
pub use self::bitpack::bit_width_u64;
pub use self::bitpack::compress_page;
pub use self::bitpack::decode_null_header_raw;
pub use self::bitpack::encode_null_header_with;
pub use self::bitpack::low_bits_mask;
pub use self::bitpack::pack_u64_lanes;
pub use self::bitpack::read_packed_bits;
pub use self::bitpack::read_varint_u32;
pub use self::bitpack::unpack_bits_with;
pub use self::bitpack::unpack_u64_lanes;
pub use self::bitpack::unpack_u64_selected;
pub use self::bitpack::zigzag_decode;
pub use self::column_input::BitSlice;
pub use self::column_input::ByteSliceAccessor;
pub use self::column_input::ColumnInput;
pub use self::column_input::IntKind;
pub use self::column_input::VariantPageShredder;
pub use self::decode::ByteViewSink;
pub use self::decode::ConstantRaw;
pub use self::decode::ForBitPackPage;
pub(crate) use self::decode::INLINE_VIEW_MAX;
pub use self::decode::PageDecodeScratch;
pub use self::decode::PlainFixedPage;
pub use self::decode::SelectionWords;
pub(crate) use self::decode::decode_constant_raw;
pub(crate) use self::decode::decode_for_i64_into;
pub(crate) use self::decode::decode_for_u64_into;
pub(crate) use self::decode::decode_i64_delta_to_vec;
pub(crate) use self::decode::decode_i64_rle_to_vec;
pub use self::decode::decode_null_header_is_valid_out;
pub(crate) use self::decode::decode_null_header_selected_words;
pub(crate) use self::decode::decode_null_header_words;
pub(crate) use self::decode::decode_plain_fixed_into;
pub use self::decode::decompress_sub_block;
pub(crate) use self::decode::fill_plain_bool_words;
pub use self::decode::fill_selected_words_from_le_bytes;
pub use self::decode::fill_words_from_le_bytes;
pub use self::decode::for_bitpack_header;
pub(crate) use self::decode::gather_byte_stream_split_into;
pub(crate) use self::decode::words_from_le_bytes;
pub use self::decode_bytes::DictBitPackPage;
pub use self::decode_bytes::DictBytesView;
pub use self::decode_bytes::DictI64View;
pub use self::decode_bytes::DictSidecarEncoding;
pub use self::decode_bytes::decode_dict_codes_into;
pub use self::decode_bytes::decode_dict_codes_selected_into;
pub use self::decode_bytes::decode_dict_header;
pub use self::decode_bytes::decode_dict_header_kind;
pub use self::decode_bytes::decode_dict_i64s;
pub(crate) use self::decode_bytes::decode_plain_bytes_into;
pub(crate) use self::decode_bytes::decode_plain_bytes_selected_into;
pub(crate) use self::decode_bytes::parse_plain_bytes_header;
pub use self::decode_bytes::select_dict_codes_words;
pub use self::decode_bytes::select_unpacked_dict_codes_words;
pub use self::decode_bytes::visit_dict_bytes;
pub use self::decode_bytes::visit_dict_fsst_bytes;
pub use self::decode_bytes::visit_plain_bytes;
pub use self::decode_page::IntSliceOut;
pub use self::decode_page::PageDecodeOutput;
pub use self::decode_page::decode_byte_stream_split_with_output;
pub use self::decode_page::decode_page_with_output;
pub use self::decode_page::decode_pfor_with_output;
pub use self::decode_page::decode_plain_bytes_owned_with_output;
pub use self::decode_page::decode_utf8_fsst_with_output;
pub use self::dict_rle::DictRlePage;
pub use self::dict_rle::MAX_DICT_RLE_RUNS;
#[cfg(feature = "test-utils")]
pub use self::encode::PageCompressionPolicy;
#[cfg(feature = "test-utils")]
pub use self::encode::PagePayload;
#[cfg(feature = "test-utils")]
pub use self::encode::PageSink;
pub use self::encode::PagedColumnWriteResult;
pub use self::encode::WriteColOpts;
pub(crate) use self::encode::page_len;
pub use self::encode::sample_page_ranges;
pub use self::encode::write_block_span;
pub use self::encode::write_paged_column;
#[cfg(feature = "test-utils")]
pub use self::encode::write_paged_column_with_pgi;
pub use self::encode_bytes::dict_pays_off;
pub use self::encode_bytes::dict_prefix_too_distinct;
#[cfg(feature = "test-utils")]
pub use self::encode_bytes::encode_dict_codes_body;
pub use self::encode_bytes::encode_dict_sidecar;
#[cfg(feature = "test-utils")]
pub use self::encode_bytes::encode_plain_page;
pub use self::encode_bytes::encode_utf8_plain_body;
pub use self::encode_bytes::spread_sample_too_distinct;
#[cfg(feature = "test-utils")]
pub use self::encode_bytes::write_bytes_column_with_pgi;
#[cfg(feature = "test-utils")]
pub use self::encode_scalar::write_u64_column_with_pgi;
pub use self::fastlanes::FL_BLOCK;
pub use self::fastlanes::FlCmp;
pub use self::fastlanes::FlPredicate;
pub use self::fastlanes::PackedLanes;
pub use self::fastlanes::decode_fastlanes_1024;
pub use self::fastlanes::eval_fastlanes_1024_cmp_words;
pub use self::fastlanes::fastlanes_packed_len;
pub use self::fastlanes::pack_fastlanes_1024;
pub use self::fastlanes::unpack_fastlanes_1024_selected;
pub use self::fetch_plan::ByteFetchRange;
pub use self::fetch_plan::CoalescedFetchWindow;
pub use self::fetch_plan::FETCH_COALESCE_GAP_BYTES;
pub use self::fetch_plan::FETCH_MAX_COALESCED_SPAN_BYTES;
pub use self::fetch_plan::PageFetchPlan;
pub use self::fetch_plan::PageFetchStrategy;
pub use self::fetch_plan::PageRowSelection;
pub use self::fetch_plan::RowLookupItem;
pub use self::fetch_plan::StripeRowSelection;
pub use self::fetch_plan::coalesce_fetch_ranges;
pub use self::fetch_plan::group_stripe_rows_by_page;
pub use self::fetch_plan::plan_page_fetch;
pub use self::fetch_plan::resolve_stripe_rows;
pub use self::index::PageEntry;
pub use self::index::PageIndex;
pub use self::index::PageLayout;
pub use self::index::PageMinMax;
pub use self::index::SubBlockEntry;
pub use self::int_like::encode_i64_delta_body;
pub use self::int_like::encode_i64_for_body;
pub use self::int_like::encode_i64_rle_body;
pub use self::int_like::encode_u64_for_body;
pub use self::offsets::DecodedPageOffsets;
pub(crate) use self::offsets::OFFSETS_MAGIC;
pub(crate) use self::offsets::OFFSETS_VERSION;
pub use self::offsets::OffsetsBlock;
#[cfg(feature = "test-utils")]
pub use self::offsets::OffsetsBlockBuilder;
pub use self::offsets::OffsetsBoolOut;
pub use self::offsets::OffsetsLengthOut;
pub use self::offsets::OffsetsPageKind;
pub use self::offsets::PAGE_FLAG_TILE_PREFIX;
pub use self::offsets_view::OffsetsPageView;
pub use self::pfor::PforExceptionCursor;
pub use self::pfor::PforPage;
pub(crate) use self::pfor::decode_pfor_into;
pub(crate) use self::pfor::decode_pfor_selected_into;
pub use self::pfor::encode_pfor_body;
pub(crate) use self::pfor::eval_pfor_predicate_words;
pub use self::variant::DecodedShredColumn;
pub use self::variant::DecodedShredValues;
pub use self::variant::DecodedShreddedVariantPage;
pub use self::variant::ShredScalar;
pub use self::variant::VARIANT_SHRED_MAX_ROWS;
pub(crate) use self::variant::decode_shredded_variant_page;
pub use self::variant::encode_shredded_variant_page;
pub use self::variant::select_frequent_shred_fields;
use crate::FormatError;
pub use crate::length_stats::LENGTH_RANGE_PAYLOAD_BYTES;
pub use crate::length_stats::LengthRange;
use crate::schema::GooseField;
use crate::schema::GooseLogicalType;
use crate::schema::PhysicalType;
use crate::stripe::BlockSpan;

pub const PAGE_ROWS: usize = 4_096;
/// Maximum uncompressed byte target per physical sub-block inside a large variable-width page.
pub const MAX_PAGE_SUB_BLOCK_BYTES: usize = 1 << 20;
pub const MAX_DICT_CARD: usize = 65_536;
/// Set in the leading entry count of a dictionary sidecar whose entries follow as
/// `[raw_len: u32][Zstd frame]` instead of inline. Mutually exclusive with [`DICT_ENTRIES_FSST`].
pub const DICT_ENTRIES_ZSTD: u32 = 1 << 31;
/// Set in the leading entry count of a byte/UTF-8 dictionary sidecar whose entries follow as
/// `[offsets: u32 × (count + 1)][fsst_encoded_bytes]` using the chunk's `StreamKind::FsstTable`.
/// Mutually exclusive with [`DICT_ENTRIES_ZSTD`].
pub const DICT_ENTRIES_FSST: u32 = 1 << 30;
/// Reserved flag bits (`17..=29`) in the 4-byte dictionary sidecar header; must be zero.
pub const DICT_HEADER_RESERVED_MASK: u32 = 0x3FFE_0000;
/// Entry count bits (`0..=16`) in the 4-byte dictionary sidecar header (`<= MAX_DICT_CARD`).
pub const DICT_HEADER_COUNT_MASK: u32 = 0x0001_FFFF;
/// Largest raw entry payload a dictionary sidecar is compressed from.
pub(crate) const MAX_ZSTD_DICT_ENTRY_BYTES: usize = 64 << 20;
pub const PAGE_INDEX_MAGIC: &[u8; 4] = b"PGI1";
pub const PAGE_INDEX_VERSION: u16 = 1;
const PAGE_INDEX_HEADER_BYTES: usize = 16;
const PAGE_INDEX_FIXED_ENTRY_BYTES: u16 = 26;
const PAGE_INDEX_INCOMPAT_SUB_BLOCKS: u16 = 1 << 0;
const PAGE_INDEX_INCOMPAT_SPLIT_OFFSETS: u16 = 1 << 1;
const SUPPORTED_PAGE_INDEX_INCOMPAT_FLAGS: u16 =
    PAGE_INDEX_INCOMPAT_SUB_BLOCKS | PAGE_INDEX_INCOMPAT_SPLIT_OFFSETS;
const STAT_KIND_MINMAX: u8 = 1;
const STAT_KIND_SUB_BLOCKS: u8 = 2;
const STAT_KIND_LENGTH_RANGE: u8 = 3;
const SUB_BLOCK_ENTRY_BYTES: usize = 21;
/// Byte-string min/max bounds longer than `MAX_MINMAX_BYTES` are truncated to a 64-byte prefix.
pub(crate) const MAX_MINMAX_BYTES: usize = 64;
pub(crate) const MINMAX_BYTES_TRUNC_LO: u8 = 1 << 0;
pub(crate) const MINMAX_BYTES_TRUNC_HI: u8 = 1 << 1;
pub(crate) const MAX_ZSTD_WINDOW_LOG: u32 = 22;

#[derive(Clone, Debug)]
pub struct PagedColumnMeta {
    pub data_offset: u64,
    pub data_len: u64,
    pub page_index: BlockSpan,
    pub dict: Option<BlockSpan>,
    pub fsst: Option<BlockSpan>,
    pub zstd_dict: Option<BlockSpan>,
    pub offsets: Option<BlockSpan>,
    pub page_count: u32,
    pub physical_type: PhysicalType,
}

impl PagedColumnMeta {
    #[inline]
    pub fn is_narrow_decimal_field(&self, field: &GooseField) -> bool {
        matches!(field.logical_type, GooseLogicalType::Decimal { .. })
            && self.physical_type == PhysicalType::Int64
    }

    pub fn validate_range(&self, data_start: u64, end: u64) -> Result<(), FormatError> {
        self.validate_range_allow_empty(data_start, end, false)
    }

    pub fn validate_range_allow_empty(
        &self,
        data_start: u64,
        end: u64,
        allow_empty: bool,
    ) -> Result<(), FormatError> {
        if self.page_count == 0 {
            if !allow_empty
                || self.data_len != 0
                || self.data_offset < data_start
                || self.data_offset > end
                || self.dict.is_some()
                || self.fsst.is_some()
                || self.zstd_dict.is_some()
                || self.offsets.is_some()
            {
                exn::bail!(FormatError::data_corruption(
                    "Invalid Goose paged column bounds"
                ));
            }
        } else if self.data_offset < data_start
            || self
                .data_offset
                .checked_add(self.data_len)
                .is_none_or(|e| e > end)
        {
            exn::bail!(FormatError::data_corruption(
                "Invalid Goose paged column bounds"
            ));
        }
        let check_span = |span: &BlockSpan, label: &str| -> Result<(), FormatError> {
            if span.offset < data_start
                || span.compressed_len == 0
                || span.uncompressed_len == 0
                || span
                    .offset
                    .checked_add(u64::from(span.compressed_len))
                    .is_none_or(|e| e > end)
            {
                exn::bail!(FormatError::data_corruption(format!(
                    "Invalid Goose {label} span"
                )));
            }
            Ok(())
        };
        check_span(&self.page_index, "page index")?;
        if let Some(span) = &self.dict {
            check_span(span, "dictionary")?;
        }
        if let Some(span) = &self.fsst {
            check_span(span, "fsst table")?;
        }
        if let Some(span) = &self.zstd_dict {
            check_span(span, "zstd dict")?;
        }
        if let Some(span) = &self.offsets {
            check_span(span, "offsets")?;
        }
        Ok(())
    }

    pub fn storage_bytes(&self) -> u64 {
        let mut total = self
            .data_len
            .saturating_add(u64::from(self.page_index.compressed_len));
        if let Some(s) = &self.dict {
            total = total.saturating_add(u64::from(s.compressed_len));
        }
        if let Some(s) = &self.fsst {
            total = total.saturating_add(u64::from(s.compressed_len));
        }
        if let Some(s) = &self.zstd_dict {
            total = total.saturating_add(u64::from(s.compressed_len));
        }
        if let Some(s) = &self.offsets {
            total = total.saturating_add(u64::from(s.compressed_len));
        }
        total
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum PageEncoding {
    Constant = 0,
    Plain = 1,
    ForBitPack = 2,
    DeltaBitPack = 3,
    Rle = 4,
    DictBitPack = 5,
    Fsst = 6,
    SubBlocks = 8,
    ByteStreamSplit = 9,
    /// Patched frame-of-reference over 1,024-lane transposed bit-packing (see `pfor`).
    PforFastLanes1024 = 10,
    /// Adaptive lossless decimal-scaled floating-point codec (`f32`/`f64`; see `alp`).
    AlpFloat = 11,
    /// Typed object fields followed by a sparse residual plain Variant payload.
    VariantShredded = 12,
    /// Clustered run-length dictionary codes (`[num_runs: u16][code_bw:
    /// u8][0][run_ends][run_codes]`).
    DictRle = 13,
}

impl PageEncoding {
    /// Returns true for random-access algebraic encodings that support O(1) sub-page tile seeking
    /// when stored with `PageCodec::None`.
    #[inline]
    pub const fn is_random_access_algebraic(self) -> bool {
        matches!(
            self,
            Self::Constant
                | Self::ForBitPack
                | Self::DictBitPack
                | Self::Fsst
                | Self::PforFastLanes1024
                | Self::AlpFloat
                | Self::DictRle
        )
    }

    fn from_u8(v: u8) -> Result<Self, FormatError> {
        Ok(match v {
            0 => Self::Constant,
            1 => Self::Plain,
            2 => Self::ForBitPack,
            3 => Self::DeltaBitPack,
            4 => Self::Rle,
            5 => Self::DictBitPack,
            6 => Self::Fsst,
            8 => Self::SubBlocks,
            9 => Self::ByteStreamSplit,
            10 => Self::PforFastLanes1024,
            11 => Self::AlpFloat,
            12 => Self::VariantShredded,
            13 => Self::DictRle,
            _ => exn::bail!(FormatError::data_corruption(format!(
                "Unknown Goose page encoding {v}"
            ))),
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum PageCodec {
    None = 0,
    Lz4 = 1,
    Zstd = 2,
    ZstdDict = 3,
    Snappy = 4,
}

impl PageCodec {
    fn from_u8(v: u8) -> Result<Self, FormatError> {
        Ok(match v {
            0 => Self::None,
            1 => Self::Lz4,
            2 => Self::Zstd,
            3 => Self::ZstdDict,
            4 => Self::Snappy,
            _ => exn::bail!(FormatError::data_corruption(format!(
                "Unknown Goose page codec {v}"
            ))),
        })
    }
}
