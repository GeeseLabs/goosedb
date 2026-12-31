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
//! binary per-page zone-map directory, adaptive Pareto-3page encoding selection, pure-Rust FSST
//! string pushdown, dictionary-level predicate pruning, and direct vectorized decode into
//! `goose_vector::Vector`.

mod alp;
mod bitpack;
mod encode;
mod encode_bytes;
mod fastlanes;
mod index;
mod int_like;
mod offsets;
mod pfor;
mod snappy;
mod variant;
mod zstd_dict;

use exn::Result;
use goose_ir::DataType;

pub use self::alp::decode_alp_f32_selected;
pub use self::alp::decode_alp_f32_to_buffer;
pub use self::alp::decode_alp_f64_selected;
pub use self::alp::decode_alp_f64_to_buffer;
pub use self::bitpack::PageDecompressor;
pub use self::bitpack::StripeDecomp;
pub use self::bitpack::bit_width_u64;
pub use self::bitpack::bitmap_from_le_bytes;
pub use self::bitpack::decode_null_header;
pub use self::bitpack::decode_null_header_selected;
pub use self::bitpack::low_bits_mask;
pub use self::bitpack::pack_u64_lanes;
pub use self::bitpack::read_packed_bits;
pub use self::bitpack::read_varint_u32;
pub use self::bitpack::unpack_bits_with;
pub use self::bitpack::unpack_u64_lanes;
pub use self::bitpack::unpack_u64_selected;
pub use self::bitpack::zigzag_decode;
pub(crate) use self::encode::write_block_span;
pub(crate) use self::encode::write_paged_column;
pub use self::fastlanes::FlCmp;
pub use self::fastlanes::FlPredicate;
pub use self::fastlanes::decode_fastlanes_1024;
pub use self::fastlanes::eval_fastlanes_1024_cmp_bitmap;
pub use self::fastlanes::unpack_fastlanes_1024_selected;
pub use self::index::PageEntry;
pub use self::index::PageIndex;
pub use self::index::PageLayout;
pub use self::index::PageMinMax;
pub use self::index::SubBlockEntry;
pub use self::int_like::IntLikeFill;
pub use self::int_like::IntLikeKind;
pub use self::offsets::DecodedPageOffsets;
pub use self::offsets::OffsetsBlock;
pub use self::offsets::OffsetsPageKind;
pub use self::pfor::PforPage;
pub use self::variant::BOOL as VARIANT_SHREDDED_BOOL;
pub use self::variant::DECIMAL as VARIANT_SHREDDED_DECIMAL;
pub use self::variant::FLOAT as VARIANT_SHREDDED_FLOAT;
pub use self::variant::INT as VARIANT_SHREDDED_INT;
pub use self::variant::MAX_COLUMNS as VARIANT_SHREDDED_MAX_COLUMNS;
pub use self::variant::MAX_ROWS as VARIANT_SHREDDED_MAX_ROWS;
pub use self::variant::STRING as VARIANT_SHREDDED_STRING;
pub use self::variant::UINT as VARIANT_SHREDDED_UINT;
use crate::IoError;
use crate::schema::PhysicalType;
use crate::stripe::BlockSpan;

pub const PAGE_ROWS: usize = 4_096;
/// Maximum uncompressed byte target per physical sub-block inside a large variable-width page.
pub(crate) const MAX_PAGE_SUB_BLOCK_BYTES: usize = 1 << 20;
pub const MAX_DICT_CARD: usize = 65_536;
/// Set in the leading entry count of a dictionary sidecar whose entries follow as
/// `[raw_len: u32][Zstd frame]` instead of inline. `MAX_DICT_CARD` leaves the bit free, and readers
/// that predate it reject such a sidecar for exceeding the cardinality limit.
pub const DICT_ENTRIES_ZSTD: u32 = 1 << 31;
/// Largest raw entry payload a dictionary sidecar is compressed from, and so the largest a reader
/// inflates one to.
pub const MAX_ZSTD_DICT_ENTRY_BYTES: usize = 64 << 20;
pub(crate) const PAGE_INDEX_MAGIC: &[u8; 4] = b"PGI1";
pub(crate) const PAGE_INDEX_VERSION: u16 = 1;
const PAGE_INDEX_HEADER_BYTES: usize = 16;
const PAGE_INDEX_FIXED_ENTRY_BYTES: u16 = 26;
const PAGE_INDEX_INCOMPAT_SUB_BLOCKS: u16 = 1 << 0;
const PAGE_INDEX_INCOMPAT_SPLIT_OFFSETS: u16 = 1 << 1;
const SUPPORTED_PAGE_INDEX_INCOMPAT_FLAGS: u16 =
    PAGE_INDEX_INCOMPAT_SUB_BLOCKS | PAGE_INDEX_INCOMPAT_SPLIT_OFFSETS;
const STAT_KIND_MINMAX: u8 = 1;
const STAT_KIND_SUB_BLOCKS: u8 = 2;
const SUB_BLOCK_ENTRY_BYTES: usize = 21;
/// Byte-string min/max bounds longer than `MAX_MINMAX_BYTES` are truncated to a 64-byte prefix
/// and marked with `MINMAX_BYTES_TRUNC_LO` / `MINMAX_BYTES_TRUNC_HI` in the page index.
/// Readers must decline exact/upper-bound pruning whenever truncation bits are set.
const MAX_MINMAX_BYTES: usize = 64;
const MINMAX_BYTES_TRUNC_LO: u8 = 1 << 0;
const MINMAX_BYTES_TRUNC_HI: u8 = 1 << 1;
pub const MAX_ZSTD_WINDOW_LOG: u32 = 22;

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
    pub fn is_narrow_decimal(&self, dt: &DataType) -> bool {
        matches!(dt, DataType::Decimal(..)) && self.physical_type == PhysicalType::Int64
    }

    pub fn validate_range(&self, data_start: u64, end: u64) -> Result<(), IoError> {
        if self.page_count == 0
            || self.data_offset < data_start
            || self
                .data_offset
                .checked_add(self.data_len)
                .is_none_or(|e| e > end)
        {
            exn::bail!(IoError::data_corruption(
                "Invalid Goose paged column bounds"
            ));
        }
        let check_span = |span: &BlockSpan, label: &str| -> Result<(), IoError> {
            if span.offset < data_start
                || span.compressed_len == 0
                || span.uncompressed_len == 0
                || span
                    .offset
                    .checked_add(u64::from(span.compressed_len))
                    .is_none_or(|e| e > end)
            {
                exn::bail!(IoError::data_corruption(format!(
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
}

impl PageEncoding {
    fn from_u8(v: u8) -> Result<Self, IoError> {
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
            _ => exn::bail!(IoError::data_corruption(format!(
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
    fn from_u8(v: u8) -> Result<Self, IoError> {
        Ok(match v {
            0 => Self::None,
            1 => Self::Lz4,
            2 => Self::Zstd,
            3 => Self::ZstdDict,
            4 => Self::Snappy,
            _ => exn::bail!(IoError::data_corruption(format!(
                "Unknown Goose page codec {v}"
            ))),
        })
    }
}

#[cfg(feature = "test-utils")]
pub(crate) mod test_utils {
    pub const MAX_PAGE_SUB_BLOCK_BYTES: usize = crate::paged::MAX_PAGE_SUB_BLOCK_BYTES;
    pub const PAGE_INDEX_MAGIC: &[u8; 4] = crate::paged::PAGE_INDEX_MAGIC;
    pub const PAGE_INDEX_VERSION: u16 = crate::paged::PAGE_INDEX_VERSION;
    pub use crate::paged::alp::decode_alp_f32_selected;
    pub use crate::paged::alp::decode_alp_f32_to_buffer;
    pub use crate::paged::alp::decode_alp_f64_selected;
    pub use crate::paged::alp::decode_alp_f64_to_buffer;
    pub use crate::paged::alp::try_encode_alp_f32_body;
    pub use crate::paged::alp::try_encode_alp_f64_body;
    pub use crate::paged::bitpack::bit_width_u64;
    pub use crate::paged::bitpack::compress_page;
    pub use crate::paged::bitpack::encode_null_header;
    pub use crate::paged::bitpack::low_bits_mask;
    pub use crate::paged::bitpack::pack_u64_lanes;
    pub use crate::paged::bitpack::unpack_u64_lanes;
    pub use crate::paged::bitpack::unpack_u64_selected;
    pub use crate::paged::encode::PagedColumnWriteResult;
    pub use crate::paged::encode::WriteColOpts;
    pub use crate::paged::encode::sample_page_ranges;
    pub use crate::paged::encode_bytes::dict_pays_off;
    pub use crate::paged::encode_bytes::dict_prefix_too_distinct;
    pub use crate::paged::encode_bytes::encode_dict_sidecar;
    pub use crate::paged::encode_bytes::encode_plain_page;
    pub use crate::paged::encode_bytes::encode_utf8_plain_body;
    pub use crate::paged::encode_bytes::spread_sample_too_distinct;

    /// Test wrapper that writes the column's deferred `PGI1` page index immediately after the
    /// column chunk.
    pub fn write_u64_column(
        out: &mut (impl std::io::Seek + std::io::Write),
        vals: &[u64],
        nulls: Option<&goose_vector::Bitmap>,
        opts: WriteColOpts,
    ) -> exn::Result<PagedColumnWriteResult, crate::IoError> {
        let mut res = crate::paged::encode::write_u64_column(out, vals, nulls, opts)?;
        res.meta.page_index = crate::paged::encode::write_block_span(out, &res.page_index_bytes)?;
        Ok(res)
    }

    /// Test wrapper that writes the column's deferred `PGI1` page index immediately after the
    /// column chunk so standalone paged-column tests can read it directly from `out`.
    pub fn write_paged_column(
        out: &mut (impl std::io::Seek + std::io::Write),
        field: &goose_ir::Field,
        vector: &goose_vector::Vector,
        encoding_choice: crate::encoding::EncodingChoice,
        codec_choice: crate::encoding::CodecChoice,
        profile: crate::EncoderProfile,
        page_rows: usize,
    ) -> exn::Result<PagedColumnWriteResult, crate::IoError> {
        let mut res = crate::paged::encode::write_paged_column(
            out,
            field,
            vector,
            encoding_choice,
            codec_choice,
            profile,
            page_rows,
        )?;
        res.meta.page_index = crate::paged::encode::write_block_span(out, &res.page_index_bytes)?;
        Ok(res)
    }

    /// Test wrapper that writes the column's deferred `PGI1` page index immediately after the
    /// column chunk.
    pub fn write_bytes_column<'a>(
        out: &mut (impl std::io::Seek + std::io::Write),
        num_rows: usize,
        get_row: impl Fn(usize) -> &'a [u8],
        is_utf8: bool,
        nulls: Option<&goose_vector::Bitmap>,
        opts: WriteColOpts,
    ) -> exn::Result<PagedColumnWriteResult, crate::IoError> {
        let mut res = crate::paged::encode_bytes::write_bytes_column(
            out, num_rows, get_row, is_utf8, nulls, opts,
        )?;
        res.meta.page_index = crate::paged::encode::write_block_span(out, &res.page_index_bytes)?;
        Ok(res)
    }
    pub use crate::paged::fastlanes::FL_BLOCK;
    pub use crate::paged::fastlanes::FlCmp;
    pub use crate::paged::fastlanes::FlPredicate;
    pub use crate::paged::fastlanes::PackedLanes;
    pub use crate::paged::fastlanes::decode_fastlanes_1024;
    pub use crate::paged::fastlanes::eval_fastlanes_1024_cmp_bitmap;
    pub use crate::paged::fastlanes::fastlanes_packed_len;
    pub use crate::paged::fastlanes::pack_fastlanes_1024;
    pub use crate::paged::fastlanes::unpack_fastlanes_1024_selected;
    pub use crate::paged::int_like::IntLikeKind;
    pub use crate::paged::pfor::PforPage;
    pub use crate::paged::pfor::encode_pfor_body;
}
