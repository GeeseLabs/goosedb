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
mod decode;
mod decode_bytes;
mod encode;
mod encode_bytes;
mod fastlanes;
mod index;
mod int_like;
mod lengths;
mod pfor;
mod pruning;
mod snappy;
mod variant;
mod wire_codec;
mod zstd_dict;

use exn::Result;
use goose_ir::DataType;

pub use self::bitpack::PageDecompressor;
pub use self::bitpack::StripeDecomp;
pub(crate) use self::bitpack::bit_width_u64;
pub(crate) use self::bitpack::pack_u64_lanes;
pub(crate) use self::bitpack::unpack_u64_lanes;
pub use self::decode::ColumnDecodeContext;
pub use self::decode::PageDecodeScratch;
pub use self::decode::PagePredicates;
pub use self::decode::decode_page;
pub use self::decode::decode_page_selected;
pub use self::decode::decode_sub_block_raw;
pub use self::decode::decode_sub_blocks;
pub use self::decode::eval_page_predicates;
pub use self::decode::precompute_dict_pred_mask;
pub use self::decode_bytes::SharedDict;
pub use self::decode_bytes::decode_dict_vector;
pub use self::decode_bytes::decode_plain_bytes_owned;
pub(crate) use self::encode::write_block_span;
pub(crate) use self::encode::write_paged_column;
pub use self::index::PageEntry;
pub use self::index::PageIndex;
pub use self::index::PageLayout;
pub use self::index::PageMinMax;
pub use self::index::SubBlockEntry;
pub use self::lengths::DecodedLengthPage;
pub use self::lengths::LENGTH_REGION_MAGIC;
pub use self::lengths::LENGTH_REGION_VERSION;
pub use self::lengths::LengthRegion;
pub use self::lengths::encode_length_region;
pub use self::pruning::page_pruned_by_predicates;
pub use self::wire_codec::FormatWireColumnCodec;
use super::stripe;
use super::stripe::BlockSpan;
use crate::IoError;
use crate::schema::PhysicalType;

pub const PAGE_ROWS: usize = 4_096;
/// Maximum uncompressed byte target per physical sub-block inside a large variable-width page.
pub(crate) const MAX_PAGE_SUB_BLOCK_BYTES: usize = 1 << 20;
const MAX_DICT_CARD: usize = 65_536;
/// Set in the leading entry count of a dictionary sidecar whose entries follow as
/// `[raw_len: u32][Zstd frame]` instead of inline. `MAX_DICT_CARD` leaves the bit free, and readers
/// that predate it reject such a sidecar for exceeding the cardinality limit.
const DICT_ENTRIES_ZSTD: u32 = 1 << 31;
/// Largest raw entry payload a dictionary sidecar is compressed from, and so the largest a reader
/// inflates one to.
const MAX_ZSTD_DICT_ENTRY_BYTES: usize = 64 << 20;
pub(crate) const PAGE_INDEX_MAGIC: &[u8; 4] = b"PGI1";
pub(crate) const PAGE_INDEX_VERSION: u16 = 1;
const PAGE_INDEX_HEADER_BYTES: usize = 16;
const PAGE_INDEX_FIXED_ENTRY_BYTES: u16 = 26;
const PAGE_INDEX_INCOMPAT_SUB_BLOCKS: u16 = 1 << 0;
const SUPPORTED_PAGE_INDEX_INCOMPAT_FLAGS: u16 = PAGE_INDEX_INCOMPAT_SUB_BLOCKS;
const STAT_KIND_MINMAX: u8 = 1;
const STAT_KIND_SUB_BLOCKS: u8 = 2;
const SUB_BLOCK_ENTRY_BYTES: usize = 21;
/// Byte-string min/max bounds longer than `MAX_MINMAX_BYTES` are truncated to a 64-byte prefix
/// and marked with `MINMAX_BYTES_TRUNC_LO` / `MINMAX_BYTES_TRUNC_HI` in the page index.
/// Readers must decline exact/upper-bound pruning whenever truncation bits are set.
const MAX_MINMAX_BYTES: usize = 64;
const MINMAX_BYTES_TRUNC_LO: u8 = 1 << 0;
const MINMAX_BYTES_TRUNC_HI: u8 = 1 << 1;
const MAX_ZSTD_WINDOW_LOG: u32 = 22;

#[derive(Clone, Debug)]
pub struct PagedColumnMeta {
    pub data_offset: u64,
    pub data_len: u64,
    pub page_index: BlockSpan,
    pub dict: Option<BlockSpan>,
    pub fsst: Option<BlockSpan>,
    pub zstd_dict: Option<BlockSpan>,
    pub length: Option<BlockSpan>,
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
        if let Some(span) = &self.length {
            check_span(span, "length region")?;
        }
        Ok(())
    }

    /// Bytes a normal scan of this chunk reads: page data, sidecars, page index and skip
    /// indexes, excluding the optional length region (which only length-only scans fetch).
    pub fn scan_storage_bytes(&self) -> u64 {
        self.storage_bytes().saturating_sub(
            self.length
                .as_ref()
                .map_or(0, |s| u64::from(s.compressed_len)),
        )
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
        if let Some(s) = &self.length {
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
    Frame = 7,
    SubBlocks = 8,
    ByteStreamSplit = 9,
    /// Patched frame-of-reference over 1,024-lane transposed bit-packing (see `pfor`).
    PforFastLanes1024 = 10,
    /// Adaptive lossless decimal-scaled floating-point codec (`f32`/`f64`; see `alp`).
    AlpFloat = 11,
    /// Typed object fields followed by a sparse residual Variant frame.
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
            7 => Self::Frame,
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
    pub const MAX_PAGE_SUB_BLOCK_BYTES: usize = super::MAX_PAGE_SUB_BLOCK_BYTES;
    pub const PAGE_INDEX_MAGIC: &[u8; 4] = super::PAGE_INDEX_MAGIC;
    pub const PAGE_INDEX_VERSION: u16 = super::PAGE_INDEX_VERSION;
    pub use super::alp::decode_alp_f32_selected;
    pub use super::alp::decode_alp_f32_to_buffer;
    pub use super::alp::decode_alp_f64_selected;
    pub use super::alp::decode_alp_f64_to_buffer;
    pub use super::alp::try_encode_alp_f32_body;
    pub use super::alp::try_encode_alp_f64_body;
    pub use super::bitpack::bit_width_u64;
    pub use super::bitpack::compress_page;
    pub use super::bitpack::encode_null_header;
    pub use super::bitpack::low_bits_mask;
    pub use super::bitpack::pack_u64_lanes;
    pub use super::bitpack::unpack_u64_lanes;
    pub use super::bitpack::unpack_u64_selected;
    pub use super::decode::decode_byte_stream_split;
    pub use super::decode_bytes::decode_dict_codes;
    pub use super::decode_bytes::decode_dict_codes_selected;
    pub use super::encode::PagedColumnWriteResult;
    pub use super::encode::WriteColOpts;
    pub use super::encode::sample_page_ranges;
    pub use super::encode::write_paged_column;
    pub use super::encode::write_u64_column;
    pub use super::encode_bytes::dict_pays_off;
    pub use super::encode_bytes::dict_prefix_too_distinct;
    pub use super::encode_bytes::encode_dict_sidecar;
    pub use super::encode_bytes::encode_plain_page;
    pub use super::encode_bytes::encode_utf8_plain_body;
    pub use super::encode_bytes::spread_sample_too_distinct;
    pub use super::encode_bytes::write_bytes_column;
    pub use super::fastlanes::FL_BLOCK;
    pub use super::fastlanes::FlCmp;
    pub use super::fastlanes::FlPredicate;
    pub use super::fastlanes::PackedLanes;
    pub use super::fastlanes::decode_fastlanes_1024;
    pub use super::fastlanes::eval_fastlanes_1024_cmp_bitmap;
    pub use super::fastlanes::fastlanes_packed_len;
    pub use super::fastlanes::pack_fastlanes_1024;
    pub use super::fastlanes::unpack_fastlanes_1024_selected;
    pub use super::int_like::IntLikeKind;
    pub use super::pfor::PforPage;
    pub use super::pfor::decode_pfor_selected;
    pub use super::pfor::decode_pfor_to_vector;
    pub use super::pfor::encode_pfor_body;
    pub use super::pfor::eval_pfor_predicates;
    pub use super::pfor::pfor_supports_predicate;
}
