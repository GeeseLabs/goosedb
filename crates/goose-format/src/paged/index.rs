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

use exn::Result;

use crate::FormatError;
use crate::length_stats::LengthRange;
use crate::paged::PAGE_INDEX_FIXED_ENTRY_BYTES;
use crate::paged::PAGE_INDEX_HEADER_BYTES;
use crate::paged::PAGE_INDEX_INCOMPAT_SPLIT_OFFSETS;
use crate::paged::PAGE_INDEX_INCOMPAT_SUB_BLOCKS;
use crate::paged::PAGE_INDEX_MAGIC;
use crate::paged::PAGE_INDEX_VERSION;
use crate::paged::PageCodec;
use crate::paged::PageEncoding;
use crate::paged::STAT_KIND_LENGTH_RANGE;
use crate::paged::STAT_KIND_MINMAX;
use crate::paged::STAT_KIND_SUB_BLOCKS;
use crate::paged::SUB_BLOCK_ENTRY_BYTES;
use crate::paged::SUPPORTED_PAGE_INDEX_INCOMPAT_FLAGS;

/// Per-page min/max zone-map statistics stored inside `PGI1` TLV stats blocks.
///
/// Byte-string truncation rule for [`PageMinMax::Bytes`]:
/// - Values `<= MAX_MINMAX_BYTES` (64 bytes) are stored verbatim with `truncated_flags = 0`.
/// - Values `> MAX_MINMAX_BYTES` are truncated to a 64-byte prefix and set `MINMAX_BYTES_TRUNC_LO`
///   (bit 0) and/or `MINMAX_BYTES_TRUNC_HI` (bit 1).
/// - Readers only prune with `Bytes` when `truncated_flags == 0`, so future writers may adjust
///   truncation limits without breaking older readers.
#[derive(Clone, Debug, PartialEq)]
pub enum PageMinMax {
    None,
    I64(i64, i64),
    U64(u64, u64),
    I128(i128, i128),
    F64(f64, f64),
    Bool(bool, bool),
    Bytes {
        lo: Vec<u8>,
        hi: Vec<u8>,
        truncated_flags: u8,
    },
}

impl PageMinMax {
    fn kind_tag(&self) -> u8 {
        match self {
            Self::None => 0,
            Self::I64(..) => 1,
            Self::U64(..) => 2,
            Self::I128(..) => 3,
            Self::F64(..) => 4,
            Self::Bool(..) => 5,
            Self::Bytes { .. } => 6,
        }
    }

    fn encode_payload(&self, out: &mut Vec<u8>) {
        out.push(self.kind_tag());
        match self {
            Self::None => {}
            Self::I64(lo, hi) => {
                out.extend_from_slice(&lo.to_le_bytes());
                out.extend_from_slice(&hi.to_le_bytes());
            }
            Self::U64(lo, hi) => {
                out.extend_from_slice(&lo.to_le_bytes());
                out.extend_from_slice(&hi.to_le_bytes());
            }
            Self::I128(lo, hi) => {
                out.extend_from_slice(&lo.to_le_bytes());
                out.extend_from_slice(&hi.to_le_bytes());
            }
            Self::F64(lo, hi) => {
                out.extend_from_slice(&lo.to_bits().to_le_bytes());
                out.extend_from_slice(&hi.to_bits().to_le_bytes());
            }
            Self::Bool(lo, hi) => {
                out.push(u8::from(*lo));
                out.push(u8::from(*hi));
            }
            Self::Bytes {
                lo,
                hi,
                truncated_flags,
            } => {
                out.push(*truncated_flags);
                out.extend_from_slice(&(lo.len() as u16).to_le_bytes());
                out.extend_from_slice(lo);
                out.extend_from_slice(&(hi.len() as u16).to_le_bytes());
                out.extend_from_slice(hi);
            }
        }
    }

    /// Decode a min/max TLV payload slice. Unknown future tags return `PageMinMax::None`
    /// so older readers skip unrecognized bound encodings conservatively without failing.
    fn decode_payload(src: &[u8]) -> Result<Self, FormatError> {
        let Some((&tag, rest)) = src.split_first() else {
            exn::bail!(FormatError::data_corruption("Truncated page min/max tag"));
        };
        let mut pos = 0usize;
        let read_exact = |pos: &mut usize, n: usize| -> Result<&[u8], FormatError> {
            let end = pos
                .checked_add(n)
                .filter(|&e| e <= rest.len())
                .ok_or_else(|| FormatError::data_corruption("Truncated page min/max payload"))?;
            let slice = &rest[*pos..end];
            *pos = end;
            Ok(slice)
        };
        let parsed = match tag {
            0 => Self::None,
            1 => {
                let lo = i64::from_le_bytes(read_exact(&mut pos, 8)?.try_into().unwrap());
                let hi = i64::from_le_bytes(read_exact(&mut pos, 8)?.try_into().unwrap());
                Self::I64(lo, hi)
            }
            2 => {
                let lo = u64::from_le_bytes(read_exact(&mut pos, 8)?.try_into().unwrap());
                let hi = u64::from_le_bytes(read_exact(&mut pos, 8)?.try_into().unwrap());
                Self::U64(lo, hi)
            }
            3 => {
                let lo = i128::from_le_bytes(read_exact(&mut pos, 16)?.try_into().unwrap());
                let hi = i128::from_le_bytes(read_exact(&mut pos, 16)?.try_into().unwrap());
                Self::I128(lo, hi)
            }
            4 => {
                let lo = f64::from_bits(u64::from_le_bytes(
                    read_exact(&mut pos, 8)?.try_into().unwrap(),
                ));
                let hi = f64::from_bits(u64::from_le_bytes(
                    read_exact(&mut pos, 8)?.try_into().unwrap(),
                ));
                if lo.is_nan() || hi.is_nan() {
                    exn::bail!(FormatError::data_corruption("NaN in page min/max bounds"));
                }
                Self::F64(lo, hi)
            }
            5 => {
                let b = read_exact(&mut pos, 2)?;
                Self::Bool(b[0] != 0, b[1] != 0)
            }
            6 => {
                let truncated_flags = read_exact(&mut pos, 1)?[0];
                let lo_len = usize::from(u16::from_le_bytes(
                    read_exact(&mut pos, 2)?.try_into().unwrap(),
                ));
                let lo = read_exact(&mut pos, lo_len)?.to_vec();
                let hi_len = usize::from(u16::from_le_bytes(
                    read_exact(&mut pos, 2)?.try_into().unwrap(),
                ));
                let hi = read_exact(&mut pos, hi_len)?.to_vec();
                Self::Bytes {
                    lo,
                    hi,
                    truncated_flags,
                }
            }
            _ => return Ok(Self::None),
        };
        if pos != rest.len() {
            exn::bail!(FormatError::data_corruption(
                "Trailing bytes in page min/max TLV payload"
            ));
        }
        Ok(parsed)
    }
}

/// Physical byte-capped sub-block inside a large variable-width `PageEncoding::SubBlocks` page.
/// Row-aligned page granules remain unchanged across columns while physical I/O and decode stay
/// bounded at `<= MAX_PAGE_SUB_BLOCK_BYTES` (or 1 row if a single value exceeds 1 MiB).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SubBlockEntry {
    pub rel_offset: u32,
    pub compressed_len: u32,
    pub uncompressed_len: u32,
    pub crc32: u32,
    pub num_rows: u32,
    pub codec: PageCodec,
}

/// Physical storage layout of a single `PGI1` page entry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PageLayout {
    Single {
        encoding: PageEncoding,
        codec: PageCodec,
    },
    SubBlocks(Box<[SubBlockEntry]>),
}

#[derive(Clone, Debug)]
pub struct PageEntry {
    pub rel_offset: u32,
    pub compressed_len: u32,
    pub uncompressed_len: u32,
    pub crc32: u32,
    pub num_rows: u32,
    pub null_count: u32,
    pub layout: PageLayout,
    pub min_max: PageMinMax,
    pub length_range: Option<LengthRange>,
}

impl PageEntry {
    #[inline]
    pub fn encoding(&self) -> PageEncoding {
        match self.layout {
            PageLayout::Single { encoding, .. } => encoding,
            PageLayout::SubBlocks(_) => PageEncoding::SubBlocks,
        }
    }

    #[inline]
    pub fn codec(&self) -> PageCodec {
        match self.layout {
            PageLayout::Single { codec, .. } => codec,
            PageLayout::SubBlocks(_) => PageCodec::None,
        }
    }

    #[inline]
    pub fn sub_blocks(&self) -> &[SubBlockEntry] {
        match &self.layout {
            PageLayout::Single { .. } => &[],
            PageLayout::SubBlocks(sub_blocks) => sub_blocks,
        }
    }
}

#[derive(Clone, Debug)]
pub struct PageIndex {
    pub pages: Vec<PageEntry>,
    pub split_offsets: bool,
}

impl PageIndex {
    /// Serializes the index. Fails instead of writing a page whose stats block, and therefore its
    /// required sub-block directory, does not fit the format's `u16` length field.
    pub fn encode(&self) -> Result<Vec<u8>, FormatError> {
        let has_sub_blocks = self
            .pages
            .iter()
            .any(|p| matches!(p.layout, PageLayout::SubBlocks(_)));
        let mut incompat_flags = if has_sub_blocks {
            PAGE_INDEX_INCOMPAT_SUB_BLOCKS
        } else {
            0u16
        };
        if self.split_offsets {
            incompat_flags |= PAGE_INDEX_INCOMPAT_SPLIT_OFFSETS;
        }
        let mut out = Vec::with_capacity(PAGE_INDEX_HEADER_BYTES + self.pages.len() * 48);
        out.extend_from_slice(PAGE_INDEX_MAGIC);
        out.extend_from_slice(&PAGE_INDEX_VERSION.to_le_bytes());
        out.extend_from_slice(&PAGE_INDEX_FIXED_ENTRY_BYTES.to_le_bytes());
        out.extend_from_slice(&incompat_flags.to_le_bytes());
        out.extend_from_slice(&0u16.to_le_bytes()); // compat_flags
        out.extend_from_slice(&(self.pages.len() as u32).to_le_bytes());
        let mut tlv_buf = Vec::with_capacity(140);
        let mut stats_block = Vec::with_capacity(256);
        for p in &self.pages {
            out.extend_from_slice(&p.rel_offset.to_le_bytes());
            out.extend_from_slice(&p.compressed_len.to_le_bytes());
            out.extend_from_slice(&p.uncompressed_len.to_le_bytes());
            out.extend_from_slice(&p.crc32.to_le_bytes());
            out.extend_from_slice(&p.num_rows.to_le_bytes());
            out.extend_from_slice(&p.null_count.to_le_bytes());
            out.push(p.encoding() as u8);
            out.push(p.codec() as u8);
            stats_block.clear();
            if !matches!(p.min_max, PageMinMax::None) {
                tlv_buf.clear();
                p.min_max.encode_payload(&mut tlv_buf);
                if let Ok(stat_len) = u16::try_from(tlv_buf.len())
                    && stat_len > 0
                {
                    stats_block.push(STAT_KIND_MINMAX);
                    stats_block.extend_from_slice(&stat_len.to_le_bytes());
                    stats_block.extend_from_slice(&tlv_buf);
                }
            }
            if let Some(length_range) = &p.length_range {
                tlv_buf.clear();
                length_range.encode_payload(&mut tlv_buf);
                let stat_len = u16::try_from(tlv_buf.len()).expect("fixed 17-byte length range");
                stats_block.push(STAT_KIND_LENGTH_RANGE);
                stats_block.extend_from_slice(&stat_len.to_le_bytes());
                stats_block.extend_from_slice(&tlv_buf);
            }
            if let PageLayout::SubBlocks(sub_blocks) = &p.layout
                && !sub_blocks.is_empty()
            {
                let payload_len = 2 + sub_blocks.len() * SUB_BLOCK_ENTRY_BYTES;
                let (Ok(sub_cnt), Ok(stat_len)) =
                    (u16::try_from(sub_blocks.len()), u16::try_from(payload_len))
                else {
                    exn::bail!(FormatError::internal(format!(
                        "Goose page has {} sub-blocks; the page index directory holds at most {}",
                        sub_blocks.len(),
                        (usize::from(u16::MAX) - 2) / SUB_BLOCK_ENTRY_BYTES
                    )));
                };
                stats_block.push(STAT_KIND_SUB_BLOCKS);
                stats_block.extend_from_slice(&stat_len.to_le_bytes());
                stats_block.extend_from_slice(&sub_cnt.to_le_bytes());
                for sb in sub_blocks {
                    stats_block.extend_from_slice(&sb.rel_offset.to_le_bytes());
                    stats_block.extend_from_slice(&sb.compressed_len.to_le_bytes());
                    stats_block.extend_from_slice(&sb.uncompressed_len.to_le_bytes());
                    stats_block.extend_from_slice(&sb.crc32.to_le_bytes());
                    stats_block.extend_from_slice(&sb.num_rows.to_le_bytes());
                    stats_block.push(sb.codec as u8);
                }
            }
            let Ok(stats_block_len) = u16::try_from(stats_block.len()) else {
                exn::bail!(FormatError::internal(format!(
                    "Goose page stats block is {} bytes; the page index limit is {} bytes",
                    stats_block.len(),
                    u16::MAX
                )));
            };
            out.extend_from_slice(&stats_block_len.to_le_bytes());
            out.extend_from_slice(&stats_block);
        }
        Ok(out)
    }

    pub fn decode(src: &[u8], expected_pages: u32, data_len: u64) -> Result<Self, FormatError> {
        const MAX_PAGE_UNCOMPRESSED_BYTES: u32 = 64 << 20;
        if src.len() < PAGE_INDEX_HEADER_BYTES || &src[0..4] != PAGE_INDEX_MAGIC {
            exn::bail!(FormatError::data_corruption(
                "Invalid Goose page index magic"
            ));
        }
        let version = u16::from_le_bytes(src[4..6].try_into().unwrap());
        if version != PAGE_INDEX_VERSION {
            exn::bail!(FormatError::data_corruption(format!(
                "Unsupported Goose page index version {version} (supported: {PAGE_INDEX_VERSION})"
            )));
        }
        let fixed_entry_bytes = usize::from(u16::from_le_bytes(src[6..8].try_into().unwrap()));
        if fixed_entry_bytes < usize::from(PAGE_INDEX_FIXED_ENTRY_BYTES) {
            exn::bail!(FormatError::data_corruption(
                "Invalid Goose page index fixed entry size"
            ));
        }
        let incompat_flags = u16::from_le_bytes(src[8..10].try_into().unwrap());
        if incompat_flags & !SUPPORTED_PAGE_INDEX_INCOMPAT_FLAGS != 0 {
            exn::bail!(FormatError::data_corruption(format!(
                "Unsupported Goose page index incompatible flags 0x{incompat_flags:04x}"
            )));
        }
        let split_offsets = (incompat_flags & PAGE_INDEX_INCOMPAT_SPLIT_OFFSETS) != 0;
        // Bytes 10..12 are compat_flags, safely ignored by older readers.
        let count = u32::from_le_bytes(src[12..16].try_into().unwrap());
        if count != expected_pages {
            exn::bail!(FormatError::data_corruption(
                "Goose page index count mismatch"
            ));
        }
        let min_entry_bytes = fixed_entry_bytes + 2;
        if (src.len() - PAGE_INDEX_HEADER_BYTES) / min_entry_bytes < count as usize {
            exn::bail!(FormatError::data_corruption(
                "Truncated Goose page index payload"
            ));
        }
        let mut pos = PAGE_INDEX_HEADER_BYTES;
        let mut pages = Vec::with_capacity(count as usize);
        for _ in 0..count {
            let fixed_end = pos
                .checked_add(fixed_entry_bytes)
                .filter(|&e| e <= src.len())
                .ok_or_else(|| FormatError::data_corruption("Truncated Goose page entry"))?;
            let rel_offset = u32::from_le_bytes(src[pos..pos + 4].try_into().unwrap());
            let compressed_len = u32::from_le_bytes(src[pos + 4..pos + 8].try_into().unwrap());
            let uncompressed_len = u32::from_le_bytes(src[pos + 8..pos + 12].try_into().unwrap());
            let crc32 = u32::from_le_bytes(src[pos + 12..pos + 16].try_into().unwrap());
            let num_rows = u32::from_le_bytes(src[pos + 16..pos + 20].try_into().unwrap());
            let null_count = u32::from_le_bytes(src[pos + 20..pos + 24].try_into().unwrap());
            let encoding = PageEncoding::from_u8(src[pos + 24])?;
            let codec = PageCodec::from_u8(src[pos + 25])?;
            // Skip any extra future trailing fixed fields (`fixed_entry_bytes - 26`).
            pos = fixed_end;
            let stats_len_end = pos
                .checked_add(2)
                .filter(|&e| e <= src.len())
                .ok_or_else(|| FormatError::data_corruption("Truncated Goose page stats length"))?;
            let stats_len = usize::from(u16::from_le_bytes(
                src[pos..stats_len_end].try_into().unwrap(),
            ));
            pos = stats_len_end;
            let stats_end = pos
                .checked_add(stats_len)
                .filter(|&e| e <= src.len())
                .ok_or_else(|| FormatError::data_corruption("Truncated Goose page stats block"))?;
            let mut min_max = PageMinMax::None;
            let mut length_range = None;
            let mut sub_blocks = Vec::new();
            let mut seen_minmax = false;
            let mut seen_length_range = false;
            let mut seen_sub_blocks = false;
            let mut spos = pos;
            while spos < stats_end {
                let hdr_end = spos
                    .checked_add(3)
                    .filter(|&e| e <= stats_end)
                    .ok_or_else(|| {
                        FormatError::data_corruption("Truncated Goose page stat TLV header")
                    })?;
                let stat_kind = src[spos];
                let payload_len = usize::from(u16::from_le_bytes(
                    src[spos + 1..hdr_end].try_into().unwrap(),
                ));
                let payload_end = hdr_end
                    .checked_add(payload_len)
                    .filter(|&e| e <= stats_end)
                    .ok_or_else(|| {
                        FormatError::data_corruption("Truncated Goose page stat TLV payload")
                    })?;
                if stat_kind == STAT_KIND_MINMAX {
                    if seen_minmax {
                        exn::bail!(FormatError::data_corruption(
                            "Duplicate Goose page min/max TLV record"
                        ));
                    }
                    seen_minmax = true;
                    min_max = PageMinMax::decode_payload(&src[hdr_end..payload_end])?;
                } else if stat_kind == STAT_KIND_LENGTH_RANGE {
                    if seen_length_range {
                        exn::bail!(FormatError::data_corruption(
                            "Duplicate Goose page length range TLV record"
                        ));
                    }
                    seen_length_range = true;
                    length_range = Some(LengthRange::decode_payload(&src[hdr_end..payload_end])?);
                } else if stat_kind == STAT_KIND_SUB_BLOCKS {
                    if seen_sub_blocks {
                        exn::bail!(FormatError::data_corruption(
                            "Duplicate Goose page sub-blocks TLV record"
                        ));
                    }
                    seen_sub_blocks = true;
                    let sb_slice = &src[hdr_end..payload_end];
                    if sb_slice.len() < 2 {
                        exn::bail!(FormatError::data_corruption(
                            "Truncated Goose sub-blocks TLV"
                        ));
                    }
                    let sub_cnt =
                        usize::from(u16::from_le_bytes(sb_slice[0..2].try_into().unwrap()));
                    if sub_cnt == 0 || sb_slice.len() != 2 + sub_cnt * SUB_BLOCK_ENTRY_BYTES {
                        exn::bail!(FormatError::data_corruption(
                            "Invalid Goose sub-blocks TLV length"
                        ));
                    }
                    sub_blocks.reserve(sub_cnt);
                    for i in 0..sub_cnt {
                        let base = 2 + i * SUB_BLOCK_ENTRY_BYTES;
                        let sb_rel =
                            u32::from_le_bytes(sb_slice[base..base + 4].try_into().unwrap());
                        let sb_comp =
                            u32::from_le_bytes(sb_slice[base + 4..base + 8].try_into().unwrap());
                        let sb_uncomp =
                            u32::from_le_bytes(sb_slice[base + 8..base + 12].try_into().unwrap());
                        let sb_crc =
                            u32::from_le_bytes(sb_slice[base + 12..base + 16].try_into().unwrap());
                        let sb_rows =
                            u32::from_le_bytes(sb_slice[base + 16..base + 20].try_into().unwrap());
                        let sb_codec = PageCodec::from_u8(sb_slice[base + 20])?;
                        sub_blocks.push(SubBlockEntry {
                            rel_offset: sb_rel,
                            compressed_len: sb_comp,
                            uncompressed_len: sb_uncomp,
                            crc32: sb_crc,
                            num_rows: sb_rows,
                            codec: sb_codec,
                        });
                    }
                }
                // Unknown stat_kind records are skipped cleanly for forward compatibility.
                spos = payload_end;
            }
            pos = stats_end;
            if u64::from(rel_offset)
                .checked_add(u64::from(compressed_len))
                .is_none_or(|e| e > data_len)
                || num_rows == 0
                || num_rows as usize > crate::stripe::MAX_STRIPE_ROWS
                || (encoding != PageEncoding::SubBlocks
                    && uncompressed_len > MAX_PAGE_UNCOMPRESSED_BYTES)
                || null_count > num_rows
            {
                exn::bail!(FormatError::data_corruption(
                    "Invalid Goose page entry bounds"
                ));
            }
            if encoding == PageEncoding::SubBlocks {
                const MAX_SUB_BLOCKS_TOTAL_UNCOMPRESSED: u64 =
                    2 * (MAX_PAGE_UNCOMPRESSED_BYTES as u64);
                if incompat_flags & PAGE_INDEX_INCOMPAT_SUB_BLOCKS == 0 || sub_blocks.is_empty() {
                    exn::bail!(FormatError::data_corruption(
                        "SubBlocks page missing required incompat flag or sub-block metadata"
                    ));
                }
                let mut expected_off = 0u64;
                let mut total_sb_rows = 0u64;
                let mut total_sb_uncomp = 0u64;
                for sb in &sub_blocks {
                    if sb.num_rows == 0
                        || sb.compressed_len == 0
                        || sb.uncompressed_len == 0
                        || sb.uncompressed_len > MAX_PAGE_UNCOMPRESSED_BYTES
                        || u64::from(sb.rel_offset) != expected_off
                    {
                        exn::bail!(FormatError::data_corruption(
                            "Invalid Goose sub-block entry bounds"
                        ));
                    }
                    expected_off = expected_off
                        .checked_add(u64::from(sb.compressed_len))
                        .filter(|&e| e <= u64::from(compressed_len))
                        .ok_or_else(|| {
                            FormatError::data_corruption("Invalid Goose sub-block byte span")
                        })?;
                    total_sb_rows += u64::from(sb.num_rows);
                    total_sb_uncomp =
                        total_sb_uncomp.saturating_add(u64::from(sb.uncompressed_len));
                    if total_sb_uncomp > MAX_SUB_BLOCKS_TOTAL_UNCOMPRESSED {
                        exn::bail!(FormatError::data_corruption(
                            "Goose sub-blocks total uncompressed size exceeds limit"
                        ));
                    }
                }
                if expected_off != u64::from(compressed_len) || total_sb_rows != u64::from(num_rows)
                {
                    exn::bail!(FormatError::data_corruption(
                        "Goose sub-block byte coverage or row sum mismatch"
                    ));
                }
            } else if !sub_blocks.is_empty() {
                exn::bail!(FormatError::data_corruption(
                    "Unexpected sub-blocks metadata on non-SubBlocks page"
                ));
            }
            if split_offsets
                && matches!(encoding, PageEncoding::DictBitPack | PageEncoding::DictRle)
            {
                exn::bail!(FormatError::data_corruption(
                    "Dictionary page cannot carry split-offsets flag"
                ));
            }
            if let Some(lr) = length_range
                && lr.has_non_null != (null_count < num_rows)
            {
                exn::bail!(FormatError::data_corruption(
                    "Goose page length range non-null flag disagrees with page null_count"
                ));
            }
            let layout = if encoding == PageEncoding::SubBlocks {
                PageLayout::SubBlocks(sub_blocks.into_boxed_slice())
            } else {
                PageLayout::Single { encoding, codec }
            };
            pages.push(PageEntry {
                rel_offset,
                compressed_len,
                uncompressed_len,
                crc32,
                num_rows,
                null_count,
                layout,
                min_max,
                length_range,
            });
        }
        if pos != src.len() {
            exn::bail!(FormatError::data_corruption(
                "Trailing bytes in Goose page index"
            ));
        }
        Ok(Self {
            pages,
            split_offsets,
        })
    }
}

// =============================================================================
// Bit-packing & integer primitives (0 unsafe, TrustedLen vectorized)
// =============================================================================
