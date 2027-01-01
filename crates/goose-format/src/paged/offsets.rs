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

//! First-class `GOF1` offsets physical block (`StreamKind::VarlenOffsets`) for split-stream
//! variable-width `.goose` columns.
//!
//! Non-dictionary `Utf8` and `Binary` column chunks (`Plain`, `Fsst`, `SubBlocks`) move per-page
//! `[validity + FOR-bitpack byte_len + 1-bit is_ascii-gated utf8_delta]` out of data pages into
//! a peer physical block, leaving data pages as pure contiguous payloads. This enables
//! zero-payload-I/O evaluation of `LENGTH`, `OCTET_LENGTH`, `= ''`, `<> ''`, and `IS [NOT] NULL`
//! as well as exact-offset selective row slicing.

use bytes::Bytes;
use exn::Result;

use crate::FormatError;
use crate::length_stats::LengthRange;
use crate::length_stats::utf8_continuation_bytes;
use crate::paged::BitSlice;
use crate::paged::ByteViewSink;
use crate::paged::INLINE_VIEW_MAX;
use crate::paged::PageCodec;
use crate::paged::SelectionWords;
use crate::paged::bitpack::PageDecompressor;
use crate::paged::bitpack::StripeDecomp;
use crate::paged::bitpack::ValidityMask;
use crate::paged::bitpack::bit_width_u64;
use crate::paged::bitpack::compress_page;
use crate::paged::bitpack::decode_null_header_mask;
use crate::paged::bitpack::encode_null_header_with;
use crate::paged::bitpack::pack_u64_lanes;
use crate::paged::bitpack::unpack_u64_lanes;
use crate::paged::decode::fill_words_from_le_bytes;
use crate::paged::encode::PageCompressionPolicy;
use crate::paged::words_from_le_bytes;
use crate::pruning::FormatCmpOp;
use crate::pruning::FormatPredicate;
use crate::pruning::FormatScalarRef;

pub(crate) const OFFSETS_MAGIC: &[u8; 4] = b"GOF1";
pub(crate) const OFFSETS_VERSION: u16 = 1;
const OFFSETS_HEADER_BYTES: usize = 12;
const OFFSETS_DIR_ENTRY_BYTES: usize = 9;
const OFFSETS_FLAG_IS_UTF8: u8 = 1 << 0;

const PAGE_KIND_ALL_NULL: u8 = 0;
const PAGE_KIND_CONSTANT: u8 = 1;
const PAGE_KIND_VARIABLE: u8 = 2;
const PAGE_FLAG_IS_ASCII: u8 = 1 << 2;
const PAGE_FLAG_HAS_UTF8_DELTA: u8 = 1 << 3;
/// Present on `PAGE_KIND_VARIABLE` records with `num_rows > 64`: stores `num_rows.div_ceil(64)`
/// little-endian `u32` cumulative payload byte checkpoints (cumulative end offset of each 64-row
/// tile) immediately after `NullHeader` and before the FOR-bitpacked per-row `byte_len` stream.
pub const PAGE_FLAG_TILE_PREFIX: u8 = 1 << 4;
const PAGE_FLAG_RESERVED_MASK: u8 = 0xE0;

const MAX_OFFSETS_PAGE_UNCOMPRESSED_BYTES: usize = 16 << 20;

fn encode_for_u32_stream(vals: &[u32], out: &mut Vec<u8>) {
    if vals.is_empty() {
        out.extend_from_slice(&0u32.to_le_bytes());
        out.push(0);
        return;
    }
    let mut min_v = u32::MAX;
    let mut max_v = 0u32;
    for &v in vals {
        min_v = min_v.min(v);
        max_v = max_v.max(v);
    }
    let bw = bit_width_u64(u64::from(max_v - min_v));
    out.extend_from_slice(&min_v.to_le_bytes());
    out.push(bw);
    if bw > 0 {
        let deltas: Vec<u64> = vals.iter().map(|&v| u64::from(v - min_v)).collect();
        pack_u64_lanes(&deltas, bw, out);
    }
}

fn decode_for_u32_stream(
    src: &[u8],
    num_rows: usize,
    tmp_u64: &mut Vec<u64>,
    label: &str,
) -> Result<(Vec<u32>, usize), FormatError> {
    if src.len() < 5 {
        exn::bail!(FormatError::data_corruption(format!(
            "Truncated Goose offsets {label} header"
        )));
    }
    let min_v = u32::from_le_bytes(src[0..4].try_into().unwrap());
    let bw = src[4];
    if bw > 32 {
        exn::bail!(FormatError::data_corruption(format!(
            "Invalid Goose offsets {label} bit width"
        )));
    }
    let packed_bytes = if bw == 0 {
        0
    } else {
        num_rows
            .checked_mul(usize::from(bw))
            .ok_or_else(|| FormatError::data_corruption("Goose offsets bit count overflow"))?
            .div_ceil(8)
    };
    let end = 5usize
        .checked_add(packed_bytes)
        .filter(|&e| e <= src.len())
        .ok_or_else(|| {
            FormatError::data_corruption(format!("Truncated Goose offsets {label} payload"))
        })?;
    let mut out = Vec::with_capacity(num_rows);
    if bw == 0 {
        out.resize(num_rows, min_v);
    } else {
        unpack_u64_lanes(&src[5..end], num_rows, bw, tmp_u64);
        for &d in tmp_u64.iter() {
            let v = u32::try_from(d)
                .ok()
                .and_then(|dv| min_v.checked_add(dv))
                .ok_or_else(|| {
                    FormatError::data_corruption(format!("Goose offsets {label} value overflow"))
                })?;
            out.push(v);
        }
    }
    Ok((out, end))
}

#[derive(Clone, Copy, Debug)]
struct OffsetsPageDirEntry {
    rel_offset: usize,
    compressed_len: usize,
    uncompressed_len: usize,
    codec: PageCodec,
}

/// Encodes per-page validity, byte lengths, and optional UTF-8 char-length deltas for one
/// non-dictionary variable-width column chunk into a `GOF1` physical block.
pub struct OffsetsBlockBuilder {
    is_utf8: bool,
    preferred_codec: PageCodec,
    zstd_level: i32,
    compression_policy: PageCompressionPolicy,
    entries: Vec<(u32, u32, PageCodec)>,
    payload: Vec<u8>,
    scratch: Vec<u8>,
}

impl OffsetsBlockBuilder {
    pub fn new(
        is_utf8: bool,
        page_count_hint: usize,
        preferred_codec: PageCodec,
        zstd_level: i32,
    ) -> Self {
        let codec = match preferred_codec {
            PageCodec::ZstdDict => PageCodec::Zstd,
            other => other,
        };
        Self {
            is_utf8,
            preferred_codec: codec,
            zstd_level,
            compression_policy: PageCompressionPolicy::Aggressive,
            entries: Vec::with_capacity(page_count_hint),
            payload: Vec::with_capacity(page_count_hint.saturating_mul(256)),
            scratch: Vec::with_capacity(8192),
        }
    }

    #[inline]
    pub fn with_compression_policy(mut self, policy: PageCompressionPolicy) -> Self {
        self.compression_policy = policy;
        self
    }

    /// Encodes one page's raw offsets record with adaptive compression into `self.payload`.
    fn push_raw_record(&mut self) -> Result<(), FormatError> {
        let raw_len = u32::try_from(self.scratch.len())
            .map_err(|_| FormatError::overflow("Goose offsets page exceeds 4 GiB"))?;
        if self.preferred_codec != PageCodec::None && self.scratch.len() >= 32 {
            let compressed =
                compress_page(&self.scratch, self.preferred_codec, self.zstd_level, None)?;
            let keep = match self.compression_policy {
                PageCompressionPolicy::Aggressive => {
                    compressed.len().saturating_mul(100) <= self.scratch.len().saturating_mul(90)
                }
                PageCompressionPolicy::AlgebraicFirst => self.compression_policy.should_accept(
                    self.scratch.len(),
                    compressed.len(),
                    true,
                ),
            };
            if keep {
                let comp_len = u32::try_from(compressed.len()).map_err(|_| {
                    FormatError::overflow("Goose compressed offsets page exceeds 4 GiB")
                })?;
                self.payload.extend_from_slice(&compressed);
                self.entries.push((comp_len, raw_len, self.preferred_codec));
                return Ok(());
            }
        }
        self.payload.extend_from_slice(&self.scratch);
        self.entries.push((raw_len, raw_len, PageCodec::None));
        Ok(())
    }

    pub fn push_all_null(&mut self) -> Result<LengthRange, FormatError> {
        self.scratch.clear();
        self.scratch.push(PAGE_KIND_ALL_NULL);
        self.push_raw_record()?;
        Ok(LengthRange::all_null(self.is_utf8))
    }

    pub fn push_constant(
        &mut self,
        num_rows: usize,
        has_nulls: bool,
        is_valid: impl Fn(usize) -> bool,
        value: &[u8],
    ) -> Result<LengthRange, FormatError> {
        let byte_len = u32::try_from(value.len())
            .map_err(|_| FormatError::overflow("Goose string length exceeds u32"))?;
        let is_ascii = !self.is_utf8 || value.is_ascii();
        let has_delta = self.is_utf8 && !is_ascii;
        let mut flags = PAGE_KIND_CONSTANT;
        if is_ascii {
            flags |= PAGE_FLAG_IS_ASCII;
        }
        if has_delta {
            flags |= PAGE_FLAG_HAS_UTF8_DELTA;
        }
        self.scratch.clear();
        self.scratch.push(flags);
        let _ = encode_null_header_with(num_rows, has_nulls, is_valid, &mut self.scratch);
        self.scratch.extend_from_slice(&byte_len.to_le_bytes());
        let char_len = if has_delta {
            let delta = utf8_continuation_bytes(value);
            self.scratch.extend_from_slice(&delta.to_le_bytes());
            byte_len.saturating_sub(delta)
        } else {
            byte_len
        };
        self.push_raw_record()?;
        Ok(LengthRange::from_bounds(
            byte_len,
            byte_len,
            char_len,
            char_len,
            self.is_utf8 && is_ascii,
        ))
    }

    pub fn push_variable<'a>(
        &mut self,
        num_rows: usize,
        has_nulls: bool,
        is_valid: impl Fn(usize) -> bool,
        get_row: impl Fn(usize) -> &'a [u8],
    ) -> Result<LengthRange, FormatError> {
        let mut byte_lens = Vec::with_capacity(num_rows);
        let mut all_ascii = true;
        let mut any_non_null = false;
        let mut min_byte_len = u32::MAX;
        let mut max_byte_len = 0u32;
        for i in 0..num_rows {
            if !has_nulls || is_valid(i) {
                let s = get_row(i);
                let l = u32::try_from(s.len())
                    .map_err(|_| FormatError::overflow("Goose string length exceeds u32"))?;
                byte_lens.push(l);
                any_non_null = true;
                min_byte_len = min_byte_len.min(l);
                max_byte_len = max_byte_len.max(l);
                if self.is_utf8 && all_ascii && !s.is_ascii() {
                    all_ascii = false;
                }
            } else {
                byte_lens.push(0);
            }
        }
        let is_ascii = !self.is_utf8 || all_ascii;
        let has_delta = self.is_utf8 && !is_ascii;
        let emit_tile_prefix = num_rows > 64;
        let mut flags = PAGE_KIND_VARIABLE;
        if is_ascii {
            flags |= PAGE_FLAG_IS_ASCII;
        }
        if has_delta {
            flags |= PAGE_FLAG_HAS_UTF8_DELTA;
        }
        if emit_tile_prefix {
            flags |= PAGE_FLAG_TILE_PREFIX;
        }
        self.scratch.clear();
        self.scratch.push(flags);
        let _ = encode_null_header_with(num_rows, has_nulls, &is_valid, &mut self.scratch);
        if emit_tile_prefix {
            let mut acc = 0u32;
            for chunk in byte_lens.chunks(64) {
                for &l in chunk {
                    acc = acc.checked_add(l).ok_or_else(|| {
                        FormatError::overflow("Goose offsets tile prefix exceeds 4 GiB")
                    })?;
                }
                self.scratch.extend_from_slice(&acc.to_le_bytes());
            }
        }
        encode_for_u32_stream(&byte_lens, &mut self.scratch);
        let (min_char_len, max_char_len) = if has_delta {
            let mut deltas = Vec::with_capacity(num_rows);
            let mut min_c = u32::MAX;
            let mut max_c = 0u32;
            for (i, &b_len) in byte_lens.iter().enumerate() {
                if !has_nulls || is_valid(i) {
                    let delta = utf8_continuation_bytes(get_row(i));
                    deltas.push(delta);
                    let c_len = b_len.saturating_sub(delta);
                    min_c = min_c.min(c_len);
                    max_c = max_c.max(c_len);
                } else {
                    deltas.push(0);
                }
            }
            encode_for_u32_stream(&deltas, &mut self.scratch);
            (min_c, max_c)
        } else {
            (min_byte_len, max_byte_len)
        };
        self.push_raw_record()?;
        if !any_non_null {
            return Ok(LengthRange::all_null(self.is_utf8));
        }
        Ok(LengthRange::from_bounds(
            min_byte_len,
            max_byte_len,
            min_char_len,
            max_char_len,
            self.is_utf8 && all_ascii,
        ))
    }

    pub fn finish(self) -> Result<Vec<u8>, FormatError> {
        let page_count = u32::try_from(self.entries.len())
            .map_err(|_| FormatError::overflow("Goose offsets page count exceeds u32"))?;
        let dir_bytes = self.entries.len().saturating_mul(OFFSETS_DIR_ENTRY_BYTES);
        let mut out = Vec::with_capacity(OFFSETS_HEADER_BYTES + dir_bytes + self.payload.len());
        out.extend_from_slice(OFFSETS_MAGIC);
        out.extend_from_slice(&OFFSETS_VERSION.to_le_bytes());
        out.push(if self.is_utf8 {
            OFFSETS_FLAG_IS_UTF8
        } else {
            0
        });
        out.push(0); // reserved
        out.extend_from_slice(&page_count.to_le_bytes());
        for (comp_len, uncomp_len, codec) in self.entries {
            out.extend_from_slice(&comp_len.to_le_bytes());
            out.extend_from_slice(&uncomp_len.to_le_bytes());
            out.push(codec as u8);
        }
        out.extend_from_slice(&self.payload);
        Ok(out)
    }
}

/// Validated `GOF1` offsets physical block shared across all pages and split-stripe morsels of one
/// variable-width column chunk.
#[derive(Clone, Debug)]
pub struct OffsetsBlock {
    bytes: Bytes,
    is_utf8: bool,
    entries: Box<[OffsetsPageDirEntry]>,
}

impl OffsetsBlock {
    pub fn decode(
        bytes: Bytes,
        expected_pages: u32,
        expected_is_utf8: bool,
    ) -> Result<Self, FormatError> {
        if bytes.len() < OFFSETS_HEADER_BYTES || &bytes[0..4] != OFFSETS_MAGIC {
            exn::bail!(FormatError::data_corruption(
                "Invalid Goose offsets block magic"
            ));
        }
        let version = u16::from_le_bytes(bytes[4..6].try_into().unwrap());
        if version != OFFSETS_VERSION {
            exn::bail!(FormatError::data_corruption(format!(
                "Unsupported Goose offsets block version {version}"
            )));
        }
        let flags = bytes[6];
        if flags & !OFFSETS_FLAG_IS_UTF8 != 0 || bytes[7] != 0 {
            exn::bail!(FormatError::data_corruption(
                "Invalid flags or reserved byte in Goose offsets block"
            ));
        }
        let is_utf8 = (flags & OFFSETS_FLAG_IS_UTF8) != 0;
        if is_utf8 != expected_is_utf8 {
            exn::bail!(FormatError::data_corruption(
                "Goose offsets block UTF-8 flag does not match column type"
            ));
        }
        let page_count = u32::from_le_bytes(bytes[8..12].try_into().unwrap());
        if page_count != expected_pages {
            exn::bail!(FormatError::data_corruption(
                "Goose offsets block page count mismatch"
            ));
        }
        let dir_bytes = (page_count as usize)
            .checked_mul(OFFSETS_DIR_ENTRY_BYTES)
            .ok_or_else(|| FormatError::data_corruption("Goose offsets directory size overflow"))?;
        let data_base = OFFSETS_HEADER_BYTES
            .checked_add(dir_bytes)
            .filter(|&e| e <= bytes.len())
            .ok_or_else(|| FormatError::data_corruption("Truncated Goose offsets directory"))?;
        let mut entries = Vec::with_capacity(page_count as usize);
        let mut rel = data_base;
        for i in 0..page_count as usize {
            let off = OFFSETS_HEADER_BYTES + i * OFFSETS_DIR_ENTRY_BYTES;
            let comp_len = u32::from_le_bytes(bytes[off..off + 4].try_into().unwrap()) as usize;
            let uncomp_len =
                u32::from_le_bytes(bytes[off + 4..off + 8].try_into().unwrap()) as usize;
            let codec = PageCodec::from_u8(bytes[off + 8])?;
            if codec == PageCodec::ZstdDict
                || comp_len == 0
                || uncomp_len == 0
                || uncomp_len > MAX_OFFSETS_PAGE_UNCOMPRESSED_BYTES
            {
                exn::bail!(FormatError::data_corruption(
                    "Invalid Goose offsets page directory entry"
                ));
            }
            let next_rel = rel
                .checked_add(comp_len)
                .filter(|&e| e <= bytes.len())
                .ok_or_else(|| {
                    FormatError::data_corruption("Truncated Goose offsets page payload")
                })?;
            entries.push(OffsetsPageDirEntry {
                rel_offset: rel,
                compressed_len: comp_len,
                uncompressed_len: uncomp_len,
                codec,
            });
            rel = next_rel;
        }
        if rel != bytes.len() {
            exn::bail!(FormatError::data_corruption(
                "Trailing bytes in Goose offsets block"
            ));
        }
        Ok(Self {
            bytes,
            is_utf8,
            entries: entries.into_boxed_slice(),
        })
    }

    #[inline]
    pub fn page_count(&self) -> usize {
        self.entries.len()
    }

    #[inline]
    pub fn is_utf8(&self) -> bool {
        self.is_utf8
    }

    /// Returns the uncompressed raw bytes of `page_idx`, borrowing directly from `self.bytes`
    /// when `codec == PageCodec::None` or decompressing into `decomp_ctx` scratch otherwise.
    pub fn page_raw_slice<'a>(
        &'a self,
        page_idx: usize,
        decomp: &mut PageDecompressor,
        decomp_ctx: &'a mut StripeDecomp,
    ) -> Result<&'a [u8], FormatError> {
        let entry = self.entries.get(page_idx).ok_or_else(|| {
            FormatError::data_corruption("Goose offsets page index out of bounds")
        })?;
        let slice = &self.bytes[entry.rel_offset..entry.rel_offset + entry.compressed_len];
        decomp.decompress(slice, entry.uncompressed_len, entry.codec, decomp_ctx)
    }

    /// Returns an owned [`Bytes`] buffer holding the uncompressed `GOF1` record for `page_idx`,
    /// zero-copy slicing `self.bytes` when stored uncompressed (`PageCodec::None`) so callers can
    /// retain the record independently of `StripeDecomp` and parse it via `OffsetsPageView::parse`.
    pub fn page_raw_bytes(
        &self,
        page_idx: usize,
        decomp: &mut PageDecompressor,
        decomp_ctx: &mut StripeDecomp,
    ) -> Result<Bytes, FormatError> {
        let entry = self.entries.get(page_idx).ok_or_else(|| {
            FormatError::data_corruption("Goose offsets page index out of bounds")
        })?;
        let end = entry.rel_offset + entry.compressed_len;
        if entry.codec == PageCodec::None {
            if entry.compressed_len != entry.uncompressed_len {
                exn::bail!(FormatError::data_corruption(
                    "Uncompressed Goose offsets page length mismatch"
                ));
            }
            return Ok(self.bytes.slice(entry.rel_offset..end));
        }
        let raw = decomp.decompress(
            &self.bytes[entry.rel_offset..end],
            entry.uncompressed_len,
            entry.codec,
            decomp_ctx,
        )?;
        Ok(Bytes::copy_from_slice(raw))
    }

    /// Parses a zero-copy borrowed view of page `page_idx` for O(1) tile checkpoint and single-row
    /// offset lookups without materializing all `num_rows` lengths.
    pub fn view_page<'a>(
        &'a self,
        page_idx: usize,
        num_rows: usize,
        decomp: &mut PageDecompressor,
        decomp_ctx: &'a mut StripeDecomp,
    ) -> Result<crate::paged::offsets_view::OffsetsPageView<'a>, FormatError> {
        let raw = self.page_raw_slice(page_idx, decomp, decomp_ctx)?;
        crate::paged::offsets_view::OffsetsPageView::parse(raw, num_rows, self.is_utf8)
    }

    pub fn decode_page(
        &self,
        page_idx: usize,
        num_rows: usize,
        expected_null_count: u32,
        decomp: &mut PageDecompressor,
        decomp_ctx: &mut StripeDecomp,
        tmp_u64: &mut Vec<u64>,
    ) -> Result<DecodedPageOffsets, FormatError> {
        let entry = self.entries.get(page_idx).ok_or_else(|| {
            FormatError::data_corruption("Goose offsets page index out of bounds")
        })?;
        let slice = &self.bytes[entry.rel_offset..entry.rel_offset + entry.compressed_len];
        let raw = decomp.decompress(slice, entry.uncompressed_len, entry.codec, decomp_ctx)?;
        let Some((&page_flags, rest)) = raw.split_first() else {
            exn::bail!(FormatError::data_corruption(
                "Empty Goose offsets page record"
            ));
        };
        if page_flags & PAGE_FLAG_RESERVED_MASK != 0 {
            exn::bail!(FormatError::data_corruption(
                "Non-zero reserved flags in Goose offsets page"
            ));
        }
        let kind_tag = page_flags & 0x03;
        let is_ascii = (page_flags & PAGE_FLAG_IS_ASCII) != 0;
        let has_delta = (page_flags & PAGE_FLAG_HAS_UTF8_DELTA) != 0;
        let has_tile_prefix = (page_flags & PAGE_FLAG_TILE_PREFIX) != 0;
        if has_delta && (!self.is_utf8 || is_ascii) {
            exn::bail!(FormatError::data_corruption(
                "Invalid UTF-8 delta flag in Goose offsets page"
            ));
        }
        if has_tile_prefix && kind_tag != PAGE_KIND_VARIABLE {
            exn::bail!(FormatError::data_corruption(
                "PAGE_FLAG_TILE_PREFIX is only valid on variable Goose offsets pages"
            ));
        }
        match kind_tag {
            PAGE_KIND_ALL_NULL => {
                if !rest.is_empty() || expected_null_count as usize != num_rows {
                    exn::bail!(FormatError::data_corruption(
                        "Invalid AllNull Goose offsets page"
                    ));
                }
                Ok(DecodedPageOffsets {
                    num_rows,
                    is_utf8: self.is_utf8,
                    is_ascii: true,
                    all_null: true,
                    nulls: Some(ValidityMask::all_unset(num_rows)),
                    kind: OffsetsPageKind::AllNull,
                })
            }
            PAGE_KIND_CONSTANT => {
                let (mut nulls, body_start, mut all_null) =
                    decode_null_header_mask(rest, num_rows)?;
                let observed_nulls = match &nulls {
                    None => 0,
                    Some(bm) => num_rows - bm.count_ones(),
                };
                if observed_nulls != expected_null_count as usize {
                    exn::bail!(FormatError::data_corruption(
                        "Goose offsets null count mismatch"
                    ));
                }
                if observed_nulls == 0 {
                    nulls = None;
                } else if observed_nulls == num_rows {
                    all_null = true;
                }
                let body = &rest[body_start..];
                let expected_body = if has_delta { 8 } else { 4 };
                if body.len() != expected_body {
                    exn::bail!(FormatError::data_corruption(
                        "Invalid Constant Goose offsets body length"
                    ));
                }
                let byte_len = u32::from_le_bytes(body[0..4].try_into().unwrap());
                let utf8_delta = if has_delta {
                    u32::from_le_bytes(body[4..8].try_into().unwrap())
                } else {
                    0
                };
                if utf8_delta > byte_len {
                    exn::bail!(FormatError::data_corruption(
                        "Goose offsets UTF-8 delta exceeds byte length"
                    ));
                }
                Ok(DecodedPageOffsets {
                    num_rows,
                    is_utf8: self.is_utf8,
                    is_ascii,
                    all_null,
                    nulls,
                    kind: OffsetsPageKind::Constant {
                        byte_len,
                        utf8_delta,
                    },
                })
            }
            PAGE_KIND_VARIABLE => {
                let (mut nulls, body_start, mut all_null) =
                    decode_null_header_mask(rest, num_rows)?;
                let observed_nulls = match &nulls {
                    None => 0,
                    Some(bm) => num_rows - bm.count_ones(),
                };
                if observed_nulls != expected_null_count as usize {
                    exn::bail!(FormatError::data_corruption(
                        "Goose offsets null count mismatch"
                    ));
                }
                if observed_nulls == 0 {
                    nulls = None;
                } else if observed_nulls == num_rows {
                    all_null = true;
                }
                let mut body = &rest[body_start..];
                let tile_prefix_bytes = if has_tile_prefix {
                    let num_tiles = num_rows.div_ceil(64);
                    let need = num_tiles.checked_mul(4).ok_or_else(|| {
                        FormatError::data_corruption("Goose offsets tile prefix overflow")
                    })?;
                    if need > body.len() {
                        exn::bail!(FormatError::data_corruption(
                            "Truncated Goose offsets tile prefix checkpoints"
                        ));
                    }
                    let (prefix_raw, after_prefix) = body.split_at(need);
                    body = after_prefix;
                    Some(prefix_raw)
                } else {
                    None
                };
                let (byte_lens, after_bytes) =
                    decode_for_u32_stream(body, num_rows, tmp_u64, "byte_len")?;
                if let Some(prefix_raw) = tile_prefix_bytes {
                    let mut acc = 0u32;
                    for (chunk, expected_bytes) in
                        byte_lens.chunks(64).zip(prefix_raw.as_chunks::<4>().0)
                    {
                        for &l in chunk {
                            acc = acc.checked_add(l).ok_or_else(|| {
                                FormatError::data_corruption("Goose offsets payload sum overflow")
                            })?;
                        }
                        let recorded = u32::from_le_bytes(*expected_bytes);
                        if recorded != acc {
                            exn::bail!(FormatError::data_corruption(
                                "Goose offsets tile prefix checkpoint mismatch"
                            ));
                        }
                    }
                }
                if let Some(bm) = &nulls {
                    for (i, &l) in byte_lens.iter().enumerate() {
                        if !bm.is_set(i) && l != 0 {
                            exn::bail!(FormatError::data_corruption(
                                "Non-zero byte length on null row in Goose offsets"
                            ));
                        }
                    }
                }
                let utf8_deltas = if has_delta {
                    let (deltas, used) = decode_for_u32_stream(
                        &body[after_bytes..],
                        num_rows,
                        tmp_u64,
                        "utf8_delta",
                    )?;
                    if after_bytes + used != body.len() {
                        exn::bail!(FormatError::data_corruption(
                            "Trailing bytes in Goose offsets page record"
                        ));
                    }
                    for (&bl, &dl) in byte_lens.iter().zip(&deltas) {
                        if dl > bl {
                            exn::bail!(FormatError::data_corruption(
                                "Goose offsets UTF-8 delta exceeds byte length"
                            ));
                        }
                    }
                    Some(deltas)
                } else {
                    if after_bytes != body.len() {
                        exn::bail!(FormatError::data_corruption(
                            "Trailing bytes in Goose offsets page record"
                        ));
                    }
                    None
                };
                Ok(DecodedPageOffsets {
                    num_rows,
                    is_utf8: self.is_utf8,
                    is_ascii,
                    all_null,
                    nulls,
                    kind: OffsetsPageKind::Variable {
                        byte_lens,
                        utf8_deltas,
                    },
                })
            }
            _ => exn::bail!(FormatError::data_corruption(
                "Unknown Goose offsets page kind"
            )),
        }
    }
}

#[derive(Clone, Debug)]
pub enum OffsetsPageKind {
    AllNull,
    Constant {
        byte_len: u32,
        utf8_delta: u32,
    },
    Variable {
        byte_lens: Vec<u32>,
        utf8_deltas: Option<Vec<u32>>,
    },
}

/// Decoded per-page validity, byte lengths, and optional UTF-8 character-length deltas.
#[derive(Clone, Debug)]
pub struct DecodedPageOffsets {
    pub num_rows: usize,
    pub is_utf8: bool,
    pub is_ascii: bool,
    pub all_null: bool,
    pub nulls: Option<ValidityMask>,
    pub kind: OffsetsPageKind,
}

/// Output of `DecodedPageOffsets::eval_length` without depending on `goose-vector`.
pub enum OffsetsLengthOut {
    AllNull {
        rows: usize,
    },
    Constant {
        value: i32,
        rows: usize,
        nulls: Option<Vec<u64>>,
    },
    Flat {
        values: Vec<i32>,
        nulls: Option<Vec<u64>>,
    },
}

/// Output of `DecodedPageOffsets::eval_is_empty` / `eval_is_null`.
pub enum OffsetsBoolOut {
    AllNull {
        rows: usize,
    },
    Constant {
        value: bool,
        rows: usize,
        nulls: Option<Vec<u64>>,
    },
    Flat {
        words: Vec<u64>,
        rows: usize,
        nulls: Option<Vec<u64>>,
    },
}

fn build_split_plain_into(
    payload: &[u8],
    byte_lens: &[u32],
    has_nulls: bool,
    is_valid: impl Fn(usize) -> bool,
    is_utf8: bool,
    claimed_ascii: bool,
    sink: &mut impl ByteViewSink,
) -> Result<(bool, bool), FormatError> {
    let total: usize = byte_lens
        .iter()
        .try_fold(0usize, |acc, &l| acc.checked_add(l as usize))
        .ok_or_else(|| {
            FormatError::data_corruption("Goose split-stream payload length overflow")
        })?;
    if total != payload.len() {
        exn::bail!(FormatError::data_corruption(
            "Goose split-stream Plain payload length mismatch"
        ));
    }
    let payload_is_ascii = payload.is_ascii();
    if is_utf8 && claimed_ascii && !payload_is_ascii {
        exn::bail!(FormatError::data_corruption(
            "Goose offsets claimed ASCII page but payload contains non-ASCII bytes"
        ));
    }
    let utf8_mode: u8 = if !is_utf8 || payload_is_ascii {
        0
    } else if !has_nulls {
        std::str::from_utf8(payload)
            .map_err(|_| FormatError::data_corruption("Invalid UTF-8 in Goose page"))?;
        1
    } else {
        2
    };
    let mut used_slab = false;
    let mut pos = 0usize;
    if !has_nulls && utf8_mode == 0 {
        for &l in byte_lens {
            let end = pos + l as usize;
            let slice = &payload[pos..end];
            if slice.len() <= INLINE_VIEW_MAX {
                sink.push_inline(slice);
            } else {
                used_slab = true;
                let off = u32::try_from(pos)
                    .map_err(|_| FormatError::overflow("Plain string buffer offset exceeds u32"))?;
                sink.push_out_of_line(slice, off)?;
            }
            pos = end;
        }
    } else {
        for (i, &l) in byte_lens.iter().enumerate() {
            let end = pos + l as usize;
            if has_nulls && !is_valid(i) {
                sink.push_null();
                pos = end;
                continue;
            }
            if utf8_mode == 1 {
                if end < payload.len() && (payload[end] & 0xC0) == 0x80 {
                    exn::bail!(FormatError::data_corruption("Invalid UTF-8 in Goose page"));
                }
            } else if utf8_mode == 2 && std::str::from_utf8(&payload[pos..end]).is_err() {
                exn::bail!(FormatError::data_corruption("Invalid UTF-8 in Goose page"));
            }
            let slice = &payload[pos..end];
            if slice.len() <= INLINE_VIEW_MAX {
                sink.push_inline(slice);
            } else {
                used_slab = true;
                let off = u32::try_from(pos)
                    .map_err(|_| FormatError::overflow("Plain string buffer offset exceeds u32"))?;
                sink.push_out_of_line(slice, off)?;
            }
            pos = end;
        }
    }
    Ok((used_slab, is_utf8 && utf8_mode == 0))
}

impl DecodedPageOffsets {
    /// Builds a caller-owned validity bitmap directly via `make_bitmap` without intermediate
    /// `Vec<u64>` copies, returning `None` when every selected row is valid.
    pub fn gather_nulls_into<B>(
        &self,
        active_rows: Option<&[u32]>,
        mut make_bitmap: impl FnMut(usize, &mut dyn FnMut(&mut [u64])) -> B,
    ) -> Option<B> {
        let bm = self.nulls.as_ref()?;
        match active_rows {
            None => Some(make_bitmap(bm.len(), &mut |dst| {
                fill_words_from_le_bytes(bm.as_bytes(), bm.len(), dst);
            })),
            Some(rows) => {
                let mut any_null = false;
                let out = make_bitmap(rows.len(), &mut |dst| {
                    for (slot, &r) in rows.iter().enumerate() {
                        if bm.is_set(r as usize) {
                            dst[slot >> 6] |= 1u64 << (slot & 63);
                        } else {
                            any_null = true;
                        }
                    }
                });
                any_null.then_some(out)
            }
        }
    }

    /// Builds a caller-owned validity bitmap for sub-block slice `row_start..row_start + row_count`
    /// without intermediate `Vec<u64>` copies, returning `None` when every row in the slice is
    /// valid.
    pub fn sub_block_nulls_into<B>(
        &self,
        row_start: usize,
        row_count: usize,
        mut make_bitmap: impl FnMut(usize, &mut dyn FnMut(&mut [u64])) -> B,
    ) -> Option<B> {
        let bm = self.nulls.as_ref()?;
        let mut any_null = false;
        let out = make_bitmap(row_count, &mut |dst| {
            for slot in 0..row_count {
                if bm.is_set(row_start + slot) {
                    dst[slot >> 6] |= 1u64 << (slot & 63);
                } else {
                    any_null = true;
                }
            }
        });
        any_null.then_some(out)
    }

    /// Gathers validity words for all rows or sorted `active_rows`, returning `None` if all valid.
    pub fn gather_null_words(&self, active_rows: Option<&[u32]>) -> Option<Vec<u64>> {
        let bm = self.nulls.as_ref()?;
        match active_rows {
            None => Some(words_from_le_bytes(bm.as_bytes(), bm.len())),
            Some(rows) => {
                let mut words = vec![0u64; rows.len().div_ceil(64)];
                let mut any_null = false;
                for (slot, &r) in rows.iter().enumerate() {
                    if bm.is_set(r as usize) {
                        words[slot >> 6] |= 1u64 << (slot & 63);
                    } else {
                        any_null = true;
                    }
                }
                any_null.then_some(words)
            }
        }
    }

    /// Gathers validity words for sub-block slice `row_start..row_start + row_count`.
    pub fn sub_block_null_words(&self, row_start: usize, row_count: usize) -> Option<Vec<u64>> {
        let bm = self.nulls.as_ref()?;
        let mut words = vec![0u64; row_count.div_ceil(64)];
        let mut any_null = false;
        for slot in 0..row_count {
            if bm.is_set(row_start + slot) {
                words[slot >> 6] |= 1u64 << (slot & 63);
            } else {
                any_null = true;
            }
        }
        any_null.then_some(words)
    }

    /// Evaluates `LENGTH` / `OCTET_LENGTH` directly from offsets without touching payload pages.
    pub fn eval_length(
        &self,
        char_length: bool,
        active_rows: Option<&[u32]>,
    ) -> Result<OffsetsLengthOut, FormatError> {
        let out_rows = active_rows.map_or(self.num_rows, <[u32]>::len);
        let to_i32 = |n: u32| -> Result<i32, FormatError> {
            i32::try_from(n).map_err(|_| FormatError::overflow("String length exceeds INT").into())
        };
        if self.all_null {
            return Ok(OffsetsLengthOut::AllNull { rows: out_rows });
        }
        match &self.kind {
            OffsetsPageKind::AllNull => Ok(OffsetsLengthOut::AllNull { rows: out_rows }),
            OffsetsPageKind::Constant {
                byte_len,
                utf8_delta,
            } => {
                let value = if char_length && self.is_utf8 {
                    to_i32(*byte_len - *utf8_delta)?
                } else {
                    to_i32(*byte_len)?
                };
                Ok(OffsetsLengthOut::Constant {
                    value,
                    rows: out_rows,
                    nulls: self.gather_null_words(active_rows),
                })
            }
            OffsetsPageKind::Variable {
                byte_lens,
                utf8_deltas,
            } => {
                let nulls = self.gather_null_words(active_rows);
                let mut values = Vec::with_capacity(out_rows);
                let use_delta = char_length && self.is_utf8 && !self.is_ascii;
                match (
                    active_rows,
                    use_delta.then_some(utf8_deltas.as_deref()).flatten(),
                ) {
                    (None, None) => {
                        for &bl in byte_lens {
                            values.push(to_i32(bl)?);
                        }
                    }
                    (None, Some(deltas)) => {
                        for (&bl, &dl) in byte_lens.iter().zip(deltas) {
                            values.push(to_i32(bl - dl)?);
                        }
                    }
                    (Some(rows), None) => {
                        for &r in rows {
                            values.push(to_i32(byte_lens[r as usize])?);
                        }
                    }
                    (Some(rows), Some(deltas)) => {
                        for &r in rows {
                            let i = r as usize;
                            values.push(to_i32(byte_lens[i] - deltas[i])?);
                        }
                    }
                }
                Ok(OffsetsLengthOut::Flat { values, nulls })
            }
        }
    }

    /// Evaluates `col = ''` (`negated = false`) or `col <> ''` (`negated = true`).
    pub fn eval_is_empty(&self, negated: bool, active_rows: Option<&[u32]>) -> OffsetsBoolOut {
        let out_rows = active_rows.map_or(self.num_rows, <[u32]>::len);
        if self.all_null {
            return OffsetsBoolOut::AllNull { rows: out_rows };
        }
        match &self.kind {
            OffsetsPageKind::AllNull => OffsetsBoolOut::AllNull { rows: out_rows },
            OffsetsPageKind::Constant { byte_len, .. } => OffsetsBoolOut::Constant {
                value: (*byte_len == 0) ^ negated,
                rows: out_rows,
                nulls: self.gather_null_words(active_rows),
            },
            OffsetsPageKind::Variable { byte_lens, .. } => {
                let nulls = self.gather_null_words(active_rows);
                let mut words = vec![0u64; out_rows.div_ceil(64)];
                match active_rows {
                    None => {
                        for (i, &bl) in byte_lens.iter().enumerate() {
                            if (bl == 0) ^ negated {
                                words[i >> 6] |= 1u64 << (i & 63);
                            }
                        }
                    }
                    Some(rows) => {
                        for (slot, &r) in rows.iter().enumerate() {
                            if (byte_lens[r as usize] == 0) ^ negated {
                                words[slot >> 6] |= 1u64 << (slot & 63);
                            }
                        }
                    }
                }
                OffsetsBoolOut::Flat {
                    words,
                    rows: out_rows,
                    nulls,
                }
            }
        }
    }

    /// Evaluates `col IS NULL` (`negated = false`) or `col IS NOT NULL` (`negated = true`).
    pub fn eval_is_null(&self, negated: bool, active_rows: Option<&[u32]>) -> OffsetsBoolOut {
        let out_rows = active_rows.map_or(self.num_rows, <[u32]>::len);
        if self.all_null {
            return OffsetsBoolOut::Constant {
                value: !negated,
                rows: out_rows,
                nulls: None,
            };
        }
        let Some(bm) = &self.nulls else {
            return OffsetsBoolOut::Constant {
                value: negated,
                rows: out_rows,
                nulls: None,
            };
        };
        let mut words = vec![0u64; out_rows.div_ceil(64)];
        match active_rows {
            None => {
                for i in 0..self.num_rows {
                    if bm.is_set(i) == negated {
                        words[i >> 6] |= 1u64 << (i & 63);
                    }
                }
            }
            Some(rows) => {
                for (slot, &r) in rows.iter().enumerate() {
                    if bm.is_set(r as usize) == negated {
                        words[slot >> 6] |= 1u64 << (slot & 63);
                    }
                }
            }
        }
        OffsetsBoolOut::Flat {
            words,
            rows: out_rows,
            nulls: None,
        }
    }

    /// Evaluates offsets-only empty/null predicates directly into [`SelectionWords`].
    pub fn eval_empty_predicates(
        &self,
        preds: &[FormatPredicate<'_>],
        initial_active: Option<BitSlice<'_>>,
    ) -> Option<SelectionWords> {
        let is_empty_lit = |lit: FormatScalarRef<'_>| match (self.is_utf8, lit) {
            (true, FormatScalarRef::Utf8(s)) => s.is_empty(),
            (false, FormatScalarRef::Binary(b)) => b.is_empty(),
            _ => false,
        };
        let supported = !preds.is_empty()
            && preds.iter().all(|p| match p {
                FormatPredicate::IsNull | FormatPredicate::IsNotNull => true,
                FormatPredicate::Cmp { lit, .. } => is_empty_lit(*lit),
                FormatPredicate::InSet(vals) => {
                    !vals.is_empty() && vals.iter().all(|v| v.is_null() || is_empty_lit(*v))
                }
                _ => false,
            });
        if !supported {
            return None;
        }
        let n = self.num_rows;
        let mut words = vec![0u64; n.div_ceil(64)];
        for r in 0..n {
            if initial_active.is_some_and(|a| !a.is_set(r)) {
                continue;
            }
            let is_valid = !self.all_null && self.nulls.as_ref().is_none_or(|bm| bm.is_set(r));
            let bl = if is_valid {
                match &self.kind {
                    OffsetsPageKind::AllNull => 0,
                    OffsetsPageKind::Constant { byte_len, .. } => *byte_len,
                    OffsetsPageKind::Variable { byte_lens, .. } => byte_lens[r],
                }
            } else {
                0
            };
            let mut keep = true;
            for pred in preds {
                let pass = match pred {
                    FormatPredicate::IsNull => !is_valid,
                    FormatPredicate::IsNotNull => is_valid,
                    FormatPredicate::Cmp { op, .. } => {
                        if !is_valid {
                            false
                        } else {
                            match op {
                                FormatCmpOp::Eq | FormatCmpOp::LtEq => bl == 0,
                                FormatCmpOp::NotEq | FormatCmpOp::Gt => bl != 0,
                                FormatCmpOp::Lt => false,
                                FormatCmpOp::GtEq => true,
                            }
                        }
                    }
                    FormatPredicate::InSet(vals) => {
                        is_valid && vals.iter().any(|v| is_empty_lit(*v)) && bl == 0
                    }
                    _ => false,
                };
                if !pass {
                    keep = false;
                    break;
                }
            }
            if keep {
                words[r >> 6] |= 1u64 << (r & 63);
            }
        }
        Some(SelectionWords::from_words(words, n))
    }

    /// Evaluates fast `Int32` length comparisons/BETWEEN/NULL predicates directly on offsets,
    /// returning `Ok(None)` when any predicate requires materialized evaluation.
    pub fn eval_length_predicates_fast(
        &self,
        char_length: bool,
        preds: &[FormatPredicate<'_>],
        initial_active: Option<BitSlice<'_>>,
    ) -> Result<Option<SelectionWords>, FormatError> {
        let fast_only = preds.iter().all(|p| match p {
            FormatPredicate::IsNull | FormatPredicate::IsNotNull => true,
            FormatPredicate::Cmp { lit, .. } => matches!(lit, FormatScalarRef::Int32(_)),
            FormatPredicate::Between { low, high } => {
                matches!(
                    (low, high),
                    (FormatScalarRef::Int32(_), FormatScalarRef::Int32(_))
                )
            }
            _ => false,
        });
        if !fast_only {
            return Ok(None);
        }
        let n = self.num_rows;
        let use_delta = char_length && self.is_utf8 && !self.is_ascii;
        let mut words = vec![0u64; n.div_ceil(64)];
        for r in 0..n {
            if initial_active.is_some_and(|a| !a.is_set(r)) {
                continue;
            }
            let is_valid = !self.all_null && self.nulls.as_ref().is_none_or(|bm| bm.is_set(r));
            let val_opt = if is_valid {
                let raw_len = match &self.kind {
                    OffsetsPageKind::AllNull => 0,
                    OffsetsPageKind::Constant {
                        byte_len,
                        utf8_delta,
                    } => {
                        if use_delta {
                            *byte_len - *utf8_delta
                        } else {
                            *byte_len
                        }
                    }
                    OffsetsPageKind::Variable {
                        byte_lens,
                        utf8_deltas,
                    } => match use_delta.then_some(utf8_deltas.as_deref()).flatten() {
                        Some(deltas) => byte_lens[r] - deltas[r],
                        None => byte_lens[r],
                    },
                };
                Some(
                    i32::try_from(raw_len)
                        .map_err(|_| FormatError::overflow("String length exceeds INT"))?,
                )
            } else {
                None
            };
            let mut keep = true;
            for pred in preds {
                let pass = match pred {
                    FormatPredicate::IsNull => val_opt.is_none(),
                    FormatPredicate::IsNotNull => val_opt.is_some(),
                    FormatPredicate::Cmp {
                        op,
                        lit: FormatScalarRef::Int32(rhs),
                    } => val_opt.is_some_and(|lhs| match op {
                        FormatCmpOp::Eq => lhs == *rhs,
                        FormatCmpOp::NotEq => lhs != *rhs,
                        FormatCmpOp::Lt => lhs < *rhs,
                        FormatCmpOp::LtEq => lhs <= *rhs,
                        FormatCmpOp::Gt => lhs > *rhs,
                        FormatCmpOp::GtEq => lhs >= *rhs,
                    }),
                    FormatPredicate::Between {
                        low: FormatScalarRef::Int32(lo),
                        high: FormatScalarRef::Int32(hi),
                    } => val_opt.is_some_and(|lhs| lhs >= *lo && lhs <= *hi),
                    _ => false,
                };
                if !pass {
                    keep = false;
                    break;
                }
            }
            if keep {
                words[r >> 6] |= 1u64 << (r & 63);
            }
        }
        Ok(Some(SelectionWords::from_words(words, n)))
    }

    /// Decodes a full split-stream `Plain` payload into `sink`, returning `(used_slab, is_ascii)`.
    pub fn decode_plain_payload_into(
        &self,
        payload: &[u8],
        sink: &mut impl ByteViewSink,
    ) -> Result<(bool, bool), FormatError> {
        let OffsetsPageKind::Variable { byte_lens, .. } = &self.kind else {
            exn::bail!(FormatError::data_corruption(
                "Expected Variable offsets record for split-stream Plain page"
            ));
        };
        build_split_plain_into(
            payload,
            byte_lens,
            self.nulls.is_some(),
            |i| self.nulls.as_ref().is_none_or(|bm| bm.is_set(i)),
            self.is_utf8,
            self.is_ascii,
            sink,
        )
    }

    /// Selectively decodes sorted `active_rows` from a split-stream `Plain` payload into `slab`
    /// + `sink`, returning `is_ascii`.
    pub fn decode_plain_payload_selected_into(
        &self,
        payload: &[u8],
        active_rows: &[u32],
        selected_nulls: Option<BitSlice<'_>>,
        slab: &mut Vec<u8>,
        sink: &mut impl ByteViewSink,
    ) -> Result<bool, FormatError> {
        let OffsetsPageKind::Variable { byte_lens, .. } = &self.kind else {
            exn::bail!(FormatError::data_corruption(
                "Expected Variable offsets record for split-stream Plain page"
            ));
        };
        let total: usize = byte_lens
            .iter()
            .try_fold(0usize, |acc, &l| acc.checked_add(l as usize))
            .ok_or_else(|| {
                FormatError::data_corruption("Goose split-stream payload length overflow")
            })?;
        if total != payload.len() {
            exn::bail!(FormatError::data_corruption(
                "Goose split-stream Plain payload length mismatch"
            ));
        }
        let max_row = active_rows
            .iter()
            .copied()
            .max()
            .map_or(0, |r| r as usize + 1);
        if max_row > byte_lens.len() {
            exn::bail!(FormatError::data_corruption(
                "Goose selective row index out of bounds"
            ));
        }
        let mut starts = Vec::with_capacity(max_row);
        let mut acc = 0usize;
        for &l in &byte_lens[..max_row] {
            starts.push(acc);
            acc += l as usize;
        }
        let payload_is_ascii = !self.is_utf8 || payload.is_ascii();
        if self.is_utf8 && self.is_ascii && !payload_is_ascii {
            exn::bail!(FormatError::data_corruption(
                "Goose offsets claimed ASCII page but payload contains non-ASCII bytes"
            ));
        }
        let mut out_ascii = self.is_utf8;
        for (out_idx, &r) in active_rows.iter().enumerate() {
            if selected_nulls.is_some_and(|n| !n.is_set(out_idx)) {
                sink.push_null();
                continue;
            }
            let row = r as usize;
            let start = starts[row];
            let slice = &payload[start..start + byte_lens[row] as usize];
            if !payload_is_ascii {
                if std::str::from_utf8(slice).is_err() {
                    exn::bail!(FormatError::data_corruption("Invalid UTF-8 in Goose page"));
                }
                if out_ascii && !slice.is_ascii() {
                    out_ascii = false;
                }
            }
            if slice.len() <= INLINE_VIEW_MAX {
                sink.push_inline(slice);
            } else {
                let off = u32::try_from(slab.len()).map_err(|_| {
                    FormatError::overflow("Selective string buffer offset exceeds u32")
                })?;
                slab.extend_from_slice(slice);
                sink.push_out_of_line(slice, off)?;
            }
        }
        Ok(out_ascii)
    }

    /// Decodes a split-stream `SubBlocks` slice `row_start..row_start + row_count` into `sink`,
    /// returning `(used_slab, is_ascii)`.
    pub fn decode_sub_block_payload_into(
        &self,
        payload: &[u8],
        row_start: usize,
        row_count: usize,
        sub_nulls: Option<BitSlice<'_>>,
        sink: &mut impl ByteViewSink,
    ) -> Result<(bool, bool), FormatError> {
        let row_end = row_start
            .checked_add(row_count)
            .filter(|&e| e <= self.num_rows)
            .ok_or_else(|| {
                FormatError::data_corruption("Goose sub-block row range out of bounds")
            })?;
        let OffsetsPageKind::Variable { byte_lens, .. } = &self.kind else {
            exn::bail!(FormatError::data_corruption(
                "Expected Variable offsets record for split-stream SubBlocks page"
            ));
        };
        build_split_plain_into(
            payload,
            &byte_lens[row_start..row_end],
            sub_nulls.is_some(),
            |i| sub_nulls.is_none_or(|bm| bm.is_set(i)),
            self.is_utf8,
            self.is_ascii,
            sink,
        )
    }
}
