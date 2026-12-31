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
use crate::paged::PageCodec;
use crate::paged::bitpack::PageDecompressor;
use crate::paged::bitpack::StripeDecomp;
use crate::paged::bitpack::ValidityMask;
use crate::paged::bitpack::bit_width_u64;
use crate::paged::bitpack::compress_page;
use crate::paged::bitpack::decode_null_header_mask;
use crate::paged::bitpack::encode_null_header_with;
use crate::paged::bitpack::pack_u64_lanes;
use crate::paged::bitpack::unpack_u64_lanes;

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
const PAGE_FLAG_RESERVED_MASK: u8 = 0xF0;

const MAX_OFFSETS_PAGE_UNCOMPRESSED_BYTES: usize = 16 << 20;

#[inline]
fn utf8_continuation_bytes(bytes: &[u8]) -> u32 {
    if bytes.is_ascii() {
        return 0;
    }
    bytes.iter().filter(|&&b| (b & 0xC0) == 0x80).count() as u32
}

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
            entries: Vec::with_capacity(page_count_hint),
            payload: Vec::with_capacity(page_count_hint.saturating_mul(256)),
            scratch: Vec::with_capacity(8192),
        }
    }

    /// Encodes one page's raw offsets record with adaptive compression into `self.payload`.
    fn push_raw_record(&mut self) -> Result<(), FormatError> {
        let raw_len = u32::try_from(self.scratch.len())
            .map_err(|_| FormatError::overflow("Goose offsets page exceeds 4 GiB"))?;
        if self.preferred_codec != PageCodec::None && self.scratch.len() >= 32 {
            let compressed =
                compress_page(&self.scratch, self.preferred_codec, self.zstd_level, None)?;
            if compressed.len().saturating_mul(100) <= self.scratch.len().saturating_mul(90) {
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

    pub fn push_all_null(&mut self) -> Result<(), FormatError> {
        self.scratch.clear();
        self.scratch.push(PAGE_KIND_ALL_NULL);
        self.push_raw_record()
    }

    pub fn push_constant(
        &mut self,
        num_rows: usize,
        has_nulls: bool,
        is_valid: impl Fn(usize) -> bool,
        value: &[u8],
    ) -> Result<(), FormatError> {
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
        if has_delta {
            let delta = utf8_continuation_bytes(value);
            self.scratch.extend_from_slice(&delta.to_le_bytes());
        }
        self.push_raw_record()
    }

    pub fn push_variable<'a>(
        &mut self,
        num_rows: usize,
        has_nulls: bool,
        is_valid: impl Fn(usize) -> bool,
        get_row: impl Fn(usize) -> &'a [u8],
    ) -> Result<(), FormatError> {
        let mut byte_lens = Vec::with_capacity(num_rows);
        let mut all_ascii = true;
        for i in 0..num_rows {
            if !has_nulls || is_valid(i) {
                let s = get_row(i);
                let l = u32::try_from(s.len())
                    .map_err(|_| FormatError::overflow("Goose string length exceeds u32"))?;
                byte_lens.push(l);
                if self.is_utf8 && all_ascii && !s.is_ascii() {
                    all_ascii = false;
                }
            } else {
                byte_lens.push(0);
            }
        }
        let is_ascii = !self.is_utf8 || all_ascii;
        let has_delta = self.is_utf8 && !is_ascii;
        let mut flags = PAGE_KIND_VARIABLE;
        if is_ascii {
            flags |= PAGE_FLAG_IS_ASCII;
        }
        if has_delta {
            flags |= PAGE_FLAG_HAS_UTF8_DELTA;
        }
        self.scratch.clear();
        self.scratch.push(flags);
        let _ = encode_null_header_with(num_rows, has_nulls, &is_valid, &mut self.scratch);
        encode_for_u32_stream(&byte_lens, &mut self.scratch);
        if has_delta {
            let mut deltas = Vec::with_capacity(num_rows);
            for i in 0..num_rows {
                if !has_nulls || is_valid(i) {
                    deltas.push(utf8_continuation_bytes(get_row(i)));
                } else {
                    deltas.push(0);
                }
            }
            encode_for_u32_stream(&deltas, &mut self.scratch);
        }
        self.push_raw_record()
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
        if has_delta && (!self.is_utf8 || is_ascii) {
            exn::bail!(FormatError::data_corruption(
                "Invalid UTF-8 delta flag in Goose offsets page"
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
                let body = &rest[body_start..];
                let (byte_lens, after_bytes) =
                    decode_for_u32_stream(body, num_rows, tmp_u64, "byte_len")?;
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
