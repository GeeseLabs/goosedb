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

use std::sync::Arc;

use bytes::Bytes;
use exn::Result;
use goose_function::predicate::EarlyPredicate;
use goose_function::predicate::eval_early_predicates;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_vector::BinaryView;
use goose_vector::Bitmap;
use goose_vector::ConstantVector;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::SelectivityVector;
use goose_vector::StringBuffer;
use goose_vector::StringView;
use goose_vector::Vector;

use crate::IoError;
use crate::paged::PageCodec;
use crate::paged::bitpack::PageDecompressor;
use crate::paged::bitpack::StripeDecomp;
use crate::paged::bitpack::bit_width_u64;
use crate::paged::bitpack::compress_page;
use crate::paged::bitpack::decode_null_header;
use crate::paged::bitpack::encode_null_header;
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
) -> Result<(Vec<u32>, usize), IoError> {
    if src.len() < 5 {
        exn::bail!(IoError::data_corruption(format!(
            "Truncated Goose offsets {label} header"
        )));
    }
    let min_v = u32::from_le_bytes(src[0..4].try_into().unwrap());
    let bw = src[4];
    if bw > 32 {
        exn::bail!(IoError::data_corruption(format!(
            "Invalid Goose offsets {label} bit width"
        )));
    }
    let packed_bytes = if bw == 0 {
        0
    } else {
        num_rows
            .checked_mul(usize::from(bw))
            .ok_or_else(|| IoError::data_corruption("Goose offsets bit count overflow"))?
            .div_ceil(8)
    };
    let end = 5usize
        .checked_add(packed_bytes)
        .filter(|&e| e <= src.len())
        .ok_or_else(|| {
            IoError::data_corruption(format!("Truncated Goose offsets {label} payload"))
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
                    IoError::data_corruption(format!("Goose offsets {label} value overflow"))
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
pub(crate) struct OffsetsBlockBuilder {
    is_utf8: bool,
    preferred_codec: PageCodec,
    zstd_level: i32,
    entries: Vec<(u32, u32, PageCodec)>,
    payload: Vec<u8>,
    scratch: Vec<u8>,
}

impl OffsetsBlockBuilder {
    pub(crate) fn new(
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
    fn push_raw_record(&mut self) -> Result<(), IoError> {
        let raw_len = u32::try_from(self.scratch.len())
            .map_err(|_| IoError::overflow("Goose offsets page exceeds 4 GiB"))?;
        if self.preferred_codec != PageCodec::None && self.scratch.len() >= 32 {
            let compressed =
                compress_page(&self.scratch, self.preferred_codec, self.zstd_level, None)?;
            if compressed.len().saturating_mul(100) <= self.scratch.len().saturating_mul(90) {
                let comp_len = u32::try_from(compressed.len()).map_err(|_| {
                    IoError::overflow("Goose compressed offsets page exceeds 4 GiB")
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

    pub(crate) fn push_all_null(&mut self) -> Result<(), IoError> {
        self.scratch.clear();
        self.scratch.push(PAGE_KIND_ALL_NULL);
        self.push_raw_record()
    }

    pub(crate) fn push_constant(
        &mut self,
        num_rows: usize,
        nulls: Option<&Bitmap>,
        start: usize,
        value: &[u8],
    ) -> Result<(), IoError> {
        let byte_len = u32::try_from(value.len())
            .map_err(|_| IoError::overflow("Goose string length exceeds u32"))?;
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
        let _ = encode_null_header(num_rows, nulls, start, &mut self.scratch);
        self.scratch.extend_from_slice(&byte_len.to_le_bytes());
        if has_delta {
            let delta = utf8_continuation_bytes(value);
            self.scratch.extend_from_slice(&delta.to_le_bytes());
        }
        self.push_raw_record()
    }

    pub(crate) fn push_variable<'a>(
        &mut self,
        num_rows: usize,
        nulls: Option<&Bitmap>,
        start: usize,
        get_row: impl Fn(usize) -> &'a [u8],
    ) -> Result<(), IoError> {
        let mut byte_lens = Vec::with_capacity(num_rows);
        let mut all_ascii = true;
        for i in 0..num_rows {
            if nulls.is_none_or(|b| b.is_set(start + i)) {
                let s = get_row(start + i);
                let l = u32::try_from(s.len())
                    .map_err(|_| IoError::overflow("Goose string length exceeds u32"))?;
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
        let _ = encode_null_header(num_rows, nulls, start, &mut self.scratch);
        encode_for_u32_stream(&byte_lens, &mut self.scratch);
        if has_delta {
            let mut deltas = Vec::with_capacity(num_rows);
            for i in 0..num_rows {
                if nulls.is_none_or(|b| b.is_set(start + i)) {
                    deltas.push(utf8_continuation_bytes(get_row(start + i)));
                } else {
                    deltas.push(0);
                }
            }
            encode_for_u32_stream(&deltas, &mut self.scratch);
        }
        self.push_raw_record()
    }

    pub(crate) fn finish(self) -> Result<Vec<u8>, IoError> {
        let page_count = u32::try_from(self.entries.len())
            .map_err(|_| IoError::overflow("Goose offsets page count exceeds u32"))?;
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
    ) -> Result<Self, IoError> {
        if bytes.len() < OFFSETS_HEADER_BYTES || &bytes[0..4] != OFFSETS_MAGIC {
            exn::bail!(IoError::data_corruption(
                "Invalid Goose offsets block magic"
            ));
        }
        let version = u16::from_le_bytes(bytes[4..6].try_into().unwrap());
        if version != OFFSETS_VERSION {
            exn::bail!(IoError::data_corruption(format!(
                "Unsupported Goose offsets block version {version}"
            )));
        }
        let flags = bytes[6];
        if flags & !OFFSETS_FLAG_IS_UTF8 != 0 || bytes[7] != 0 {
            exn::bail!(IoError::data_corruption(
                "Invalid flags or reserved byte in Goose offsets block"
            ));
        }
        let is_utf8 = (flags & OFFSETS_FLAG_IS_UTF8) != 0;
        if is_utf8 != expected_is_utf8 {
            exn::bail!(IoError::data_corruption(
                "Goose offsets block UTF-8 flag does not match column type"
            ));
        }
        let page_count = u32::from_le_bytes(bytes[8..12].try_into().unwrap());
        if page_count != expected_pages {
            exn::bail!(IoError::data_corruption(
                "Goose offsets block page count mismatch"
            ));
        }
        let dir_bytes = (page_count as usize)
            .checked_mul(OFFSETS_DIR_ENTRY_BYTES)
            .ok_or_else(|| IoError::data_corruption("Goose offsets directory size overflow"))?;
        let data_base = OFFSETS_HEADER_BYTES
            .checked_add(dir_bytes)
            .filter(|&e| e <= bytes.len())
            .ok_or_else(|| IoError::data_corruption("Truncated Goose offsets directory"))?;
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
                exn::bail!(IoError::data_corruption(
                    "Invalid Goose offsets page directory entry"
                ));
            }
            let next_rel = rel
                .checked_add(comp_len)
                .filter(|&e| e <= bytes.len())
                .ok_or_else(|| IoError::data_corruption("Truncated Goose offsets page payload"))?;
            entries.push(OffsetsPageDirEntry {
                rel_offset: rel,
                compressed_len: comp_len,
                uncompressed_len: uncomp_len,
                codec,
            });
            rel = next_rel;
        }
        if rel != bytes.len() {
            exn::bail!(IoError::data_corruption(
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
    ) -> Result<DecodedPageOffsets, IoError> {
        let entry = self
            .entries
            .get(page_idx)
            .ok_or_else(|| IoError::data_corruption("Goose offsets page index out of bounds"))?;
        let slice = &self.bytes[entry.rel_offset..entry.rel_offset + entry.compressed_len];
        let raw = decomp.decompress(slice, entry.uncompressed_len, entry.codec, decomp_ctx)?;
        let Some((&page_flags, rest)) = raw.split_first() else {
            exn::bail!(IoError::data_corruption("Empty Goose offsets page record"));
        };
        if page_flags & PAGE_FLAG_RESERVED_MASK != 0 {
            exn::bail!(IoError::data_corruption(
                "Non-zero reserved flags in Goose offsets page"
            ));
        }
        let kind_tag = page_flags & 0x03;
        let is_ascii = (page_flags & PAGE_FLAG_IS_ASCII) != 0;
        let has_delta = (page_flags & PAGE_FLAG_HAS_UTF8_DELTA) != 0;
        if has_delta && (!self.is_utf8 || is_ascii) {
            exn::bail!(IoError::data_corruption(
                "Invalid UTF-8 delta flag in Goose offsets page"
            ));
        }
        match kind_tag {
            PAGE_KIND_ALL_NULL => {
                if !rest.is_empty() || expected_null_count as usize != num_rows {
                    exn::bail!(IoError::data_corruption(
                        "Invalid AllNull Goose offsets page"
                    ));
                }
                Ok(DecodedPageOffsets {
                    num_rows,
                    is_utf8: self.is_utf8,
                    is_ascii: true,
                    all_null: true,
                    nulls: Some(Bitmap::new_all_unset(num_rows)),
                    kind: OffsetsPageKind::AllNull,
                })
            }
            PAGE_KIND_CONSTANT => {
                let (mut nulls, body_start, mut all_null) = decode_null_header(rest, num_rows)?;
                let observed_nulls = match &nulls {
                    None => 0,
                    Some(bm) => num_rows - bm.count_ones(),
                };
                if observed_nulls != expected_null_count as usize {
                    exn::bail!(IoError::data_corruption(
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
                    exn::bail!(IoError::data_corruption(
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
                    exn::bail!(IoError::data_corruption(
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
                let (mut nulls, body_start, mut all_null) = decode_null_header(rest, num_rows)?;
                let observed_nulls = match &nulls {
                    None => 0,
                    Some(bm) => num_rows - bm.count_ones(),
                };
                if observed_nulls != expected_null_count as usize {
                    exn::bail!(IoError::data_corruption(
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
                            exn::bail!(IoError::data_corruption(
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
                        exn::bail!(IoError::data_corruption(
                            "Trailing bytes in Goose offsets page record"
                        ));
                    }
                    for (&bl, &dl) in byte_lens.iter().zip(&deltas) {
                        if dl > bl {
                            exn::bail!(IoError::data_corruption(
                                "Goose offsets UTF-8 delta exceeds byte length"
                            ));
                        }
                    }
                    Some(deltas)
                } else {
                    if after_bytes != body.len() {
                        exn::bail!(IoError::data_corruption(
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
            _ => exn::bail!(IoError::data_corruption("Unknown Goose offsets page kind")),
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
    pub nulls: Option<Bitmap>,
    pub kind: OffsetsPageKind,
}

impl DecodedPageOffsets {
    fn gather_nulls(&self, active_rows: Option<&[u32]>) -> Option<Bitmap> {
        let bm = self.nulls.as_ref()?;
        match active_rows {
            None => Some(bm.clone()),
            Some(rows) => {
                let mut out = MutableBitmap::with_capacity(rows.len());
                let mut any_null = false;
                for &r in rows {
                    let valid = bm.is_set(r as usize);
                    out.push(valid);
                    any_null |= !valid;
                }
                any_null.then(|| out.freeze())
            }
        }
    }

    pub fn selected_nulls(&self, active_rows: &[u32]) -> Option<Bitmap> {
        self.gather_nulls(Some(active_rows))
    }

    /// Evaluates `LENGTH(col)` (`char_length = true` for `Utf8`, `false` for `Binary`) or
    /// `OCTET_LENGTH(col)` (`char_length = false`) directly into an `Int32` vector without
    /// reading payload pages.
    pub fn eval_length(
        &self,
        char_length: bool,
        active_rows: Option<&[u32]>,
    ) -> Result<Vector, IoError> {
        let out_rows = active_rows.map_or(self.num_rows, <[u32]>::len);
        let to_i32 = |n: u32| -> Result<i32, IoError> {
            i32::try_from(n).map_err(|_| IoError::overflow("String length exceeds INT").into())
        };
        if self.all_null {
            return Ok(Vector::new_null(DataType::Int32, out_rows));
        }
        match &self.kind {
            OffsetsPageKind::AllNull => Ok(Vector::new_null(DataType::Int32, out_rows)),
            OffsetsPageKind::Constant {
                byte_len,
                utf8_delta,
            } => {
                let val = if char_length && self.is_utf8 {
                    to_i32(*byte_len - *utf8_delta)?
                } else {
                    to_i32(*byte_len)?
                };
                let nulls = self.gather_nulls(active_rows);
                if nulls.is_none() {
                    Ok(Vector::Constant(ConstantVector::new(
                        ScalarValue::Int32(val),
                        out_rows,
                    )))
                } else {
                    let mut values = MutableBuffer::<i32>::with_capacity(out_rows);
                    values.resize(out_rows, val);
                    Ok(Vector::Flat(FlatVector::Int32 {
                        values: values.freeze(),
                        nulls,
                    }))
                }
            }
            OffsetsPageKind::Variable {
                byte_lens,
                utf8_deltas,
            } => {
                let nulls = self.gather_nulls(active_rows);
                let mut values = MutableBuffer::<i32>::with_capacity(out_rows);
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
                Ok(Vector::Flat(FlatVector::Int32 {
                    values: values.freeze(),
                    nulls,
                }))
            }
        }
    }

    /// Evaluates `col = ''` (`negated = false`) or `col <> ''` (`negated = true`) directly into
    /// a null-preserving `Boolean` vector without reading payload pages.
    pub fn eval_is_empty(&self, negated: bool, active_rows: Option<&[u32]>) -> Vector {
        let out_rows = active_rows.map_or(self.num_rows, <[u32]>::len);
        if self.all_null {
            return Vector::new_null(DataType::Boolean, out_rows);
        }
        match &self.kind {
            OffsetsPageKind::AllNull => Vector::new_null(DataType::Boolean, out_rows),
            OffsetsPageKind::Constant { byte_len, .. } => {
                let matched = (*byte_len == 0) ^ negated;
                let nulls = self.gather_nulls(active_rows);
                if nulls.is_none() {
                    Vector::Constant(ConstantVector::new(ScalarValue::Boolean(matched), out_rows))
                } else {
                    let values = if matched {
                        Bitmap::new_all_set(out_rows)
                    } else {
                        Bitmap::new_all_unset(out_rows)
                    };
                    Vector::Flat(FlatVector::Boolean { values, nulls })
                }
            }
            OffsetsPageKind::Variable { byte_lens, .. } => {
                let nulls = self.gather_nulls(active_rows);
                let mut values = MutableBitmap::with_capacity(out_rows);
                match active_rows {
                    None => {
                        for &bl in byte_lens {
                            values.push((bl == 0) ^ negated);
                        }
                    }
                    Some(rows) => {
                        for &r in rows {
                            values.push((byte_lens[r as usize] == 0) ^ negated);
                        }
                    }
                }
                Vector::Flat(FlatVector::Boolean {
                    values: values.freeze(),
                    nulls,
                })
            }
        }
    }

    /// Evaluates `col IS NULL` (`negated = false`) or `col IS NOT NULL` (`negated = true`)
    /// directly into a non-null `Boolean` vector without reading payload pages.
    pub fn eval_is_null(&self, negated: bool, active_rows: Option<&[u32]>) -> Vector {
        let out_rows = active_rows.map_or(self.num_rows, <[u32]>::len);
        if self.all_null {
            return Vector::Constant(ConstantVector::new(
                ScalarValue::Boolean(!negated),
                out_rows,
            ));
        }
        let Some(bm) = &self.nulls else {
            return Vector::Constant(ConstantVector::new(ScalarValue::Boolean(negated), out_rows));
        };
        let mut values = MutableBitmap::with_capacity(out_rows);
        match active_rows {
            None => {
                for i in 0..self.num_rows {
                    values.push(bm.is_set(i) == negated);
                }
            }
            Some(rows) => {
                for &r in rows {
                    values.push(bm.is_set(r as usize) == negated);
                }
            }
        }
        Vector::Flat(FlatVector::Boolean {
            values: values.freeze(),
            nulls: None,
        })
    }

    /// Evaluates offsets-only predicates (`IS [NOT] NULL`, `= ''`, `<> ''`, `> ''`, `<= ''`,
    /// `< ''`, `>= ''`, `IN ('')`) directly on this page's offsets without touching payload pages.
    /// Returns `None` if any predicate requires payload bytes.
    pub fn eval_predicates(
        &self,
        preds: &[EarlyPredicate],
        data_type: &DataType,
        initial_active: Option<&SelectivityVector>,
    ) -> Option<SelectivityVector> {
        if !predicates_supported_by_offsets(preds, data_type) {
            return None;
        }
        let n = self.num_rows;
        let mut bits = MutableBitmap::with_capacity(n);
        let check_row = |row: usize| -> bool {
            let is_valid = !self.all_null && self.nulls.as_ref().is_none_or(|bm| bm.is_set(row));
            let bl = if is_valid {
                match &self.kind {
                    OffsetsPageKind::AllNull => 0,
                    OffsetsPageKind::Constant { byte_len, .. } => *byte_len,
                    OffsetsPageKind::Variable { byte_lens, .. } => byte_lens[row],
                }
            } else {
                0
            };
            for pred in preds {
                let pass = match pred {
                    EarlyPredicate::IsNull => !is_valid,
                    EarlyPredicate::IsNotNull => is_valid,
                    EarlyPredicate::Cmp { op, .. } => {
                        if !is_valid {
                            false
                        } else {
                            match op {
                                BinaryOp::Eq | BinaryOp::LtEq => bl == 0,
                                BinaryOp::NotEq | BinaryOp::Gt => bl != 0,
                                BinaryOp::Lt => false,
                                BinaryOp::GtEq => true,
                                _ => return false,
                            }
                        }
                    }
                    EarlyPredicate::InSet(vals) => {
                        if !is_valid {
                            false
                        } else {
                            vals.iter().any(|v| is_empty_literal(v, data_type)) && bl == 0
                        }
                    }
                    _ => return false,
                };
                if !pass {
                    return false;
                }
            }
            true
        };
        for r in 0..n {
            let keep = initial_active.is_none_or(|s| s.is_selected(r)) && check_row(r);
            bits.push(keep);
        }
        Some(SelectivityVector::from_bitmap(bits.freeze()))
    }

    /// Evaluates `Int32` [`EarlyPredicate`]s targeting `ByteLen` (`char_length = false`) or
    /// `CharLen` (`char_length = true`) directly on this page's offsets without reading payload.
    pub fn eval_length_predicates(
        &self,
        char_length: bool,
        preds: &[EarlyPredicate],
        initial_active: Option<&SelectivityVector>,
        need_output_vector: bool,
    ) -> Result<(SelectivityVector, Option<Vector>), IoError> {
        let fast_only = !need_output_vector
            && preds.iter().all(|p| match p {
                EarlyPredicate::IsNull | EarlyPredicate::IsNotNull => true,
                EarlyPredicate::Cmp { op, lit } => {
                    matches!(
                        op,
                        BinaryOp::Eq
                            | BinaryOp::NotEq
                            | BinaryOp::Lt
                            | BinaryOp::LtEq
                            | BinaryOp::Gt
                            | BinaryOp::GtEq
                    ) && matches!(lit, ScalarValue::Int32(_))
                }
                EarlyPredicate::Between { low, high } => {
                    matches!((low, high), (ScalarValue::Int32(_), ScalarValue::Int32(_)))
                }
                _ => false,
            });
        if fast_only {
            let n = self.num_rows;
            let use_delta = char_length && self.is_utf8 && !self.is_ascii;
            let mut bits = MutableBitmap::with_capacity(n);
            for r in 0..n {
                if initial_active.is_some_and(|s| !s.is_selected(r)) {
                    bits.push(false);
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
                            .map_err(|_| IoError::overflow("String length exceeds INT"))?,
                    )
                } else {
                    None
                };
                let mut keep = true;
                for pred in preds {
                    let pass = match pred {
                        EarlyPredicate::IsNull => val_opt.is_none(),
                        EarlyPredicate::IsNotNull => val_opt.is_some(),
                        EarlyPredicate::Cmp {
                            op,
                            lit: ScalarValue::Int32(rhs),
                        } => val_opt.is_some_and(|lhs| match op {
                            BinaryOp::Eq => lhs == *rhs,
                            BinaryOp::NotEq => lhs != *rhs,
                            BinaryOp::Lt => lhs < *rhs,
                            BinaryOp::LtEq => lhs <= *rhs,
                            BinaryOp::Gt => lhs > *rhs,
                            BinaryOp::GtEq => lhs >= *rhs,
                            _ => false,
                        }),
                        EarlyPredicate::Between {
                            low: ScalarValue::Int32(lo),
                            high: ScalarValue::Int32(hi),
                        } => val_opt.is_some_and(|lhs| lhs >= *lo && lhs <= *hi),
                        _ => false,
                    };
                    if !pass {
                        keep = false;
                        break;
                    }
                }
                bits.push(keep);
            }
            return Ok((SelectivityVector::from_bitmap(bits.freeze()), None));
        }
        let vec = self.eval_length(char_length, None)?;
        let sel = eval_early_predicates(preds, &vec, initial_active)?;
        let keep = need_output_vector && sel.active_count() > 0;
        Ok((sel, keep.then_some(vec)))
    }

    /// Evaluates non-null `Boolean` [`EarlyPredicate`]s targeting `IsValid` directly on this
    /// page's validity bitmap without reading payload.
    pub fn eval_is_valid_predicates(
        &self,
        preds: &[EarlyPredicate],
        initial_active: Option<&SelectivityVector>,
        need_output_vector: bool,
    ) -> Result<(SelectivityVector, Option<Vector>), IoError> {
        let vec = self.eval_is_null(true, None);
        let sel = eval_early_predicates(preds, &vec, initial_active)?;
        let keep = need_output_vector && sel.active_count() > 0;
        Ok((sel, keep.then_some(vec)))
    }

    /// Zero-copy decoder for an owned pure-payload `Plain` variable-width page using `self`.
    pub fn decode_plain_payload_owned(&self, payload: Vec<u8>) -> Result<Vector, IoError> {
        if self.all_null {
            let dt = if self.is_utf8 {
                DataType::Utf8
            } else {
                DataType::Binary
            };
            return Ok(Vector::Constant(ConstantVector::new(
                ScalarValue::Null(dt),
                self.num_rows,
            )));
        }
        let OffsetsPageKind::Variable { byte_lens, .. } = &self.kind else {
            exn::bail!(IoError::data_corruption(
                "Expected Variable offsets record for split-stream Plain page"
            ));
        };
        if self.is_utf8 {
            let (views, used_slab, is_ascii) = build_split_plain_views::<StringView>(
                &payload,
                byte_lens,
                self.nulls.as_ref(),
                true,
                self.is_ascii,
            )?;
            let buffers = if used_slab {
                Arc::new(vec![StringBuffer::Owned(Arc::new(payload))])
            } else {
                Arc::new(Vec::new())
            };
            Ok(Vector::Flat(FlatVector::Utf8 {
                views,
                buffers,
                nulls: self.nulls.clone(),
                is_ascii,
            }))
        } else {
            let (views, used_slab, _) = build_split_plain_views::<BinaryView>(
                &payload,
                byte_lens,
                self.nulls.as_ref(),
                false,
                true,
            )?;
            let buffers = if used_slab {
                Arc::new(vec![StringBuffer::Owned(Arc::new(payload))])
            } else {
                Arc::new(Vec::new())
            };
            Ok(Vector::Flat(FlatVector::Binary {
                views,
                buffers,
                nulls: self.nulls.clone(),
            }))
        }
    }

    /// Decodes a borrowed pure-payload `Plain` page (all rows or sparse `active_rows` sliced
    /// directly by prefix byte offsets).
    pub fn decode_plain_payload(
        &self,
        payload: &[u8],
        active_rows: Option<&[u32]>,
    ) -> Result<Vector, IoError> {
        let out_rows = active_rows.map_or(self.num_rows, <[u32]>::len);
        if self.all_null {
            let dt = if self.is_utf8 {
                DataType::Utf8
            } else {
                DataType::Binary
            };
            return Ok(Vector::new_null(dt, out_rows));
        }
        let OffsetsPageKind::Variable { byte_lens, .. } = &self.kind else {
            exn::bail!(IoError::data_corruption(
                "Expected Variable offsets record for split-stream Plain page"
            ));
        };
        match active_rows {
            None => self.decode_plain_payload_owned(payload.to_vec()),
            Some(rows) => {
                let total: usize = byte_lens
                    .iter()
                    .try_fold(0usize, |acc, &l| acc.checked_add(l as usize))
                    .ok_or_else(|| {
                        IoError::data_corruption("Goose split-stream payload length overflow")
                    })?;
                if total != payload.len() {
                    exn::bail!(IoError::data_corruption(
                        "Goose split-stream Plain payload length mismatch"
                    ));
                }
                let max_row = rows.iter().copied().max().map_or(0, |r| r as usize + 1);
                if max_row > byte_lens.len() {
                    exn::bail!(IoError::data_corruption(
                        "Goose selective row index out of bounds"
                    ));
                }
                let mut starts = Vec::with_capacity(max_row);
                let mut acc = 0usize;
                for &l in &byte_lens[..max_row] {
                    starts.push(acc);
                    acc += l as usize;
                }
                let selected_nulls = self.gather_nulls(Some(rows));
                if self.is_utf8 {
                    let (views, buffers, is_ascii) = build_split_selected_views::<StringView>(
                        payload,
                        &starts,
                        byte_lens,
                        rows,
                        selected_nulls.as_ref(),
                        true,
                        self.is_ascii,
                    )?;
                    Ok(Vector::Flat(FlatVector::Utf8 {
                        views,
                        buffers,
                        nulls: selected_nulls,
                        is_ascii,
                    }))
                } else {
                    let (views, buffers, _) = build_split_selected_views::<BinaryView>(
                        payload,
                        &starts,
                        byte_lens,
                        rows,
                        selected_nulls.as_ref(),
                        false,
                        true,
                    )?;
                    Ok(Vector::Flat(FlatVector::Binary {
                        views,
                        buffers,
                        nulls: selected_nulls,
                    }))
                }
            }
        }
    }

    /// Zero-copy decoder for one owned pure-payload sub-block covering
    /// `row_start .. row_start + row_count`.
    pub fn decode_sub_block_payload_owned(
        &self,
        payload: Vec<u8>,
        row_start: usize,
        row_count: usize,
    ) -> Result<Vector, IoError> {
        let row_end = row_start
            .checked_add(row_count)
            .filter(|&e| e <= self.num_rows)
            .ok_or_else(|| IoError::data_corruption("Goose sub-block row range out of bounds"))?;
        if self.all_null {
            let dt = if self.is_utf8 {
                DataType::Utf8
            } else {
                DataType::Binary
            };
            return Ok(Vector::Constant(ConstantVector::new(
                ScalarValue::Null(dt),
                row_count,
            )));
        }
        let OffsetsPageKind::Variable { byte_lens, .. } = &self.kind else {
            exn::bail!(IoError::data_corruption(
                "Expected Variable offsets record for split-stream SubBlocks page"
            ));
        };
        let sub_lens = &byte_lens[row_start..row_end];
        let sub_nulls = self.nulls.as_ref().and_then(|bm| {
            let mut out = MutableBitmap::with_capacity(row_count);
            let mut any_null = false;
            for i in row_start..row_end {
                let valid = bm.is_set(i);
                out.push(valid);
                any_null |= !valid;
            }
            any_null.then(|| out.freeze())
        });
        if self.is_utf8 {
            let (views, used_slab, is_ascii) = build_split_plain_views::<StringView>(
                &payload,
                sub_lens,
                sub_nulls.as_ref(),
                true,
                self.is_ascii,
            )?;
            let buffers = if used_slab {
                Arc::new(vec![StringBuffer::Owned(Arc::new(payload))])
            } else {
                Arc::new(Vec::new())
            };
            Ok(Vector::Flat(FlatVector::Utf8 {
                views,
                buffers,
                nulls: sub_nulls,
                is_ascii,
            }))
        } else {
            let (views, used_slab, _) = build_split_plain_views::<BinaryView>(
                &payload,
                sub_lens,
                sub_nulls.as_ref(),
                false,
                true,
            )?;
            let buffers = if used_slab {
                Arc::new(vec![StringBuffer::Owned(Arc::new(payload))])
            } else {
                Arc::new(Vec::new())
            };
            Ok(Vector::Flat(FlatVector::Binary {
                views,
                buffers,
                nulls: sub_nulls,
            }))
        }
    }
}

#[inline]
fn is_empty_literal(lit: &ScalarValue, data_type: &DataType) -> bool {
    match (data_type, lit) {
        (DataType::Utf8, ScalarValue::Utf8(s)) => s.is_empty(),
        (DataType::Binary, ScalarValue::Binary(b)) => b.is_empty(),
        _ => false,
    }
}

/// Returns `true` when every predicate in `preds` can be evaluated strictly from a `GOF1`
/// offsets block without reading or decompressing variable-width payload pages.
pub fn predicates_supported_by_offsets(preds: &[EarlyPredicate], data_type: &DataType) -> bool {
    if preds.is_empty() || !matches!(data_type, DataType::Utf8 | DataType::Binary) {
        return false;
    }
    preds.iter().all(|pred| match pred {
        EarlyPredicate::IsNull | EarlyPredicate::IsNotNull => true,
        EarlyPredicate::Cmp { op, lit } => {
            matches!(
                op,
                BinaryOp::Eq
                    | BinaryOp::NotEq
                    | BinaryOp::Gt
                    | BinaryOp::LtEq
                    | BinaryOp::Lt
                    | BinaryOp::GtEq
            ) && is_empty_literal(lit, data_type)
        }
        EarlyPredicate::InSet(vals) => {
            !vals.is_empty()
                && vals
                    .iter()
                    .all(|v| v.is_null() || is_empty_literal(v, data_type))
        }
        _ => false,
    })
}

fn build_split_plain_views<V: Copy + Default + From<StringView> + Send + Sync + 'static>(
    payload: &[u8],
    byte_lens: &[u32],
    nulls: Option<&Bitmap>,
    is_utf8: bool,
    claimed_ascii: bool,
) -> Result<(goose_vector::AlignedBuffer<V>, bool, bool), IoError> {
    let total: usize = byte_lens
        .iter()
        .try_fold(0usize, |acc, &l| acc.checked_add(l as usize))
        .ok_or_else(|| IoError::data_corruption("Goose split-stream payload length overflow"))?;
    if total != payload.len() {
        exn::bail!(IoError::data_corruption(
            "Goose split-stream Plain payload length mismatch"
        ));
    }
    let payload_is_ascii = payload.is_ascii();
    if is_utf8 && claimed_ascii && !payload_is_ascii {
        exn::bail!(IoError::data_corruption(
            "Goose offsets claimed ASCII page but payload contains non-ASCII bytes"
        ));
    }
    let utf8_mode: u8 = if !is_utf8 || payload_is_ascii {
        0
    } else if nulls.is_none() {
        std::str::from_utf8(payload)
            .map_err(|_| IoError::data_corruption("Invalid UTF-8 in Goose page"))?;
        1
    } else {
        2
    };
    let mut views = MutableBuffer::<V>::with_capacity(byte_lens.len());
    let mut used_slab = false;
    let mut pos = 0usize;
    if nulls.is_none() && utf8_mode == 0 {
        for &l in byte_lens {
            let end = pos + l as usize;
            let slice = &payload[pos..end];
            if slice.len() <= StringView::INLINE_MAX {
                views.push(V::from(StringView::new_inline(slice)));
            } else {
                used_slab = true;
                let off = u32::try_from(pos)
                    .map_err(|_| IoError::overflow("Plain string buffer offset exceeds u32"))?;
                views.push(V::from(
                    StringView::try_new_out_of_line(slice, 0, off).map_err(IoError::from_vector)?,
                ));
            }
            pos = end;
        }
    } else {
        for (i, &l) in byte_lens.iter().enumerate() {
            let end = pos + l as usize;
            if nulls.is_some_and(|bm| !bm.is_set(i)) {
                views.push(V::default());
                pos = end;
                continue;
            }
            if utf8_mode == 1 {
                if end < payload.len() && (payload[end] & 0xC0) == 0x80 {
                    exn::bail!(IoError::data_corruption("Invalid UTF-8 in Goose page"));
                }
            } else if utf8_mode == 2 && std::str::from_utf8(&payload[pos..end]).is_err() {
                exn::bail!(IoError::data_corruption("Invalid UTF-8 in Goose page"));
            }
            let slice = &payload[pos..end];
            if slice.len() <= StringView::INLINE_MAX {
                views.push(V::from(StringView::new_inline(slice)));
            } else {
                used_slab = true;
                let off = u32::try_from(pos)
                    .map_err(|_| IoError::overflow("Plain string buffer offset exceeds u32"))?;
                views.push(V::from(
                    StringView::try_new_out_of_line(slice, 0, off).map_err(IoError::from_vector)?,
                ));
            }
            pos = end;
        }
    }
    Ok((views.freeze(), used_slab, is_utf8 && utf8_mode == 0))
}

type SelectedViews<V> = (goose_vector::AlignedBuffer<V>, Arc<Vec<StringBuffer>>, bool);

fn build_split_selected_views<V: Copy + Default + From<StringView> + Send + Sync + 'static>(
    payload: &[u8],
    starts: &[usize],
    byte_lens: &[u32],
    active_rows: &[u32],
    selected_nulls: Option<&Bitmap>,
    is_utf8: bool,
    claimed_ascii: bool,
) -> Result<SelectedViews<V>, IoError> {
    let payload_is_ascii = !is_utf8 || payload.is_ascii();
    if is_utf8 && claimed_ascii && !payload_is_ascii {
        exn::bail!(IoError::data_corruption(
            "Goose offsets claimed ASCII page but payload contains non-ASCII bytes"
        ));
    }
    let mut views = MutableBuffer::<V>::with_capacity(active_rows.len());
    let mut slab = Vec::new();
    let mut out_ascii = is_utf8;
    for (out_idx, &r) in active_rows.iter().enumerate() {
        if selected_nulls.is_some_and(|n| !n.is_set(out_idx)) {
            views.push(V::default());
            continue;
        }
        let row = r as usize;
        let start = starts[row];
        let slice = &payload[start..start + byte_lens[row] as usize];
        if !payload_is_ascii {
            if std::str::from_utf8(slice).is_err() {
                exn::bail!(IoError::data_corruption("Invalid UTF-8 in Goose page"));
            }
            if out_ascii && !slice.is_ascii() {
                out_ascii = false;
            }
        }
        if slice.len() <= StringView::INLINE_MAX {
            views.push(V::from(StringView::new_inline(slice)));
        } else {
            let off = u32::try_from(slab.len())
                .map_err(|_| IoError::overflow("Selective string buffer offset exceeds u32"))?;
            slab.extend_from_slice(slice);
            views.push(V::from(
                StringView::try_new_out_of_line(slice, 0, off).map_err(IoError::from_vector)?,
            ));
        }
    }
    let buffers = if slab.is_empty() {
        Arc::new(Vec::new())
    } else {
        Arc::new(vec![StringBuffer::Owned(Arc::new(slab))])
    };
    Ok((views.freeze(), buffers, out_ascii))
}
