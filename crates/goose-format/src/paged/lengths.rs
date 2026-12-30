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

//! Per-chunk length region for variable-width `.goose` columns.
//!
//! A length region stores one independently checksummed length block per data page, so a query
//! that only needs `LENGTH(col)` / `OCTET_LENGTH(col)` can decode row lengths without reading
//! or materializing the page payload (plain bytes, dictionary entries or FSST symbols).
//!
//! ```text
//! [magic "GLN1"][version u16 = 1][flags u16 = 0][page_count u32]
//! [page_count × descriptor: rel_offset u32, len u32, crc32 u32, flags u8, reserved u8×3]
//! [page blocks, each laid out as:]
//!   [null header][min_byte_len u32][bw_byte u8][packed byte_len - min_byte_len]
//!   [min_char_delta u32][bw_delta u8][packed (byte_len - char_len) - min_char_delta]  // Utf8 only
//! ```

use exn::Result;
use goose_ir::LengthKind;
use goose_vector::AlignedBuffer;
use goose_vector::Bitmap;
use goose_vector::MutableBuffer;

use super::bitpack::bit_width_u64;
use super::bitpack::decode_null_header;
use super::bitpack::decode_null_header_selected;
use super::bitpack::encode_null_header;
use super::bitpack::pack_u64_lanes;
use super::bitpack::unpack_u64_lanes;
use super::bitpack::unpack_u64_selected;
use crate::IoError;

pub const LENGTH_REGION_MAGIC: [u8; 4] = *b"GLN1";
pub const LENGTH_REGION_VERSION: u16 = 1;
const HEADER_BYTES: usize = 12;
const DESCRIPTOR_BYTES: usize = 16;
const PAGE_FLAG_HAS_CHAR_STREAM: u8 = 1 << 0;
const SUPPORTED_PAGE_FLAGS: u8 = PAGE_FLAG_HAS_CHAR_STREAM;

/// Decoded length values and null bitmap of one page.
#[derive(Debug)]
pub struct DecodedLengthPage {
    pub values: AlignedBuffer<i32>,
    pub nulls: Option<Bitmap>,
}

/// Parsed view of a chunk's length region. Page blocks are verified lazily on decode.
pub struct LengthRegion<'a> {
    bytes: &'a [u8],
    page_count: usize,
}

impl<'a> LengthRegion<'a> {
    /// Validates the header and descriptor-table length without walking every descriptor.
    /// Used when decoding pages one at a time; each accessed descriptor is still validated.
    pub fn parse_header(bytes: &'a [u8]) -> Result<Self, IoError> {
        if bytes.len() < HEADER_BYTES || bytes[0..4] != LENGTH_REGION_MAGIC {
            exn::bail!(IoError::data_corruption(
                "Invalid Goose length region magic"
            ));
        }
        let version = u16::from_le_bytes(bytes[4..6].try_into().unwrap());
        if version != LENGTH_REGION_VERSION {
            exn::bail!(IoError::data_corruption(format!(
                "Unsupported Goose length region version {version}"
            )));
        }
        let flags = u16::from_le_bytes(bytes[6..8].try_into().unwrap());
        if flags != 0 {
            exn::bail!(IoError::data_corruption(
                "Unsupported Goose length region flags"
            ));
        }
        let page_count = u32::from_le_bytes(bytes[8..12].try_into().unwrap()) as usize;
        page_count
            .checked_mul(DESCRIPTOR_BYTES)
            .and_then(|n| n.checked_add(HEADER_BYTES))
            .filter(|&end| end <= bytes.len())
            .ok_or_else(|| IoError::data_corruption("Truncated Goose length region descriptors"))?;
        Ok(Self { bytes, page_count })
    }

    /// Validates the region header and every descriptor; page blocks are checked when decoded.
    pub fn parse(bytes: &'a [u8]) -> Result<Self, IoError> {
        let region = Self::parse_header(bytes)?;
        let table_end = HEADER_BYTES + region.page_count * DESCRIPTOR_BYTES;
        for page in 0..region.page_count {
            region.validate_descriptor(page, table_end)?;
        }
        Ok(region)
    }

    fn validate_descriptor(&self, page: usize, table_end: usize) -> Result<Descriptor, IoError> {
        let desc = descriptor(self.bytes, page)?;
        let start = desc.rel_offset as usize;
        let end = start
            .checked_add(desc.len as usize)
            .filter(|&end| end <= self.bytes.len())
            .ok_or_else(|| IoError::data_corruption("Invalid Goose length page bounds"))?;
        if start < table_end || end <= start {
            exn::bail!(IoError::data_corruption("Invalid Goose length page bounds"));
        }
        if desc.flags & !SUPPORTED_PAGE_FLAGS != 0 {
            exn::bail!(IoError::data_corruption(
                "Unsupported Goose length page flags"
            ));
        }
        Ok(desc)
    }

    pub fn page_count(&self) -> usize {
        self.page_count
    }

    fn page_block(&self, page: usize) -> Result<&'a [u8], IoError> {
        if page >= self.page_count {
            exn::bail!(IoError::data_corruption(
                "Goose length page index out of bounds"
            ));
        }
        let table_end = HEADER_BYTES + self.page_count * DESCRIPTOR_BYTES;
        let desc = self.validate_descriptor(page, table_end)?;
        let start = desc.rel_offset as usize;
        let end = start + desc.len as usize;
        let block = &self.bytes[start..end];
        if crc32fast::hash(block) != desc.crc32 {
            exn::bail!(IoError::data_corruption(
                "Invalid Goose length page checksum"
            ));
        }
        Ok(block)
    }

    /// Decodes all `num_rows` rows of `page`.
    pub fn decode_page(
        &self,
        page: usize,
        num_rows: usize,
        kind: LengthKind,
    ) -> Result<DecodedLengthPage, IoError> {
        let block = self.page_block(page)?;
        let flags = descriptor(self.bytes, page)?.flags;
        let (nulls, body_start, all_null) = decode_null_header(block, num_rows)?;
        let body = &block[body_start..];
        let (byte_lens, char_deltas, has_char) = parse_length_streams(body, num_rows, flags)?;
        let values = build_values(
            &byte_lens,
            char_deltas.as_deref(),
            has_char,
            kind,
            nulls.as_ref(),
        )?;
        Ok(DecodedLengthPage {
            values,
            nulls: if all_null {
                Some(Bitmap::new_all_unset(num_rows))
            } else {
                nulls
            },
        })
    }

    /// Decodes only `active_rows` of `page`, returning dense values in that order.
    pub fn decode_page_selected(
        &self,
        page: usize,
        num_rows: usize,
        active_rows: &[u32],
        kind: LengthKind,
    ) -> Result<DecodedLengthPage, IoError> {
        if active_rows.iter().any(|&row| row as usize >= num_rows) {
            exn::bail!(IoError::data_corruption(
                "Goose length selected row out of bounds"
            ));
        }
        let block = self.page_block(page)?;
        let flags = descriptor(self.bytes, page)?.flags;
        let (nulls, body_start, all_null) =
            decode_null_header_selected(block, num_rows, active_rows)?;
        let body = &block[body_start..];
        let (byte_lens, char_deltas, has_char) =
            parse_length_streams_selected(body, num_rows, active_rows, flags)?;
        let values = build_values(
            &byte_lens,
            char_deltas.as_deref(),
            has_char,
            kind,
            nulls.as_ref(),
        )?;
        Ok(DecodedLengthPage {
            values,
            nulls: if all_null {
                Some(Bitmap::new_all_unset(active_rows.len()))
            } else {
                nulls
            },
        })
    }
}

#[derive(Clone, Copy)]
struct Descriptor {
    rel_offset: u32,
    len: u32,
    crc32: u32,
    flags: u8,
}

fn descriptor(bytes: &[u8], page: usize) -> Result<Descriptor, IoError> {
    let start = HEADER_BYTES + page * DESCRIPTOR_BYTES;
    let src = &bytes[start..start + DESCRIPTOR_BYTES];
    let flags = src[12];
    if src[13..16] != [0, 0, 0] {
        exn::bail!(IoError::data_corruption(
            "Non-zero Goose length descriptor reserved bytes"
        ));
    }
    Ok(Descriptor {
        rel_offset: u32::from_le_bytes(src[0..4].try_into().unwrap()),
        len: u32::from_le_bytes(src[4..8].try_into().unwrap()),
        crc32: u32::from_le_bytes(src[8..12].try_into().unwrap()),
        flags,
    })
}

/// Encodes the length region for one variable-width column chunk.
///
/// `get_row` returns the raw bytes of each non-null row; null rows are stored with length 0.
/// UTF-8 columns additionally store `byte_len - char_len` (the number of extra UTF-8 bytes) so
/// `LENGTH(Utf8)` can be answered without scanning payload bytes.
pub fn encode_length_region<'a>(
    num_rows: usize,
    page_rows: usize,
    nulls: Option<&Bitmap>,
    is_utf8: bool,
    get_row: &impl Fn(usize) -> &'a [u8],
) -> Result<Vec<u8>, IoError> {
    let page_rows = page_rows.max(1);
    let page_count = num_rows.div_ceil(page_rows);
    let table_end = HEADER_BYTES
        .checked_add(
            page_count
                .checked_mul(DESCRIPTOR_BYTES)
                .ok_or_else(|| IoError::overflow("Goose length region descriptor overflow"))?,
        )
        .ok_or_else(|| IoError::overflow("Goose length region descriptor overflow"))?;
    let mut out = Vec::with_capacity(table_end + num_rows.div_ceil(8));
    out.extend_from_slice(&LENGTH_REGION_MAGIC);
    out.extend_from_slice(&LENGTH_REGION_VERSION.to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes());
    out.extend_from_slice(
        &u32::try_from(page_count)
            .map_err(|_| IoError::overflow("Goose length region page count exceeds u32"))?
            .to_le_bytes(),
    );
    // Reserve the descriptor table; each page block is written after it and its descriptor is
    // filled in at `HEADER_BYTES + page * DESCRIPTOR_BYTES`.
    out.resize(table_end, 0);

    let mut byte_lens = Vec::new();
    let mut char_deltas = Vec::new();
    let mut raw = Vec::new();
    for page in 0..page_count {
        let page_start = page * page_rows;
        let len = (num_rows - page_start).min(page_rows);
        raw.clear();
        let _ = encode_null_header(len, nulls, page_start, &mut raw);
        byte_lens.clear();
        char_deltas.clear();
        let mut min_byte = u32::MAX;
        let mut max_byte = 0u32;
        let mut min_delta = u32::MAX;
        let mut max_delta = 0u32;
        for i in 0..len {
            let row = page_start + i;
            let valid = nulls.is_none_or(|bm| bm.is_set(row));
            let s: &[u8] = if valid { get_row(row) } else { &[] };
            let byte_len = u32::try_from(s.len())
                .map_err(|_| IoError::overflow("Goose string length exceeds u32"))?;
            let char_delta = if is_utf8 {
                let chars = u32::try_from(char_count(s))
                    .map_err(|_| IoError::overflow("Goose string character count exceeds u32"))?;
                byte_len.checked_sub(chars).ok_or_else(|| {
                    IoError::data_corruption("Invalid UTF-8 string character count")
                })?
            } else {
                0
            };
            byte_lens.push(byte_len);
            char_deltas.push(char_delta);
            min_byte = min_byte.min(byte_len);
            max_byte = max_byte.max(byte_len);
            min_delta = min_delta.min(char_delta);
            max_delta = max_delta.max(char_delta);
        }
        if len == 0 {
            min_byte = 0;
            min_delta = 0;
        }
        encode_lens(&byte_lens, min_byte, max_byte, &mut raw);
        if is_utf8 {
            encode_lens(&char_deltas, min_delta, max_delta, &mut raw);
        }
        let rel_offset = u32::try_from(out.len())
            .map_err(|_| IoError::overflow("Goose length region exceeds u32"))?;
        let block_len = u32::try_from(raw.len())
            .map_err(|_| IoError::overflow("Goose length page exceeds u32"))?;
        let crc32 = crc32fast::hash(&raw);
        let desc_start = HEADER_BYTES + page * DESCRIPTOR_BYTES;
        out[desc_start..desc_start + 4].copy_from_slice(&rel_offset.to_le_bytes());
        out[desc_start + 4..desc_start + 8].copy_from_slice(&block_len.to_le_bytes());
        out[desc_start + 8..desc_start + 12].copy_from_slice(&crc32.to_le_bytes());
        out[desc_start + 12] = if is_utf8 {
            PAGE_FLAG_HAS_CHAR_STREAM
        } else {
            0
        };
        out.extend_from_slice(&raw);
    }
    Ok(out)
}

fn encode_lens(lens: &[u32], min_l: u32, max_l: u32, out: &mut Vec<u8>) {
    let bw = bit_width_u64(u64::from(max_l - min_l));
    out.extend_from_slice(&min_l.to_le_bytes());
    out.push(bw);
    if bw > 0 {
        let deltas: Vec<u64> = lens.iter().map(|&l| u64::from(l - min_l)).collect();
        pack_u64_lanes(&deltas, bw, out);
    }
}

/// Counts Unicode scalar values in valid UTF-8 bytes; matches `goose_function::kernels::char_count`.
fn char_count(bytes: &[u8]) -> usize {
    if bytes.is_ascii() {
        bytes.len()
    } else {
        bytes.iter().filter(|b| *b & 0xC0 != 0x80).count()
    }
}

fn read_stream(body: &[u8], pos: &mut usize, num_rows: usize) -> Result<(u32, Vec<u64>), IoError> {
    let header_end = pos
        .checked_add(5)
        .filter(|&end| end <= body.len())
        .ok_or_else(|| IoError::data_corruption("Truncated Goose length stream header"))?;
    let min_l = u32::from_le_bytes(body[*pos..*pos + 4].try_into().unwrap());
    let bw = body[*pos + 4];
    *pos = header_end;
    if bw > 64 {
        exn::bail!(IoError::data_corruption(
            "Invalid Goose length stream bit width"
        ));
    }
    let packed_bytes = if bw == 0 {
        0
    } else {
        num_rows
            .checked_mul(usize::from(bw))
            .ok_or_else(|| IoError::data_corruption("Goose length bit count overflow"))?
            .div_ceil(8)
    };
    let end = pos
        .checked_add(packed_bytes)
        .filter(|&end| end <= body.len())
        .ok_or_else(|| IoError::data_corruption("Truncated Goose packed length stream"))?;
    let mut vals = Vec::new();
    if bw == 0 {
        vals.resize(num_rows, u64::from(min_l));
    } else {
        unpack_u64_lanes(&body[*pos..end], num_rows, bw, &mut vals);
        for v in &mut vals {
            let delta = u32::try_from(*v)
                .map_err(|_| IoError::data_corruption("Goose length delta exceeds u32"))?;
            *v = u64::from(
                min_l
                    .checked_add(delta)
                    .ok_or_else(|| IoError::data_corruption("Goose length overflow"))?,
            );
        }
    }
    *pos = end;
    Ok((min_l, vals))
}

fn parse_length_streams(
    body: &[u8],
    num_rows: usize,
    flags: u8,
) -> Result<(Vec<u32>, Option<Vec<u32>>, bool), IoError> {
    let mut pos = 0usize;
    let (_, byte_vals) = read_stream(body, &mut pos, num_rows)?;
    let byte_lens = to_u32_vec(&byte_vals)?;
    let has_char = flags & PAGE_FLAG_HAS_CHAR_STREAM != 0;
    let char_deltas = if has_char {
        let (_, vals) = read_stream(body, &mut pos, num_rows)?;
        Some(to_u32_vec(&vals)?)
    } else {
        None
    };
    if pos != body.len() {
        exn::bail!(IoError::data_corruption(
            "Trailing bytes in Goose length page"
        ));
    }
    Ok((byte_lens, char_deltas, has_char))
}

fn parse_length_streams_selected(
    body: &[u8],
    num_rows: usize,
    active_rows: &[u32],
    flags: u8,
) -> Result<(Vec<u32>, Option<Vec<u32>>, bool), IoError> {
    let mut pos = 0usize;
    let byte_lens = read_stream_selected(body, &mut pos, num_rows, active_rows)?;
    let has_char = flags & PAGE_FLAG_HAS_CHAR_STREAM != 0;
    let char_deltas = if has_char {
        Some(read_stream_selected(body, &mut pos, num_rows, active_rows)?)
    } else {
        None
    };
    if pos != body.len() {
        exn::bail!(IoError::data_corruption(
            "Trailing bytes in Goose length page"
        ));
    }
    Ok((byte_lens, char_deltas, has_char))
}

fn read_stream_selected(
    body: &[u8],
    pos: &mut usize,
    num_rows: usize,
    active_rows: &[u32],
) -> Result<Vec<u32>, IoError> {
    let header_end = pos
        .checked_add(5)
        .filter(|&end| end <= body.len())
        .ok_or_else(|| IoError::data_corruption("Truncated Goose length stream header"))?;
    let min_l = u32::from_le_bytes(body[*pos..*pos + 4].try_into().unwrap());
    let bw = body[*pos + 4];
    *pos = header_end;
    if bw > 64 {
        exn::bail!(IoError::data_corruption(
            "Invalid Goose length stream bit width"
        ));
    }
    let packed_bytes = if bw == 0 {
        0
    } else {
        num_rows
            .checked_mul(usize::from(bw))
            .ok_or_else(|| IoError::data_corruption("Goose length bit count overflow"))?
            .div_ceil(8)
    };
    let end = pos
        .checked_add(packed_bytes)
        .filter(|&end| end <= body.len())
        .ok_or_else(|| IoError::data_corruption("Truncated Goose packed length stream"))?;
    let mut vals = Vec::new();
    if bw == 0 {
        vals.resize(active_rows.len(), min_l);
    } else {
        let mut raw = Vec::new();
        unpack_u64_selected(&body[*pos..end], active_rows, bw, &mut raw);
        vals.reserve(active_rows.len());
        for v in raw {
            let delta = u32::try_from(v)
                .map_err(|_| IoError::data_corruption("Goose length delta exceeds u32"))?;
            vals.push(
                min_l
                    .checked_add(delta)
                    .ok_or_else(|| IoError::data_corruption("Goose length overflow"))?,
            );
        }
    }
    *pos = end;
    Ok(vals)
}

fn to_u32_vec(vals: &[u64]) -> Result<Vec<u32>, IoError> {
    let mut out = Vec::with_capacity(vals.len());
    for &v in vals {
        out.push(
            u32::try_from(v).map_err(|_| IoError::data_corruption("Goose length exceeds u32"))?,
        );
    }
    Ok(out)
}

fn build_values(
    byte_lens: &[u32],
    char_deltas: Option<&[u32]>,
    has_char: bool,
    kind: LengthKind,
    nulls: Option<&Bitmap>,
) -> Result<AlignedBuffer<i32>, IoError> {
    let n = byte_lens.len();
    let mut out = MutableBuffer::<i32>::with_capacity(n);
    out.resize(n, 0);
    for (i, dst) in out.as_mut_slice().iter_mut().enumerate() {
        if nulls.is_some_and(|bm| !bm.is_set(i)) {
            continue;
        }
        let value = match kind {
            LengthKind::Byte => byte_lens[i],
            LengthKind::Char => {
                let deltas = char_deltas.ok_or_else(|| {
                    IoError::data_corruption("Goose length page has no character length stream")
                })?;
                byte_lens[i].checked_sub(deltas[i]).ok_or_else(|| {
                    IoError::data_corruption("Goose character length exceeds byte length")
                })?
            }
        };
        *dst = i32::try_from(value).map_err(|_| IoError::overflow("String length exceeds INT"))?;
    }
    if kind == LengthKind::Char && !has_char {
        exn::bail!(IoError::data_corruption(
            "Goose length page has no character length stream"
        ));
    }
    Ok(out.freeze())
}
