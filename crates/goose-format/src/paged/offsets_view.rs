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

//! Zero-copy borrowed page view over `GOF1` offsets records for O(1) 64-lane tile seeking and
//! single-row byte-span lookup.

use exn::Result;

use crate::FormatError;
use crate::paged::NullHeaderRaw;
use crate::paged::PAGE_FLAG_TILE_PREFIX;
use crate::paged::bitpack::decode_null_header_raw;
use crate::paged::bitpack::low_bits_mask;
use crate::paged::bitpack::read_packed_bits;
use crate::paged::bitpack::unpack_bits_with;

const PAGE_KIND_ALL_NULL: u8 = 0;
const PAGE_KIND_CONSTANT: u8 = 1;
const PAGE_KIND_VARIABLE: u8 = 2;
const PAGE_FLAG_IS_ASCII: u8 = 1 << 2;
const PAGE_FLAG_HAS_UTF8_DELTA: u8 = 1 << 3;
const PAGE_FLAG_RESERVED_MASK: u8 = 0xE0;

#[derive(Clone, Copy, Debug)]
enum OffsetsPageViewKind<'a> {
    AllNull,
    Constant {
        byte_len: u32,
    },
    Variable {
        /// Optional `num_rows.div_ceil(64)` LE `u32` cumulative payload end offsets per 64-row
        /// tile.
        tile_prefix: Option<&'a [u8]>,
        min_len: u32,
        bw: u8,
        packed_lens: &'a [u8],
    },
}

/// Validated zero-copy borrowed view over one uncompressed `GOF1` page offsets record.
///
/// When `PAGE_FLAG_TILE_PREFIX` is present (`num_rows > 64`), locating any 64-lane tile's exact
/// `[start, end)` payload byte slice or any single row's `[start, end)` span is O(1) without
/// scanning preceding rows or allocating a 4,096-element `Vec<u32>`.
#[derive(Clone, Copy, Debug)]
pub struct OffsetsPageView<'a> {
    num_rows: usize,
    is_utf8: bool,
    is_ascii: bool,
    nulls: NullHeaderRaw<'a>,
    kind: OffsetsPageViewKind<'a>,
}

impl<'a> OffsetsPageView<'a> {
    pub fn parse(raw: &'a [u8], num_rows: usize, is_utf8: bool) -> Result<Self, FormatError> {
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
        if has_delta && (!is_utf8 || is_ascii) {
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
                if !rest.is_empty() {
                    exn::bail!(FormatError::data_corruption(
                        "Invalid AllNull Goose offsets page"
                    ));
                }
                Ok(Self {
                    num_rows,
                    is_utf8,
                    is_ascii: true,
                    nulls: NullHeaderRaw::AllNull,
                    kind: OffsetsPageViewKind::AllNull,
                })
            }
            PAGE_KIND_CONSTANT => {
                let (nulls, body_start) = decode_null_header_raw(rest, num_rows)?;
                let body = &rest[body_start..];
                let expected_body = if has_delta { 8 } else { 4 };
                if body.len() != expected_body {
                    exn::bail!(FormatError::data_corruption(
                        "Invalid Constant Goose offsets body length"
                    ));
                }
                let byte_len = u32::from_le_bytes(body[0..4].try_into().unwrap());
                Ok(Self {
                    num_rows,
                    is_utf8,
                    is_ascii,
                    nulls,
                    kind: OffsetsPageViewKind::Constant { byte_len },
                })
            }
            PAGE_KIND_VARIABLE => {
                let (nulls, body_start) = decode_null_header_raw(rest, num_rows)?;
                let mut body = &rest[body_start..];
                let tile_prefix = if has_tile_prefix {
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
                    // Validate checkpoints are monotonically non-decreasing.
                    let mut prev = 0u32;
                    for chunk in prefix_raw.as_chunks::<4>().0 {
                        let cur = u32::from_le_bytes(*chunk);
                        if cur < prev {
                            exn::bail!(FormatError::data_corruption(
                                "Non-monotonic Goose offsets tile prefix checkpoints"
                            ));
                        }
                        prev = cur;
                    }
                    body = after_prefix;
                    Some(prefix_raw)
                } else {
                    None
                };
                if body.len() < 5 {
                    exn::bail!(FormatError::data_corruption(
                        "Truncated Goose offsets byte_len header"
                    ));
                }
                let min_len = u32::from_le_bytes(body[0..4].try_into().unwrap());
                let bw = body[4];
                if bw > 32 {
                    exn::bail!(FormatError::data_corruption(
                        "Invalid Goose offsets byte_len bit width"
                    ));
                }
                let packed_bytes = if bw == 0 {
                    0
                } else {
                    num_rows
                        .checked_mul(usize::from(bw))
                        .ok_or_else(|| {
                            FormatError::data_corruption("Goose offsets bit count overflow")
                        })?
                        .div_ceil(8)
                };
                let end = 5usize
                    .checked_add(packed_bytes)
                    .filter(|&e| e <= body.len())
                    .ok_or_else(|| {
                        FormatError::data_corruption("Truncated Goose offsets byte_len payload")
                    })?;
                Ok(Self {
                    num_rows,
                    is_utf8,
                    is_ascii,
                    nulls,
                    kind: OffsetsPageViewKind::Variable {
                        tile_prefix,
                        min_len,
                        bw,
                        packed_lens: &body[5..end],
                    },
                })
            }
            _ => exn::bail!(FormatError::data_corruption(
                "Unknown Goose offsets page kind"
            )),
        }
    }

    #[inline]
    pub fn num_rows(&self) -> usize {
        self.num_rows
    }

    #[inline]
    pub fn is_utf8(&self) -> bool {
        self.is_utf8
    }

    #[inline]
    pub fn is_ascii(&self) -> bool {
        self.is_ascii
    }

    #[inline]
    pub fn nulls(&self) -> NullHeaderRaw<'a> {
        self.nulls
    }

    #[inline]
    pub fn has_tile_prefix(&self) -> bool {
        matches!(
            self.kind,
            OffsetsPageViewKind::Variable {
                tile_prefix: Some(_),
                ..
            }
        )
    }

    /// Returns the 64-lane validity mask for `tile_idx` in O(1).
    #[inline]
    pub fn tile_validity_word(&self, tile_idx: usize) -> u64 {
        self.nulls.tile_validity_word(tile_idx, self.num_rows)
    }

    /// Returns the exact `[start, end)` byte range in the data page covered by 64-lane tile
    /// `tile_idx` in O(1), or `None` when this is a legacy `Variable` record without
    /// `PAGE_FLAG_TILE_PREFIX`.
    #[inline]
    pub fn tile_byte_range(&self, tile_idx: usize) -> Option<(u32, u32)> {
        if tile_idx.saturating_mul(64) >= self.num_rows {
            return None;
        }
        match self.kind {
            OffsetsPageViewKind::AllNull => Some((0, 0)),
            OffsetsPageViewKind::Constant { byte_len } => Some((0, byte_len)),
            OffsetsPageViewKind::Variable {
                tile_prefix: Some(prefix),
                ..
            } => {
                let end = u32::from_le_bytes(
                    prefix[tile_idx * 4..(tile_idx + 1) * 4].try_into().unwrap(),
                );
                let start = if tile_idx == 0 {
                    0
                } else {
                    u32::from_le_bytes(prefix[(tile_idx - 1) * 4..tile_idx * 4].try_into().unwrap())
                };
                Some((start, end))
            }
            OffsetsPageViewKind::Variable {
                tile_prefix: None, ..
            } => None,
        }
    }

    /// Unpacks ONLY the `<= 64` per-row byte lengths of 64-lane tile `tile_idx` into `out`,
    /// returning `(tile_start_byte_offset, lane_count)` where `tile_start_byte_offset` is `Some`
    /// whenever `PAGE_FLAG_TILE_PREFIX` is present (or `tile_idx == 0` / `Constant` / `AllNull`).
    pub fn decode_tile_lengths(
        &self,
        tile_idx: usize,
        out: &mut [u32; 64],
    ) -> Result<(Option<u32>, usize), FormatError> {
        let start_row = tile_idx.saturating_mul(64);
        if start_row >= self.num_rows {
            return Ok((None, 0));
        }
        let count = (self.num_rows - start_row).min(64);
        match self.kind {
            OffsetsPageViewKind::AllNull => {
                out[..count].fill(0);
                Ok((Some(0), count))
            }
            OffsetsPageViewKind::Constant { byte_len } => {
                for (i, slot) in out[..count].iter_mut().enumerate() {
                    *slot = if self.nulls.is_valid(start_row + i) {
                        byte_len
                    } else {
                        0
                    };
                }
                Ok((Some(0), count))
            }
            OffsetsPageViewKind::Variable {
                tile_prefix,
                min_len,
                bw,
                packed_lens,
            } => {
                let tile_start = if tile_idx == 0 {
                    Some(0)
                } else {
                    tile_prefix.map(|prefix| {
                        u32::from_le_bytes(
                            prefix[(tile_idx - 1) * 4..tile_idx * 4].try_into().unwrap(),
                        )
                    })
                };
                if bw == 0 {
                    out[..count].fill(min_len);
                } else {
                    let byte_start = tile_idx * 8 * usize::from(bw);
                    let byte_len = (count * usize::from(bw)).div_ceil(8);
                    let slice = &packed_lens[byte_start..byte_start + byte_len];
                    let mut overflow = false;
                    unpack_bits_with(slice, count, bw, |i, d| {
                        match u32::try_from(d).ok().and_then(|dv| min_len.checked_add(dv)) {
                            Some(v) => out[i] = v,
                            None => overflow = true,
                        }
                    });
                    if overflow {
                        exn::bail!(FormatError::data_corruption(
                            "Goose offsets byte_len value overflow"
                        ));
                    }
                }
                Ok((tile_start, count))
            }
        }
    }

    /// Returns the exact `[start, end)` byte span inside the data page for single row `row_idx`,
    /// or `Ok(None)` if `row_idx` is NULL.
    ///
    /// With `PAGE_FLAG_TILE_PREFIX` present, this executes in O(1) (`<= 64` length reads inside
    /// `tile_idx = row_idx >> 6`). Without checkpoints, falls back to scanning `0..=row_idx`.
    pub fn row_byte_span(&self, row_idx: usize) -> Result<Option<(u32, u32)>, FormatError> {
        if row_idx >= self.num_rows {
            exn::bail!(FormatError::data_corruption(
                "Goose offsets row index out of bounds"
            ));
        }
        if !self.nulls.is_valid(row_idx) {
            return Ok(None);
        }
        match self.kind {
            OffsetsPageViewKind::AllNull => Ok(None),
            OffsetsPageViewKind::Constant { byte_len } => Ok(Some((0, byte_len))),
            OffsetsPageViewKind::Variable {
                tile_prefix,
                min_len,
                bw,
                packed_lens,
            } => {
                let (scan_start, mut off) = if let Some(prefix) = tile_prefix {
                    let tile_idx = row_idx >> 6;
                    let base = if tile_idx == 0 {
                        0
                    } else {
                        u32::from_le_bytes(
                            prefix[(tile_idx - 1) * 4..tile_idx * 4].try_into().unwrap(),
                        )
                    };
                    (tile_idx << 6, base)
                } else {
                    (0, 0)
                };
                if bw == 0 {
                    let preceding = u32::try_from(row_idx - scan_start)
                        .ok()
                        .and_then(|n| n.checked_mul(min_len))
                        .and_then(|bytes| off.checked_add(bytes))
                        .ok_or_else(|| {
                            FormatError::data_corruption("Goose offsets byte span overflow")
                        })?;
                    let end = preceding.checked_add(min_len).ok_or_else(|| {
                        FormatError::data_corruption("Goose offsets byte span overflow")
                    })?;
                    return Ok(Some((preceding, end)));
                }
                let bw_usize = usize::from(bw);
                let mask = low_bits_mask(bw);
                for r in scan_start..row_idx {
                    let d = read_packed_bits(packed_lens, r * bw_usize, mask);
                    let len = u32::try_from(d)
                        .ok()
                        .and_then(|dv| min_len.checked_add(dv))
                        .ok_or_else(|| {
                            FormatError::data_corruption("Goose offsets byte_len value overflow")
                        })?;
                    off = off.checked_add(len).ok_or_else(|| {
                        FormatError::data_corruption("Goose offsets byte span overflow")
                    })?;
                }
                let d = read_packed_bits(packed_lens, row_idx * bw_usize, mask);
                let len = u32::try_from(d)
                    .ok()
                    .and_then(|dv| min_len.checked_add(dv))
                    .ok_or_else(|| {
                        FormatError::data_corruption("Goose offsets byte_len value overflow")
                    })?;
                let end = off.checked_add(len).ok_or_else(|| {
                    FormatError::data_corruption("Goose offsets byte span overflow")
                })?;
                Ok(Some((off, end)))
            }
        }
    }
}
