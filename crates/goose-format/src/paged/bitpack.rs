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
use crate::paged::MAX_ZSTD_WINDOW_LOG;
use crate::paged::PageCodec;

/// Compact LSB-first validity bitmask bytes (`bit i == 1` means row `i` is valid / non-null).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ValidityMask {
    bytes: Vec<u8>,
    len: usize,
}

impl ValidityMask {
    pub fn from_le_bytes(src: &[u8], len: usize) -> Self {
        let nbytes = len.div_ceil(8);
        let mut bytes = vec![0u8; nbytes];
        let copy = src.len().min(nbytes);
        bytes[..copy].copy_from_slice(&src[..copy]);
        let rem = len & 7;
        if rem != 0 && nbytes > 0 {
            bytes[nbytes - 1] &= (1u8 << rem) - 1;
        }
        Self { bytes, len }
    }

    pub fn all_unset(len: usize) -> Self {
        Self {
            bytes: vec![0u8; len.div_ceil(8)],
            len,
        }
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.len
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[inline]
    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }

    #[inline]
    pub fn is_set(&self, i: usize) -> bool {
        (self.bytes[i >> 3] & (1u8 << (i & 7))) != 0
    }

    pub fn count_ones(&self) -> usize {
        self.bytes.iter().map(|b| b.count_ones() as usize).sum()
    }
}

/// Raw decoded page null header before materializing into an engine bitmap.
#[derive(Clone, Copy, Debug)]
pub enum NullHeaderRaw<'a> {
    AllValid,
    AllNull,
    Bitmap(&'a [u8]),
}

impl<'a> NullHeaderRaw<'a> {
    /// Returns whether `row_idx` is valid (non-null) in O(1).
    #[inline]
    pub fn is_valid(&self, row_idx: usize) -> bool {
        match *self {
            Self::AllValid => true,
            Self::AllNull => false,
            Self::Bitmap(bytes) => bytes
                .get(row_idx >> 3)
                .is_some_and(|&b| (b & (1u8 << (row_idx & 7))) != 0),
        }
    }

    /// Returns the 64-lane validity word for `tile_idx` (`rows = tile_idx * 64 .. min(end,
    /// num_rows)`), with bits past `num_rows` masked to 0.
    #[inline]
    pub fn tile_validity_word(&self, tile_idx: usize, num_rows: usize) -> u64 {
        let start = tile_idx.saturating_mul(64);
        if start >= num_rows {
            return 0;
        }
        let count = (num_rows - start).min(64);
        let mask = if count == 64 {
            u64::MAX
        } else {
            (1u64 << count) - 1
        };
        match *self {
            Self::AllValid => mask,
            Self::AllNull => 0,
            Self::Bitmap(bytes) => {
                let byte_off = tile_idx * 8;
                let word = match bytes.get(byte_off..).and_then(<[u8]>::first_chunk::<8>) {
                    Some(chunk) => u64::from_le_bytes(*chunk),
                    None => {
                        let mut buf = [0u8; 8];
                        let tail = bytes.get(byte_off..).unwrap_or_default();
                        buf[..tail.len()].copy_from_slice(tail);
                        u64::from_le_bytes(buf)
                    }
                };
                word & mask
            }
        }
    }
}

#[inline]
pub const fn bit_width_u64(max_val: u64) -> u8 {
    if max_val == 0 {
        0
    } else {
        (64 - max_val.leading_zeros()) as u8
    }
}

#[inline]
pub const fn zigzag_encode(v: i64) -> u64 {
    ((v << 1) ^ (v >> 63)) as u64
}

#[inline]
pub fn zigzag_decode(z: u64) -> i64 {
    ((z >> 1) as i64) ^ (-((z & 1) as i64))
}

/// Mask selecting the low `bw` bits (`bw` in `0..=64`).
#[inline]
pub fn low_bits_mask(bw: u8) -> u64 {
    match bw {
        0 => 0,
        64.. => u64::MAX,
        _ => (1u64 << bw) - 1,
    }
}

/// Packs `vals` LSB-first into a contiguous little-endian bit stream of `ceil(len * bw / 8)`
/// bytes. Only the low `bw` bits of each value are stored.
pub fn pack_u64_lanes(vals: &[u64], bw: u8, out: &mut Vec<u8>) {
    if bw == 0 || vals.is_empty() {
        return;
    }
    if bw >= 64 {
        out.reserve(vals.len() * 8);
        for &v in vals {
            out.extend_from_slice(&v.to_le_bytes());
        }
        return;
    }
    let bw32 = u32::from(bw);
    let mask = low_bits_mask(bw);
    out.reserve((vals.len() * usize::from(bw)).div_ceil(8));
    // `acc` holds `filled < 64` pending bits; each full word is flushed as 8 LE bytes.
    let mut acc = 0u64;
    let mut filled = 0u32;
    for &v in vals {
        let v = v & mask;
        acc |= v << filled;
        let next = filled + bw32;
        if next >= 64 {
            out.extend_from_slice(&acc.to_le_bytes());
            // `bw < 64` makes `filled > 0` here, so the shift is in range.
            acc = v >> (64 - filled);
            filled = next - 64;
        } else {
            filled = next;
        }
    }
    let tail = (filled as usize).div_ceil(8);
    out.extend_from_slice(&acc.to_le_bytes()[..tail]);
}

/// Reads the `mask`-wide value starting at absolute bit `bit` of an LSB-first stream. Bytes past
/// the end of `src` read as zero.
#[inline(always)]
pub fn read_packed_bits(src: &[u8], bit: usize, mask: u64) -> u64 {
    let byte = bit >> 3;
    let window = match src.get(byte..).and_then(<[u8]>::first_chunk::<16>) {
        Some(chunk) => u128::from_le_bytes(*chunk),
        None => {
            let mut buf = [0u8; 16];
            let rest = src.get(byte..).unwrap_or_default();
            buf[..rest.len()].copy_from_slice(rest);
            u128::from_le_bytes(buf)
        }
    };
    ((window >> (bit & 7)) as u64) & mask
}

/// Calls `put(i, value)` for the `count` consecutive `bw`-bit values of an LSB-first stream, in
/// order. Values past the end of `src` decode as zero.
#[inline(always)]
pub fn unpack_bits_with(src: &[u8], count: usize, bw: u8, mut put: impl FnMut(usize, u64)) {
    #[inline(always)]
    fn widen<const W: usize>(
        src: &[u8],
        count: usize,
        put: &mut impl FnMut(usize, u64),
        read: impl Fn([u8; W]) -> u64,
    ) {
        let (chunks, _) = src.as_chunks::<W>();
        let n = chunks.len().min(count);
        for (i, c) in chunks[..n].iter().enumerate() {
            put(i, read(*c));
        }
        for i in n..count {
            put(i, 0);
        }
    }
    match bw {
        0 => (0..count).for_each(|i| put(i, 0)),
        8 => widen::<1>(src, count, &mut put, |b| u64::from(b[0])),
        16 => widen::<2>(src, count, &mut put, |b| u64::from(u16::from_le_bytes(b))),
        32 => widen::<4>(src, count, &mut put, |b| u64::from(u32::from_le_bytes(b))),
        64.. => widen::<8>(src, count, &mut put, u64::from_le_bytes),
        _ => {
            let mask = low_bits_mask(bw);
            let bw = usize::from(bw);
            // Values whose whole 8-byte window lies inside `src` take one unaligned load; widths
            // above 57 bits may straddle 9 bytes and use the 16-byte window instead.
            let fast = if bw <= 57 && src.len() >= 8 {
                ((src.len() - 8) * 8 / bw + 1).min(count)
            } else {
                0
            };
            for i in 0..fast {
                let bit = i * bw;
                let word = u64::from_le_bytes(*src[bit >> 3..].first_chunk::<8>().unwrap());
                put(i, (word >> (bit & 7)) & mask);
            }
            for i in fast..count {
                put(i, read_packed_bits(src, i * bw, mask));
            }
        }
    }
}

pub fn unpack_u64_lanes(src: &[u8], count: usize, bw: u8, dst: &mut Vec<u64>) {
    dst.clear();
    dst.resize(count, 0);
    unpack_bits_with(src, count, bw, |i, v| dst[i] = v);
}

/// Unpacks ONLY the row positions named in `rows` from a tightly bit-packed LE stream.
pub fn unpack_u64_selected(src: &[u8], rows: &[u32], bw: u8, dst: &mut Vec<u64>) {
    dst.clear();
    if bw == 0 {
        dst.resize(rows.len(), 0);
        return;
    }
    let mask = low_bits_mask(bw);
    let bw = usize::from(bw.min(64));
    dst.extend(
        rows.iter()
            .map(|&r| read_packed_bits(src, r as usize * bw, mask)),
    );
}

#[inline]
pub(crate) fn write_varint_u32(mut v: u32, out: &mut Vec<u8>) {
    while v >= 0x80 {
        out.push(((v as u8) & 0x7F) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

#[inline]
pub fn read_varint_u32(src: &[u8], pos: &mut usize) -> Result<u32, FormatError> {
    let mut shift = 0u32;
    let mut v = 0u32;
    loop {
        if *pos >= src.len() || shift >= 35 {
            exn::bail!(FormatError::data_corruption("Invalid Goose varint"));
        }
        let b = src[*pos];
        *pos += 1;
        v |= u32::from(b & 0x7F) << shift;
        if b & 0x80 == 0 {
            return Ok(v);
        }
        shift += 7;
    }
}

// =============================================================================
// Page null header encoding / decoding
// =============================================================================

pub fn encode_null_header_with(
    num_rows: usize,
    has_nulls: bool,
    is_valid: impl Fn(usize) -> bool,
    out: &mut Vec<u8>,
) -> u32 {
    if !has_nulls {
        out.push(0);
        return 0;
    }
    let mut null_count = 0u32;
    for i in 0..num_rows {
        if !is_valid(i) {
            null_count += 1;
        }
    }
    if null_count == 0 {
        out.push(0);
    } else if null_count as usize == num_rows {
        out.push(1);
    } else {
        out.push(2);
        let nbytes = num_rows.div_ceil(8);
        let base = out.len();
        out.resize(base + nbytes, 0);
        let dst = &mut out[base..];
        for i in 0..num_rows {
            if is_valid(i) {
                dst[i >> 3] |= 1u8 << (i & 7);
            }
        }
    }
    null_count
}

pub fn decode_null_header_raw(
    raw: &[u8],
    num_rows: usize,
) -> Result<(NullHeaderRaw<'_>, usize), FormatError> {
    if raw.is_empty() {
        exn::bail!(FormatError::data_corruption("Empty Goose page"));
    }
    match raw[0] {
        0 => Ok((NullHeaderRaw::AllValid, 1)),
        1 => Ok((NullHeaderRaw::AllNull, 1)),
        2 => {
            let nbytes = num_rows.div_ceil(8);
            let end = 1usize
                .checked_add(nbytes)
                .filter(|&e| e <= raw.len())
                .ok_or_else(|| FormatError::data_corruption("Truncated Goose null bitmap"))?;
            Ok((NullHeaderRaw::Bitmap(&raw[1..end]), end))
        }
        _ => exn::bail!(FormatError::data_corruption(
            "Invalid Goose null header mode"
        )),
    }
}

pub fn decode_null_header_mask(
    raw: &[u8],
    num_rows: usize,
) -> Result<(Option<ValidityMask>, usize, bool), FormatError> {
    match decode_null_header_raw(raw, num_rows)? {
        (NullHeaderRaw::AllValid, end) => Ok((None, end, false)),
        (NullHeaderRaw::AllNull, end) => Ok((Some(ValidityMask::all_unset(num_rows)), end, true)),
        (NullHeaderRaw::Bitmap(bytes), end) => Ok((
            Some(ValidityMask::from_le_bytes(bytes, num_rows)),
            end,
            false,
        )),
    }
}

// =============================================================================
// Per-page compression / decompression
// =============================================================================

pub fn compress_page(
    raw: &[u8],
    codec: PageCodec,
    zstd_level: i32,
    zstd_dict: Option<&[u8]>,
) -> Result<Vec<u8>, FormatError> {
    match codec {
        PageCodec::None => Ok(raw.to_vec()),
        PageCodec::Lz4 => Ok(lz4_flex::block::compress(raw)),
        PageCodec::Snappy => crate::paged::snappy::compress(raw),
        PageCodec::Zstd => zstd::bulk::compress(raw, zstd_level).map_err(|e| {
            FormatError::internal(format!("Failed to compress Goose Zstd page: {e}")).into()
        }),
        PageCodec::ZstdDict => {
            let dict =
                zstd_dict.ok_or_else(|| FormatError::internal("Missing Zstd dict for page"))?;
            let mut comp =
                zstd::bulk::Compressor::with_dictionary(zstd_level, dict).map_err(|e| {
                    FormatError::internal(format!("Failed to init Zstd dict compressor: {e}"))
                })?;
            comp.compress(raw).map_err(|e| {
                FormatError::internal(format!("Failed to compress ZstdDict page: {e}")).into()
            })
        }
    }
}

/// Reusable per-driver decompression state shared across all columns of a stripe and pooled on
/// `GooseTableSource`, avoiding per-column/per-stripe `ZSTD_createDCtx` allocations and buffer
/// zero-fills.
pub struct StripeDecomp {
    zstd: Option<zstd::bulk::Decompressor<'static>>,
    scratch: Vec<u8>,
}

impl Default for StripeDecomp {
    fn default() -> Self {
        Self::new()
    }
}

impl StripeDecomp {
    pub fn new() -> Self {
        Self {
            zstd: None,
            scratch: Vec::new(),
        }
    }
}

pub struct PageDecompressor {
    zstd_dict: Option<zstd::bulk::Decompressor<'static>>,
}

impl PageDecompressor {
    pub fn new(zstd_dict_bytes: Option<&[u8]>) -> Result<Self, FormatError> {
        let zstd_dict = match zstd_dict_bytes {
            Some(d) => {
                let mut dec = zstd::bulk::Decompressor::with_dictionary(d).map_err(|e| {
                    FormatError::data_corruption(format!("Invalid Goose Zstd dictionary: {e}"))
                })?;
                let _ = dec.set_parameter(zstd::zstd_safe::DParameter::WindowLogMax(
                    MAX_ZSTD_WINDOW_LOG,
                ));
                Some(dec)
            }
            None => None,
        };
        Ok(Self { zstd_dict })
    }

    fn decompress_into_vec(
        &mut self,
        src: &[u8],
        uncompressed_len: usize,
        codec: PageCodec,
        zstd: &mut Option<zstd::bulk::Decompressor<'static>>,
        dst: &mut Vec<u8>,
    ) -> Result<(), FormatError> {
        match codec {
            PageCodec::None => {
                if src.len() != uncompressed_len {
                    exn::bail!(FormatError::data_corruption(
                        "Goose uncompressed page length mismatch"
                    ));
                }
                dst.clear();
                dst.extend_from_slice(src);
            }
            PageCodec::Lz4 => {
                if dst.len() < uncompressed_len {
                    dst.resize(uncompressed_len, 0);
                }
                let n = lz4_flex::block::decompress_into(src, &mut dst[..uncompressed_len])
                    .map_err(|e| {
                        FormatError::data_corruption(format!("Invalid Goose LZ4 page: {e}"))
                    })?;
                if n != uncompressed_len {
                    exn::bail!(FormatError::data_corruption(
                        "Goose LZ4 page decoded length mismatch"
                    ));
                }
                dst.truncate(uncompressed_len);
            }
            PageCodec::Snappy => {
                if dst.len() < uncompressed_len {
                    dst.resize(uncompressed_len, 0);
                }
                crate::paged::snappy::decompress(src, &mut dst[..uncompressed_len])?;
                dst.truncate(uncompressed_len);
            }
            PageCodec::Zstd => {
                if zstd.is_none() {
                    let mut dec = zstd::bulk::Decompressor::new().map_err(|e| {
                        FormatError::internal(format!("Failed to init Zstd decompressor: {e}"))
                    })?;
                    let _ = dec.set_parameter(zstd::zstd_safe::DParameter::WindowLogMax(
                        MAX_ZSTD_WINDOW_LOG,
                    ));
                    *zstd = Some(dec);
                }
                dst.clear();
                dst.reserve(uncompressed_len);
                let n = zstd
                    .as_mut()
                    .unwrap()
                    .decompress_to_buffer(src, dst)
                    .map_err(|e| {
                        FormatError::data_corruption(format!("Invalid Goose Zstd page: {e}"))
                    })?;
                if n != uncompressed_len {
                    exn::bail!(FormatError::data_corruption(
                        "Goose Zstd page decoded length mismatch"
                    ));
                }
            }
            PageCodec::ZstdDict => {
                let dec = self.zstd_dict.as_mut().ok_or_else(|| {
                    FormatError::data_corruption("Missing Zstd dictionary for ZstdDict page")
                })?;
                dst.clear();
                dst.reserve(uncompressed_len);
                let n = dec.decompress_to_buffer(src, dst).map_err(|e| {
                    FormatError::data_corruption(format!("Invalid Goose ZstdDict page: {e}"))
                })?;
                if n != uncompressed_len {
                    exn::bail!(FormatError::data_corruption(
                        "Goose ZstdDict page decoded length mismatch"
                    ));
                }
            }
        }
        Ok(())
    }

    pub fn decompress<'a>(
        &mut self,
        src: &'a [u8],
        uncompressed_len: usize,
        codec: PageCodec,
        ctx: &'a mut StripeDecomp,
    ) -> Result<&'a [u8], FormatError> {
        if codec == PageCodec::None {
            if src.len() != uncompressed_len {
                exn::bail!(FormatError::data_corruption(
                    "Goose uncompressed page length mismatch"
                ));
            }
            return Ok(src);
        }
        self.decompress_into_vec(
            src,
            uncompressed_len,
            codec,
            &mut ctx.zstd,
            &mut ctx.scratch,
        )?;
        Ok(&ctx.scratch[..uncompressed_len])
    }

    /// Decompresses directly into a freshly allocated owned `Vec<u8>` without zero-filling
    /// (for Zstd/ZstdDict), enabling zero-copy `StringBuffer::Owned` handoff on plain
    /// variable-width pages.
    pub fn decompress_owned(
        &mut self,
        src: &[u8],
        uncompressed_len: usize,
        codec: PageCodec,
        ctx: &mut StripeDecomp,
    ) -> Result<Vec<u8>, FormatError> {
        let mut out = Vec::with_capacity(uncompressed_len);
        self.decompress_into_vec(src, uncompressed_len, codec, &mut ctx.zstd, &mut out)?;
        Ok(out)
    }
}

// =============================================================================
// Per-page zone-map pruning
// =============================================================================
