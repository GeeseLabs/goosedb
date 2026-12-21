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
use goose_vector::Bitmap;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;

use super::MAX_ZSTD_WINDOW_LOG;
use super::PageCodec;
use crate::IoError;

#[inline]
pub fn bit_width_u64(max_val: u64) -> u8 {
    if max_val == 0 {
        0
    } else {
        (64 - max_val.leading_zeros()) as u8
    }
}

#[inline]
pub(super) fn zigzag_encode(v: i64) -> u64 {
    ((v << 1) ^ (v >> 63)) as u64
}

#[inline]
pub(super) fn zigzag_decode(z: u64) -> i64 {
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
pub(super) fn read_packed_bits(src: &[u8], bit: usize, mask: u64) -> u64 {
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
pub(super) fn unpack_bits_with(src: &[u8], count: usize, bw: u8, mut put: impl FnMut(usize, u64)) {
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
            let fast8 = fast & !7;
            let mut i = 0usize;
            while i < fast8 {
                let mut tmp = [0u64; 8];
                let base_bit = i * bw;
                for (lane, dst_slot) in tmp.iter_mut().enumerate() {
                    let bit = base_bit + lane * bw;
                    let at = bit >> 3;
                    let bytes: [u8; 8] = src[at..at + 8].try_into().unwrap();
                    *dst_slot = (u64::from_le_bytes(bytes) >> (bit & 7)) & mask;
                }
                for (lane, val) in tmp.into_iter().enumerate() {
                    put(i + lane, val);
                }
                i += 8;
            }
            for idx in fast8..fast {
                let bit = idx * bw;
                let at = bit >> 3;
                let bytes: [u8; 8] = src[at..at + 8].try_into().unwrap();
                put(idx, (u64::from_le_bytes(bytes) >> (bit & 7)) & mask);
            }
            for idx in fast..count {
                put(idx, read_packed_bits(src, idx * bw, mask));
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
pub(super) fn write_varint_u32(mut v: u32, out: &mut Vec<u8>) {
    while v >= 0x80 {
        out.push(((v as u8) & 0x7F) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

#[inline]
pub(super) fn read_varint_u32(src: &[u8], pos: &mut usize) -> Result<u32, IoError> {
    let mut shift = 0u32;
    let mut v = 0u32;
    loop {
        if *pos >= src.len() || shift >= 35 {
            exn::bail!(IoError::data_corruption("Invalid Goose v2 varint"));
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

pub fn encode_null_header(
    num_rows: usize,
    nulls: Option<&Bitmap>,
    start: usize,
    out: &mut Vec<u8>,
) -> u32 {
    let Some(bm) = nulls else {
        out.push(0);
        return 0;
    };
    let mut null_count = 0u32;
    for i in 0..num_rows {
        if !bm.is_set(start + i) {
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
            if bm.is_set(start + i) {
                dst[i >> 3] |= 1u8 << (i & 7);
            }
        }
    }
    null_count
}

pub(super) fn bitmap_from_le_bytes(src: &[u8], num_rows: usize) -> Bitmap {
    let nwords = num_rows.div_ceil(64);
    let mut words = MutableBuffer::<u64>::with_capacity(nwords);
    words.resize(nwords, 0);
    let full = src.len() / 8;
    for (dst, chunk) in words[..full.min(nwords)]
        .iter_mut()
        .zip(src.as_chunks::<8>().0.iter())
    {
        *dst = u64::from_le_bytes(*chunk);
    }
    if full < nwords && full * 8 < src.len() {
        let mut last = 0u64;
        for (k, &b) in src[full * 8..].iter().enumerate() {
            last |= u64::from(b) << (k * 8);
        }
        words[full] = last;
    }
    // Mask any trailing bits past num_rows in the final word.
    let rem = num_rows & 63;
    if rem != 0 && nwords > 0 {
        words[nwords - 1] &= (1u64 << rem) - 1;
    }
    Bitmap::from_raw_words(words.freeze(), num_rows)
}

pub(super) fn decode_null_header(
    raw: &[u8],
    num_rows: usize,
) -> Result<(Option<Bitmap>, usize, bool), IoError> {
    if raw.is_empty() {
        exn::bail!(IoError::data_corruption("Empty Goose v2 page"));
    }
    match raw[0] {
        0 => Ok((None, 1, false)),
        1 => Ok((Some(Bitmap::new_all_unset(num_rows)), 1, true)),
        2 => {
            let nbytes = num_rows.div_ceil(8);
            let end = 1usize
                .checked_add(nbytes)
                .filter(|&e| e <= raw.len())
                .ok_or_else(|| IoError::data_corruption("Truncated Goose v2 null bitmap"))?;
            let bm = bitmap_from_le_bytes(&raw[1..end], num_rows);
            Ok((Some(bm), end, false))
        }
        _ => exn::bail!(IoError::data_corruption(
            "Invalid Goose v2 null header mode"
        )),
    }
}

/// Decodes the page null header for ONLY the rows named in `active_rows`, returning
/// `(dense_nulls, body_start, all_selected_null)`.
pub(super) fn decode_null_header_selected(
    raw: &[u8],
    num_rows: usize,
    active_rows: &[u32],
) -> Result<(Option<Bitmap>, usize, bool), IoError> {
    if raw.is_empty() {
        exn::bail!(IoError::data_corruption("Empty Goose v2 page"));
    }
    match raw[0] {
        0 => Ok((None, 1, false)),
        1 => Ok((Some(Bitmap::new_all_unset(active_rows.len())), 1, true)),
        2 => {
            let nbytes = num_rows.div_ceil(8);
            let end = 1usize
                .checked_add(nbytes)
                .filter(|&e| e <= raw.len())
                .ok_or_else(|| IoError::data_corruption("Truncated Goose v2 null bitmap"))?;
            let bm_bytes = &raw[1..end];
            let mut out = MutableBitmap::with_capacity(active_rows.len());
            let mut any_null = false;
            let mut any_valid = false;
            for &r in active_rows {
                let idx = r as usize;
                let valid = (bm_bytes[idx >> 3] & (1u8 << (idx & 7))) != 0;
                out.push(valid);
                if valid {
                    any_valid = true;
                } else {
                    any_null = true;
                }
            }
            if !any_null {
                Ok((None, end, false))
            } else if !any_valid {
                Ok((Some(out.freeze()), end, true))
            } else {
                Ok((Some(out.freeze()), end, false))
            }
        }
        _ => exn::bail!(IoError::data_corruption(
            "Invalid Goose v2 null header mode"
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
) -> Result<Vec<u8>, IoError> {
    match codec {
        PageCodec::None => Ok(raw.to_vec()),
        PageCodec::Lz4 => Ok(lz4_flex::block::compress(raw)),
        PageCodec::Snappy => super::snappy::compress(raw),
        PageCodec::Zstd => zstd::bulk::compress(raw, zstd_level).map_err(|e| {
            IoError::internal(format!("Failed to compress Goose v2 Zstd page: {e}")).into()
        }),
        PageCodec::ZstdDict => {
            let dict = zstd_dict.ok_or_else(|| IoError::internal("Missing Zstd dict for page"))?;
            let mut comp =
                zstd::bulk::Compressor::with_dictionary(zstd_level, dict).map_err(|e| {
                    IoError::internal(format!("Failed to init Zstd dict compressor: {e}"))
                })?;
            comp.compress(raw).map_err(|e| {
                IoError::internal(format!("Failed to compress ZstdDict page: {e}")).into()
            })
        }
    }
}

/// Reusable per-driver decompression state shared across all columns of a stripe and pooled on
/// `GooseTableSource`, avoiding per-column/per-stripe `ZSTD_createDCtx` allocations and buffer
/// zero-fills.
pub struct V2StripeDecomp {
    zstd: Option<zstd::bulk::Decompressor<'static>>,
    scratch: Vec<u8>,
}

impl Default for V2StripeDecomp {
    fn default() -> Self {
        Self::new()
    }
}

impl V2StripeDecomp {
    pub fn new() -> Self {
        Self {
            zstd: None,
            scratch: Vec::new(),
        }
    }

    fn ensure_zstd(&mut self) -> Result<(), IoError> {
        if self.zstd.is_none() {
            let mut dec = zstd::bulk::Decompressor::new()
                .map_err(|e| IoError::internal(format!("Failed to init Zstd decompressor: {e}")))?;
            let _ = dec.set_parameter(zstd::zstd_safe::DParameter::WindowLogMax(
                MAX_ZSTD_WINDOW_LOG,
            ));
            self.zstd = Some(dec);
        }
        Ok(())
    }
}

pub struct V2PageDecompressor {
    zstd_dict: Option<zstd::bulk::Decompressor<'static>>,
}

impl V2PageDecompressor {
    pub fn new(zstd_dict_bytes: Option<&[u8]>) -> Result<Self, IoError> {
        let zstd_dict = match zstd_dict_bytes {
            Some(d) => {
                let mut dec = zstd::bulk::Decompressor::with_dictionary(d).map_err(|e| {
                    IoError::data_corruption(format!("Invalid Goose v2 Zstd dictionary: {e}"))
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

    pub fn decompress<'a>(
        &mut self,
        src: &'a [u8],
        uncompressed_len: usize,
        codec: PageCodec,
        ctx: &'a mut V2StripeDecomp,
    ) -> Result<&'a [u8], IoError> {
        match codec {
            PageCodec::None => {
                if src.len() != uncompressed_len {
                    exn::bail!(IoError::data_corruption(
                        "Goose v2 uncompressed page length mismatch"
                    ));
                }
                Ok(src)
            }
            PageCodec::Lz4 => {
                if ctx.scratch.len() < uncompressed_len {
                    ctx.scratch.resize(uncompressed_len, 0);
                }
                let n = lz4_flex::block::decompress_into(src, &mut ctx.scratch[..uncompressed_len])
                    .map_err(|e| {
                        IoError::data_corruption(format!("Invalid Goose v2 LZ4 page: {e}"))
                    })?;
                if n != uncompressed_len {
                    exn::bail!(IoError::data_corruption(
                        "Goose v2 LZ4 page decoded length mismatch"
                    ));
                }
                Ok(&ctx.scratch[..uncompressed_len])
            }
            PageCodec::Snappy => {
                if ctx.scratch.len() < uncompressed_len {
                    ctx.scratch.resize(uncompressed_len, 0);
                }
                super::snappy::decompress(src, &mut ctx.scratch[..uncompressed_len])?;
                Ok(&ctx.scratch[..uncompressed_len])
            }
            PageCodec::Zstd => {
                ctx.ensure_zstd()?;
                ctx.scratch.clear();
                ctx.scratch.reserve(uncompressed_len);
                let n = ctx
                    .zstd
                    .as_mut()
                    .unwrap()
                    .decompress_to_buffer(src, &mut ctx.scratch)
                    .map_err(|e| {
                        IoError::data_corruption(format!("Invalid Goose v2 Zstd page: {e}"))
                    })?;
                if n != uncompressed_len {
                    exn::bail!(IoError::data_corruption(
                        "Goose v2 Zstd page decoded length mismatch"
                    ));
                }
                Ok(&ctx.scratch[..uncompressed_len])
            }
            PageCodec::ZstdDict => {
                let dec = self.zstd_dict.as_mut().ok_or_else(|| {
                    IoError::data_corruption("Missing Zstd dictionary for ZstdDict page")
                })?;
                ctx.scratch.clear();
                ctx.scratch.reserve(uncompressed_len);
                let n = dec
                    .decompress_to_buffer(src, &mut ctx.scratch)
                    .map_err(|e| {
                        IoError::data_corruption(format!("Invalid Goose v2 ZstdDict page: {e}"))
                    })?;
                if n != uncompressed_len {
                    exn::bail!(IoError::data_corruption(
                        "Goose v2 ZstdDict page decoded length mismatch"
                    ));
                }
                Ok(&ctx.scratch[..uncompressed_len])
            }
        }
    }

    /// Decompresses directly into a freshly allocated owned `Vec<u8>` without zero-filling
    /// (for Zstd/ZstdDict), enabling zero-copy `StringBuffer::Owned` handoff on plain
    /// variable-width pages.
    pub fn decompress_owned(
        &mut self,
        src: &[u8],
        uncompressed_len: usize,
        codec: PageCodec,
        ctx: &mut V2StripeDecomp,
    ) -> Result<Vec<u8>, IoError> {
        match codec {
            PageCodec::None => {
                if src.len() != uncompressed_len {
                    exn::bail!(IoError::data_corruption(
                        "Goose v2 uncompressed page length mismatch"
                    ));
                }
                Ok(src.to_vec())
            }
            PageCodec::Lz4 => {
                let mut out = vec![0u8; uncompressed_len];
                let n = lz4_flex::block::decompress_into(src, &mut out).map_err(|e| {
                    IoError::data_corruption(format!("Invalid Goose v2 LZ4 page: {e}"))
                })?;
                if n != uncompressed_len {
                    exn::bail!(IoError::data_corruption(
                        "Goose v2 LZ4 page decoded length mismatch"
                    ));
                }
                Ok(out)
            }
            PageCodec::Snappy => {
                let mut out = vec![0u8; uncompressed_len];
                super::snappy::decompress(src, &mut out)?;
                Ok(out)
            }
            PageCodec::Zstd => {
                ctx.ensure_zstd()?;
                let mut out = Vec::with_capacity(uncompressed_len);
                let n = ctx
                    .zstd
                    .as_mut()
                    .unwrap()
                    .decompress_to_buffer(src, &mut out)
                    .map_err(|e| {
                        IoError::data_corruption(format!("Invalid Goose v2 Zstd page: {e}"))
                    })?;
                if n != uncompressed_len {
                    exn::bail!(IoError::data_corruption(
                        "Goose v2 Zstd page decoded length mismatch"
                    ));
                }
                Ok(out)
            }
            PageCodec::ZstdDict => {
                let dec = self.zstd_dict.as_mut().ok_or_else(|| {
                    IoError::data_corruption("Missing Zstd dictionary for ZstdDict page")
                })?;
                let mut out = Vec::with_capacity(uncompressed_len);
                let n = dec.decompress_to_buffer(src, &mut out).map_err(|e| {
                    IoError::data_corruption(format!("Invalid Goose v2 ZstdDict page: {e}"))
                })?;
                if n != uncompressed_len {
                    exn::bail!(IoError::data_corruption(
                        "Goose v2 ZstdDict page decoded length mismatch"
                    ));
                }
                Ok(out)
            }
        }
    }
}

// =============================================================================
// Per-page zone-map pruning
// =============================================================================
