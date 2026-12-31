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

//! Pure integer LSB bit-packing, varint, and FOR/Delta/RLE body encoders for
//! distributed shuffle wire columns.

use exn::Result;
use goose_vector::Bitmap;
use goose_vector::VectorError;

#[inline]
pub(crate) const fn bit_width_u64(max_val: u64) -> u8 {
    if max_val == 0 {
        0
    } else {
        (64 - max_val.leading_zeros()) as u8
    }
}

#[inline]
pub(crate) const fn zigzag_encode(v: i64) -> u64 {
    ((v << 1) ^ (v >> 63)) as u64
}

#[inline]
pub(crate) const fn zigzag_decode(z: u64) -> i64 {
    ((z >> 1) as i64) ^ (-((z & 1) as i64))
}

/// Mask selecting the low `bw` bits (`bw` in `0..=64`).
#[inline]
pub(crate) const fn low_bits_mask(bw: u8) -> u64 {
    match bw {
        0 => 0,
        64.. => u64::MAX,
        _ => (1u64 << bw) - 1,
    }
}

/// Packs `vals` LSB-first into a contiguous little-endian bit stream of `ceil(len * bw / 8)` bytes.
pub(crate) fn pack_u64_lanes(vals: &[u64], bw: u8, out: &mut Vec<u8>) {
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
    let mut acc = 0u64;
    let mut filled = 0u32;
    for &v in vals {
        let v = v & mask;
        acc |= v << filled;
        let next = filled + bw32;
        if next >= 64 {
            out.extend_from_slice(&acc.to_le_bytes());
            acc = v >> (64 - filled);
            filled = next - 64;
        } else {
            filled = next;
        }
    }
    let tail = (filled as usize).div_ceil(8);
    out.extend_from_slice(&acc.to_le_bytes()[..tail]);
}

/// Reads the `mask`-wide value starting at absolute bit `bit` of an LSB-first stream.
#[inline(always)]
pub(crate) fn read_packed_bits(src: &[u8], bit: usize, mask: u64) -> u64 {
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

/// Calls `put(i, value)` for `count` consecutive `bw`-bit values of an LSB-first stream.
#[inline(always)]
pub(crate) fn unpack_bits_with(src: &[u8], count: usize, bw: u8, mut put: impl FnMut(usize, u64)) {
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

#[inline]
pub(crate) fn write_varint_u32(mut v: u32, out: &mut Vec<u8>) {
    while v >= 0x80 {
        out.push(((v as u8) & 0x7F) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

#[inline]
pub(crate) fn read_varint_u32(src: &[u8], pos: &mut usize) -> Result<u32, VectorError> {
    let mut shift = 0u32;
    let mut v = 0u32;
    loop {
        if *pos >= src.len() || shift >= 35 {
            exn::bail!(VectorError::data_corruption("Invalid wire varint"));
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

pub(crate) fn exact_packed_body_len(
    header_len: usize,
    count: usize,
    bw: u8,
) -> Result<usize, VectorError> {
    let bits = count
        .checked_mul(usize::from(bw))
        .ok_or_else(|| VectorError::data_corruption("Wire bit-packed bit count overflow"))?;
    header_len
        .checked_add(bits.div_ceil(8))
        .ok_or_else(|| VectorError::data_corruption("Wire bit-packed byte length overflow").into())
}

pub(crate) fn for_bitpack_header(
    body: &[u8],
    num_rows: usize,
) -> Result<(i64, u8, &[u8]), VectorError> {
    if body.len() < 9 {
        exn::bail!(VectorError::data_corruption("Truncated wire FOR header"));
    }
    let min_v = i64::from_le_bytes(body[0..8].try_into().unwrap());
    let bw = body[8];
    if bw > 64 {
        exn::bail!(VectorError::data_corruption("Invalid wire FOR bit width"));
    }
    let expected = exact_packed_body_len(9, num_rows, bw)?;
    if body.len() < expected {
        exn::bail!(VectorError::data_corruption(
            "Truncated wire bit-packed payload"
        ));
    }
    Ok((min_v, bw, &body[9..]))
}

pub(crate) fn encode_u64_for_body(vals: &[u64], nulls: Option<&Bitmap>, out: &mut Vec<u8>) {
    if vals.is_empty() {
        out.extend_from_slice(&0u64.to_le_bytes());
        out.push(0);
        return;
    }
    let mut min_v = u64::MAX;
    let mut max_v = 0u64;
    let mut any = false;
    for (i, &v) in vals.iter().enumerate() {
        if nulls.is_none_or(|b| b.is_set(i)) {
            min_v = min_v.min(v);
            max_v = max_v.max(v);
            any = true;
        }
    }
    if !any {
        min_v = 0;
        max_v = 0;
    }
    let bw = bit_width_u64(max_v - min_v);
    out.extend_from_slice(&min_v.to_le_bytes());
    out.push(bw);
    let deltas: Vec<u64> = vals
        .iter()
        .enumerate()
        .map(|(i, &v)| {
            if nulls.is_none_or(|b| b.is_set(i)) {
                v - min_v
            } else {
                0
            }
        })
        .collect();
    pack_u64_lanes(&deltas, bw, out);
}

pub(crate) fn encode_i64_for_body(vals: &[i64], nulls: Option<&Bitmap>, out: &mut Vec<u8>) {
    if vals.is_empty() {
        out.extend_from_slice(&0i64.to_le_bytes());
        out.push(0);
        return;
    }
    let mut min_v = i64::MAX;
    let mut max_v = i64::MIN;
    let mut any = false;
    for (i, &v) in vals.iter().enumerate() {
        if nulls.is_none_or(|b| b.is_set(i)) {
            min_v = min_v.min(v);
            max_v = max_v.max(v);
            any = true;
        }
    }
    if !any {
        min_v = 0;
        max_v = 0;
    }
    let range = (max_v as u64).wrapping_sub(min_v as u64);
    let bw = bit_width_u64(range);
    out.extend_from_slice(&min_v.to_le_bytes());
    out.push(bw);
    let deltas: Vec<u64> = vals
        .iter()
        .enumerate()
        .map(|(i, &v)| {
            if nulls.is_none_or(|b| b.is_set(i)) {
                (v as u64).wrapping_sub(min_v as u64)
            } else {
                0
            }
        })
        .collect();
    pack_u64_lanes(&deltas, bw, out);
}

pub(crate) fn encode_i64_delta_body(vals: &[i64], nulls: Option<&Bitmap>, out: &mut Vec<u8>) {
    if vals.is_empty() {
        out.extend_from_slice(&0i64.to_le_bytes());
        out.push(0);
        return;
    }
    let first = vals
        .iter()
        .enumerate()
        .find(|&(i, _)| nulls.is_none_or(|b| b.is_set(i)))
        .map_or(0, |(_, &v)| v);
    let mut zdeltas = Vec::with_capacity(vals.len().saturating_sub(1));
    let mut max_z = 0u64;
    let mut prev = first;
    for (i, &v) in vals.iter().enumerate().skip(1) {
        let cur = if nulls.is_none_or(|b| b.is_set(i)) {
            v
        } else {
            prev
        };
        let z = zigzag_encode(cur.wrapping_sub(prev));
        max_z |= z;
        zdeltas.push(z);
        prev = cur;
    }
    let bw = bit_width_u64(max_z);
    out.extend_from_slice(&first.to_le_bytes());
    out.push(bw);
    pack_u64_lanes(&zdeltas, bw, out);
}

pub(crate) fn encode_i64_rle_body(vals: &[i64], nulls: Option<&Bitmap>, out: &mut Vec<u8>) {
    if vals.is_empty() {
        out.extend_from_slice(&0u32.to_le_bytes());
        return;
    }
    let first = vals
        .iter()
        .enumerate()
        .find(|&(i, _)| nulls.is_none_or(|b| b.is_set(i)))
        .map_or(0, |(_, &v)| v);
    let mut run_vals: Vec<i64> = Vec::new();
    let mut run_lens: Vec<u32> = Vec::new();
    let mut prev = first;
    for (i, &v) in vals.iter().enumerate() {
        let cur = if nulls.is_none_or(|b| b.is_set(i)) {
            v
        } else {
            prev
        };
        prev = cur;
        if let Some(&last_v) = run_vals.last()
            && last_v == cur
        {
            *run_lens.last_mut().unwrap() += 1;
            continue;
        }
        run_vals.push(cur);
        run_lens.push(1);
    }
    let mut val_buf = Vec::new();
    encode_i64_for_body(&run_vals, None, &mut val_buf);
    out.extend_from_slice(&(run_vals.len() as u32).to_le_bytes());
    out.extend_from_slice(&(val_buf.len() as u32).to_le_bytes());
    out.extend_from_slice(&val_buf);
    for cnt in run_lens {
        write_varint_u32(cnt - 1, out);
    }
}
