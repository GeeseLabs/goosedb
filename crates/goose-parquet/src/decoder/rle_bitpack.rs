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

use super::*;

#[inline(always)]
fn read_varint_u64(data: &[u8], pos: &mut usize) -> exn::Result<u64, IoError> {
    if *pos >= data.len() {
        return Err(exn::Exn::new(IoError::data_corruption(
            "Unexpected EOF reading Parquet RLE header",
        )));
    }
    let b0 = data[*pos];
    *pos += 1;
    if (b0 & 0x80) == 0 {
        return Ok(b0 as u64);
    }
    let mut header = (b0 & 0x7F) as u64;
    let mut shift = 7u32;
    loop {
        if *pos >= data.len() {
            return Err(exn::Exn::new(IoError::data_corruption(
                "Unexpected EOF reading Parquet RLE header",
            )));
        }
        let b = data[*pos];
        *pos += 1;
        if shift == 63 && b > 1 {
            return Err(exn::Exn::new(IoError::data_corruption(
                "Overflow reading Parquet RLE header",
            )));
        }
        header |= ((b & 0x7F) as u64) << shift;
        if (b & 0x80) == 0 {
            return Ok(header);
        }
        shift += 7;
        if shift >= 64 {
            return Err(exn::Exn::new(IoError::data_corruption(
                "Overflow reading Parquet RLE header",
            )));
        }
    }
}

fn bitpacked_run_bounds(
    groups: usize,
    bit_width: usize,
    pos: usize,
) -> exn::Result<(usize, usize), IoError> {
    let rows = groups
        .checked_mul(8)
        .ok_or_else(|| IoError::data_corruption("RLE packed row count overflow"))?;
    let end = groups
        .checked_mul(bit_width)
        .and_then(|bytes| pos.checked_add(bytes))
        .ok_or_else(|| IoError::data_corruption("RLE packed byte range overflow"))?;
    Ok((rows, end))
}

#[inline(always)]
const fn extract_128_64<const BW: usize, const I: usize>(lo: u128, hi: u64) -> u32 {
    let mask = ((1u64 << BW) - 1) as u32;
    let bit = I * BW;
    if bit + BW <= 128 {
        ((lo >> bit) as u32) & mask
    } else if bit >= 128 {
        ((hi >> (bit - 128)) as u32) & mask
    } else {
        (((lo >> bit) as u32) | ((hi << (128 - bit)) as u32)) & mask
    }
}

#[inline(always)]
const fn extract_128_128<const BW: usize, const I: usize>(lo: u128, hi: u128) -> u32 {
    let mask = ((1u64 << BW) - 1) as u32;
    let bit = I * BW;
    if bit + BW <= 128 {
        ((lo >> bit) as u32) & mask
    } else if bit >= 128 {
        ((hi >> (bit - 128)) as u32) & mask
    } else {
        (((lo >> bit) as u32) | ((hi << (128 - bit)) as u32)) & mask
    }
}

#[inline(always)]
fn load_word(src: &[u8]) -> u64 {
    let bytes = src.first_chunk::<8>().copied().unwrap_or_else(|| {
        let mut tail = [0; 8];
        tail[..src.len()].copy_from_slice(src);
        tail
    });
    u64::from_le_bytes(bytes)
}

/// Unpacks 8 `BW`-bit values from `src` (which MUST have `src.len() >= BW`).
/// Uses wide register loads (`u64`/`u128`) and compile-time constant shifts.
#[inline(always)]
pub fn unpack8_const<const BW: usize>(src: &[u8]) -> [u32; 8] {
    let mask = u32::MAX >> (32 - BW);
    if matches!(BW, 8 | 16 | 32) {
        let bytes = src.first_chunk::<BW>().unwrap();
        std::array::from_fn(|i| {
            let mut word = [0; 4];
            word[..BW / 8].copy_from_slice(&bytes[i * (BW / 8)..(i + 1) * (BW / 8)]);
            u32::from_le_bytes(word)
        })
    } else if BW < 8 {
        let word = load_word(src);
        std::array::from_fn(|i| (word >> (i * BW)) as u32 & mask)
    } else if BW < 16 {
        // Four consecutive codes fit one machine word. For an odd width the
        // second four start in the high nibble of the shared middle byte.
        let lo = load_word(src);
        let hi = load_word(&src[BW / 2..]) >> (4 * BW % 8);
        std::array::from_fn(|i| {
            let word = if i < 4 { lo } else { hi };
            (word >> ((i % 4) * BW)) as u32 & mask
        })
    } else if BW <= 24 {
        let lo = u128::from_le_bytes(src[0..16].try_into().unwrap());
        let hi = if src.len() >= 24 {
            u64::from_le_bytes(src[16..24].try_into().unwrap())
        } else {
            let mut tmp = [0u8; 8];
            tmp[..(BW - 16)].copy_from_slice(&src[16..BW]);
            u64::from_le_bytes(tmp)
        };
        [
            extract_128_64::<BW, 0>(lo, hi),
            extract_128_64::<BW, 1>(lo, hi),
            extract_128_64::<BW, 2>(lo, hi),
            extract_128_64::<BW, 3>(lo, hi),
            extract_128_64::<BW, 4>(lo, hi),
            extract_128_64::<BW, 5>(lo, hi),
            extract_128_64::<BW, 6>(lo, hi),
            extract_128_64::<BW, 7>(lo, hi),
        ]
    } else {
        let lo = u128::from_le_bytes(src[0..16].try_into().unwrap());
        let hi = if src.len() >= 32 {
            u128::from_le_bytes(src[16..32].try_into().unwrap())
        } else {
            let mut tmp = [0u8; 16];
            tmp[..(BW - 16)].copy_from_slice(&src[16..BW]);
            u128::from_le_bytes(tmp)
        };
        [
            extract_128_128::<BW, 0>(lo, hi),
            extract_128_128::<BW, 1>(lo, hi),
            extract_128_128::<BW, 2>(lo, hi),
            extract_128_128::<BW, 3>(lo, hi),
            extract_128_128::<BW, 4>(lo, hi),
            extract_128_128::<BW, 5>(lo, hi),
            extract_128_128::<BW, 6>(lo, hi),
            extract_128_128::<BW, 7>(lo, hi),
        ]
    }
}

macro_rules! dispatch_bw {
    ($width:expr, |$bits:ident| $body:expr) => {
        dispatch_bw!($width, $bits, $body;
            1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16,
            17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32)
    };
    ($width:expr, $bits:ident, $body:expr; $($n:literal),+) => {
        match $width {
            $($n => { const $bits: usize = $n; $body },)+
            _ => unreachable!(),
        }
    };
}

/// Unpacks 32 `BW`-bit values from `src` (which MUST have `src.len() >= 4 * BW`).
/// Uses single wide register loads for common narrow widths (`1, 2, 4, 6, 8`) to avoid
/// per-8-row `load_word` bounds checks on hot dictionary pages.
#[inline(always)]
pub fn unpack32_full<const BW: usize>(src: &[u8]) -> [u32; 32] {
    match BW {
        1 => {
            let w = u32::from_le_bytes([src[0], src[1], src[2], src[3]]);
            std::array::from_fn(|i| (w >> i) & 1)
        }
        2 => {
            let w = u64::from_le_bytes([
                src[0], src[1], src[2], src[3], src[4], src[5], src[6], src[7],
            ]);
            std::array::from_fn(|i| ((w >> (i * 2)) as u32) & 3)
        }
        4 => {
            let lo = u64::from_le_bytes([
                src[0], src[1], src[2], src[3], src[4], src[5], src[6], src[7],
            ]);
            let hi = u64::from_le_bytes([
                src[8], src[9], src[10], src[11], src[12], src[13], src[14], src[15],
            ]);
            std::array::from_fn(|i| {
                let w = if i < 16 { lo } else { hi };
                ((w >> ((i & 15) * 4)) as u32) & 0xF
            })
        }
        6 => {
            let w0 = u64::from_le_bytes([
                src[0], src[1], src[2], src[3], src[4], src[5], src[6], src[7],
            ]);
            let w1 = u64::from_le_bytes([
                src[6], src[7], src[8], src[9], src[10], src[11], src[12], src[13],
            ]);
            let w2 = u64::from_le_bytes([
                src[12], src[13], src[14], src[15], src[16], src[17], src[18], src[19],
            ]);
            let w3 =
                u64::from_le_bytes([src[18], src[19], src[20], src[21], src[22], src[23], 0, 0]);
            std::array::from_fn(|i| {
                let w = match i >> 3 {
                    0 => w0,
                    1 => w1,
                    2 => w2,
                    _ => w3,
                };
                ((w >> ((i & 7) * 6)) as u32) & 0x3F
            })
        }
        8 => std::array::from_fn(|i| u32::from(src[i])),
        12 => {
            // 32 × 12-bit = 48 bytes; unpack 2 values per 3 bytes (16 pairs) via u32 loads.
            let mut out = [0u32; 32];
            for g in 0..4 {
                let off = g * 12;
                let lo = u64::from_le_bytes(src[off..off + 8].try_into().unwrap());
                let hi = u32::from_le_bytes(src[off + 8..off + 12].try_into().unwrap());
                let base = g * 8;
                out[base] = (lo as u32) & 0xFFF;
                out[base + 1] = ((lo >> 12) as u32) & 0xFFF;
                out[base + 2] = ((lo >> 24) as u32) & 0xFFF;
                out[base + 3] = ((lo >> 36) as u32) & 0xFFF;
                out[base + 4] = ((lo >> 48) as u32) & 0xFFF;
                out[base + 5] = (((lo >> 60) as u32) | (hi << 4)) & 0xFFF;
                out[base + 6] = (hi >> 8) & 0xFFF;
                out[base + 7] = (hi >> 20) & 0xFFF;
            }
            out
        }
        _ => {
            let mut out = [0u32; 32];
            for i in 0..4 {
                out[i * 8..(i + 1) * 8].copy_from_slice(&unpack8_const::<BW>(&src[i * BW..]));
            }
            out
        }
    }
}

/// Deliver up to 32 codes at a time over `start..end` within a bit-packed run.
/// Tail padding never contributes a value.
fn visit_packed_range<const BW: usize>(
    src: &[u8],
    start: usize,
    end: usize,
    mut emit: impl FnMut(&[u32]) -> exn::Result<(), IoError>,
) -> exn::Result<(), IoError> {
    if start >= end {
        return Ok(());
    }
    let unpack_group = |group: usize| -> [u32; 8] {
        let tail = &src[group * BW..];
        if tail.len() >= BW {
            unpack8_const::<BW>(tail)
        } else {
            let mut padded = [0u8; BW];
            padded[..tail.len()].copy_from_slice(tail);
            unpack8_const::<BW>(&padded)
        }
    };
    let mut g = start / 8;
    let lead = start % 8;
    if lead != 0 {
        let vals = unpack_group(g);
        let stop = (end - g * 8).min(8);
        emit(&vals[lead..stop])?;
        g += 1;
        if g * 8 >= end {
            return Ok(());
        }
    }
    let full_end = end / 8;
    let mut blocks_end = g + (full_end.saturating_sub(g) / 4) * 4;
    if blocks_end > g && blocks_end * BW > src.len() {
        blocks_end = g;
    }
    while g < blocks_end {
        let vals = unpack32_full::<BW>(&src[g * BW..(g + 4) * BW]);
        emit(&vals)?;
        g += 4;
    }
    while g < full_end {
        let vals = unpack_group(g);
        emit(&vals)?;
        g += 1;
    }
    let rem = end % 8;
    if rem != 0 {
        let vals = unpack_group(full_end);
        emit(&vals[..rem])?;
    }
    Ok(())
}

enum HybridRun<'a> {
    Repeated(u32),
    Packed(&'a [u8]),
}

/// Parses the run headers once. Only meaningful bits in the last group are required.
/// Returning `Ok(false)` from `visit` stops decoding early.
fn visit_hybrid_runs(
    data: &[u8],
    bit_width: u8,
    count: usize,
    mut visit: impl FnMut(HybridRun<'_>, usize) -> exn::Result<bool, IoError>,
) -> exn::Result<(), IoError> {
    if count > super::MAX_NATIVE_PAGE_BYTES / size_of::<u32>() {
        exn::bail!(IoError::data_corruption(
            "Parquet RLE output exceeds the decoded size limit"
        ));
    }
    if count == 0 {
        return Ok(());
    }
    if bit_width == 0 {
        let _ = visit(HybridRun::Repeated(0), count)?;
        return Ok(());
    }
    let bw = usize::from(bit_width);
    if bw > 32 {
        exn::bail!(IoError::data_corruption(format!(
            "Invalid RLE bit_width {bit_width}"
        )));
    }
    let byte_width = bw.div_ceil(8);
    let mask = u32::MAX >> (32 - bw);
    let mut pos = 0;
    let mut remaining = count;
    while remaining > 0 {
        let header = read_varint_u64(data, &mut pos)?;
        let length = usize::try_from(header >> 1)
            .map_err(|_| IoError::data_corruption("Parquet RLE length overflow"))?;
        let (run, take) = if header & 1 == 0 {
            let bytes = data.get(pos..pos + byte_width).ok_or_else(|| {
                IoError::data_corruption("Unexpected EOF reading Parquet RLE repeated value")
            })?;
            let mut word = [0; 4];
            word[..byte_width].copy_from_slice(bytes);
            pos += byte_width;
            // Masking a wider value would silently decode a different level or ID.
            let value = u32::from_le_bytes(word);
            if value > mask {
                exn::bail!(IoError::data_corruption(format!(
                    "Parquet RLE value {value} exceeds bit width {bit_width}"
                )));
            }
            (HybridRun::Repeated(value), remaining.min(length))
        } else {
            let (rows, end) = bitpacked_run_bounds(length, bw, pos)?;
            let take = remaining.min(rows);
            let bytes = &data[pos..end.min(data.len())];
            if bytes.len()
                < take
                    .checked_mul(bw)
                    .ok_or_else(|| IoError::data_corruption("Parquet RLE bit count overflow"))?
                    .div_ceil(8)
            {
                exn::bail!(IoError::data_corruption(
                    "Unexpected EOF reading Parquet bit-packed run"
                ));
            }
            pos = end;
            (HybridRun::Packed(bytes), take)
        };
        if take != 0 {
            remaining -= take;
            if !visit(run, take)? {
                break;
            }
        }
    }
    Ok(())
}

pub enum IdBlock<'a> {
    Repeated(u32, usize),
    Values(&'a [u32]),
}

fn visit_ids_range<const CHECK: bool>(
    data: &[u8],
    width: u8,
    local_start: usize,
    local_end: usize,
    dict_len: usize,
    mut emit: impl FnMut(IdBlock<'_>),
) -> exn::Result<(), IoError> {
    let mut run_row = 0usize;
    visit_hybrid_runs(data, width, local_end, |run, len| {
        let run_end = run_row + len;
        let ov_lo = run_row.max(local_start);
        let ov_hi = run_end.min(local_end);
        if ov_lo < ov_hi {
            match run {
                HybridRun::Repeated(id) => {
                    if CHECK {
                        check_dict_id(id, dict_len)?;
                    }
                    emit(IdBlock::Repeated(id, ov_hi - ov_lo));
                }
                HybridRun::Packed(bytes) => {
                    let mut block = |ids: &[u32]| -> exn::Result<(), IoError> {
                        if CHECK {
                            check_dict_id(ids.iter().copied().max().unwrap_or(0), dict_len)?;
                        }
                        emit(IdBlock::Values(ids));
                        Ok(())
                    };
                    dispatch_bw!(width, |BW| {
                        visit_packed_range::<BW>(
                            bytes,
                            ov_lo - run_row,
                            ov_hi - run_row,
                            &mut block,
                        )
                    })?;
                }
            }
        }
        run_row = run_end;
        Ok(true)
    })
}

/// Visits dictionary IDs in `local_start..local_end.min(total_rows)`, validating
/// `id < dict_len` before emitting whenever `bit_width` can encode out-of-range IDs.
pub fn visit_dict_range(
    data: &[u8],
    width: u8,
    total_rows: usize,
    local_start: usize,
    local_end: usize,
    dict_len: usize,
    emit: impl FnMut(IdBlock<'_>),
) -> exn::Result<(), IoError> {
    let end = local_end.min(total_rows);
    if local_start >= end {
        return Ok(());
    }
    // A width that can represent only valid IDs needs no bounds check.
    if width <= 32 && (1_u64 << width) > dict_len as u64 {
        visit_ids_range::<true>(data, width, local_start, end, dict_len, emit)
    } else {
        visit_ids_range::<false>(data, width, local_start, end, dict_len, emit)
    }
}

fn append_ids(out: &mut Vec<u32>, count: usize, block: IdBlock<'_>) {
    if out.is_empty() {
        out.reserve(count);
    }
    match block {
        IdBlock::Repeated(id, len) => out.resize(out.len() + len, id),
        IdBlock::Values(ids) => out.extend_from_slice(ids),
    }
}

/// Decodes Parquet RLE / Bit-Packing Hybrid values into `out` (`count` elements).
pub fn decode_rle_hybrid_u32(
    data: &[u8],
    bit_width: u8,
    count: usize,
    out: &mut Vec<u32>,
) -> exn::Result<(), IoError> {
    out.clear();
    visit_ids_range::<false>(data, bit_width, 0, count, usize::MAX, |block| {
        append_ids(out, count, block)
    })
}

#[inline(always)]
fn slice_max_u32(vals: &[u32]) -> u32 {
    let mut m = 0u32;
    for &v in vals {
        if v > m {
            m = v;
        }
    }
    m
}

#[expect(
    clippy::too_many_arguments,
    reason = "Packed-run dense gather operates directly on morsel selection bounds"
)]
fn append_dense_packed_run<const BW: usize, const CHECK: bool>(
    bytes: &[u8],
    len: usize,
    dict_len: usize,
    at: &mut usize,
    rows: &mut &[u32],
    first_row: usize,
    page_base: usize,
    out: &mut MutableBuffer<u32>,
) -> exn::Result<(), IoError> {
    let physical = |row: u32| first_row + row as usize - page_base;
    let unpack_group = |group: usize| -> [u32; 8] {
        let tail = &bytes[group * BW..];
        if tail.len() >= BW {
            unpack8_const::<BW>(tail)
        } else {
            let mut padded = [0u8; BW];
            padded[..tail.len()].copy_from_slice(tail);
            unpack8_const::<BW>(&padded)
        }
    };

    let full_groups = len / 8;
    let mut blocks_end = (full_groups / 4) * 4;
    if blocks_end * BW > bytes.len() {
        blocks_end = 0;
    }
    let mut g = 0usize;
    let mut run_max = 0u32;
    let mut bw2_has_three = 0u64;

    while g < blocks_end {
        let end = *at + 32;
        let block_bytes = &bytes[g * BW..(g + 4) * BW];
        if rows.len() >= 32 && physical(rows[31]) == end - 1 {
            if CHECK && BW == 2 && dict_len == 3 {
                let w = u64::from_le_bytes(block_bytes.try_into().unwrap());
                bw2_has_three |= w & (w >> 1) & 0x5555_5555_5555_5555;
                let vals: [u32; 32] = std::array::from_fn(|i| ((w >> (i * 2)) as u32) & 3);
                out.extend_from_slice(&vals);
            } else {
                let vals = unpack32_full::<BW>(block_bytes);
                if CHECK {
                    run_max = run_max.max(slice_max_u32(&vals));
                }
                out.extend_from_slice(&vals);
            }
            *rows = &rows[32..];
            *at = end;
        } else {
            // Block contains >= 1 filtered-out row. Still validate all 32 logical codes
            // when CHECK is true, but skip writing unselected 8-row groups.
            if CHECK && BW == 2 && dict_len == 3 {
                let w = u64::from_le_bytes(block_bytes.try_into().unwrap());
                bw2_has_three |= w & (w >> 1) & 0x5555_5555_5555_5555;
            }
            let vals = unpack32_full::<BW>(block_bytes);
            if CHECK && !(BW == 2 && dict_len == 3) {
                run_max = run_max.max(slice_max_u32(&vals));
            }
            let mut chunk_at = *at;
            for chunk in vals.as_chunks::<8>().0 {
                let chunk_end = chunk_at + 8;
                if rows.len() >= 8 && physical(rows[7]) == chunk_end - 1 {
                    out.extend_from_slice(chunk);
                    *rows = &rows[8..];
                } else {
                    while let Some((&row, rest)) = rows.split_first() {
                        let index = physical(row);
                        if index >= chunk_end {
                            break;
                        }
                        out.push(chunk[index - chunk_at]);
                        *rows = rest;
                    }
                }
                chunk_at = chunk_end;
            }
            *at = end;
        }
        g += 4;
    }

    while g < full_groups {
        let vals = unpack_group(g);
        if CHECK {
            run_max = run_max.max(slice_max_u32(&vals));
        }
        let end = *at + 8;
        if rows.len() >= 8 && physical(rows[7]) == end - 1 {
            out.extend_from_slice(&vals);
            *rows = &rows[8..];
        } else {
            while let Some((&row, rest)) = rows.split_first() {
                let index = physical(row);
                if index >= end {
                    break;
                }
                out.push(vals[index - *at]);
                *rows = rest;
            }
        }
        *at = end;
        g += 1;
    }

    let rem = len % 8;
    if rem != 0 {
        let vals = unpack_group(full_groups);
        let slice = &vals[..rem];
        if CHECK {
            run_max = run_max.max(slice_max_u32(slice));
        }
        let end = *at + rem;
        while let Some((&row, rest)) = rows.split_first() {
            let index = physical(row);
            if index >= end {
                break;
            }
            out.push(slice[index - *at]);
            *rows = rest;
        }
        *at = end;
    }

    if CHECK {
        if bw2_has_three != 0 {
            return Err(err_dict_id_oob(3, dict_len));
        }
        if len > 0 {
            check_dict_id(run_max, dict_len)?;
        }
    }
    Ok(())
}

/// Decode high-survival pages directly into the selected result. A fully kept
/// group takes one contiguous append. Only groups containing a hole gather by row.
#[expect(
    clippy::too_many_arguments,
    reason = "Page decoding uses morsel-relative selections and row-group-relative page bounds"
)]
pub fn append_dense_dict_ids(
    data: &[u8],
    bit_width: u8,
    count: usize,
    dict_len: usize,
    mut rows: &[u32],
    first_row: usize,
    page_base: usize,
    out: &mut MutableBuffer<u32>,
) -> exn::Result<(), IoError> {
    out.reserve(rows.len());
    let physical = |row: u32| first_row + row as usize - page_base;
    let needs_check = bit_width <= 32 && (1_u64 << bit_width) > dict_len as u64;
    let mut at = 0usize;
    visit_hybrid_runs(data, bit_width, count, |run, len| {
        match run {
            HybridRun::Repeated(id) => {
                if needs_check {
                    check_dict_id(id, dict_len)?;
                }
                let kept = rows.partition_point(|&row| physical(row) < at + len);
                out.resize(out.len() + kept, id);
                rows = &rows[kept..];
                at += len;
            }
            HybridRun::Packed(bytes) => {
                if needs_check {
                    dispatch_bw!(bit_width, |BW| {
                        append_dense_packed_run::<BW, true>(
                            bytes, len, dict_len, &mut at, &mut rows, first_row, page_base, out,
                        )
                    })?;
                } else {
                    dispatch_bw!(bit_width, |BW| {
                        append_dense_packed_run::<BW, false>(
                            bytes, len, dict_len, &mut at, &mut rows, first_row, page_base, out,
                        )
                    })?;
                }
            }
        }
        Ok(true)
    })?;
    if !rows.is_empty() {
        exn::bail!(IoError::data_corruption(
            "Parquet selection exceeds page row count"
        ));
    }
    Ok(())
}

#[cold]
#[inline(never)]
fn err_dict_id_oob(id: u32, dict_len: usize) -> exn::Exn<IoError> {
    exn::Exn::new(IoError::data_corruption(format!(
        "Parquet dictionary ID {id} exceeds dictionary size {dict_len}"
    )))
}

#[inline(always)]
pub fn check_dict_id(id: u32, dict_len: usize) -> exn::Result<usize, IoError> {
    let index = id as usize;
    if index < dict_len {
        Ok(index)
    } else {
        Err(err_dict_id_oob(id, dict_len))
    }
}

pub fn decode_dict_ids(
    data: &[u8],
    bit_width: u8,
    count: usize,
    dict_len: usize,
    out: &mut Vec<u32>,
) -> exn::Result<(), IoError> {
    out.clear();
    visit_dict_range(data, bit_width, count, 0, count, dict_len, |block| {
        append_ids(out, count, block)
    })
}

/// Visits ONLY the sorted active morsel rows `act_slice` in an RLE / Bit-Packing Hybrid stream
/// (`valid_bm.is_none()`) in `O(|act_slice| + num_runs)` time via direct bit-offset random access
/// inside bit-packed runs.
#[expect(
    clippy::too_many_arguments,
    reason = "The decoder passes page bounds and output buffers without allocating a context"
)]
pub fn visit_rle_sparse(
    data: &[u8],
    bit_width: u8,
    total_rows: usize,
    morsel_start: usize,
    page_row_base: usize,
    act_slice: &[u32],
    dict_len: usize,
    on_id: impl FnMut(u32, u32),
) -> exn::Result<(), IoError> {
    if act_slice.is_empty() {
        return Ok(());
    }
    if bit_width > 32 {
        exn::bail!(IoError::data_corruption(format!(
            "Invalid RLE bit_width {bit_width}"
        )));
    }
    if (1_u64 << bit_width) > dict_len as u64 {
        visit_rle_sparse_inner::<true>(
            data,
            bit_width,
            total_rows,
            morsel_start,
            page_row_base,
            act_slice,
            dict_len,
            on_id,
        )
    } else {
        visit_rle_sparse_inner::<false>(
            data,
            bit_width,
            total_rows,
            morsel_start,
            page_row_base,
            act_slice,
            dict_len,
            on_id,
        )
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "The decoder passes page bounds and output buffers without allocating a context"
)]
fn visit_rle_sparse_inner<const CHECK: bool>(
    data: &[u8],
    bit_width: u8,
    total_rows: usize,
    morsel_start: usize,
    page_row_base: usize,
    act_slice: &[u32],
    dict_len: usize,
    mut on_id: impl FnMut(u32, u32),
) -> exn::Result<(), IoError> {
    let bw = usize::from(bit_width);
    let mask: u64 = if bw == 32 {
        u32::MAX as u64
    } else {
        (1u64 << bw) - 1
    };
    let mut run_row = 0usize;
    let mut ai = 0usize;
    visit_hybrid_runs(data, bit_width, total_rows, |run, run_len| {
        let run_end = run_row + run_len;
        let first_p = (morsel_start + act_slice[ai] as usize) - page_row_base;
        if first_p >= run_end {
            run_row = run_end;
            return Ok(true);
        }
        match run {
            HybridRun::Repeated(val_u32) => {
                if CHECK {
                    check_dict_id(val_u32, dict_len)?;
                }
                while ai < act_slice.len() {
                    let m_row = act_slice[ai];
                    let p_row = (morsel_start + m_row as usize) - page_row_base;
                    if p_row >= run_end {
                        break;
                    }
                    on_id(m_row, val_u32);
                    ai += 1;
                }
            }
            HybridRun::Packed(run_slice) => {
                let slice_len = run_slice.len();
                let safe_rel_end = if slice_len >= 8 {
                    let max_bit_off = (slice_len - 8).saturating_mul(8).saturating_add(7);
                    (max_bit_off / bw).saturating_add(1)
                } else {
                    0
                };
                let safe_p_end = run_row.saturating_add(safe_rel_end).min(run_end);
                while ai < act_slice.len() {
                    let m_row = act_slice[ai];
                    let p_row = (morsel_start + m_row as usize) - page_row_base;
                    if p_row >= safe_p_end {
                        break;
                    }
                    let bit_off = (p_row - run_row) * bw;
                    let byte_off = bit_off >> 3;
                    let w =
                        u64::from_le_bytes(run_slice[byte_off..byte_off + 8].try_into().unwrap());
                    let val_u32 = ((w >> (bit_off & 7)) & mask) as u32;
                    if CHECK {
                        check_dict_id(val_u32, dict_len)?;
                    }
                    on_id(m_row, val_u32);
                    ai += 1;
                }
                while ai < act_slice.len() {
                    let m_row = act_slice[ai];
                    let p_row = (morsel_start + m_row as usize) - page_row_base;
                    if p_row >= run_end {
                        break;
                    }
                    let val_u32 = extract_bitpacked_single(run_slice, p_row - run_row, bw, mask)?;
                    if CHECK {
                        check_dict_id(val_u32, dict_len)?;
                    }
                    on_id(m_row, val_u32);
                    ai += 1;
                }
            }
        }
        run_row = run_end;
        Ok(ai < act_slice.len())
    })?;
    if ai != act_slice.len() {
        exn::bail!(IoError::data_corruption(
            "Unexpected EOF reading Parquet RLE stream"
        ));
    }
    Ok(())
}

#[inline]
fn extract_bitpacked_single(
    run_slice: &[u8],
    rel: usize,
    bw: usize,
    mask: u64,
) -> exn::Result<u32, IoError> {
    let bit_off = rel
        .checked_mul(bw)
        .ok_or_else(|| IoError::data_corruption("RLE bit offset overflow"))?;
    let bit_end = bit_off
        .checked_add(bw)
        .ok_or_else(|| IoError::data_corruption("RLE bit range overflow"))?;
    if bit_end.div_ceil(8) > run_slice.len() {
        return Err(exn::Exn::new(IoError::data_corruption(
            "Unexpected EOF reading Parquet bit-packed run",
        )));
    }
    let byte_off = bit_off >> 3;
    let bit_shift = bit_off & 7;
    if byte_off + 8 <= run_slice.len() {
        let w = u64::from_le_bytes(run_slice[byte_off..byte_off + 8].try_into().unwrap());
        Ok(((w >> bit_shift) & mask) as u32)
    } else {
        let mut w = 0u64;
        let rem = run_slice.len() - byte_off;
        for k in 0..rem {
            w |= (run_slice[byte_off + k] as u64) << (k * 8);
        }
        Ok(((w >> bit_shift) & mask) as u32)
    }
}

/// Streams 1-bit Parquet RLE / bit-packed runs directly into packed LSB-first `u64` bitmap
/// words while counting set bits in the same pass, avoiding 32× `Vec<u32>` expansion.
struct BitWordWriter {
    words: MutableBuffer<u64>,
    cur: u64,
    /// Number of valid low bits currently buffered in `cur` (`0..64`).
    /// Invariant: all bits at positions `>= bit_off` in `cur` are `0`.
    bit_off: u32,
    ones: usize,
}

impl BitWordWriter {
    #[inline]
    fn new(total_bits: usize) -> Self {
        Self {
            words: MutableBuffer::with_capacity(total_bits.div_ceil(64)),
            cur: 0,
            bit_off: 0,
            ones: 0,
        }
    }

    #[inline]
    fn push_repeated(&mut self, bit: bool, mut len: usize) {
        if len == 0 {
            return;
        }
        if bit {
            self.ones += len;
        }
        let fill = if bit { u64::MAX } else { 0u64 };
        if self.bit_off != 0 {
            let space = (64 - self.bit_off) as usize;
            if len < space {
                if bit {
                    self.cur |= ((1u64 << len) - 1) << self.bit_off;
                }
                self.bit_off += len as u32;
                return;
            }
            if bit {
                self.cur |= u64::MAX << self.bit_off;
            }
            self.words.push(self.cur);
            self.cur = 0;
            self.bit_off = 0;
            len -= space;
        }
        let full = len / 64;
        if full != 0 {
            self.words.resize(self.words.len() + full, fill);
        }
        let rem = len & 63;
        if rem != 0 {
            if bit {
                self.cur = (1u64 << rem) - 1;
            }
            self.bit_off = rem as u32;
        }
    }

    #[inline]
    fn push_packed(&mut self, bytes: &[u8], len: usize) {
        if len == 0 {
            return;
        }
        let full_words = len / 64;
        let rem_bits = len & 63;
        let full_bytes = &bytes[..full_words * 8];
        let (chunks, _) = full_bytes.as_chunks::<8>();
        if self.bit_off == 0 {
            for &chunk in chunks {
                let w = u64::from_le_bytes(chunk);
                self.ones += w.count_ones() as usize;
                self.words.push(w);
            }
            if rem_bits != 0 {
                let w = load_masked_tail_bits(&bytes[full_words * 8..], rem_bits);
                self.ones += w.count_ones() as usize;
                self.cur = w;
                self.bit_off = rem_bits as u32;
            }
            return;
        }
        let shift = self.bit_off;
        let inv = 64 - shift;
        for &chunk in chunks {
            let w = u64::from_le_bytes(chunk);
            self.ones += w.count_ones() as usize;
            self.words.push(self.cur | (w << shift));
            self.cur = w >> inv;
        }
        if rem_bits != 0 {
            let w = load_masked_tail_bits(&bytes[full_words * 8..], rem_bits);
            self.ones += w.count_ones() as usize;
            self.cur |= w << shift;
            let total = self.bit_off + rem_bits as u32;
            if total >= 64 {
                self.words.push(self.cur);
                self.cur = w >> inv;
                self.bit_off = total - 64;
            } else {
                self.bit_off = total;
            }
        }
    }

    #[inline]
    fn finish(mut self, count: usize) -> (usize, Bitmap) {
        if self.bit_off != 0 {
            self.words.push(self.cur);
        }
        debug_assert_eq!(self.words.len(), count.div_ceil(64));
        (
            self.ones,
            Bitmap::from_raw_words(self.words.freeze(), count),
        )
    }
}

#[inline]
fn load_masked_tail_bits(src: &[u8], rem_bits: usize) -> u64 {
    debug_assert!((1..64).contains(&rem_bits));
    let rem_bytes = rem_bits.div_ceil(8);
    let mut tail = [0u8; 8];
    tail[..rem_bytes].copy_from_slice(&src[..rem_bytes]);
    let mask = (1u64 << rem_bits) - 1;
    u64::from_le_bytes(tail) & mask
}

fn decode_rle_bitpack_1_bitmap(data: &[u8], count: usize) -> exn::Result<(usize, Bitmap), IoError> {
    if count > super::MAX_NATIVE_PAGE_BYTES / size_of::<u32>() {
        exn::bail!(IoError::data_corruption(
            "Parquet RLE output exceeds the decoded size limit"
        ));
    }
    if count == 0 {
        return Ok((0, Bitmap::new_all_unset(0)));
    }
    let mut writer = BitWordWriter::new(count);
    visit_hybrid_runs(data, 1, count, |run, len| {
        match run {
            HybridRun::Repeated(v) => writer.push_repeated(v != 0, len),
            HybridRun::Packed(bytes) => writer.push_packed(bytes, len),
        }
        Ok(true)
    })?;
    Ok(writer.finish(count))
}

/// Fast Parquet 1-bit definition level decoder (`max_def == 1`).
pub fn decode_def_levels_1(
    data: &[u8],
    count: usize,
    _scratch: &mut Vec<u32>,
) -> exn::Result<(usize, Option<Bitmap>), IoError> {
    if count == 0 {
        return Ok((0, None));
    }
    if count > super::MAX_NATIVE_PAGE_BYTES / size_of::<u32>() {
        exn::bail!(IoError::data_corruption(
            "Parquet RLE output exceeds the decoded size limit"
        ));
    }
    // Fast single RLE run check: avoids bitmap allocation on all-valid pages and avoids
    // run-header iteration on all-null pages.
    if !data.is_empty() {
        let mut pos = 0usize;
        if let Ok(header) = read_varint_u64(data, &mut pos)
            && (header & 1) == 0
            && (header >> 1) >= count as u64
            && pos < data.len()
        {
            if data[pos] == 1 {
                return Ok((count, None));
            }
            if data[pos] == 0 {
                return Ok((0, Some(Bitmap::new_all_unset(count))));
            }
        }
    }

    let (non_null, bitmap) = decode_rle_bitpack_1_bitmap(data, count)?;
    if non_null == count {
        return Ok((count, None));
    }
    Ok((non_null, Some(bitmap)))
}

pub fn decode_rle_bool_values(
    buf: &[u8],
    count: usize,
    _scratch: &mut Vec<u32>,
) -> exn::Result<Vector, IoError> {
    if count == 0 {
        return Ok(Vector::Flat(FlatVector::Boolean {
            values: Bitmap::new_all_unset(0),
            nulls: None,
        }));
    }
    if buf.len() < 4 {
        return Err(exn::Exn::new(IoError::data_corruption(
            "Truncated RLE Boolean length prefix",
        )));
    }
    let byte_len = u32::from_le_bytes(buf[..4].try_into().unwrap()) as usize;
    let rle_end = 4usize
        .checked_add(byte_len)
        .ok_or_else(|| IoError::data_corruption("RLE Boolean payload length overflow"))?;
    let rle_data = buf
        .get(4..rle_end)
        .ok_or_else(|| IoError::data_corruption("Truncated RLE Boolean payload"))?;
    let (_, values) = decode_rle_bitpack_1_bitmap(rle_data, count)?;
    Ok(Vector::Flat(FlatVector::Boolean {
        values,
        nulls: None,
    }))
}

pub fn decode_plain_values(
    buf: &[u8],
    count: usize,
    dt: &DataType,
    col_meta: &ColumnChunkMetaData,
) -> exn::Result<Vector, IoError> {
    if let Some(encoding) = crate::schema::scalar_encoding(col_meta.column_descr())? {
        let width = encoding.width();
        let len = count
            .checked_mul(width)
            .ok_or_else(|| IoError::data_corruption("Converted Parquet PLAIN size overflow"))?;
        let bytes = buf
            .get(..len)
            .ok_or_else(|| IoError::data_corruption("Truncated converted Parquet PLAIN page"))?;
        if matches!(encoding, crate::schema::ScalarEncoding::Uuid) {
            let mut strings = StringViewBuilder::with_capacity(count);
            for value in bytes.chunks_exact(width) {
                let uuid = crate::schema::uuid_text(value)?;
                let text = std::str::from_utf8(&uuid).expect("hex is ASCII");
                strings.try_append_str(text).map_err(crate::from_vector)?;
            }
            return Ok(Vector::Flat(strings.finish()));
        }
        let values = bytes
            .chunks_exact(width)
            .map(|v| encoding.decode(v))
            .collect::<exn::Result<Vec<_>, IoError>>()?;
        return Vector::from_scalars(dt, &values).map_err(crate::from_vector);
    }
    if let Some(storage) = parquet_integer_storage(dt) {
        return decode_parquet_integer(decode_plain_values(buf, count, &storage, col_meta)?, dt);
    }
    match dt {
        DataType::Boolean => {
            let need = count.div_ceil(8);
            if buf.len() < need {
                return Err(exn::Exn::new(IoError::data_corruption(format!(
                    "Truncated PLAIN Boolean buffer: {} < {need}",
                    buf.len()
                ))));
            }
            let num_words = count.div_ceil(64);
            let mut words = MutableBuffer::<u64>::with_capacity(num_words);
            let mut off = 0usize;
            for _ in 0..num_words {
                let mut w = 0u64;
                let take = (need - off).min(8);
                for b in 0..take {
                    w |= u64::from(buf[off + b]) << (b * 8);
                }
                words.push(w);
                off += take;
            }
            Ok(Vector::Flat(FlatVector::Boolean {
                values: Bitmap::from_raw_words(words.freeze(), count),
                nulls: None,
            }))
        }
        DataType::Decimal(p, s) => decimal::plain(buf, count, col_meta, *p, *s),
        DataType::Int32 | DataType::Date32 => decode_plain_fixed::<i32>(buf, count, dt, "Int32"),
        DataType::Int64 | DataType::TimestampMicros => {
            decode_plain_fixed::<i64>(buf, count, dt, "Int64")
        }
        DataType::Float32 => decode_plain_fixed::<f32>(buf, count, dt, "Float32"),
        DataType::Float64 => decode_plain_fixed::<f64>(buf, count, dt, "Float64"),
        DataType::Binary => {
            let mut out = BinaryViewBuilder::with_capacity(count.min(buf.len()));
            if col_meta.column_type() == PhysicalType::FIXED_LEN_BYTE_ARRAY {
                let width = usize::try_from(col_meta.column_descr().type_length())
                    .ok()
                    .filter(|n| *n != 0)
                    .ok_or_else(|| IoError::data_corruption("Invalid fixed-length binary size"))?;
                let size = width
                    .checked_mul(count)
                    .ok_or_else(|| IoError::data_corruption("Fixed-length binary size overflow"))?;
                let data = buf.get(..size).ok_or_else(|| {
                    IoError::data_corruption("Truncated fixed-length binary page")
                })?;
                for value in data.chunks_exact(width) {
                    out.try_append(value).map_err(crate::from_vector)?;
                }
            } else {
                let mut pos = 0;
                for _ in 0..count {
                    let (start, end) = next_plain_byte_array_range(
                        buf,
                        &mut pos,
                        "Truncated binary length",
                        "Truncated binary payload",
                    )?;
                    out.try_append(&buf[start..end])
                        .map_err(crate::from_vector)?;
                }
            }
            Ok(Vector::Flat(out.finish()))
        }
        DataType::Utf8 => gather_plain_utf8(buf, count, None, 0..count),
        other => Err(exn::Exn::new(IoError::data_corruption(format!(
            "Unsupported PLAIN type {other:?}"
        )))),
    }
}

/// PLAIN text lengths and UTF-8 must be valid even for rejected rows, but only
/// requested rows need StringViews and backing bytes. Targets are page-local.
pub fn gather_plain_utf8(
    buf: &[u8],
    rows: usize,
    valid: Option<&Bitmap>,
    targets: impl ExactSizeIterator<Item = usize>,
) -> exn::Result<Vector, IoError> {
    let mut out = StringViewBuilder::with_capacity(targets.len());
    visit_plain_utf8(buf, rows, valid, targets, |value| {
        if let Some((_, text)) = value {
            out.try_append_str(text).map_err(crate::from_vector)?;
        } else {
            out.append_null();
        }
        Ok(())
    })?;
    Ok(Vector::Flat(out.finish()))
}

#[inline(always)]
pub(super) fn next_plain_byte_array_range(
    buf: &[u8],
    pos: &mut usize,
    len_err: &'static str,
    payload_err: &'static str,
) -> exn::Result<(usize, usize), IoError> {
    let len = buf
        .get(*pos..)
        .and_then(|s| s.first_chunk::<4>())
        .ok_or_else(|| IoError::data_corruption(len_err))?;
    let start = *pos + 4;
    let end = start
        .checked_add(u32::from_le_bytes(*len) as usize)
        .filter(|&e| e <= buf.len())
        .ok_or_else(|| IoError::data_corruption(payload_err))?;
    *pos = end;
    Ok((start, end))
}

#[inline(always)]
pub(super) fn checked_plain_utf8<'a>(
    page: Option<&'a str>,
    bytes: &'a [u8],
    start: usize,
    end: usize,
    err_prefix: &'static str,
) -> exn::Result<&'a str, IoError> {
    if let Some(s) = page.and_then(|p| p.get(start..end)) {
        return Ok(s);
    }
    std::str::from_utf8(&bytes[start..end])
        .map_err(|e| exn::Exn::new(IoError::data_corruption(format!("{err_prefix}: {e}"))))
}

/// Validate every encoded value, including those omitted by the selection.
fn visit_plain_utf8(
    buf: &[u8],
    rows: usize,
    valid: Option<&Bitmap>,
    targets: impl ExactSizeIterator<Item = usize>,
    mut emit: impl FnMut(Option<(usize, &str)>) -> exn::Result<(), IoError>,
) -> exn::Result<(), IoError> {
    if valid.map_or(rows, Bitmap::count_ones) > buf.len() / 4 {
        exn::bail!(IoError::data_corruption(
            "Truncated PLAIN BYTE_ARRAY lengths"
        ));
    }
    let mut targets = targets.peekable();
    // Short ASCII lengths are valid UTF-8 too. One pass validates a whole page
    // in this common case; check each value boundary before borrowing its str.
    let text = std::str::from_utf8(buf).ok();
    let mut pos = 0usize;
    for row in 0..rows {
        let keep = targets.next_if_eq(&row).is_some();
        if valid.is_some_and(|mask| !mask.is_set(row)) {
            if keep {
                emit(None)?;
            }
            continue;
        }
        let (start, end) = next_plain_byte_array_range(
            buf,
            &mut pos,
            "Truncated PLAIN BYTE_ARRAY len",
            "Truncated PLAIN BYTE_ARRAY payload",
        )?;
        let s = checked_plain_utf8(text, buf, start, end, "Invalid UTF-8 in parquet PLAIN page")?;
        if keep {
            emit(Some((start, s)))?;
        }
    }
    Ok(())
}

/// Build offsets into an owned decompression buffer. Only compressed dense pages
/// whose strings occupy most of the buffer are retained in this representation.
pub(super) fn plain_text_views(
    buf: &[u8],
    rows: usize,
    valid: Option<&Bitmap>,
    page_offset: usize,
) -> exn::Result<(MutableBuffer<goose_vector::StringView>, usize), IoError> {
    use goose_vector::StringView;
    let mut live_bytes = 0;
    let mut views = MutableBuffer::with_capacity(rows);
    visit_plain_utf8(buf, rows, valid, 0..rows, |value| {
        let view = match value {
            Some((_, text)) if text.len() <= StringView::INLINE_MAX => {
                StringView::new_inline(text.as_bytes())
            }
            Some((pos, text)) => {
                live_bytes += text.len();
                let offset = u32::try_from(page_offset + pos).map_err(|_| {
                    IoError::data_corruption("Parquet string offset exceeds 32 bits")
                })?;
                StringView::try_new_out_of_line(text.as_bytes(), 0, offset)
                    .map_err(crate::from_vector)?
            }
            None => StringView::default(),
        };
        views.push(view);
        Ok(())
    })?;
    Ok((views, live_bytes))
}

/// Keep the decompression allocation only when at least half of its capacity
/// backs out-of-line views. Otherwise compact only the already-validated
/// out-of-line payloads into an exact-sized buffer without re-parsing UTF-8.
pub fn dense_text_page(
    page: &mut Vec<u8>,
    values: std::ops::Range<usize>,
    rows: usize,
    nulls: Option<Bitmap>,
) -> exn::Result<Vector, IoError> {
    use goose_vector::StringView;
    let payload = &page[values.clone()];
    let (mut views, live_bytes) = plain_text_views(payload, rows, nulls.as_ref(), values.start)?;
    let buffers = if live_bytes == 0 {
        Vec::new()
    } else if live_bytes < page.capacity().div_ceil(2) {
        let mut compact = Vec::with_capacity(live_bytes);
        for view in views.as_mut_slice() {
            if !view.is_inline() {
                let (_, offset) = view.out_of_line_loc();
                let start = offset as usize;
                let end = start + view.len as usize;
                let bytes = &page[start..end];
                let new_off = u32::try_from(compact.len()).map_err(|_| {
                    IoError::data_corruption("Parquet string offset exceeds 32 bits")
                })?;
                compact.extend_from_slice(bytes);
                *view = StringView::new_out_of_line(bytes, 0, new_off);
            }
        }
        vec![compact.into()]
    } else {
        let mut backing = std::mem::take(page);
        backing.truncate(values.end);
        vec![backing.into()]
    };
    Ok(Vector::Flat(FlatVector::Utf8 {
        views: views.freeze(),
        buffers: Arc::new(buffers),
        nulls,
    }))
}

fn decode_plain_fixed<T: FixedLe>(
    buf: &[u8],
    count: usize,
    dt: &DataType,
    label: &str,
) -> exn::Result<Vector, IoError> {
    let need = count
        .checked_mul(T::SIZE)
        .ok_or_else(|| IoError::data_corruption("Parquet PLAIN size overflow"))?;
    if buf.len() < need {
        return Err(exn::Exn::new(IoError::data_corruption(format!(
            "Truncated PLAIN {label} buffer: {} < {need}",
            buf.len()
        ))));
    }
    let mut sink = BufferedSink::<T>::with_capacity(count);
    sink.extend_from_raw_le(buf, count);
    Ok(sink.finish(None, dt))
}

pub struct ParsedDataPage<'a> {
    pub page_rows: usize,
    pub non_null_count: usize,
    pub valid_bm: Option<Bitmap>,
    pub encoding: Encoding,
    pub values_buf: &'a [u8],
}

#[inline]
fn scatter_valid<T: Copy + Default + Send + Sync + 'static>(
    dense: &[T],
    valid_bm: &Bitmap,
    page_rows: usize,
) -> exn::Result<AlignedBuffer<T>, IoError> {
    let mut out = MutableBuffer::with_capacity(page_rows);
    let mut values = dense.iter();
    for row in 0..page_rows {
        out.push(if valid_bm.is_set(row) {
            *values
                .next()
                .ok_or_else(|| IoError::data_corruption("Missing Parquet non-NULL value"))?
        } else {
            T::default()
        });
    }
    Ok(out.freeze())
}

pub fn expand_plain_with_nulls(
    dense_non_null: &Vector,
    valid_bm: &Bitmap,
    page_rows: usize,
    dt: &DataType,
) -> exn::Result<Vector, IoError> {
    if dense_non_null.data_type() != *dt {
        exn::bail!(IoError::data_corruption(
            "Parquet PLAIN vector type disagrees with column type"
        ));
    }
    macro_rules! scatter_flat {
        ($values:expr, $kind:ident) => {
            Ok(Vector::Flat(FlatVector::$kind {
                values: scatter_valid($values.as_slice(), valid_bm, page_rows)?,
                nulls: Some(valid_bm.clone()),
            }))
        };
    }

    match dense_non_null {
        Vector::Flat(FlatVector::Decimal128 {
            values,
            precision,
            scale,
            ..
        }) => Ok(Vector::Flat(FlatVector::Decimal128 {
            values: scatter_valid(values.as_slice(), valid_bm, page_rows)?,
            precision: *precision,
            scale: *scale,
            nulls: Some(valid_bm.clone()),
        })),
        Vector::Flat(FlatVector::Int8 { values, .. }) => scatter_flat!(values, Int8),
        Vector::Flat(FlatVector::Int16 { values, .. }) => scatter_flat!(values, Int16),
        Vector::Flat(FlatVector::UInt8 { values, .. }) => scatter_flat!(values, UInt8),
        Vector::Flat(FlatVector::UInt16 { values, .. }) => scatter_flat!(values, UInt16),
        Vector::Flat(FlatVector::UInt32 { values, .. }) => scatter_flat!(values, UInt32),
        Vector::Flat(FlatVector::UInt64 { values, .. }) => scatter_flat!(values, UInt64),
        Vector::Flat(FlatVector::Int32 { values, .. }) => scatter_flat!(values, Int32),
        Vector::Flat(FlatVector::Date32 { values, .. }) => scatter_flat!(values, Date32),
        Vector::Flat(FlatVector::Int64 { values, .. }) => scatter_flat!(values, Int64),
        Vector::Flat(FlatVector::TimestampMicros { values, .. }) => {
            scatter_flat!(values, TimestampMicros)
        }
        Vector::Flat(FlatVector::Float32 { values, .. }) => scatter_flat!(values, Float32),
        Vector::Flat(FlatVector::Float64 { values, .. }) => scatter_flat!(values, Float64),
        Vector::Flat(FlatVector::Boolean { values, .. }) => {
            let mut out = MutableBitmap::with_capacity(page_rows);
            let mut v_idx = 0usize;
            for r in 0..page_rows {
                if valid_bm.is_set(r) {
                    if v_idx >= values.len() {
                        exn::bail!(IoError::data_corruption("Missing Parquet non-NULL value"));
                    }
                    out.push(values.is_set(v_idx));
                    v_idx += 1;
                } else {
                    out.push(false);
                }
            }
            Ok(Vector::Flat(FlatVector::Boolean {
                values: out.freeze(),
                nulls: Some(valid_bm.clone()),
            }))
        }
        Vector::Flat(FlatVector::Binary { views, buffers, .. }) => {
            Ok(Vector::Flat(FlatVector::Binary {
                views: scatter_valid(views.as_slice(), valid_bm, page_rows)?,
                buffers: Arc::clone(buffers),
                nulls: Some(valid_bm.clone()),
            }))
        }
        Vector::Flat(FlatVector::Utf8 { views, buffers, .. }) => {
            Ok(Vector::Flat(FlatVector::Utf8 {
                views: scatter_valid(views.as_slice(), valid_bm, page_rows)?,
                buffers: Arc::clone(buffers),
                nulls: Some(valid_bm.clone()),
            }))
        }
        _ => unreachable!(),
    }
}

pub fn attach_nulls_if_any(vec: Vector, nulls: Option<Bitmap>) -> Vector {
    match (vec, nulls) {
        (Vector::Flat(flat), Some(nb)) => Vector::Flat(flat.with_validity(Some(nb))),
        (vec, _) => vec,
    }
}

// ============================================================================
// In-place PLAIN & Lazy-Dict typed filtering helpers
// ============================================================================
