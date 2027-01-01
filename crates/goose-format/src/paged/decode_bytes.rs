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

//! Portable dictionary sidecar, `DictBitPack` code/selection, and plain variable-width byte
//! page decoders.

use std::borrow::Cow;

use exn::Result;

use crate::FormatError;
use crate::fsst::FsstTable;
use crate::paged::BitSlice;
use crate::paged::ByteViewSink;
use crate::paged::DICT_ENTRIES_FSST;
use crate::paged::DICT_ENTRIES_ZSTD;
use crate::paged::DICT_HEADER_COUNT_MASK;
use crate::paged::DICT_HEADER_RESERVED_MASK;
use crate::paged::INLINE_VIEW_MAX;
use crate::paged::MAX_DICT_CARD;
use crate::paged::MAX_ZSTD_DICT_ENTRY_BYTES;
use crate::paged::MAX_ZSTD_WINDOW_LOG;
use crate::paged::NullHeaderRaw;
use crate::paged::SelectionWords;
use crate::paged::decode_null_header_raw;
use crate::paged::low_bits_mask;
use crate::paged::read_packed_bits;
use crate::paged::unpack_bits_with;
use crate::paged::unpack_u64_lanes;
use crate::paged::unpack_u64_selected;

/// Decompresses the entries of a dictionary sidecar stored as `[raw_len: u32][Zstd frame]`.
fn inflate_dict_entries(src: &[u8]) -> Result<Vec<u8>, FormatError> {
    let Some((raw_len, frame)) = src.split_first_chunk::<4>() else {
        exn::bail!(FormatError::data_corruption(
            "Truncated Goose compressed dictionary"
        ));
    };
    let raw_len = u32::from_le_bytes(*raw_len) as usize;
    if raw_len > MAX_ZSTD_DICT_ENTRY_BYTES {
        exn::bail!(FormatError::data_corruption(
            "Goose compressed dictionary exceeds the size limit"
        ));
    }
    let mut dec = zstd::bulk::Decompressor::new()
        .map_err(|e| FormatError::internal(format!("Failed to init Zstd decompressor: {e}")))?;
    let _ = dec.set_parameter(zstd::zstd_safe::DParameter::WindowLogMax(
        MAX_ZSTD_WINDOW_LOG,
    ));
    let mut out = Vec::with_capacity(raw_len);
    let n = dec.decompress_to_buffer(frame, &mut out).map_err(|e| {
        FormatError::data_corruption(format!("Invalid Goose compressed dictionary: {e}"))
    })?;
    if n != raw_len {
        exn::bail!(FormatError::data_corruption(
            "Goose compressed dictionary decoded length mismatch"
        ));
    }
    Ok(out)
}

/// Encoding mode signaled by the 4-byte header of a `StreamKind::Dictionary` sidecar.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DictSidecarEncoding {
    Plain,
    Zstd,
    Fsst,
}

/// Parses and validates a dictionary sidecar header (including mutually exclusive `Zstd`/`Fsst`
/// flags and zero reserved bits `0x3FFE_0000`), inflating Zstd payloads when flagged.
pub fn decode_dict_header_kind(
    bytes: &[u8],
) -> Result<(usize, DictSidecarEncoding, Cow<'_, [u8]>), FormatError> {
    let Some((header, body)) = bytes.split_first_chunk::<4>() else {
        exn::bail!(FormatError::data_corruption("Truncated Goose dictionary"));
    };
    let header = u32::from_le_bytes(*header);
    if header & DICT_HEADER_RESERVED_MASK != 0 {
        exn::bail!(FormatError::data_corruption(
            "Unknown flag bits in Goose dictionary header"
        ));
    }
    let is_zstd = (header & DICT_ENTRIES_ZSTD) != 0;
    let is_fsst = (header & DICT_ENTRIES_FSST) != 0;
    if is_zstd && is_fsst {
        exn::bail!(FormatError::data_corruption(
            "Mutually exclusive Zstd and FSST flags in Goose dictionary header"
        ));
    }
    let count = (header & DICT_HEADER_COUNT_MASK) as usize;
    if count > MAX_DICT_CARD {
        exn::bail!(FormatError::data_corruption(
            "Goose dictionary exceeds max cardinality"
        ));
    }
    if is_fsst {
        let offsets_bytes = count
            .checked_add(1)
            .and_then(|n| n.checked_mul(4))
            .ok_or_else(|| {
                FormatError::data_corruption("Goose FSST dictionary offsets overflow")
            })?;
        if body.len() < offsets_bytes {
            exn::bail!(FormatError::data_corruption(
                "Truncated Goose FSST dictionary offsets"
            ));
        }
        let payload_len = body.len() - offsets_bytes;
        let offsets_raw = &body[..offsets_bytes];
        let mut prev = 0u32;
        for (idx, chunk) in offsets_raw.as_chunks::<4>().0.iter().enumerate() {
            let off = u32::from_le_bytes(*chunk);
            if idx == 0 && off != 0 {
                exn::bail!(FormatError::data_corruption(
                    "Goose FSST dictionary offsets must start at 0"
                ));
            }
            if off < prev || (off as usize) > payload_len {
                exn::bail!(FormatError::data_corruption(
                    "Non-monotonic or out-of-bounds Goose FSST dictionary offset"
                ));
            }
            prev = off;
        }
        if prev as usize != payload_len {
            exn::bail!(FormatError::data_corruption(
                "Goose FSST dictionary final offset mismatch"
            ));
        }
        return Ok((count, DictSidecarEncoding::Fsst, Cow::Borrowed(body)));
    }
    if is_zstd {
        Ok((
            count,
            DictSidecarEncoding::Zstd,
            Cow::Owned(inflate_dict_entries(body)?),
        ))
    } else {
        Ok((count, DictSidecarEncoding::Plain, Cow::Borrowed(body)))
    }
}

/// Parses and optionally Zstd-inflates a non-FSST dictionary sidecar header, returning
/// `(entry_count, body)`. Rejects `DICT_ENTRIES_FSST` sidecars without an FSST table.
pub fn decode_dict_header(bytes: &[u8]) -> Result<(usize, Cow<'_, [u8]>), FormatError> {
    let (count, kind, body) = decode_dict_header_kind(bytes)?;
    if kind == DictSidecarEncoding::Fsst {
        exn::bail!(FormatError::data_corruption(
            "FSST-compressed Goose dictionary requires an FSST symbol table"
        ));
    }
    Ok((count, body))
}

/// Iterates every entry of an FSST-compressed dictionary sidecar (`[offsets: u32 × (count +
/// 1)][fsst_encoded_bytes]`), decoding each entry into a reusable scratch buffer.
pub fn visit_dict_fsst_bytes(
    body: &[u8],
    count: usize,
    fsst: &FsstTable,
    mut on_entry: impl FnMut(&[u8]) -> Result<(), FormatError>,
) -> Result<(), FormatError> {
    let offsets_bytes = (count + 1) * 4;
    let offsets = &body[..offsets_bytes];
    let payload = &body[offsets_bytes..];
    let mut scratch = Vec::with_capacity(256);
    for i in 0..count {
        let start = u32::from_le_bytes(offsets[i * 4..(i + 1) * 4].try_into().unwrap()) as usize;
        let end =
            u32::from_le_bytes(offsets[(i + 1) * 4..(i + 2) * 4].try_into().unwrap()) as usize;
        let (decoded_len, _) = fsst.decode_into_padded(&payload[start..end], &mut scratch, 0)?;
        on_entry(&scratch[..decoded_len])?;
    }
    Ok(())
}

/// Iterates length-prefixed byte entries of an inflated dictionary sidecar body.
pub fn visit_dict_bytes<'a>(
    body: &'a [u8],
    count: usize,
    label: &str,
    mut on_entry: impl FnMut(&'a [u8]) -> Result<(), FormatError>,
) -> Result<(), FormatError> {
    let mut pos = 0usize;
    for _ in 0..count {
        let end_len = pos
            .checked_add(4)
            .filter(|&e| e <= body.len())
            .ok_or_else(|| {
                FormatError::data_corruption(format!("Truncated {label} dict entry length"))
            })?;
        let slen = u32::from_le_bytes(body[pos..end_len].try_into().unwrap()) as usize;
        pos = end_len;
        let end = pos
            .checked_add(slen)
            .filter(|&e| e <= body.len())
            .ok_or_else(|| FormatError::data_corruption(format!("Truncated {label} dict entry")))?;
        on_entry(&body[pos..end])?;
        pos = end;
    }
    if pos != body.len() {
        exn::bail!(FormatError::data_corruption(format!(
            "Trailing bytes in {label} dict"
        )));
    }
    Ok(())
}

/// Decodes little-endian `i64` entries of an inflated integer/decimal dictionary sidecar body.
pub fn decode_dict_i64s(body: &[u8], count: usize, err_msg: &str) -> Result<Vec<i64>, FormatError> {
    if body.len() != count * 8 {
        exn::bail!(FormatError::data_corruption(err_msg));
    }
    Ok(body
        .as_chunks::<8>()
        .0
        .iter()
        .map(|&c| i64::from_le_bytes(c))
        .collect())
}

/// Validates a `DictBitPack` page body (`[bw: u8][codes packed LSB-first]`) holding `num_rows`
/// codes and returns `(bw, packed codes)`.
pub fn dict_codes_body(body: &[u8], num_rows: usize) -> Result<(u8, &[u8]), FormatError> {
    let Some((&bw, packed)) = body.split_first() else {
        exn::bail!(FormatError::data_corruption("Empty DictBitPack page"));
    };
    if bw > 32 {
        exn::bail!(FormatError::data_corruption(
            "Invalid DictBitPack bit width"
        ));
    }
    let needed = num_rows
        .checked_mul(usize::from(bw))
        .ok_or_else(|| FormatError::data_corruption("DictBitPack bit count overflow"))?
        .div_ceil(8);
    if needed > packed.len() {
        exn::bail!(FormatError::data_corruption("Truncated DictBitPack codes"));
    }
    Ok((bw, packed))
}

/// Fails when a decoded code does not index the dictionary.
fn check_dict_codes(codes: &[u32], bw: u8, dict_len: usize) -> Result<(), FormatError> {
    let in_range = if (dict_len as u64) >> bw > 0 {
        true
    } else {
        codes
            .iter()
            .copied()
            .max()
            .is_none_or(|m| (m as usize) < dict_len)
    };
    if !in_range {
        exn::bail!(FormatError::data_corruption(
            "DictBitPack code out of bounds"
        ));
    }
    Ok(())
}

/// Unpacks every code of a `DictBitPack` page straight into `out` (`out.len() == num_rows`).
pub fn decode_dict_codes_into(
    body: &[u8],
    num_rows: usize,
    dict_len: usize,
    out: &mut [u32],
) -> Result<(), FormatError> {
    let (bw, packed) = dict_codes_body(body, num_rows)?;
    match bw {
        0 => out.fill(0),
        8 => {
            for (dst, &b) in out.iter_mut().zip(packed) {
                *dst = u32::from(b);
            }
        }
        16 => {
            for (dst, lane) in out.iter_mut().zip(packed.as_chunks::<2>().0) {
                *dst = u32::from(u16::from_le_bytes(*lane));
            }
        }
        32 => {
            for (dst, lane) in out.iter_mut().zip(packed.as_chunks::<4>().0) {
                *dst = u32::from_le_bytes(*lane);
            }
        }
        _ => {
            let mask = low_bits_mask(bw);
            let bw_usize = usize::from(bw);
            for (row, dst) in out.iter_mut().enumerate() {
                *dst = read_packed_bits(packed, row * bw_usize, mask) as u32;
            }
        }
    }
    check_dict_codes(out, bw, dict_len)
}

/// Unpacks only the codes at `active_rows` of a `DictBitPack` page into `out`.
pub fn decode_dict_codes_selected_into(
    body: &[u8],
    num_rows: usize,
    dict_len: usize,
    active_rows: &[u32],
    out: &mut [u32],
) -> Result<(), FormatError> {
    let (bw, packed) = dict_codes_body(body, num_rows)?;
    match bw {
        0 => out.fill(0),
        8 => {
            for (dst, &r) in out.iter_mut().zip(active_rows) {
                *dst = packed.get(r as usize).map_or(0, |&b| u32::from(b));
            }
        }
        16 => {
            let lanes = packed.as_chunks::<2>().0;
            for (dst, &r) in out.iter_mut().zip(active_rows) {
                *dst = lanes
                    .get(r as usize)
                    .map_or(0, |l| u32::from(u16::from_le_bytes(*l)));
            }
        }
        _ => {
            let mask = low_bits_mask(bw);
            let bw_usize = usize::from(bw);
            for (dst, &r) in out.iter_mut().zip(active_rows) {
                *dst = read_packed_bits(packed, r as usize * bw_usize, mask) as u32;
            }
        }
    }
    check_dict_codes(out, bw, dict_len)
}

fn collect_words(num_rows: usize, mut word: impl FnMut(usize, usize) -> u64) -> SelectionWords {
    let nwords = num_rows.div_ceil(64);
    let mut words = Vec::with_capacity(nwords);
    for w in 0..nwords {
        let count = (num_rows - w * 64).min(64);
        words.push(word(w, count));
    }
    SelectionWords::from_words(words, num_rows)
}

fn select_wide_codes(
    packed: &[u8],
    num_rows: usize,
    bw: u8,
    mask: &[bool],
    gate: impl Fn(usize) -> u64,
) -> (SelectionWords, u64) {
    let word_bytes = 8 * usize::from(bw);
    let mut codes = [0u64; 64];
    let mut max_code = 0u64;
    let sel = collect_words(num_rows, |w, count| {
        let src = packed.get(w * word_bytes..).unwrap_or_default();
        unpack_bits_with(src, count, bw, |i, c| codes[i] = c);
        let (mut hits, mut word_max) = (0u64, 0u64);
        for (r, &c) in codes[..count].iter().enumerate() {
            word_max = word_max.max(c);
            hits |= u64::from(mask.get(c as usize).is_some_and(|&m| m)) << r;
        }
        max_code = max_code.max(word_max);
        hits & gate(w)
    });
    (sel, max_code)
}

fn select_narrow_codes<const BW: usize>(
    packed: &[u8],
    num_rows: usize,
    match_mask: u64,
    gate: impl Fn(usize) -> u64,
) -> (SelectionWords, u64) {
    let code_mask = (1u64 << BW) - 1;
    let mut seen = 0u64;
    let sel = collect_words(num_rows, |w, count| {
        let (mut hits, mut word_seen) = (0u64, 0u64);
        let full = packed
            .get(w * 8 * BW..(w + 1) * 8 * BW)
            .filter(|_| count == 64);
        if let Some(chunk) = full {
            for (g, group) in chunk.as_chunks::<BW>().0.iter().enumerate() {
                let mut bytes = [0u8; 8];
                bytes[..BW].copy_from_slice(group);
                let codes = u64::from_le_bytes(bytes);
                for k in 0..8 {
                    let c = (codes >> (k * BW)) & code_mask;
                    hits |= ((match_mask >> c) & 1) << (g * 8 + k);
                    word_seen |= 1u64 << c;
                }
            }
        } else {
            for r in 0..count {
                let c = read_packed_bits(packed, (w * 64 + r) * BW, code_mask);
                hits |= ((match_mask >> c) & 1) << r;
                word_seen |= 1u64 << c;
            }
        }
        seen |= word_seen;
        hits & gate(w)
    });
    (sel, seen)
}

/// Selects rows of a `DictBitPack` page whose code is enabled in `mask`, intersected with
/// `nulls` and `initial_active` (or `sparse_rows` when fewer than 1/4 of rows are active).
#[expect(
    clippy::too_many_arguments,
    reason = "Matches zero-copy page selection inputs without extra wrapper allocations"
)]
pub fn select_dict_codes_words(
    body: &[u8],
    num_rows: usize,
    dict_len: usize,
    mask: &[bool],
    nulls: Option<BitSlice<'_>>,
    initial_active: Option<BitSlice<'_>>,
    sparse_rows: Option<&[u32]>,
    tmp: &mut Vec<u64>,
) -> Result<SelectionWords, FormatError> {
    let (bw, packed) = dict_codes_body(body, num_rows)?;
    let out_of_bounds = || FormatError::data_corruption("DictBitPack code out of bounds");
    let hit = |c: u64| mask.get(c as usize).is_some_and(|&m| m);
    if let Some(rows) = sparse_rows {
        unpack_u64_selected(packed, rows, bw, tmp);
        let mut words = vec![0u64; num_rows.div_ceil(64)];
        for (&r, &code) in rows.iter().zip(tmp.iter()) {
            if code >= dict_len as u64 {
                exn::bail!(out_of_bounds());
            }
            let row = r as usize;
            if hit(code) && nulls.is_none_or(|n| n.is_set(row)) {
                words[row >> 6] |= 1u64 << (row & 63);
            }
        }
        return Ok(SelectionWords::from_words(words, num_rows));
    }

    let gate = |w: usize| {
        initial_active.map_or(u64::MAX, |b| b.get_word(w))
            & nulls.map_or(u64::MAX, |n| n.get_word(w))
    };
    match bw {
        0 => {
            if dict_len == 0 {
                exn::bail!(out_of_bounds());
            }
            Ok(if !hit(0) {
                SelectionWords::Empty { len: num_rows }
            } else if initial_active.is_none() && nulls.is_none() {
                SelectionWords::All { len: num_rows }
            } else {
                collect_words(num_rows, |w, _| gate(w))
            })
        }
        1..=6 => {
            let covered = dict_len.min(64);
            let match_mask = (0..covered).fold(0u64, |m, c| m | u64::from(hit(c as u64)) << c);
            let (sel, seen) = match bw {
                1 => select_narrow_codes::<1>(packed, num_rows, match_mask, gate),
                2 => select_narrow_codes::<2>(packed, num_rows, match_mask, gate),
                3 => select_narrow_codes::<3>(packed, num_rows, match_mask, gate),
                4 => select_narrow_codes::<4>(packed, num_rows, match_mask, gate),
                5 => select_narrow_codes::<5>(packed, num_rows, match_mask, gate),
                _ => select_narrow_codes::<6>(packed, num_rows, match_mask, gate),
            };
            if seen & !low_bits_mask(covered as u8) != 0 {
                exn::bail!(out_of_bounds());
            }
            Ok(sel)
        }
        _ => {
            let (sel, max_code) = select_wide_codes(packed, num_rows, bw, mask, gate);
            if (dict_len as u64) >> bw == 0 && max_code >= dict_len as u64 {
                exn::bail!(out_of_bounds());
            }
            Ok(sel)
        }
    }
}

/// Evaluates `mask[codes[row]]` over unpacked dictionary `codes`, gated by `nulls` and `active`.
pub fn select_unpacked_dict_codes_words(
    codes: &[u32],
    num_rows: usize,
    mask: &[bool],
    nulls: Option<BitSlice<'_>>,
    active: Option<BitSlice<'_>>,
) -> SelectionWords {
    let nwords = num_rows.div_ceil(64);
    let mut sel_words = vec![0u64; nwords];
    for (w, dst_word) in sel_words.iter_mut().enumerate() {
        let mut gate =
            active.map_or(u64::MAX, |b| b.get_word(w)) & nulls.map_or(u64::MAX, |n| n.get_word(w));
        let base = w * 64;
        let rem = num_rows - base;
        if rem < 64 {
            gate &= (1u64 << rem) - 1;
        }
        let mut out_word = 0u64;
        while gate != 0 {
            let tz = gate.trailing_zeros() as usize;
            let code = codes[base + tz] as usize;
            if mask.get(code).copied().unwrap_or(false) {
                out_word |= 1u64 << tz;
            }
            gate &= gate - 1;
        }
        *dst_word = out_word;
    }
    SelectionWords::from_words(sel_words, num_rows)
}

/// Parses a plain variable-width byte page header `(min_l, bw, data_start)`.
#[inline]
pub fn parse_plain_bytes_header(
    body: &[u8],
    num_rows: usize,
) -> Result<(usize, u8, usize), FormatError> {
    if body.len() < 5 {
        exn::bail!(FormatError::data_corruption(
            "Truncated plain string page header"
        ));
    }
    let min_l = u32::from_le_bytes(body[0..4].try_into().unwrap()) as usize;
    let bw = body[4];
    if bw > 64 {
        exn::bail!(FormatError::data_corruption(
            "Invalid plain string length bit width"
        ));
    }
    let packed_bytes = if bw == 0 {
        0
    } else {
        num_rows
            .checked_mul(usize::from(bw))
            .ok_or_else(|| FormatError::data_corruption("Plain string bit count overflow"))?
            .div_ceil(8)
    };
    let data_start = 5usize
        .checked_add(packed_bytes)
        .filter(|&e| e <= body.len())
        .ok_or_else(|| FormatError::data_corruption("Truncated plain string lengths"))?;
    Ok((min_l, bw, data_start))
}

#[inline(always)]
fn push_plain_view(
    sink: &mut impl ByteViewSink,
    used_slab: &mut bool,
    data: &[u8],
    (pos, end): (usize, usize),
    slab_base: usize,
) -> Result<(), FormatError> {
    let slice = &data[pos..end];
    if slice.len() <= INLINE_VIEW_MAX {
        sink.push_inline(slice);
    } else {
        *used_slab = true;
        let off = u32::try_from(slab_base + pos)
            .map_err(|_| FormatError::overflow("Plain string buffer offset exceeds u32"))?;
        sink.push_out_of_line(slice, off)?;
    }
    Ok(())
}

#[inline(always)]
fn push_checked_plain_view(
    sink: &mut impl ByteViewSink,
    used_slab: &mut bool,
    data: &[u8],
    (pos, end): (usize, usize),
    slab_base: usize,
    is_null: bool,
    utf8_mode: u8,
) -> Result<(), FormatError> {
    if is_null {
        sink.push_null();
        return Ok(());
    }
    if utf8_mode == 1 {
        if end < data.len() && (data[end] & 0xC0) == 0x80 {
            exn::bail!(FormatError::data_corruption("Invalid UTF-8 in Goose page"));
        }
    } else if utf8_mode == 2 && std::str::from_utf8(&data[pos..end]).is_err() {
        exn::bail!(FormatError::data_corruption("Invalid UTF-8 in Goose page"));
    }
    push_plain_view(sink, used_slab, data, (pos, end), slab_base)
}

/// Decodes a plain variable-width byte/UTF-8 page into `sink`, validating UTF-8 once via SWAR
/// `is_ascii` / whole-buffer `from_utf8` whenever possible.
///
/// Returns `(data_start, used_out_of_line_slab, is_ascii)`.
pub fn decode_plain_bytes_into(
    body: &[u8],
    slab_base: usize,
    num_rows: usize,
    nulls: Option<BitSlice<'_>>,
    is_utf8: bool,
    tmp: &mut Vec<u64>,
    sink: &mut impl ByteViewSink,
) -> Result<(usize, bool, bool), FormatError> {
    let (min_l, bw, data_start) = parse_plain_bytes_header(body, num_rows)?;
    let data = &body[data_start..];
    let utf8_mode: u8 = if !is_utf8 || data.is_ascii() {
        0
    } else if nulls.is_none() {
        std::str::from_utf8(data)
            .map_err(|_| FormatError::data_corruption("Invalid UTF-8 in Goose page"))?;
        1
    } else {
        2
    };

    let mut used_slab = false;
    let mut pos = 0usize;

    if bw == 0 {
        let _ = num_rows
            .checked_mul(min_l)
            .filter(|&n| n <= data.len())
            .ok_or_else(|| FormatError::data_corruption("Truncated plain string payload"))?;
        if nulls.is_none() && utf8_mode == 0 {
            for _ in 0..num_rows {
                let end = pos + min_l;
                push_plain_view(sink, &mut used_slab, data, (pos, end), slab_base)?;
                pos = end;
            }
        } else {
            for i in 0..num_rows {
                let end = pos + min_l;
                let is_null = nulls.is_some_and(|n| !n.is_set(i));
                push_checked_plain_view(
                    sink,
                    &mut used_slab,
                    data,
                    (pos, end),
                    slab_base,
                    is_null,
                    utf8_mode,
                )?;
                pos = end;
            }
        }
    } else {
        unpack_u64_lanes(&body[5..data_start], num_rows, bw, tmp);
        if nulls.is_none() && utf8_mode == 0 {
            for &d in tmp.iter() {
                let slen = min_l
                    .checked_add(d as usize)
                    .ok_or_else(|| FormatError::data_corruption("Plain string length overflow"))?;
                let end = pos
                    .checked_add(slen)
                    .filter(|&e| e <= data.len())
                    .ok_or_else(|| {
                        FormatError::data_corruption("Truncated plain string payload")
                    })?;
                push_plain_view(sink, &mut used_slab, data, (pos, end), slab_base)?;
                pos = end;
            }
        } else {
            for (i, &d) in tmp.iter().enumerate() {
                let slen = min_l
                    .checked_add(d as usize)
                    .ok_or_else(|| FormatError::data_corruption("Plain string length overflow"))?;
                let end = pos
                    .checked_add(slen)
                    .filter(|&e| e <= data.len())
                    .ok_or_else(|| {
                        FormatError::data_corruption("Truncated plain string payload")
                    })?;
                let is_null = nulls.is_some_and(|n| !n.is_set(i));
                push_checked_plain_view(
                    sink,
                    &mut used_slab,
                    data,
                    (pos, end),
                    slab_base,
                    is_null,
                    utf8_mode,
                )?;
                pos = end;
            }
        }
    }
    Ok((data_start, used_slab, is_utf8 && utf8_mode == 0))
}

/// Selectively decodes only `active_rows` of a plain byte/UTF-8 page into `slab` + `sink`,
/// returning `is_ascii`.
#[expect(
    clippy::too_many_arguments,
    reason = "Avoids heap wrapper structs on the selective byte decode hot path"
)]
pub fn decode_plain_bytes_selected_into(
    body: &[u8],
    num_rows: usize,
    nulls: Option<BitSlice<'_>>,
    active_rows: &[u32],
    is_utf8: bool,
    tmp: &mut Vec<u64>,
    slab: &mut Vec<u8>,
    sink: &mut impl ByteViewSink,
) -> Result<bool, FormatError> {
    let (min_l, bw, data_start) = parse_plain_bytes_header(body, num_rows)?;
    let data = &body[data_start..];
    let whole_ascii = !is_utf8 || data.is_ascii();
    let out_rows = active_rows.len();
    if bw == 0 && min_l > INLINE_VIEW_MAX {
        slab.reserve(out_rows.saturating_mul(min_l));
    }

    let mut push_slice = |out_idx: usize, slice: &[u8]| -> Result<(), FormatError> {
        if nulls.is_some_and(|n| !n.is_set(out_idx)) {
            sink.push_null();
        } else {
            if !whole_ascii && std::str::from_utf8(slice).is_err() {
                exn::bail!(FormatError::data_corruption("Invalid UTF-8 in Goose page"));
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
        Ok(())
    };

    if bw == 0 {
        let _ = num_rows
            .checked_mul(min_l)
            .filter(|&n| n <= data.len())
            .ok_or_else(|| FormatError::data_corruption("Truncated plain string payload"))?;
        for (out_idx, &r) in active_rows.iter().enumerate() {
            let pos = (r as usize) * min_l;
            push_slice(out_idx, &data[pos..pos + min_l])?;
        }
    } else {
        unpack_u64_lanes(&body[5..data_start], num_rows, bw, tmp);
        let mut pos = 0usize;
        let mut ai = 0usize;
        for (row_idx, &d) in tmp.iter().enumerate() {
            let slen = min_l
                .checked_add(d as usize)
                .ok_or_else(|| FormatError::data_corruption("Plain string length overflow"))?;
            let end = pos
                .checked_add(slen)
                .filter(|&e| e <= data.len())
                .ok_or_else(|| FormatError::data_corruption("Truncated plain string payload"))?;
            if ai < out_rows && active_rows[ai] as usize == row_idx {
                push_slice(ai, &data[pos..end])?;
                ai += 1;
            }
            pos = end;
        }
    }
    Ok(is_utf8 && whole_ascii)
}

/// Visits raw payload slices (`None` for NULL) of a plain variable-width page (full or
/// `active_rows`) without allocating views or slabs.
pub fn visit_plain_bytes<'a>(
    body: &'a [u8],
    num_rows: usize,
    nulls: Option<BitSlice<'_>>,
    active_rows: Option<&[u32]>,
    tmp: &mut Vec<u64>,
    mut on_row: impl FnMut(Option<&'a [u8]>) -> Result<(), FormatError>,
) -> Result<(), FormatError> {
    let (min_l, bw, data_start) = parse_plain_bytes_header(body, num_rows)?;
    let data = &body[data_start..];
    if bw == 0 {
        let _ = num_rows
            .checked_mul(min_l)
            .filter(|&n| n <= data.len())
            .ok_or_else(|| FormatError::data_corruption("Truncated plain byte payload"))?;
        match active_rows {
            None => {
                for i in 0..num_rows {
                    if nulls.is_some_and(|n| !n.is_set(i)) {
                        on_row(None)?;
                    } else {
                        let start = i * min_l;
                        on_row(Some(&data[start..start + min_l]))?;
                    }
                }
            }
            Some(rows) => {
                for (out_idx, &r) in rows.iter().enumerate() {
                    if nulls.is_some_and(|n| !n.is_set(out_idx)) {
                        on_row(None)?;
                    } else {
                        let start = (r as usize) * min_l;
                        on_row(Some(&data[start..start + min_l]))?;
                    }
                }
            }
        }
    } else {
        unpack_u64_lanes(&body[5..data_start], num_rows, bw, tmp);
        let mut pos = 0usize;
        match active_rows {
            None => {
                for (i, &d) in tmp.iter().enumerate() {
                    let slen = min_l.checked_add(d as usize).ok_or_else(|| {
                        FormatError::data_corruption("Plain byte length overflow")
                    })?;
                    let end = pos
                        .checked_add(slen)
                        .filter(|&e| e <= data.len())
                        .ok_or_else(|| {
                            FormatError::data_corruption("Truncated plain byte payload")
                        })?;
                    if nulls.is_some_and(|n| !n.is_set(i)) {
                        on_row(None)?;
                    } else {
                        on_row(Some(&data[pos..end]))?;
                    }
                    pos = end;
                }
            }
            Some(rows) => {
                let out_rows = rows.len();
                let mut ai = 0usize;
                for (row_idx, &d) in tmp.iter().enumerate() {
                    let slen = min_l.checked_add(d as usize).ok_or_else(|| {
                        FormatError::data_corruption("Plain byte length overflow")
                    })?;
                    let end = pos
                        .checked_add(slen)
                        .filter(|&e| e <= data.len())
                        .ok_or_else(|| {
                            FormatError::data_corruption("Truncated plain byte payload")
                        })?;
                    if ai < out_rows && rows[ai] as usize == row_idx {
                        if nulls.is_some_and(|n| !n.is_set(ai)) {
                            on_row(None)?;
                        } else {
                            on_row(Some(&data[pos..end]))?;
                        }
                        ai += 1;
                    }
                    pos = end;
                }
            }
        }
    }
    Ok(())
}

/// Validated zero-copy borrowed view over an uncompressed `PageEncoding::DictBitPack` page
/// (`[NullHeader][bw: u8][packed_codes]`).
///
/// Every 64-lane tile spans `8 * bw` exact bytes so dead tiles skip in O(1).
#[derive(Clone, Copy, Debug)]
pub struct DictBitPackPage<'a> {
    nulls: NullHeaderRaw<'a>,
    bw: u8,
    packed: &'a [u8],
    num_rows: usize,
    dict_len: usize,
    payload_offset: usize,
}

impl<'a> DictBitPackPage<'a> {
    pub fn parse(raw: &'a [u8], num_rows: usize, dict_len: usize) -> Result<Self, FormatError> {
        let (nulls, body_start) = decode_null_header_raw(raw, num_rows)?;
        let (bw, packed) = dict_codes_body(&raw[body_start..], num_rows)?;
        let needed = (num_rows * usize::from(bw)).div_ceil(8);
        Ok(Self {
            nulls,
            bw,
            packed: &packed[..needed],
            num_rows,
            dict_len,
            payload_offset: body_start + 1,
        })
    }

    #[inline]
    pub fn nulls(&self) -> NullHeaderRaw<'a> {
        self.nulls
    }

    #[inline]
    pub fn bit_width(&self) -> u8 {
        self.bw
    }

    #[inline]
    pub fn num_rows(&self) -> usize {
        self.num_rows
    }

    #[inline]
    pub fn dict_len(&self) -> usize {
        self.dict_len
    }

    #[inline]
    pub fn payload_offset(&self) -> usize {
        self.payload_offset
    }

    /// Byte slice of 64-lane tile `tile_idx` (`offset = tile_idx * 8 * bw`), or empty when `bw ==
    /// 0`.
    #[inline]
    pub fn tile_packed_slice(&self, tile_idx: usize) -> &'a [u8] {
        let start_row = tile_idx.saturating_mul(64);
        if start_row >= self.num_rows || self.bw == 0 {
            return &[];
        }
        let count = (self.num_rows - start_row).min(64);
        let byte_start = tile_idx * 8 * usize::from(self.bw);
        let byte_len = (count * usize::from(self.bw)).div_ceil(8);
        &self.packed[byte_start..byte_start + byte_len]
    }

    /// Unpacks 64-lane tile `tile_idx` dictionary codes into `out` (`[u32; 64]`), validating
    /// every code against `dict_len`. Returns the number of lanes decoded.
    #[inline]
    pub fn unpack_tile_codes(
        &self,
        tile_idx: usize,
        out: &mut [u32; 64],
    ) -> Result<usize, FormatError> {
        let start_row = tile_idx.saturating_mul(64);
        if start_row >= self.num_rows {
            return Ok(0);
        }
        let count = (self.num_rows - start_row).min(64);
        if self.bw == 0 {
            if self.dict_len == 0 {
                exn::bail!(FormatError::data_corruption(
                    "DictBitPack code out of bounds"
                ));
            }
            out[..count].fill(0);
            return Ok(count);
        }
        let slice = self.tile_packed_slice(tile_idx);
        unpack_bits_with(slice, count, self.bw, |i, c| out[i] = c as u32);
        check_dict_codes(&out[..count], self.bw, self.dict_len)?;
        Ok(count)
    }

    /// Reads and bounds-checks a single dictionary code at `row_idx` in O(1).
    #[inline]
    pub fn get_code(&self, row_idx: usize) -> Result<u32, FormatError> {
        debug_assert!(row_idx < self.num_rows);
        let code = if self.bw == 0 {
            0
        } else {
            read_packed_bits(
                self.packed,
                row_idx * usize::from(self.bw),
                low_bits_mask(self.bw),
            ) as u32
        };
        if (code as usize) >= self.dict_len {
            exn::bail!(FormatError::data_corruption(
                "DictBitPack code out of bounds"
            ));
        }
        Ok(code)
    }
}

/// Validated random-access view over a byte/UTF-8 stripe dictionary sidecar
/// (`StreamKind::Dictionary`).
///
/// Supports plain, `DICT_ENTRIES_ZSTD`, and `DICT_ENTRIES_FSST` sidecars. For `DICT_ENTRIES_FSST`,
/// entries remain compressed in L2 cache and decode in O(1) by `dict_code` via
/// [`Self::decode_entry`].
#[derive(Clone, Debug)]
pub struct DictBytesView<'a> {
    body: Cow<'a, [u8]>,
    encoding: DictSidecarEncoding,
    is_utf8: bool,
    count: usize,
    spans: Vec<(u32, u32)>,
}

impl<'a> DictBytesView<'a> {
    pub fn parse(bytes: &'a [u8], is_utf8: bool) -> Result<Self, FormatError> {
        let (count, encoding, body) = decode_dict_header_kind(bytes)?;
        if encoding == DictSidecarEncoding::Fsst {
            return Ok(Self {
                body,
                encoding,
                is_utf8,
                count,
                spans: Vec::new(),
            });
        }
        let mut spans = Vec::with_capacity(count);
        let mut pos = 0usize;
        let slice = body.as_ref();
        for _ in 0..count {
            let end_len = pos
                .checked_add(4)
                .filter(|&e| e <= slice.len())
                .ok_or_else(|| FormatError::data_corruption("Truncated dict entry length"))?;
            let slen = u32::from_le_bytes(slice[pos..end_len].try_into().unwrap()) as usize;
            pos = end_len;
            let end = pos
                .checked_add(slen)
                .filter(|&e| e <= slice.len())
                .ok_or_else(|| FormatError::data_corruption("Truncated dict entry"))?;
            if is_utf8 && std::str::from_utf8(&slice[pos..end]).is_err() {
                exn::bail!(FormatError::data_corruption(
                    "Invalid UTF-8 in Goose dictionary sidecar"
                ));
            }
            let start_u32 = u32::try_from(pos)
                .map_err(|_| FormatError::overflow("Goose dictionary sidecar exceeds 4 GiB"))?;
            let end_u32 = u32::try_from(end)
                .map_err(|_| FormatError::overflow("Goose dictionary sidecar exceeds 4 GiB"))?;
            spans.push((start_u32, end_u32));
            pos = end;
        }
        if pos != slice.len() {
            exn::bail!(FormatError::data_corruption(
                "Trailing bytes in Goose dictionary sidecar"
            ));
        }
        Ok(Self {
            body,
            encoding,
            is_utf8,
            count,
            spans,
        })
    }

    #[inline]
    pub fn encoding(&self) -> DictSidecarEncoding {
        self.encoding
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.count
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.count == 0
    }

    /// Direct zero-copy slice for non-FSST dictionary entries (`None` if out of bounds or FSST).
    #[inline]
    pub fn get(&self, code: usize) -> Option<&[u8]> {
        let &(start, end) = self.spans.get(code)?;
        Some(&self.body[start as usize..end as usize])
    }

    /// O(1) single-entry random decode supporting both uncompressed/Zstd and `DICT_ENTRIES_FSST`
    /// dictionary sidecars.
    pub fn decode_entry<'b>(
        &'b self,
        code: usize,
        fsst: Option<&FsstTable>,
        scratch: &'b mut Vec<u8>,
    ) -> Result<Option<&'b [u8]>, FormatError> {
        if code >= self.count {
            return Ok(None);
        }
        if self.encoding != DictSidecarEncoding::Fsst {
            return Ok(self.get(code));
        }
        let tbl = fsst.ok_or_else(|| {
            FormatError::data_corruption("FSST dictionary sidecar requires FsstTable")
        })?;
        let offsets_bytes = (self.count + 1) * 4;
        let offsets = &self.body[..offsets_bytes];
        let payload = &self.body[offsets_bytes..];
        let start =
            u32::from_le_bytes(offsets[code * 4..(code + 1) * 4].try_into().unwrap()) as usize;
        let end = u32::from_le_bytes(offsets[(code + 1) * 4..(code + 2) * 4].try_into().unwrap())
            as usize;
        let (decoded_len, _) = tbl.decode_into_padded(&payload[start..end], scratch, 0)?;
        let out = &scratch[..decoded_len];
        if self.is_utf8 && std::str::from_utf8(out).is_err() {
            exn::bail!(FormatError::data_corruption(
                "Invalid UTF-8 in FSST Goose dictionary entry"
            ));
        }
        Ok(Some(out))
    }
}

/// Validated random-access view over an integer/decimal stripe dictionary sidecar.
#[derive(Clone, Debug)]
pub struct DictI64View {
    values: Vec<i64>,
}

impl DictI64View {
    pub fn parse(bytes: &[u8]) -> Result<Self, FormatError> {
        let (count, body) = decode_dict_header(bytes)?;
        let values = decode_dict_i64s(&body, count, "Invalid i64 Goose dictionary sidecar")?;
        Ok(Self { values })
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.values.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }

    #[inline]
    pub fn values(&self) -> &[i64] {
        &self.values
    }

    #[inline]
    pub fn get(&self, code: usize) -> Option<i64> {
        self.values.get(code).copied()
    }
}
