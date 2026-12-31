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

use std::sync::Arc;
use std::sync::OnceLock;

use exn::Result;
use goose_format::paged::DICT_ENTRIES_ZSTD;
use goose_format::paged::MAX_DICT_CARD;
use goose_format::paged::MAX_ZSTD_DICT_ENTRY_BYTES;
use goose_format::paged::MAX_ZSTD_WINDOW_LOG;
use goose_format::paged::low_bits_mask;
use goose_format::paged::read_packed_bits;
use goose_format::paged::unpack_bits_with;
use goose_format::paged::unpack_u64_lanes;
use goose_format::paged::unpack_u64_selected;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::VariantRef;
use goose_vector::AlignedBuffer;
use goose_vector::BinaryView;
use goose_vector::BinaryViewBuilder;
use goose_vector::Bitmap;
use goose_vector::ConstantVector;
use goose_vector::DictionaryVector;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::SelectivityVector;
use goose_vector::StringBuffer;
use goose_vector::StringView;
use goose_vector::StringViewBuilder;
use goose_vector::VariantVectorBuilder;
use goose_vector::Vector;

use crate::IoError;
use crate::goose_db::codec::bitpack::decode_null_header;
use crate::goose_db::codec::decode::PageDecodeScratch;
use crate::goose_db::codec::int_like::IntLikeKind;

fn read_dict_entries(
    body: &[u8],
    count: usize,
    label: &str,
    mut on_entry: impl FnMut(&[u8]) -> Result<(), IoError>,
) -> Result<(), IoError> {
    let mut pos = 0usize;
    for _ in 0..count {
        let end_len = pos
            .checked_add(4)
            .filter(|&e| e <= body.len())
            .ok_or_else(|| {
                IoError::data_corruption(format!("Truncated {label} dict entry length"))
            })?;
        let slen = u32::from_le_bytes(body[pos..end_len].try_into().unwrap()) as usize;
        pos = end_len;
        let end = pos
            .checked_add(slen)
            .filter(|&e| e <= body.len())
            .ok_or_else(|| IoError::data_corruption(format!("Truncated {label} dict entry")))?;
        on_entry(&body[pos..end])?;
        pos = end;
    }
    if pos != body.len() {
        exn::bail!(IoError::data_corruption(format!(
            "Trailing bytes in {label} dict"
        )));
    }
    Ok(())
}

pub fn decode_dict_vector(
    bytes: &[u8],
    data_type: &DataType,
    narrow_decimal_i64: bool,
) -> Result<Vector, IoError> {
    let Some((header, body)) = bytes.split_first_chunk::<4>() else {
        exn::bail!(IoError::data_corruption("Truncated Goose dictionary"));
    };
    let header = u32::from_le_bytes(*header);
    let count = (header & !DICT_ENTRIES_ZSTD) as usize;
    if count > MAX_DICT_CARD {
        exn::bail!(IoError::data_corruption(
            "Goose dictionary exceeds max cardinality"
        ));
    }
    let inflated;
    let body = if header & DICT_ENTRIES_ZSTD == 0 {
        body
    } else {
        inflated = inflate_dict_entries(body)?;
        inflated.as_slice()
    };
    match data_type {
        DataType::Utf8 => {
            let mut b = StringViewBuilder::with_capacity(count);
            read_dict_entries(body, count, "Utf8", |entry| {
                let s = std::str::from_utf8(entry)
                    .map_err(|_| IoError::data_corruption("Invalid UTF-8 in Goose dict"))?;
                b.try_append_str(s).map_err(IoError::from_vector)?;
                Ok(())
            })?;
            Ok(Vector::Flat(b.finish()))
        }
        DataType::Binary => {
            let mut b = BinaryViewBuilder::with_capacity(count);
            read_dict_entries(body, count, "Binary", |entry| {
                b.try_append(entry).map_err(IoError::from_vector)?;
                Ok(())
            })?;
            Ok(Vector::Flat(b.finish()))
        }
        dt => {
            let (kind, err_msg) = match dt {
                DataType::Decimal(p, s) if narrow_decimal_i64 => (
                    IntLikeKind::NarrowDecimal(*p, *s),
                    "Invalid Decimal dict length",
                ),
                _ => (
                    IntLikeKind::from_data_type(dt).ok_or_else(|| {
                        IoError::data_corruption("Unsupported data type for Goose dict")
                    })?,
                    "Invalid integer dict length",
                ),
            };
            if body.len() != count * 8 {
                exn::bail!(IoError::data_corruption(err_msg));
            }
            let vals: Vec<i64> = body
                .as_chunks::<8>()
                .0
                .iter()
                .map(|&c| i64::from_le_bytes(c))
                .collect();
            Ok(kind.vector_from_i64(&vals, None))
        }
    }
}

/// Decompresses the entries of a dictionary sidecar stored as `[raw_len: u32][Zstd frame]`. The
/// declared length is capped at `MAX_ZSTD_DICT_ENTRY_BYTES` and bounds the output buffer, so a
/// corrupt frame cannot expand past it, and the frame must decode to exactly that length.
fn inflate_dict_entries(src: &[u8]) -> Result<Vec<u8>, IoError> {
    let Some((raw_len, frame)) = src.split_first_chunk::<4>() else {
        exn::bail!(IoError::data_corruption(
            "Truncated Goose compressed dictionary"
        ));
    };
    let raw_len = u32::from_le_bytes(*raw_len) as usize;
    if raw_len > MAX_ZSTD_DICT_ENTRY_BYTES {
        exn::bail!(IoError::data_corruption(
            "Goose compressed dictionary exceeds the size limit"
        ));
    }
    let mut dec = zstd::bulk::Decompressor::new()
        .map_err(|e| IoError::internal(format!("Failed to init Zstd decompressor: {e}")))?;
    let _ = dec.set_parameter(zstd::zstd_safe::DParameter::WindowLogMax(
        MAX_ZSTD_WINDOW_LOG,
    ));
    let mut out = Vec::with_capacity(raw_len);
    let n = dec.decompress_to_buffer(frame, &mut out).map_err(|e| {
        IoError::data_corruption(format!("Invalid Goose compressed dictionary: {e}"))
    })?;
    if n != raw_len {
        exn::bail!(IoError::data_corruption(
            "Goose compressed dictionary decoded length mismatch"
        ));
    }
    Ok(out)
}

// =============================================================================
// Direct vectorized page decoding into `goose_vector::Vector`
// =============================================================================

/// Validates a `DictBitPack` page body (`[bw: u8][codes packed LSB-first]`) holding `num_rows`
/// codes and returns `(bw, packed codes)`.
fn dict_codes_body(body: &[u8], num_rows: usize) -> Result<(u8, &[u8]), IoError> {
    let Some((&bw, packed)) = body.split_first() else {
        exn::bail!(IoError::data_corruption("Empty DictBitPack page"));
    };
    if bw > 32 {
        exn::bail!(IoError::data_corruption("Invalid DictBitPack bit width"));
    }
    let needed = num_rows
        .checked_mul(usize::from(bw))
        .ok_or_else(|| IoError::data_corruption("DictBitPack bit count overflow"))?
        .div_ceil(8);
    if needed > packed.len() {
        exn::bail!(IoError::data_corruption("Truncated DictBitPack codes"));
    }
    Ok((bw, packed))
}

/// Fails when a decoded code does not index the dictionary. Codes narrower than the dictionary
/// cannot overflow it, so only wide codes are scanned.
fn check_dict_codes(codes: &[u32], bw: u8, dict_len: usize) -> Result<(), IoError> {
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
        exn::bail!(IoError::data_corruption("DictBitPack code out of bounds"));
    }
    Ok(())
}

/// Selects the rows of a `DictBitPack` page (`body` holding `num_rows` codes) whose code `mask`
/// selects, restricted to the non-null rows that `initial_active` selects. Codes at or above
/// `dict_len` are rejected as corruption; codes that `mask` does not cover are not selected.
///
/// A sparse `initial_active` (under a quarter of the rows) unpacks and checks only its rows.
/// Otherwise the selection is built one 64-row word at a time and masked with the active and
/// validity words. Codes of at most six bits index a 64-bit match mask and are checked against
/// the dictionary once per page through the union of the codes seen; wider codes look up `mask`
/// directly, and are checked through their maximum unless `bw` bits cannot exceed `dict_len`.
pub fn select_dict_codes(
    body: &[u8],
    num_rows: usize,
    dict_len: usize,
    mask: &[bool],
    nulls: Option<&Bitmap>,
    initial_active: Option<&SelectivityVector>,
    tmp: &mut Vec<u64>,
) -> Result<SelectivityVector, IoError> {
    let (bw, packed) = dict_codes_body(body, num_rows)?;
    let out_of_bounds = || IoError::data_corruption("DictBitPack code out of bounds");
    let hit = |c: u64| mask.get(c as usize).is_some_and(|&m| m);
    if let Some(active) = initial_active.filter(|s| s.active_count().saturating_mul(4) < num_rows) {
        let rows = active.to_indices();
        unpack_u64_selected(packed, &rows, bw, tmp);
        let mut bits = MutableBitmap::new_all_unset(num_rows);
        for (&r, &code) in rows.iter().zip(tmp.iter()) {
            if code >= dict_len as u64 {
                exn::bail!(out_of_bounds());
            }
            let row = r as usize;
            if hit(code) && nulls.is_none_or(|n| n.is_set(row)) {
                bits.set(row);
            }
        }
        return Ok(SelectivityVector::from_bitmap(bits.freeze()));
    }

    let active_bits = initial_active.and_then(SelectivityVector::bitmap);
    let gate = |w: usize| {
        active_bits.map_or(u64::MAX, |b| b.get_word(w)) & nulls.map_or(u64::MAX, |n| n.get_word(w))
    };
    match bw {
        0 => {
            if dict_len == 0 {
                exn::bail!(out_of_bounds());
            }
            Ok(if !hit(0) {
                SelectivityVector::empty(num_rows)
            } else if active_bits.is_none() && nulls.is_none() {
                SelectivityVector::all(num_rows)
            } else {
                collect_selection_words(num_rows, |w, _| gate(w))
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

/// Builds a `num_rows`-row selection from `word(w, count)`, the selected bits of the `count`
/// (`1..=64`) rows starting at row `64 * w`.
fn collect_selection_words(
    num_rows: usize,
    mut word: impl FnMut(usize, usize) -> u64,
) -> SelectivityVector {
    let mut bits = MutableBitmap::with_capacity(num_rows);
    for w in 0..num_rows.div_ceil(64) {
        let count = (num_rows - w * 64).min(64);
        bits.append_bits(word(w, count), count);
    }
    SelectivityVector::from_bitmap(bits.freeze())
}

/// Selects the rows of `bw`-bit (`7..=32`) codes that `mask` selects, masked with `gate(w)` for
/// each 64-row word `w`, building each word without branching on the codes. Also returns the
/// largest code.
///
/// Sixty-four codes fill exactly `8 * bw` bytes, so each word of rows unpacks from its own
/// byte-aligned slice into a fixed buffer before the mask lookups.
fn select_wide_codes(
    packed: &[u8],
    num_rows: usize,
    bw: u8,
    mask: &[bool],
    gate: impl Fn(usize) -> u64,
) -> (SelectivityVector, u64) {
    let word_bytes = 8 * usize::from(bw);
    let mut codes = [0u64; 64];
    let mut max_code = 0u64;
    let sel = collect_selection_words(num_rows, |w, count| {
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

/// Selects the rows of `BW`-bit (`1..=6`) codes whose bit is set in `match_mask`, masked with
/// `gate(w)` for each 64-row word `w`. Also returns the union of `1 << code` over every row.
///
/// Eight `BW`-bit codes fill exactly `BW` bytes, so every group of eight rows starts on a byte
/// and is decoded from one little-endian load with constant shifts. The final partial word reads
/// row by row.
fn select_narrow_codes<const BW: usize>(
    packed: &[u8],
    num_rows: usize,
    match_mask: u64,
    gate: impl Fn(usize) -> u64,
) -> (SelectivityVector, u64) {
    let code_mask = (1u64 << BW) - 1;
    let mut seen = 0u64;
    let sel = collect_selection_words(num_rows, |w, count| {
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

/// Unpacks every code of a `DictBitPack` page straight into the output index buffer. Byte-aligned
/// widths copy lanes directly; other widths read one 64-bit window per code.
pub fn decode_dict_codes(
    body: &[u8],
    num_rows: usize,
    dict_len: usize,
) -> Result<AlignedBuffer<u32>, IoError> {
    let (bw, packed) = dict_codes_body(body, num_rows)?;
    let mut buf = MutableBuffer::<u32>::with_capacity(num_rows);
    buf.resize(num_rows, 0);
    let out = buf.as_mut_slice();
    match bw {
        0 => {}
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
            let bw = usize::from(bw);
            for (row, dst) in out.iter_mut().enumerate() {
                *dst = read_packed_bits(packed, row * bw, mask) as u32;
            }
        }
    }
    check_dict_codes(out, bw, dict_len)?;
    Ok(buf.freeze())
}

/// Unpacks only the codes at `active_rows` of a `DictBitPack` page into the output index buffer.
pub fn decode_dict_codes_selected(
    body: &[u8],
    num_rows: usize,
    dict_len: usize,
    active_rows: &[u32],
) -> Result<AlignedBuffer<u32>, IoError> {
    let (bw, packed) = dict_codes_body(body, num_rows)?;
    let mut buf = MutableBuffer::<u32>::with_capacity(active_rows.len());
    buf.resize(active_rows.len(), 0);
    let out = buf.as_mut_slice();
    match bw {
        0 => {}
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
            let bw = usize::from(bw);
            for (dst, &r) in out.iter_mut().zip(active_rows) {
                *dst = read_packed_bits(packed, r as usize * bw, mask) as u32;
            }
        }
    }
    check_dict_codes(out, bw, dict_len)?;
    Ok(buf.freeze())
}

/// Parses a plain variable-width byte page header `(min_l, bw, data_start)` and validates length.
#[inline]
fn parse_plain_bytes_header(body: &[u8], num_rows: usize) -> Result<(usize, u8, usize), IoError> {
    if body.len() < 5 {
        exn::bail!(IoError::data_corruption(
            "Truncated plain string page header"
        ));
    }
    let min_l = u32::from_le_bytes(body[0..4].try_into().unwrap()) as usize;
    let bw = body[4];
    if bw > 64 {
        exn::bail!(IoError::data_corruption(
            "Invalid plain string length bit width"
        ));
    }
    let packed_bytes = if bw == 0 {
        0
    } else {
        num_rows
            .checked_mul(usize::from(bw))
            .ok_or_else(|| IoError::data_corruption("Plain string bit count overflow"))?
            .div_ceil(8)
    };
    let data_start = 5usize
        .checked_add(packed_bytes)
        .filter(|&e| e <= body.len())
        .ok_or_else(|| IoError::data_corruption("Truncated plain string lengths"))?;
    Ok((min_l, bw, data_start))
}

/// Validates UTF-8 (once on the whole buffer via SWAR `is_ascii()` / `from_utf8` when non-null)
/// and builds `V` (`StringView` or `BinaryView`) directly pointing at `slab_base + pos` without
/// per-row or secondary buffer copies. Returns `(views, data_start, used_out_of_line_slab)`.
type DecodedPlainBytes<V> = (AlignedBuffer<V>, usize, bool, bool);
type DecodedSelectedBytes<V> = (AlignedBuffer<V>, Arc<Vec<StringBuffer>>, bool);

fn build_plain_byte_views<V: Copy + Default + From<StringView> + Send + Sync + 'static>(
    body: &[u8],
    slab_base: usize,
    num_rows: usize,
    nulls: Option<&Bitmap>,
    is_utf8: bool,
    tmp: &mut Vec<u64>,
) -> Result<DecodedPlainBytes<V>, IoError> {
    let (min_l, bw, data_start) = parse_plain_bytes_header(body, num_rows)?;
    let data = &body[data_start..];
    // UTF-8 validation mode:
    //   0 = already guaranteed valid (Binary or whole-page ASCII)
    //   1 = whole `data` validated as UTF-8 once; only check char boundary at each slice end
    //   2 = per-row UTF-8 check (only when nulls exist and page contains non-ASCII)
    let utf8_mode: u8 = if !is_utf8 || data.is_ascii() {
        0
    } else if nulls.is_none() {
        std::str::from_utf8(data)
            .map_err(|_| IoError::data_corruption("Invalid UTF-8 in Goose page"))?;
        1
    } else {
        2
    };

    #[inline(always)]
    fn push_view<V: Copy + Default + From<StringView> + Send + Sync + 'static>(
        views: &mut MutableBuffer<V>,
        used_slab: &mut bool,
        data: &[u8],
        (pos, end): (usize, usize),
        slab_base: usize,
    ) -> Result<(), IoError> {
        let slice = &data[pos..end];
        if slice.len() <= StringView::INLINE_MAX {
            views.push(V::from(StringView::new_inline(slice)));
        } else {
            *used_slab = true;
            let off = u32::try_from(slab_base + pos)
                .map_err(|_| IoError::overflow("Plain string buffer offset exceeds u32"))?;
            views.push(V::from(
                StringView::try_new_out_of_line(slice, 0, off).map_err(IoError::from_vector)?,
            ));
        }
        Ok(())
    }

    #[inline(always)]
    fn push_checked_view<V: Copy + Default + From<StringView> + Send + Sync + 'static>(
        views: &mut MutableBuffer<V>,
        used_slab: &mut bool,
        data: &[u8],
        (pos, end): (usize, usize),
        slab_base: usize,
        is_null: bool,
        utf8_mode: u8,
    ) -> Result<(), IoError> {
        if is_null {
            views.push(V::default());
            return Ok(());
        }
        if utf8_mode == 1 {
            if end < data.len() && (data[end] & 0xC0) == 0x80 {
                exn::bail!(IoError::data_corruption("Invalid UTF-8 in Goose page"));
            }
        } else if utf8_mode == 2 && std::str::from_utf8(&data[pos..end]).is_err() {
            exn::bail!(IoError::data_corruption("Invalid UTF-8 in Goose page"));
        }
        push_view(views, used_slab, data, (pos, end), slab_base)
    }

    let mut views = MutableBuffer::<V>::with_capacity(num_rows);
    let mut used_slab = false;
    let mut pos = 0usize;

    if bw == 0 {
        let _ = num_rows
            .checked_mul(min_l)
            .filter(|&n| n <= data.len())
            .ok_or_else(|| IoError::data_corruption("Truncated plain string payload"))?;
        if nulls.is_none() && utf8_mode == 0 {
            for _ in 0..num_rows {
                let end = pos + min_l;
                push_view(&mut views, &mut used_slab, data, (pos, end), slab_base)?;
                pos = end;
            }
        } else {
            for i in 0..num_rows {
                let end = pos + min_l;
                let is_null = nulls.is_some_and(|n| !n.is_set(i));
                push_checked_view(
                    &mut views,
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
                    .ok_or_else(|| IoError::data_corruption("Plain string length overflow"))?;
                let end = pos
                    .checked_add(slen)
                    .filter(|&e| e <= data.len())
                    .ok_or_else(|| IoError::data_corruption("Truncated plain string payload"))?;
                push_view(&mut views, &mut used_slab, data, (pos, end), slab_base)?;
                pos = end;
            }
        } else {
            for (i, &d) in tmp.iter().enumerate() {
                let slen = min_l
                    .checked_add(d as usize)
                    .ok_or_else(|| IoError::data_corruption("Plain string length overflow"))?;
                let end = pos
                    .checked_add(slen)
                    .filter(|&e| e <= data.len())
                    .ok_or_else(|| IoError::data_corruption("Truncated plain string payload"))?;
                let is_null = nulls.is_some_and(|n| !n.is_set(i));
                push_checked_view(
                    &mut views,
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
    Ok((
        views.freeze(),
        data_start,
        used_slab,
        is_utf8 && utf8_mode == 0,
    ))
}

pub(crate) fn decode_plain_bytes_to_vector(
    body: &[u8],
    num_rows: usize,
    nulls: Option<Bitmap>,
    is_utf8: bool,
    tmp: &mut Vec<u64>,
) -> Result<Vector, IoError> {
    let buffers_for = |used_slab: bool, data_start: usize| {
        if used_slab {
            Arc::new(vec![StringBuffer::Owned(Arc::new(
                body[data_start..].to_vec(),
            ))])
        } else {
            Arc::new(Vec::new())
        }
    };
    if is_utf8 {
        let (views, data_start, used_slab, is_ascii) =
            build_plain_byte_views::<StringView>(body, 0, num_rows, nulls.as_ref(), true, tmp)?;
        Ok(Vector::Flat(FlatVector::Utf8 {
            views,
            buffers: buffers_for(used_slab, data_start),
            nulls,
            is_ascii,
        }))
    } else {
        let (views, data_start, used_slab, _) =
            build_plain_byte_views::<BinaryView>(body, 0, num_rows, nulls.as_ref(), false, tmp)?;
        Ok(Vector::Flat(FlatVector::Binary {
            views,
            buffers: buffers_for(used_slab, data_start),
            nulls,
        }))
    }
}

/// Zero-copy decoder for an owned decompressed `PageEncoding::Plain` Utf8/Binary/Variant page:
/// transfers ownership of `raw` directly into `StringBuffer::Owned` for Utf8/Binary with zero
/// payload copying, and validates Variant rows via `VariantRef::from_bytes`.
pub fn decode_plain_bytes_owned(
    raw: Vec<u8>,
    num_rows: usize,
    data_type: &DataType,
    scratch: &mut PageDecodeScratch,
) -> Result<Vector, IoError> {
    let is_utf8 = match data_type {
        DataType::Utf8 => true,
        DataType::Binary => false,
        DataType::Variant => {
            let (nulls, body_start, all_null) = decode_null_header(&raw, num_rows)?;
            if all_null {
                return Ok(Vector::Constant(ConstantVector::new(
                    ScalarValue::Null(DataType::Variant),
                    num_rows,
                )));
            }
            return decode_plain_variant_to_vector(
                &raw[body_start..],
                num_rows,
                nulls,
                &mut scratch.tmp_u64,
            );
        }
        _ => exn::bail!(IoError::data_corruption(
            "Plain owned byte decoder called on non-bytes column"
        )),
    };
    let (nulls, body_start, all_null) = decode_null_header(&raw, num_rows)?;
    if all_null {
        return Ok(Vector::Constant(ConstantVector::new(
            ScalarValue::Null(data_type.clone()),
            num_rows,
        )));
    }
    let body = &raw[body_start..];
    let (_, _, data_start) = parse_plain_bytes_header(body, num_rows)?;
    let slab_base = body_start + data_start;
    if is_utf8 {
        let (views, _, used_slab, is_ascii) = build_plain_byte_views::<StringView>(
            body,
            slab_base,
            num_rows,
            nulls.as_ref(),
            true,
            &mut scratch.tmp_u64,
        )?;
        let buffers = if used_slab {
            Arc::new(vec![StringBuffer::Owned(Arc::new(raw))])
        } else {
            Arc::new(Vec::new())
        };
        Ok(Vector::Flat(FlatVector::Utf8 {
            views,
            buffers,
            nulls,
            is_ascii,
        }))
    } else {
        let (views, _, used_slab, _) = build_plain_byte_views::<BinaryView>(
            body,
            slab_base,
            num_rows,
            nulls.as_ref(),
            false,
            &mut scratch.tmp_u64,
        )?;
        let buffers = if used_slab {
            Arc::new(vec![StringBuffer::Owned(Arc::new(raw))])
        } else {
            Arc::new(Vec::new())
        };
        Ok(Vector::Flat(FlatVector::Binary {
            views,
            buffers,
            nulls,
        }))
    }
}

fn build_plain_byte_views_selected<V: Copy + Default + From<StringView> + Send + Sync + 'static>(
    body: &[u8],
    num_rows: usize,
    nulls: Option<&Bitmap>,
    active_rows: &[u32],
    is_utf8: bool,
    tmp: &mut Vec<u64>,
) -> Result<DecodedSelectedBytes<V>, IoError> {
    let (min_l, bw, data_start) = parse_plain_bytes_header(body, num_rows)?;
    let data = &body[data_start..];
    let whole_ascii = !is_utf8 || data.is_ascii();
    let out_rows = active_rows.len();
    let mut views = MutableBuffer::<V>::with_capacity(out_rows);
    let mut slab: Vec<u8> = Vec::new();

    macro_rules! push_slice {
        ($out_idx:expr, $slice:expr) => {{
            if nulls.is_some_and(|n| !n.is_set($out_idx)) {
                views.push(V::default());
            } else {
                let s: &[u8] = $slice;
                if !whole_ascii && std::str::from_utf8(s).is_err() {
                    exn::bail!(IoError::data_corruption("Invalid UTF-8 in Goose page"));
                }
                if s.len() <= StringView::INLINE_MAX {
                    views.push(V::from(StringView::new_inline(s)));
                } else {
                    let off = u32::try_from(slab.len()).map_err(|_| {
                        IoError::overflow("Selective string buffer offset exceeds u32")
                    })?;
                    slab.extend_from_slice(s);
                    views.push(V::from(
                        StringView::try_new_out_of_line(s, 0, off).map_err(IoError::from_vector)?,
                    ));
                }
            }
        }};
    }

    if bw == 0 {
        let _ = num_rows
            .checked_mul(min_l)
            .filter(|&n| n <= data.len())
            .ok_or_else(|| IoError::data_corruption("Truncated plain string payload"))?;
        if min_l > StringView::INLINE_MAX {
            slab.reserve(out_rows.saturating_mul(min_l));
        }
        for (out_idx, &r) in active_rows.iter().enumerate() {
            let pos = (r as usize) * min_l;
            push_slice!(out_idx, &data[pos..pos + min_l]);
        }
    } else {
        unpack_u64_lanes(&body[5..data_start], num_rows, bw, tmp);
        let mut pos = 0usize;
        let mut ai = 0usize;
        for (row_idx, &d) in tmp.iter().enumerate() {
            let slen = min_l
                .checked_add(d as usize)
                .ok_or_else(|| IoError::data_corruption("Plain string length overflow"))?;
            let end = pos
                .checked_add(slen)
                .filter(|&e| e <= data.len())
                .ok_or_else(|| IoError::data_corruption("Truncated plain string payload"))?;
            if ai < out_rows && active_rows[ai] as usize == row_idx {
                push_slice!(ai, &data[pos..end]);
                ai += 1;
            }
            pos = end;
        }
    }

    let buffers = if slab.is_empty() {
        Arc::new(Vec::new())
    } else {
        Arc::new(vec![StringBuffer::Owned(Arc::new(slab))])
    };
    Ok((views.freeze(), buffers, is_utf8 && whole_ascii))
}

pub(crate) fn decode_plain_variant_to_vector(
    body: &[u8],
    num_rows: usize,
    nulls: Option<Bitmap>,
    tmp: &mut Vec<u64>,
) -> Result<Vector, IoError> {
    let (min_l, bw, data_start) = parse_plain_bytes_header(body, num_rows)?;
    let data = &body[data_start..];
    let mut builder = VariantVectorBuilder::with_capacity_and_bytes(num_rows, data.len());
    if bw == 0 {
        let _ = num_rows
            .checked_mul(min_l)
            .filter(|&n| n <= data.len())
            .ok_or_else(|| IoError::data_corruption("Truncated plain Variant payload"))?;
        for i in 0..num_rows {
            if nulls.as_ref().is_some_and(|n| !n.is_set(i)) {
                builder.append_null();
            } else {
                let start = i * min_l;
                let v = VariantRef::from_bytes(&data[start..start + min_l]).map_err(|_| {
                    IoError::data_corruption("Invalid Variant payload in Goose page")
                })?;
                builder
                    .try_append_variant(v)
                    .map_err(IoError::from_vector)?;
            }
        }
    } else {
        unpack_u64_lanes(&body[5..data_start], num_rows, bw, tmp);
        let mut pos = 0usize;
        for (i, &d) in tmp.iter().enumerate() {
            let slen = min_l
                .checked_add(d as usize)
                .ok_or_else(|| IoError::data_corruption("Plain Variant length overflow"))?;
            let end = pos
                .checked_add(slen)
                .filter(|&e| e <= data.len())
                .ok_or_else(|| IoError::data_corruption("Truncated plain Variant payload"))?;
            if nulls.as_ref().is_some_and(|n| !n.is_set(i)) {
                builder.append_null();
            } else {
                let v = VariantRef::from_bytes(&data[pos..end]).map_err(|_| {
                    IoError::data_corruption("Invalid Variant payload in Goose page")
                })?;
                builder
                    .try_append_variant(v)
                    .map_err(IoError::from_vector)?;
            }
            pos = end;
        }
    }
    Ok(Vector::Flat(builder.finish()))
}

pub(crate) fn decode_plain_variant_selected_to_vector(
    body: &[u8],
    num_rows: usize,
    nulls: Option<Bitmap>,
    active_rows: &[u32],
    tmp: &mut Vec<u64>,
) -> Result<Vector, IoError> {
    let (min_l, bw, data_start) = parse_plain_bytes_header(body, num_rows)?;
    let data = &body[data_start..];
    let out_rows = active_rows.len();
    let mut builder = VariantVectorBuilder::with_capacity_and_bytes(out_rows, 0);
    if bw == 0 {
        let _ = num_rows
            .checked_mul(min_l)
            .filter(|&n| n <= data.len())
            .ok_or_else(|| IoError::data_corruption("Truncated plain Variant payload"))?;
        for (out_idx, &r) in active_rows.iter().enumerate() {
            if nulls.as_ref().is_some_and(|n| !n.is_set(out_idx)) {
                builder.append_null();
            } else {
                let start = (r as usize) * min_l;
                let v = VariantRef::from_bytes(&data[start..start + min_l]).map_err(|_| {
                    IoError::data_corruption("Invalid Variant payload in Goose page")
                })?;
                builder
                    .try_append_variant(v)
                    .map_err(IoError::from_vector)?;
            }
        }
    } else {
        unpack_u64_lanes(&body[5..data_start], num_rows, bw, tmp);
        let mut pos = 0usize;
        let mut ai = 0usize;
        for (row_idx, &d) in tmp.iter().enumerate() {
            let slen = min_l
                .checked_add(d as usize)
                .ok_or_else(|| IoError::data_corruption("Plain Variant length overflow"))?;
            let end = pos
                .checked_add(slen)
                .filter(|&e| e <= data.len())
                .ok_or_else(|| IoError::data_corruption("Truncated plain Variant payload"))?;
            if ai < out_rows && active_rows[ai] as usize == row_idx {
                if nulls.as_ref().is_some_and(|n| !n.is_set(ai)) {
                    builder.append_null();
                } else {
                    let v = VariantRef::from_bytes(&data[pos..end]).map_err(|_| {
                        IoError::data_corruption("Invalid Variant payload in Goose page")
                    })?;
                    builder
                        .try_append_variant(v)
                        .map_err(IoError::from_vector)?;
                }
                ai += 1;
            }
            pos = end;
        }
    }
    Ok(Vector::Flat(builder.finish()))
}

/// Selective decoder for `PageEncoding::Plain` Utf8/Binary pages: skips UTF-8 validation and
/// materialization of inactive rows, packing only surviving out-of-line bytes into a compact slab.
pub(crate) fn decode_plain_bytes_selected_to_vector(
    body: &[u8],
    num_rows: usize,
    nulls: Option<Bitmap>,
    active_rows: &[u32],
    is_utf8: bool,
    tmp: &mut Vec<u64>,
) -> Result<Vector, IoError> {
    if is_utf8 {
        let (views, buffers, is_ascii) = build_plain_byte_views_selected::<StringView>(
            body,
            num_rows,
            nulls.as_ref(),
            active_rows,
            true,
            tmp,
        )?;
        Ok(Vector::Flat(FlatVector::Utf8 {
            views,
            buffers,
            nulls,
            is_ascii,
        }))
    } else {
        let (views, buffers, _) = build_plain_byte_views_selected::<BinaryView>(
            body,
            num_rows,
            nulls.as_ref(),
            active_rows,
            false,
            tmp,
        )?;
        Ok(Vector::Flat(FlatVector::Binary {
            views,
            buffers,
            nulls,
        }))
    }
}

/// Decoded stripe-level dictionary paired with a single shared `Arc<FlatVector>` for
/// dictionary-encoded `Utf8` pages and its precomputed allocation size.
///
/// Sharing one `Arc<FlatVector>` across every page of a stripe avoids per-page `Arc::new` +
/// `FlatVector::clone` allocations and keeps downstream `Arc::ptr_eq(&dict.values, ...)`
/// dictionary fast paths hot across pages.
#[derive(Clone, Debug)]
pub struct SharedDict {
    vector: Vector,
    utf8_values: Option<Arc<FlatVector>>,
    alloc_bytes: usize,
    byte_len_values: OnceLock<Option<Arc<FlatVector>>>,
    char_len_values: OnceLock<Option<Arc<FlatVector>>>,
}

impl SharedDict {
    pub fn from_vector(vector: Vector) -> Self {
        let (utf8_values, alloc_bytes) = match &vector {
            // Preserve DictionaryVector for Utf8 (avoids StringView/slab copies and enables
            // dictionary-pair grouping in HashAggExec). Materialize Decimal128 to flat so
            // fused_decimal and vectorized decimal arithmetic kernels stay on their dense fast
            // path.
            Vector::Flat(flat @ FlatVector::Utf8 { .. }) => {
                let mut bytes = 0usize;
                vector.visit_allocations(&mut |_, size| bytes = bytes.saturating_add(size));
                (Some(Arc::new(flat.clone())), bytes)
            }
            _ => (None, 0),
        };
        Self {
            vector,
            utf8_values,
            alloc_bytes,
            byte_len_values: OnceLock::new(),
            char_len_values: OnceLock::new(),
        }
    }

    #[inline]
    pub fn vector(&self) -> &Vector {
        &self.vector
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.vector.len()
    }

    #[inline]
    #[cfg_attr(
        not(feature = "test-utils"),
        expect(
            dead_code,
            reason = "Paired with len() for upcoming ColumnProjection dictionary evaluation"
        )
    )]
    pub fn is_empty(&self) -> bool {
        self.vector.is_empty()
    }

    #[inline]
    pub fn data_type(&self) -> DataType {
        self.vector.data_type()
    }

    #[inline]
    #[cfg_attr(
        not(feature = "test-utils"),
        expect(
            dead_code,
            reason = "Used by goose-io tests and upcoming ColumnProjection dictionary evaluation"
        )
    )]
    pub fn utf8_values(&self) -> Option<&Arc<FlatVector>> {
        self.utf8_values.as_ref()
    }

    /// Returns cached `O(|D|)` `ByteLen` (`char_length = false`) or `CharLen`
    /// (`char_length = true`) values computed once per stripe dictionary.
    pub fn length_values(&self, char_length: bool) -> Result<Option<Arc<FlatVector>>, IoError> {
        let slot = if char_length {
            &self.char_len_values
        } else {
            &self.byte_len_values
        };
        if let Some(cached) = slot.get() {
            return Ok(cached.clone());
        }
        let computed = self.compute_length_values(char_length)?;
        let _ = slot.set(computed.clone());
        Ok(computed)
    }

    /// Evaluates `ByteLen` (`char_length = false`) or `CharLen` (`char_length = true`) once over
    /// all `Utf8`/`Binary` entries of this stripe dictionary, returning a shared `Int32`
    /// `FlatVector` ready for `Vector::Dictionary` or flat `Int32` gather emission without
    /// touching row payloads.
    pub fn compute_length_values(
        &self,
        char_length: bool,
    ) -> Result<Option<Arc<FlatVector>>, IoError> {
        let to_i32 = |n: usize| -> Result<i32, IoError> {
            i32::try_from(n).map_err(|_| IoError::overflow("String length exceeds INT").into())
        };
        match &self.vector {
            Vector::Flat(FlatVector::Utf8 {
                views,
                buffers,
                is_ascii,
                ..
            }) => {
                let mut out = MutableBuffer::<i32>::with_capacity(views.len());
                if !char_length || *is_ascii {
                    for v in views.as_slice() {
                        out.push(to_i32(v.len as usize)?);
                    }
                } else {
                    for v in views.as_slice() {
                        let s = v.as_str(buffers);
                        let count = if s.is_ascii() {
                            s.len()
                        } else {
                            s.chars().count()
                        };
                        out.push(to_i32(count)?);
                    }
                }
                Ok(Some(Arc::new(FlatVector::Int32 {
                    values: out.freeze(),
                    nulls: None,
                })))
            }
            Vector::Flat(FlatVector::Binary { views, .. }) => {
                let mut out = MutableBuffer::<i32>::with_capacity(views.len());
                for v in views.as_slice() {
                    out.push(to_i32(v.0.len as usize)?);
                }
                Ok(Some(Arc::new(FlatVector::Int32 {
                    values: out.freeze(),
                    nulls: None,
                })))
            }
            _ => Ok(None),
        }
    }
}

/// Decodes an uncompressed Goose page directly into a `goose_vector::Vector`. `narrow` emits a
/// decimal dictionary, whose entries are stored as `i64`, as `Int64` coefficients.
pub(crate) fn materialize_dict_vector(
    dict: &SharedDict,
    indices: AlignedBuffer<u32>,
    nulls: Option<Bitmap>,
    narrow: bool,
) -> Vector {
    let nulls = nulls.filter(|bits| !bits.all_set());
    if let Some(shared_utf8) = &dict.utf8_values
        && dict.len() < indices.len()
    {
        let flat_width = std::mem::size_of::<goose_vector::StringView>();
        let bytes = indices
            .len()
            .saturating_mul(std::mem::size_of::<u32>())
            .saturating_add(dict.alloc_bytes);
        if bytes <= indices.len().saturating_mul(flat_width) {
            return Vector::Dictionary(DictionaryVector {
                indices,
                values: Arc::clone(shared_utf8),
                nulls,
            });
        }
    }
    let dict_vec = dict.vector();
    #[inline(always)]
    fn gather_flat<T: Copy + Default + Send + Sync + 'static>(
        d: &[T],
        codes: &[u32],
    ) -> AlignedBuffer<T> {
        let mut out = MutableBuffer::<T>::with_capacity(codes.len());
        out.resize(codes.len(), T::default());
        for (dst, &c) in out.as_mut_slice().iter_mut().zip(codes) {
            *dst = d[c as usize];
        }
        out.freeze()
    }
    let codes = indices.as_slice();
    match dict_vec {
        Vector::Flat(FlatVector::Int32 { values, .. }) => Vector::Flat(FlatVector::Int32 {
            values: gather_flat(values.as_slice(), codes),
            nulls,
        }),
        Vector::Flat(FlatVector::Int64 { values, .. }) => Vector::Flat(FlatVector::Int64 {
            values: gather_flat(values.as_slice(), codes),
            nulls,
        }),
        Vector::Flat(FlatVector::Date32 { values, .. }) => Vector::Flat(FlatVector::Date32 {
            values: gather_flat(values.as_slice(), codes),
            nulls,
        }),
        Vector::Flat(FlatVector::Decimal128 { values, .. }) if narrow => {
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_fn(codes.len(), |i| values[codes[i] as usize] as i64),
                nulls,
            })
        }
        Vector::Flat(FlatVector::Decimal128 {
            values,
            precision,
            scale,
            ..
        }) => Vector::Flat(FlatVector::Decimal128 {
            values: gather_flat(values.as_slice(), codes),
            precision: *precision,
            scale: *scale,
            nulls,
        }),
        _ => Vector::Flat(
            Vector::from_dictionary(indices, dict_vec.clone(), nulls)
                .expect("valid paged dictionary")
                .to_flat(),
        ),
    }
}
