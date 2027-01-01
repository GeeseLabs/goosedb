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

//! Portable zero-copy `.goose` page decoders, scratch buffers, and selection-word helpers.

use exn::Result;

use crate::FormatError;
use crate::paged::IntKind;
use crate::paged::NullHeaderRaw;
use crate::paged::OffsetsBoolOut;
use crate::paged::PAGE_ROWS;
use crate::paged::PageDecompressor;
use crate::paged::StripeDecomp;
use crate::paged::SubBlockEntry;
use crate::paged::decode_null_header_raw;
use crate::paged::low_bits_mask;
use crate::paged::read_packed_bits;
use crate::paged::read_varint_u32;
use crate::paged::unpack_bits_with;
use crate::paged::unpack_u64_lanes;
use crate::paged::unpack_u64_selected;
use crate::paged::zigzag_decode;
use crate::schema::FormatScalar;
use crate::schema::GooseLogicalType;
use crate::schema::PhysicalType;
use crate::schema::nanos_i128_to_micros;

/// Inline byte-view threshold matching `goose_vector::StringView::INLINE_MAX`.
pub const INLINE_VIEW_MAX: usize = 12;

/// Zero-copy output sink for variable-length byte/UTF-8 page decoders.
///
/// Decoders validate UTF-8 and emit either inline bytes (`len <= INLINE_VIEW_MAX`) or an
/// out-of-line offset into the page slab without depending on `goose-vector`.
pub trait ByteViewSink {
    fn push_null(&mut self);
    fn push_inline(&mut self, bytes: &[u8]);
    fn push_out_of_line(&mut self, bytes: &[u8], slab_offset: u32) -> Result<(), FormatError>;
}

/// Portable row selection result produced by encoded-domain page filters.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SelectionWords {
    Empty { len: usize },
    All { len: usize },
    Words { words: Vec<u64>, len: usize },
}

impl SelectionWords {
    /// Builds a selection from LSB-first 64-bit words, collapsing all-unset / all-set bitmaps.
    pub fn from_words(mut words: Vec<u64>, len: usize) -> Self {
        let nwords = len.div_ceil(64);
        debug_assert_eq!(words.len(), nwords);
        let rem = len & 63;
        if rem != 0 && nwords > 0 {
            words[nwords - 1] &= (1u64 << rem) - 1;
        }
        let mut active = 0usize;
        for &w in &words {
            active += w.count_ones() as usize;
        }
        if active == 0 {
            Self::Empty { len }
        } else if active == len {
            Self::All { len }
        } else {
            Self::Words { words, len }
        }
    }

    #[inline]
    pub fn len(&self) -> usize {
        match *self {
            Self::Empty { len } | Self::All { len } | Self::Words { len, .. } => len,
        }
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Reusable per-cursor scratch buffers for page decoding and FSST slab matching.
pub struct PageDecodeScratch {
    pub tmp_u64: Vec<u64>,
    pub tmp_i64: Vec<i64>,
    pub fsst_slab: Vec<u8>,
    pub fsst_spans: Vec<(usize, usize, usize)>,
}

impl Default for PageDecodeScratch {
    fn default() -> Self {
        Self::new()
    }
}

impl PageDecodeScratch {
    pub fn new() -> Self {
        Self {
            tmp_u64: Vec::with_capacity(PAGE_ROWS),
            tmp_i64: Vec::with_capacity(PAGE_ROWS),
            fsst_slab: Vec::new(),
            fsst_spans: Vec::with_capacity(PAGE_ROWS),
        }
    }
}

/// Writes raw little-endian bitmap bytes for `num_rows` bits directly into caller-provided
/// LSB-first 64-bit `dst` words (`dst.len() >= num_rows.div_ceil(64)`).
pub fn fill_words_from_le_bytes(src: &[u8], num_rows: usize, dst: &mut [u64]) {
    let nwords = num_rows.div_ceil(64);
    debug_assert!(dst.len() >= nwords);
    let full = (src.len() / 8).min(nwords);
    for (word, chunk) in dst[..full].iter_mut().zip(src.as_chunks::<8>().0.iter()) {
        *word = u64::from_le_bytes(*chunk);
    }
    if full < nwords && full * 8 < src.len() {
        let mut last = 0u64;
        for (k, &b) in src[full * 8..].iter().enumerate() {
            last |= u64::from(b) << (k * 8);
        }
        dst[full] = last;
    }
    let rem = num_rows & 63;
    if rem != 0 && nwords > 0 {
        dst[nwords - 1] &= (1u64 << rem) - 1;
    }
}

/// Converts raw little-endian bitmap bytes for `num_rows` bits into LSB-first 64-bit words.
pub fn words_from_le_bytes(src: &[u8], num_rows: usize) -> Vec<u64> {
    let mut words = vec![0u64; num_rows.div_ceil(64)];
    fill_words_from_le_bytes(src, num_rows, &mut words);
    words
}

/// Gathers validity bits at `active_rows` from raw little-endian bitmap bytes into `dst`,
/// returning `(any_null, any_valid)`.
pub fn fill_selected_words_from_le_bytes(
    bm_bytes: &[u8],
    active_rows: &[u32],
    dst: &mut [u64],
) -> (bool, bool) {
    let mut any_null = false;
    let mut any_valid = false;
    for (slot, &r) in active_rows.iter().enumerate() {
        let idx = r as usize;
        let valid = (bm_bytes[idx >> 3] & (1u8 << (idx & 7))) != 0;
        if valid {
            dst[slot >> 6] |= 1u64 << (slot & 63);
            any_valid = true;
        } else {
            any_null = true;
        }
    }
    (any_null, any_valid)
}

/// Decodes a page null header into `(Option<words>, body_start, all_null)`.
pub fn decode_null_header_words(
    raw: &[u8],
    num_rows: usize,
) -> Result<(Option<Vec<u64>>, usize, bool), FormatError> {
    match decode_null_header_raw(raw, num_rows)? {
        (NullHeaderRaw::AllValid, end) => Ok((None, end, false)),
        (NullHeaderRaw::AllNull, end) => Ok((Some(vec![0u64; num_rows.div_ceil(64)]), end, true)),
        (NullHeaderRaw::Bitmap(bytes), end) => {
            Ok((Some(words_from_le_bytes(bytes, num_rows)), end, false))
        }
    }
}

/// Decodes only the validity bits at `active_rows` from a page null header into LSB-first 64-bit
/// words, returning `(Option<words>, body_start, all_null)`.
pub fn decode_null_header_selected_words(
    raw: &[u8],
    num_rows: usize,
    active_rows: &[u32],
) -> Result<(Option<Vec<u64>>, usize, bool), FormatError> {
    match decode_null_header_raw(raw, num_rows)? {
        (NullHeaderRaw::AllValid, end) => Ok((None, end, false)),
        (NullHeaderRaw::AllNull, end) => {
            Ok((Some(vec![0u64; active_rows.len().div_ceil(64)]), end, true))
        }
        (NullHeaderRaw::Bitmap(bm_bytes), end) => {
            let mut words = vec![0u64; active_rows.len().div_ceil(64)];
            let mut any_null = false;
            let mut any_valid = false;
            for (slot, &r) in active_rows.iter().enumerate() {
                let idx = r as usize;
                let valid = (bm_bytes[idx >> 3] & (1u8 << (idx & 7))) != 0;
                if valid {
                    words[slot >> 6] |= 1u64 << (slot & 63);
                    any_valid = true;
                } else {
                    any_null = true;
                }
            }
            if !any_null {
                Ok((None, end, false))
            } else if !any_valid {
                Ok((Some(words), end, true))
            } else {
                Ok((Some(words), end, false))
            }
        }
    }
}

/// Validates that `body_len` contains `header_len` plus `count` bit-packed `bw`-bit lanes.
pub fn check_packed_bytes(
    body_len: usize,
    header_len: usize,
    count: usize,
    bw: u8,
) -> Result<(), FormatError> {
    let packed_bytes = count
        .checked_mul(usize::from(bw))
        .ok_or_else(|| FormatError::data_corruption("Bit-packed bit count overflow"))?
        .div_ceil(8);
    let required = header_len
        .checked_add(packed_bytes)
        .ok_or_else(|| FormatError::data_corruption("Bit-packed byte length overflow"))?;
    if body_len < required {
        exn::bail!(FormatError::data_corruption(
            "Truncated bit-packed page payload"
        ));
    }
    Ok(())
}

/// Splits a signed `ForBitPack` body into `(min_v, bw, packed deltas)` after bounds checking.
pub fn for_bitpack_header(body: &[u8], num_rows: usize) -> Result<(i64, u8, &[u8]), FormatError> {
    if body.len() < 9 {
        exn::bail!(FormatError::data_corruption("Truncated FOR page header"));
    }
    let min_v = i64::from_le_bytes(body[0..8].try_into().unwrap());
    let bw = body[8];
    if bw > 64 {
        exn::bail!(FormatError::data_corruption("Invalid FOR bit width"));
    }
    check_packed_bytes(body.len(), 9, num_rows, bw)?;
    Ok((min_v, bw, &body[9..]))
}

/// Decodes a signed `ForBitPack` body (full or `active_rows`) directly into `out` via `conv`.
pub fn decode_for_i64_into<T: Copy>(
    body: &[u8],
    num_rows: usize,
    active_rows: Option<&[u32]>,
    out: &mut [T],
    conv: impl Fn(i64) -> T + Copy,
) -> Result<(), FormatError> {
    let (min_v, bw, packed) = for_bitpack_header(body, num_rows)?;
    let value = |d: u64| conv((min_v as u64).wrapping_add(d) as i64);
    match active_rows {
        None => unpack_bits_with(packed, out.len(), bw, |i, d| out[i] = value(d)),
        Some(rows) => {
            let mask = low_bits_mask(bw);
            let bw_usize = usize::from(bw);
            for (slot, &row) in out.iter_mut().zip(rows) {
                *slot = value(read_packed_bits(packed, row as usize * bw_usize, mask));
            }
        }
    }
    Ok(())
}

/// Decodes an unsigned `ForBitPack` body (full or `active_rows`) directly into `out`.
pub fn decode_for_u64_into(
    body: &[u8],
    num_rows: usize,
    active_rows: Option<&[u32]>,
    tmp: &mut Vec<u64>,
    out: &mut [u64],
) -> Result<(), FormatError> {
    if body.len() < 9 {
        exn::bail!(FormatError::data_corruption("Truncated UInt64 FOR page"));
    }
    let min_v = u64::from_le_bytes(body[0..8].try_into().unwrap());
    let bw = body[8];
    if bw > 64 {
        exn::bail!(FormatError::data_corruption("Invalid UInt64 FOR bit width"));
    }
    check_packed_bytes(body.len(), 9, num_rows, bw)?;
    match active_rows {
        None => unpack_u64_lanes(&body[9..], num_rows, bw, tmp),
        Some(rows) => unpack_u64_selected(&body[9..], rows, bw, tmp),
    }
    for (dst, &delta) in out.iter_mut().zip(tmp.iter()) {
        *dst = min_v.wrapping_add(delta);
    }
    Ok(())
}

/// Decodes a signed `ForBitPack` body into `out`.
pub fn decode_i64_for_to_vec(
    body: &[u8],
    num_rows: usize,
    tmp: &mut Vec<u64>,
    out: &mut Vec<i64>,
) -> Result<(), FormatError> {
    let (min_v, bw, packed) = for_bitpack_header(body, num_rows)?;
    unpack_u64_lanes(packed, num_rows, bw, tmp);
    out.clear();
    out.extend(tmp.iter().map(|&d| (min_v as u64).wrapping_add(d) as i64));
    Ok(())
}

/// Decodes a `DeltaBitPack` signed integer body into `out`.
pub fn decode_i64_delta_to_vec(
    body: &[u8],
    num_rows: usize,
    tmp: &mut Vec<u64>,
    out: &mut Vec<i64>,
) -> Result<(), FormatError> {
    out.clear();
    if num_rows == 0 {
        return Ok(());
    }
    if body.len() < 9 {
        exn::bail!(FormatError::data_corruption("Truncated Delta page header"));
    }
    let first = i64::from_le_bytes(body[0..8].try_into().unwrap());
    let bw = body[8];
    if bw > 64 {
        exn::bail!(FormatError::data_corruption("Invalid Delta bit width"));
    }
    check_packed_bytes(body.len(), 9, num_rows - 1, bw)?;
    unpack_u64_lanes(&body[9..], num_rows - 1, bw, tmp);
    out.reserve(num_rows);
    out.push(first);
    let mut cur = first;
    out.extend(tmp.iter().map(|&z| {
        cur = cur.wrapping_add(zigzag_decode(z));
        cur
    }));
    Ok(())
}

/// Decodes an `Rle` signed integer body into `out`.
pub fn decode_i64_rle_to_vec(
    body: &[u8],
    num_rows: usize,
    tmp: &mut Vec<u64>,
    out: &mut Vec<i64>,
) -> Result<(), FormatError> {
    out.clear();
    if body.len() < 4 {
        exn::bail!(FormatError::data_corruption("Truncated RLE page header"));
    }
    let nruns = u32::from_le_bytes(body[0..4].try_into().unwrap()) as usize;
    if nruns == 0 {
        if num_rows != 0 {
            exn::bail!(FormatError::data_corruption(
                "Zero RLE runs for non-empty page"
            ));
        }
        return Ok(());
    }
    if nruns > num_rows {
        exn::bail!(FormatError::data_corruption(
            "RLE run count exceeds page row count"
        ));
    }
    if body.len() < 8 {
        exn::bail!(FormatError::data_corruption("Truncated RLE value length"));
    }
    let vlen = u32::from_le_bytes(body[4..8].try_into().unwrap()) as usize;
    let vend = 8usize
        .checked_add(vlen)
        .filter(|&e| e <= body.len())
        .ok_or_else(|| FormatError::data_corruption("Truncated RLE run values"))?;
    let mut run_vals = Vec::with_capacity(nruns);
    decode_i64_for_to_vec(&body[8..vend], nruns, tmp, &mut run_vals)?;
    out.reserve(num_rows);
    let mut pos = vend;
    for &v in &run_vals {
        let cnt = read_varint_u32(body, &mut pos)? as usize + 1;
        if out.len().saturating_add(cnt) > num_rows {
            exn::bail!(FormatError::data_corruption(
                "RLE run lengths exceed page rows"
            ));
        }
        out.resize(out.len() + cnt, v);
    }
    if out.len() != num_rows {
        exn::bail!(FormatError::data_corruption(
            "RLE decoded row count mismatch"
        ));
    }
    Ok(())
}

/// Gathers `W`-byte values from `ByteStreamSplit` lanes (full or `active_rows`) into `out`.
pub fn gather_byte_stream_split_into<T: Copy, const W: usize>(
    lanes: &[u8],
    num_rows: usize,
    active_rows: Option<&[u32]>,
    out: &mut [T],
    decode: impl Fn([u8; W]) -> T,
) -> Result<(), FormatError> {
    if num_rows.checked_mul(W) != Some(lanes.len()) {
        exn::bail!(FormatError::data_corruption(
            "Invalid Goose ByteStreamSplit page length"
        ));
    }
    let value = |row: usize| decode(std::array::from_fn(|lane| lanes[lane * num_rows + row]));
    match active_rows {
        Some(rows) => {
            for (dst, &row) in out.iter_mut().zip(rows) {
                *dst = value(row as usize);
            }
        }
        None => {
            for (row, dst) in out.iter_mut().enumerate().take(num_rows) {
                *dst = value(row);
            }
        }
    }
    Ok(())
}

/// Decodes `W`-byte little-endian plain fixed-width values (full or `active_rows`) into `out`.
pub fn decode_plain_fixed_into<T: Copy, const W: usize>(
    body: &[u8],
    num_rows: usize,
    active_rows: Option<&[u32]>,
    err_msg: &str,
    out: &mut [T],
    decode: impl Fn([u8; W]) -> T,
) -> Result<(), FormatError> {
    let needed = num_rows
        .checked_mul(W)
        .filter(|&n| n <= body.len())
        .ok_or_else(|| FormatError::data_corruption(err_msg))?;
    let chunks = body[..needed].as_chunks::<W>().0;
    match active_rows {
        None => {
            for (dst, chunk) in out.iter_mut().zip(chunks) {
                *dst = decode(*chunk);
            }
        }
        Some(rows) => {
            for (dst, &r) in out.iter_mut().zip(rows) {
                *dst = decode(chunks[r as usize]);
            }
        }
    }
    Ok(())
}

/// Decodes a `Plain` boolean page body directly into caller-provided LSB-first 64-bit words
/// (`dst.len() >= out_rows.div_ceil(64)`).
pub fn fill_plain_bool_words(
    body: &[u8],
    num_rows: usize,
    active_rows: Option<&[u32]>,
    dst: &mut [u64],
) -> Result<(), FormatError> {
    let nbytes = num_rows.div_ceil(8);
    if body.len() < nbytes {
        exn::bail!(FormatError::data_corruption("Truncated Plain Bool page"));
    }
    match active_rows {
        None => fill_words_from_le_bytes(&body[..nbytes], num_rows, dst),
        Some(rows) => {
            for (slot, &r) in rows.iter().enumerate() {
                let idx = r as usize;
                if (body[idx >> 3] & (1u8 << (idx & 7))) != 0 {
                    dst[slot >> 6] |= 1u64 << (slot & 63);
                }
            }
        }
    }
    Ok(())
}

/// Decodes a `Plain` boolean page body (full or `active_rows`) into LSB-first 64-bit words.
pub fn decode_plain_bool_words(
    body: &[u8],
    num_rows: usize,
    active_rows: Option<&[u32]>,
) -> Result<Vec<u64>, FormatError> {
    let out_rows = active_rows.map_or(num_rows, <[u32]>::len);
    let mut words = vec![0u64; out_rows.div_ceil(64)];
    fill_plain_bool_words(body, num_rows, active_rows, &mut words)?;
    Ok(words)
}

/// Decoded payload of a `PageEncoding::Constant` page.
#[derive(Clone, Debug)]
pub enum ConstantRaw<'a> {
    Scalar(FormatScalar),
    Variant(&'a [u8]),
}

fn read_const_bytes<'a>(body: &'a [u8], label: &str) -> Result<&'a [u8], FormatError> {
    if body.len() < 4 {
        exn::bail!(FormatError::data_corruption(format!(
            "Truncated Constant {label} page"
        )));
    }
    let slen = u32::from_le_bytes(body[0..4].try_into().unwrap()) as usize;
    if 4usize.checked_add(slen).is_none_or(|end| end > body.len()) {
        exn::bail!(FormatError::data_corruption(format!(
            "Truncated Constant {label} payload"
        )));
    }
    Ok(&body[4..4 + slen])
}

/// Decodes the single constant payload of a `PageEncoding::Constant` page body.
pub fn decode_constant_raw<'a>(
    body: &'a [u8],
    physical_type: PhysicalType,
    logical_type: &GooseLogicalType,
    int_kind: Option<IntKind>,
) -> Result<ConstantRaw<'a>, FormatError> {
    if let Some(kind) = int_kind {
        let Some((chunk, _)) = body.split_first_chunk::<8>() else {
            exn::bail!(FormatError::data_corruption("Truncated Constant int page"));
        };
        return Ok(ConstantRaw::Scalar(
            kind.to_format_scalar(i64::from_le_bytes(*chunk)),
        ));
    }
    match (physical_type, logical_type) {
        (PhysicalType::Int64, _) => {
            let Some((chunk, _)) = body.split_first_chunk::<8>() else {
                exn::bail!(FormatError::data_corruption("Truncated Constant int page"));
            };
            Ok(ConstantRaw::Scalar(FormatScalar::Int64(
                i64::from_le_bytes(*chunk),
            )))
        }
        (PhysicalType::UInt64, _) => {
            let Some((chunk, _)) = body.split_first_chunk::<8>() else {
                exn::bail!(FormatError::data_corruption(
                    "Truncated Constant UInt64 page"
                ));
            };
            Ok(ConstantRaw::Scalar(FormatScalar::UInt64(
                u64::from_le_bytes(*chunk),
            )))
        }
        (PhysicalType::Int128, GooseLogicalType::Timestamp { .. }) => {
            let Some((chunk, _)) = body.split_first_chunk::<16>() else {
                exn::bail!(FormatError::data_corruption(
                    "Truncated Constant wide Timestamp page"
                ));
            };
            Ok(ConstantRaw::Scalar(FormatScalar::TimestampMicros(
                nanos_i128_to_micros(i128::from_le_bytes(*chunk))?,
            )))
        }
        (PhysicalType::Int128, GooseLogicalType::Decimal { precision, scale }) => {
            let Some((chunk, _)) = body.split_first_chunk::<16>() else {
                exn::bail!(FormatError::data_corruption(
                    "Truncated Constant Decimal page"
                ));
            };
            Ok(ConstantRaw::Scalar(FormatScalar::Decimal128(
                i128::from_le_bytes(*chunk),
                *precision,
                *scale,
            )))
        }
        (PhysicalType::Float64, GooseLogicalType::Float { bit_width: 32 }) => {
            let Some((chunk, _)) = body.split_first_chunk::<4>() else {
                exn::bail!(FormatError::data_corruption(
                    "Truncated Constant Float32 page"
                ));
            };
            Ok(ConstantRaw::Scalar(FormatScalar::Float32(f32::from_bits(
                u32::from_le_bytes(*chunk),
            ))))
        }
        (PhysicalType::Float64, _) => {
            let Some((chunk, _)) = body.split_first_chunk::<8>() else {
                exn::bail!(FormatError::data_corruption(
                    "Truncated Constant Float64 page"
                ));
            };
            Ok(ConstantRaw::Scalar(FormatScalar::Float64(f64::from_bits(
                u64::from_le_bytes(*chunk),
            ))))
        }
        (PhysicalType::Boolean, _) => {
            let Some(&b) = body.first() else {
                exn::bail!(FormatError::data_corruption("Truncated Constant Bool page"));
            };
            Ok(ConstantRaw::Scalar(FormatScalar::Boolean(b != 0)))
        }
        (PhysicalType::Binary, GooseLogicalType::Utf8) => {
            let raw_bytes = read_const_bytes(body, "Utf8")?;
            let s = std::str::from_utf8(raw_bytes)
                .map_err(|_| FormatError::data_corruption("Invalid UTF-8 in Constant page"))?;
            Ok(ConstantRaw::Scalar(FormatScalar::Utf8(s.to_owned())))
        }
        (PhysicalType::Binary, GooseLogicalType::Variant) => {
            Ok(ConstantRaw::Variant(read_const_bytes(body, "Variant")?))
        }
        (PhysicalType::Binary, _) => Ok(ConstantRaw::Scalar(FormatScalar::Binary(
            read_const_bytes(body, "Binary")?.to_vec(),
        ))),
        _ => exn::bail!(FormatError::data_corruption(
            "Unsupported Constant page type"
        )),
    }
}

/// Decodes a non-null `Boolean` `IsValid` output directly from a standard page null-header.
pub fn decode_null_header_is_valid_out(
    raw: &[u8],
    num_rows: usize,
    active_rows: Option<&[u32]>,
) -> Result<OffsetsBoolOut, FormatError> {
    let out_rows = active_rows.map_or(num_rows, <[u32]>::len);
    let (nulls, _, all_null) = match active_rows {
        None => decode_null_header_words(raw, num_rows)?,
        Some(rows) => decode_null_header_selected_words(raw, num_rows, rows)?,
    };
    if all_null {
        return Ok(OffsetsBoolOut::Constant {
            value: false,
            rows: out_rows,
            nulls: None,
        });
    }
    Ok(match nulls {
        None => OffsetsBoolOut::Constant {
            value: true,
            rows: out_rows,
            nulls: None,
        },
        Some(words) => OffsetsBoolOut::Flat {
            words,
            rows: out_rows,
            nulls: None,
        },
    })
}

/// Validates CRC32 and decompresses a single `SubBlocks` sub-block payload into an owned buffer.
pub fn decompress_sub_block(
    compressed: &[u8],
    sb: &SubBlockEntry,
    decomp: &mut PageDecompressor,
    decomp_ctx: &mut StripeDecomp,
) -> Result<Vec<u8>, FormatError> {
    if crc32fast::hash(compressed) != sb.crc32 {
        exn::bail!(FormatError::data_corruption(
            "Goose sub-block checksum mismatch"
        ));
    }
    decomp.decompress_owned(
        compressed,
        sb.uncompressed_len as usize,
        sb.codec,
        decomp_ctx,
    )
}

/// Validated zero-copy borrowed view over an uncompressed `PageEncoding::ForBitPack` page
/// (`[NullHeader][base: i64][bw: u8][packed_deltas]`).
///
/// Because every 64-lane tile spans `64 * bw bits == 8 * bw` exact bytes, dead tiles can be
/// skipped in O(1) without touching packed payload bytes.
#[derive(Clone, Copy, Debug)]
pub struct ForBitPackPage<'a> {
    nulls: NullHeaderRaw<'a>,
    base: i64,
    bw: u8,
    packed: &'a [u8],
    num_rows: usize,
    payload_offset: usize,
}

impl<'a> ForBitPackPage<'a> {
    pub fn parse(raw: &'a [u8], num_rows: usize) -> Result<Self, FormatError> {
        let (nulls, body_start) = decode_null_header_raw(raw, num_rows)?;
        let (base, bw, packed) = for_bitpack_header(&raw[body_start..], num_rows)?;
        let payload_offset = body_start + 9;
        let needed = (num_rows * usize::from(bw)).div_ceil(8);
        Ok(Self {
            nulls,
            base,
            bw,
            packed: &packed[..needed],
            num_rows,
            payload_offset,
        })
    }

    #[inline]
    pub fn nulls(&self) -> NullHeaderRaw<'a> {
        self.nulls
    }

    #[inline]
    pub fn base(&self) -> i64 {
        self.base
    }

    #[inline]
    pub fn bit_width(&self) -> u8 {
        self.bw
    }

    #[inline]
    pub fn num_rows(&self) -> usize {
        self.num_rows
    }

    /// Byte offset of the packed deltas stream relative to the start of the uncompressed page.
    #[inline]
    pub fn payload_offset(&self) -> usize {
        self.payload_offset
    }

    #[inline]
    pub fn packed_bytes(&self) -> &'a [u8] {
        self.packed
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

    /// Unpacks 64-lane tile `tile_idx` straight into `out` (`[i64; 64]`), returning decoded lane
    /// count.
    #[inline]
    pub fn unpack_tile_i64(&self, tile_idx: usize, out: &mut [i64; 64]) -> usize {
        let start_row = tile_idx.saturating_mul(64);
        if start_row >= self.num_rows {
            return 0;
        }
        let count = (self.num_rows - start_row).min(64);
        let base = self.base as u64;
        if self.bw == 0 {
            out[..count].fill(self.base);
            return count;
        }
        let slice = self.tile_packed_slice(tile_idx);
        unpack_bits_with(slice, count, self.bw, |i, d| {
            out[i] = base.wrapping_add(d) as i64;
        });
        count
    }

    /// Unpacks 64-lane tile `tile_idx` straight into `out` (`[u64; 64]`), returning decoded lane
    /// count.
    #[inline]
    pub fn unpack_tile_u64(&self, tile_idx: usize, out: &mut [u64; 64]) -> usize {
        let start_row = tile_idx.saturating_mul(64);
        if start_row >= self.num_rows {
            return 0;
        }
        let count = (self.num_rows - start_row).min(64);
        let base = self.base as u64;
        if self.bw == 0 {
            out[..count].fill(base);
            return count;
        }
        let slice = self.tile_packed_slice(tile_idx);
        unpack_bits_with(slice, count, self.bw, |i, d| {
            out[i] = base.wrapping_add(d);
        });
        count
    }

    /// Reads a single `u64` value at `row_idx` in O(1).
    #[inline]
    pub fn get_u64(&self, row_idx: usize) -> u64 {
        debug_assert!(row_idx < self.num_rows);
        if self.bw == 0 {
            return self.base as u64;
        }
        let delta = read_packed_bits(
            self.packed,
            row_idx * usize::from(self.bw),
            low_bits_mask(self.bw),
        );
        (self.base as u64).wrapping_add(delta)
    }

    /// Reads a single `i64` value at `row_idx` in O(1).
    #[inline]
    pub fn get_i64(&self, row_idx: usize) -> i64 {
        self.get_u64(row_idx) as i64
    }
}

/// Validated zero-copy borrowed view over an uncompressed fixed-width `PageEncoding::Plain` page
/// (`[NullHeader][row_bytes * num_rows]`).
#[derive(Clone, Copy, Debug)]
pub struct PlainFixedPage<'a> {
    nulls: NullHeaderRaw<'a>,
    data: &'a [u8],
    elem_bytes: usize,
    num_rows: usize,
    payload_offset: usize,
}

impl<'a> PlainFixedPage<'a> {
    pub fn parse(raw: &'a [u8], num_rows: usize, elem_bytes: usize) -> Result<Self, FormatError> {
        let (nulls, payload_offset) = decode_null_header_raw(raw, num_rows)?;
        let need = num_rows
            .checked_mul(elem_bytes)
            .ok_or_else(|| FormatError::data_corruption("Plain fixed page byte length overflow"))?;
        if raw.len() - payload_offset < need {
            exn::bail!(FormatError::data_corruption("Truncated Plain fixed page"));
        }
        Ok(Self {
            nulls,
            data: &raw[payload_offset..payload_offset + need],
            elem_bytes,
            num_rows,
            payload_offset,
        })
    }

    #[inline]
    pub fn nulls(&self) -> NullHeaderRaw<'a> {
        self.nulls
    }

    #[inline]
    pub fn elem_bytes(&self) -> usize {
        self.elem_bytes
    }

    #[inline]
    pub fn num_rows(&self) -> usize {
        self.num_rows
    }

    #[inline]
    pub fn payload_offset(&self) -> usize {
        self.payload_offset
    }

    /// Returns the raw little-endian bytes of 64-lane tile `tile_idx`.
    #[inline]
    pub fn tile_bytes(&self, tile_idx: usize) -> &'a [u8] {
        let start_row = tile_idx.saturating_mul(64);
        if start_row >= self.num_rows {
            return &[];
        }
        let count = (self.num_rows - start_row).min(64);
        let start = start_row * self.elem_bytes;
        &self.data[start..start + count * self.elem_bytes]
    }

    /// Returns the raw little-endian bytes of a single row `row_idx`.
    #[inline]
    pub fn row_bytes(&self, row_idx: usize) -> &'a [u8] {
        debug_assert!(row_idx < self.num_rows);
        let start = row_idx * self.elem_bytes;
        &self.data[start..start + self.elem_bytes]
    }
}
