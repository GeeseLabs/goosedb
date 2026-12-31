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

//! Engine `Bitmap` / `MutableBuffer` adapters over pure `goose_format::paged` bitpack,
//! integer, ALP, PFOR, and FastLanes primitives.

use exn::Result;
use goose_format::paged::FlPredicate;
use goose_format::paged::NullHeaderRaw;
use goose_format::paged::PackedLanes;
use goose_format::paged::ValidityMask;
use goose_format::paged::decode_alp_f32_into;
use goose_format::paged::decode_alp_f32_selected_into;
use goose_format::paged::decode_alp_f64_into;
use goose_format::paged::decode_alp_f64_selected_into;
use goose_format::paged::decode_null_header_raw;
use goose_format::paged::encode_i64_delta_body as format_encode_i64_delta_body;
use goose_format::paged::encode_i64_for_body as format_encode_i64_for_body;
use goose_format::paged::encode_i64_rle_body as format_encode_i64_rle_body;
use goose_format::paged::encode_null_header_with;
use goose_format::paged::encode_pfor_body as format_encode_pfor_body;
use goose_format::paged::encode_u64_for_body as format_encode_u64_for_body;
use goose_format::paged::eval_fastlanes_1024_cmp_words;
use goose_format::paged::try_encode_alp_f32_body as format_try_encode_alp_f32_body;
use goose_format::paged::try_encode_alp_f64_body as format_try_encode_alp_f64_body;
use goose_vector::Bitmap;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;

use crate::IoError;
use crate::goose_db::codec::error::FormatResultExt as _;

pub fn encode_null_header(
    num_rows: usize,
    nulls: Option<&Bitmap>,
    start: usize,
    out: &mut Vec<u8>,
) -> u32 {
    encode_null_header_with(
        num_rows,
        nulls.is_some(),
        |i| nulls.is_none_or(|bm| bm.is_set(start + i)),
        out,
    )
}

pub fn bitmap_from_le_bytes(src: &[u8], num_rows: usize) -> Bitmap {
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
    let rem = num_rows & 63;
    if rem != 0 && nwords > 0 {
        words[nwords - 1] &= (1u64 << rem) - 1;
    }
    Bitmap::from_raw_words(words.freeze(), num_rows)
}

pub(crate) fn bitmap_from_validity_mask(mask: &ValidityMask) -> Bitmap {
    bitmap_from_le_bytes(mask.as_bytes(), mask.len())
}

pub(crate) fn decode_null_header(
    raw: &[u8],
    num_rows: usize,
) -> Result<(Option<Bitmap>, usize, bool), IoError> {
    match decode_null_header_raw(raw, num_rows).into_io()? {
        (NullHeaderRaw::AllValid, end) => Ok((None, end, false)),
        (NullHeaderRaw::AllNull, end) => Ok((Some(Bitmap::new_all_unset(num_rows)), end, true)),
        (NullHeaderRaw::Bitmap(bytes), end) => {
            Ok((Some(bitmap_from_le_bytes(bytes, num_rows)), end, false))
        }
    }
}

pub(crate) fn decode_null_header_selected(
    raw: &[u8],
    num_rows: usize,
    active_rows: &[u32],
) -> Result<(Option<Bitmap>, usize, bool), IoError> {
    match decode_null_header_raw(raw, num_rows).into_io()? {
        (NullHeaderRaw::AllValid, end) => Ok((None, end, false)),
        (NullHeaderRaw::AllNull, end) => {
            Ok((Some(Bitmap::new_all_unset(active_rows.len())), end, true))
        }
        (NullHeaderRaw::Bitmap(bm_bytes), end) => {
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
    }
}

pub(crate) fn eval_fastlanes_1024_cmp_bitmap(
    lanes: PackedLanes<'_>,
    base: i64,
    pred: &FlPredicate<'_>,
) -> MutableBitmap {
    let n = lanes.len();
    let words = eval_fastlanes_1024_cmp_words(lanes, base, pred);
    let mut bits = MutableBitmap::with_capacity(n);
    for (w, &word) in words.iter().enumerate() {
        bits.append_bits(word, (n - w * 64).min(64));
    }
    bits
}

pub fn encode_u64_for_body(vals: &[u64], nulls: Option<&Bitmap>, start: usize, out: &mut Vec<u8>) {
    format_encode_u64_for_body(vals, |i| nulls.is_none_or(|b| b.is_set(start + i)), out);
}

pub fn encode_i64_for_body(vals: &[i64], nulls: Option<&Bitmap>, start: usize, out: &mut Vec<u8>) {
    format_encode_i64_for_body(vals, |i| nulls.is_none_or(|b| b.is_set(start + i)), out);
}

pub fn encode_i64_delta_body(
    vals: &[i64],
    nulls: Option<&Bitmap>,
    start: usize,
    out: &mut Vec<u8>,
) {
    format_encode_i64_delta_body(vals, |i| nulls.is_none_or(|b| b.is_set(start + i)), out);
}

pub fn encode_i64_rle_body(vals: &[i64], nulls: Option<&Bitmap>, start: usize, out: &mut Vec<u8>) {
    format_encode_i64_rle_body(vals, |i| nulls.is_none_or(|b| b.is_set(start + i)), out);
}

pub fn encode_pfor_body(vals: &[i64], nulls: Option<&Bitmap>, start: usize, out: &mut Vec<u8>) {
    format_encode_pfor_body(vals, |i| nulls.is_none_or(|b| b.is_set(start + i)), out);
}

pub(crate) fn try_encode_alp_f64_body(
    vals: &[f64],
    nulls: Option<&Bitmap>,
    start: usize,
    out: &mut Vec<u8>,
) -> bool {
    if nulls.is_some_and(|b| {
        start
            .checked_add(vals.len())
            .is_none_or(|end| b.len() < end)
    }) {
        return false;
    }
    format_try_encode_alp_f64_body(vals, |i| nulls.is_none_or(|b| b.is_set(start + i)), out)
}

pub(crate) fn try_encode_alp_f32_body(
    vals: &[f32],
    nulls: Option<&Bitmap>,
    start: usize,
    out: &mut Vec<u8>,
) -> bool {
    if nulls.is_some_and(|b| {
        start
            .checked_add(vals.len())
            .is_none_or(|end| b.len() < end)
    }) {
        return false;
    }
    format_try_encode_alp_f32_body(vals, |i| nulls.is_none_or(|b| b.is_set(start + i)), out)
}

pub(crate) fn decode_alp_f64_to_buffer(
    body: &[u8],
    num_rows: usize,
) -> Result<MutableBuffer<f64>, IoError> {
    let mut buf = MutableBuffer::<f64>::zeroed(num_rows);
    decode_alp_f64_into(body, buf.as_mut_slice()).into_io()?;
    Ok(buf)
}

pub(crate) fn decode_alp_f32_to_buffer(
    body: &[u8],
    num_rows: usize,
) -> Result<MutableBuffer<f32>, IoError> {
    let mut buf = MutableBuffer::<f32>::zeroed(num_rows);
    decode_alp_f32_into(body, buf.as_mut_slice()).into_io()?;
    Ok(buf)
}

pub(crate) fn decode_alp_f64_selected(
    body: &[u8],
    num_rows: usize,
    active_rows: &[u32],
) -> Result<MutableBuffer<f64>, IoError> {
    let mut buf = MutableBuffer::<f64>::zeroed(active_rows.len());
    decode_alp_f64_selected_into(body, num_rows, active_rows, buf.as_mut_slice()).into_io()?;
    Ok(buf)
}

pub(crate) fn decode_alp_f32_selected(
    body: &[u8],
    num_rows: usize,
    active_rows: &[u32],
) -> Result<MutableBuffer<f32>, IoError> {
    let mut buf = MutableBuffer::<f32>::zeroed(active_rows.len());
    decode_alp_f32_selected_into(body, num_rows, active_rows, buf.as_mut_slice()).into_io()?;
    Ok(buf)
}
