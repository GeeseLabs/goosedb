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

//! Vectorized FSST decode and encoded-domain predicate evaluation over `goose_format::fsst`.

use std::sync::Arc;

use exn::Result;
use goose_format::FormatError;
use goose_format::fsst::FsstTable;
use goose_format::fsst::for_each_fsst_row;
use goose_format::fsst::parse_fsst_page_header;
use goose_function::string::LiteralLikeMatcher;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::SelectivityVector;
use goose_vector::StringBuffer;
use goose_vector::StringView;
use goose_vector::Vector;

use crate::IoError;
use crate::goose_db::codec::decode::PageDecodeScratch;
use crate::goose_db::codec::error::FormatResultExt as _;

/// Decodes one non-null FSST row into `slab` at `*out_pos`, validates UTF-8 when high bits are
/// set, and pushes the inline or out-of-line `StringView` into `views`.
#[inline]
fn decode_fsst_view_into(
    fsst: &FsstTable,
    encoded: &[u8],
    slab: &mut Vec<u8>,
    out_pos: &mut usize,
    views: &mut MutableBuffer<StringView>,
) -> Result<(), FormatError> {
    let row_start = *out_pos;
    let (row_end, non_ascii) = fsst.decode_into_padded(encoded, slab, row_start)?;
    if (non_ascii & 0x8080_8080_8080_8080) != 0
        && std::str::from_utf8(&slab[row_start..row_end]).is_err()
    {
        exn::bail!(FormatError::data_corruption(
            "Decoded FSST string is not valid UTF-8"
        ));
    }
    let row_len = row_end - row_start;
    if row_len <= StringView::INLINE_MAX {
        views.push(StringView::new_inline(&slab[row_start..row_end]));
    } else {
        let offset = u32::try_from(row_start)
            .map_err(|_| FormatError::overflow("FSST string buffer offset exceeds u32"))?;
        let sv = StringView::try_new_out_of_line(&slab[row_start..row_end], 0, offset)
            .map_err(|e| FormatError::internal(e.to_string()))?;
        views.push(sv);
        *out_pos = row_end;
    }
    Ok(())
}

/// Decodes an FSST page directly into a single contiguous slab + `FlatVector::Utf8`
/// without per-row scratch buffers or double copies.
#[inline(never)]
pub fn decode_utf8_fsst_to_vector(
    body: &[u8],
    num_rows: usize,
    nulls: Option<Bitmap>,
    fsst: &FsstTable,
    tmp_u64: &mut Vec<u64>,
) -> Result<Vector, IoError> {
    let (min_l, bw, packed_lens, comp_data) = parse_fsst_page_header(body, num_rows).into_io()?;
    let mut views = MutableBuffer::<StringView>::with_capacity(num_rows);
    let init_cap = comp_data.len().saturating_mul(2).saturating_add(64);
    let mut slab = vec![0u8; init_cap];
    let mut out_pos = 0usize;

    for_each_fsst_row(
        min_l,
        bw,
        packed_lens,
        comp_data,
        num_rows,
        tmp_u64,
        |i, encoded| {
            if nulls.as_ref().is_some_and(|n| !n.is_set(i)) {
                views.push(StringView::default());
            } else {
                decode_fsst_view_into(fsst, encoded, &mut slab, &mut out_pos, &mut views)?;
            }
            Ok(true)
        },
    )
    .into_io()?;

    slab.truncate(out_pos);
    let buffers = if out_pos > 0 {
        Arc::new(vec![StringBuffer::Owned(Arc::new(slab))])
    } else {
        Arc::new(Vec::new())
    };
    Ok(Vector::Flat(FlatVector::Utf8 {
        views: views.freeze(),
        buffers,
        nulls,
        is_ascii: false,
    }))
}

/// Decodes ONLY the rows named in sorted `active_rows` from an FSST page directly into a
/// dense `active_rows.len()`-row `FlatVector::Utf8`.
#[inline(never)]
pub fn decode_utf8_fsst_selected_to_vector(
    body: &[u8],
    num_rows: usize,
    selected_nulls: Option<Bitmap>,
    active_rows: &[u32],
    fsst: &FsstTable,
    tmp_u64: &mut Vec<u64>,
) -> Result<Vector, IoError> {
    let (min_l, bw, packed_lens, comp_data) = parse_fsst_page_header(body, num_rows).into_io()?;
    let out_rows = active_rows.len();
    let mut views = MutableBuffer::<StringView>::with_capacity(out_rows);
    let mut slab = vec![0u8; out_rows.saturating_mul(32).saturating_add(64)];
    let mut out_pos = 0usize;

    if bw == 0 {
        let total = num_rows
            .checked_mul(min_l)
            .ok_or_else(|| IoError::data_corruption("FSST row offset overflow"))?;
        if total > comp_data.len() {
            exn::bail!(IoError::data_corruption("Truncated FSST row payload"));
        }
        for (slot, &r) in active_rows.iter().enumerate() {
            let pos = (r as usize) * min_l;
            let end = pos + min_l;
            if selected_nulls.as_ref().is_some_and(|n| !n.is_set(slot)) {
                views.push(StringView::default());
                continue;
            }
            decode_fsst_view_into(
                fsst,
                &comp_data[pos..end],
                &mut slab,
                &mut out_pos,
                &mut views,
            )
            .into_io()?;
        }
    } else {
        let mut next_slot = 0usize;
        for_each_fsst_row(
            min_l,
            bw,
            packed_lens,
            comp_data,
            num_rows,
            tmp_u64,
            |idx, encoded| {
                if next_slot >= out_rows {
                    return Ok(false);
                }
                if active_rows[next_slot] as usize == idx {
                    let slot = next_slot;
                    next_slot += 1;
                    if selected_nulls.as_ref().is_some_and(|n| !n.is_set(slot)) {
                        views.push(StringView::default());
                    } else {
                        decode_fsst_view_into(fsst, encoded, &mut slab, &mut out_pos, &mut views)?;
                    }
                }
                Ok(true)
            },
        )
        .into_io()?;
    }

    slab.truncate(out_pos);
    let buffers = if out_pos > 0 {
        Arc::new(vec![StringBuffer::Owned(Arc::new(slab))])
    } else {
        Arc::new(Vec::new())
    };
    Ok(Vector::Flat(FlatVector::Utf8 {
        views: views.freeze(),
        buffers,
        nulls: selected_nulls,
        is_ascii: false,
    }))
}

/// Borrowed inputs shared by encoded-domain FSST predicate evaluators.
#[derive(Clone, Copy)]
pub struct FsstPageRef<'a> {
    pub body: &'a [u8],
    pub num_rows: usize,
    pub nulls: Option<&'a Bitmap>,
    pub initial_active: Option<&'a SelectivityVector>,
    pub fsst: &'a FsstTable,
}

/// Evaluates `col LIKE pat` or `col NOT LIKE pat` directly on an FSST page by decoding active
/// rows into a reusable contiguous slab and running `LiteralLikeMatcher::slab_matcher` (SIMD
/// substring pre-filter across the whole page slab) without constructing any `StringView` vector.
#[inline(never)]
pub fn eval_fsst_like_page(
    page: FsstPageRef<'_>,
    pattern: &str,
    negated: bool,
    scratch: &mut PageDecodeScratch,
) -> Result<SelectivityVector, IoError> {
    let (min_l, bw, packed_lens, comp_data) =
        parse_fsst_page_header(page.body, page.num_rows).into_io()?;
    let init_cap = comp_data.len().saturating_mul(3).saturating_add(64);
    if scratch.fsst_slab.len() < init_cap {
        scratch.fsst_slab.resize(init_cap, 0);
    }
    scratch.fsst_spans.clear();
    let mut out_pos = 0usize;

    for_each_fsst_row(
        min_l,
        bw,
        packed_lens,
        comp_data,
        page.num_rows,
        &mut scratch.tmp_u64,
        |i, encoded| {
            if page.initial_active.is_none_or(|s| s.is_selected(i))
                && page.nulls.is_none_or(|n| n.is_set(i))
            {
                let row_start = out_pos;
                let (row_end, _) =
                    page.fsst
                        .decode_into_padded(encoded, &mut scratch.fsst_slab, row_start)?;
                scratch.fsst_spans.push((i, row_start, row_end));
                out_pos = row_end;
            }
            Ok(true)
        },
    )
    .into_io()?;

    let mut bits = MutableBitmap::new_all_unset(page.num_rows);
    let mut matcher = LiteralLikeMatcher::new(pattern, scratch.fsst_spans.len());
    let slab_str = std::str::from_utf8(&scratch.fsst_slab[..out_pos])
        .map_err(|_| IoError::data_corruption("Decoded FSST string is not valid UTF-8"))?;
    let mut slab_match = matcher.slab_matcher(slab_str.as_bytes());
    for &(row_idx, start, end) in &scratch.fsst_spans {
        if !slab_str.is_char_boundary(start) || !slab_str.is_char_boundary(end) {
            exn::bail!(IoError::data_corruption(
                "Decoded FSST string is not valid UTF-8"
            ));
        }
        let text = &slab_str[start..end];
        let matched = slab_match(start, text)
            .map_err(|e| IoError::internal(format!("FSST LIKE evaluation failed: {e}")))?;
        if matched != negated {
            bits.set(row_idx);
        }
    }
    Ok(SelectivityVector::from_bitmap(bits.freeze()))
}

/// Evaluates `col = target` directly in the FSST-encoded domain without decoding any string.
#[inline(never)]
pub fn eval_fsst_eq_page(
    page: FsstPageRef<'_>,
    target: &[u8],
    tmp_u64: &mut Vec<u64>,
) -> Result<SelectivityVector, IoError> {
    let (min_l, bw, packed_lens, comp) =
        parse_fsst_page_header(page.body, page.num_rows).into_io()?;
    let mut encoded_target = Vec::with_capacity(target.len());
    page.fsst.encode_one(target, &mut encoded_target);
    let tlen = encoded_target.len();
    if bw == 0 && min_l != tlen {
        let needed = page
            .num_rows
            .checked_mul(min_l)
            .ok_or_else(|| IoError::data_corruption("FSST fixed-length overflow"))?;
        if needed > comp.len() {
            exn::bail!(IoError::data_corruption("Truncated FSST row payload"));
        }
        return Ok(SelectivityVector::empty(page.num_rows));
    }
    let mut bits = MutableBitmap::new_all_unset(page.num_rows);
    for_each_fsst_row(
        min_l,
        bw,
        packed_lens,
        comp,
        page.num_rows,
        tmp_u64,
        |i, encoded| {
            if encoded.len() == tlen
                && page.initial_active.is_none_or(|s| s.is_selected(i))
                && page.nulls.is_none_or(|n| n.is_set(i))
                && encoded == encoded_target.as_slice()
            {
                bits.set(i);
            }
            Ok(true)
        },
    )
    .into_io()?;
    Ok(SelectivityVector::from_bitmap(bits.freeze()))
}

/// Evaluates `col LIKE 'prefix%'` (literal prefix with no inner wildcards) directly on FSST
/// streams, stopping as soon as `prefix.len()` bytes have been verified or on the first mismatch.
#[inline(never)]
pub fn eval_fsst_prefix_page(
    page: FsstPageRef<'_>,
    prefix: &[u8],
    tmp_u64: &mut Vec<u64>,
) -> Result<SelectivityVector, IoError> {
    let (min_l, bw, packed_lens, comp) =
        parse_fsst_page_header(page.body, page.num_rows).into_io()?;
    let mut bits = MutableBitmap::new_all_unset(page.num_rows);
    for_each_fsst_row(
        min_l,
        bw,
        packed_lens,
        comp,
        page.num_rows,
        tmp_u64,
        |i, encoded| {
            if page.initial_active.is_none_or(|s| s.is_selected(i))
                && page.nulls.is_none_or(|n| n.is_set(i))
                && page.fsst.decoded_starts_with(encoded, prefix)?
            {
                bits.set(i);
            }
            Ok(true)
        },
    )
    .into_io()?;
    Ok(SelectivityVector::from_bitmap(bits.freeze()))
}

/// Extracts a literal prefix from a SQL LIKE pattern if and only if the pattern is of the form
/// `<literal>%` with no `%`, `_`, or `\` inside `<literal>`.
pub fn literal_like_prefix(pattern: &str) -> Option<&[u8]> {
    let prefix = pattern.strip_suffix('%')?;
    if prefix.contains('%') || prefix.contains('_') || prefix.contains('\\') {
        return None;
    }
    Some(prefix.as_bytes())
}
