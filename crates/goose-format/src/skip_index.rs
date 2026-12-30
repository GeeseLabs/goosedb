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

//! Optional advisory skip indexes referenced from the `StripeBatch` catalog metadata.
//!
//! - Page-level dictionary inverted bitmaps map each dictionary code of a `DictBitPack` column
//!   chunk to the set of pages that contain it, so an equality or `IN` predicate reads only the
//!   pages holding a matching code. A dictionary too large for one bitmap row per code maps each
//!   code to row `code & (buckets - 1)` of a power-of-two bucket count instead; a bucket row is the
//!   union of its codes' pages, so it can only over-select pages. A reader tells the two layouts
//!   apart by the bitmap length alone. The bitmaps are at most a few KiB per chunk and live in the
//!   data area after their stripe's Bloom filters; the catalog keeps only a checksummed span per
//!   chunk, so opening a file, counting rows or scanning without a NULL-rejecting predicate on a
//!   dictionary column reads none of their bytes.
//! - Stripe-level Split-Block Bloom Filters over the non-null values of a selective column let
//!   planning skip a whole stripe when every probed literal misses. The filters live in the data
//!   area after their stripe's column chunks, and the catalog keeps only a checksummed span per
//!   chunk, so opening a file or planning a scan without equality or `IN` predicates reads none of
//!   their bytes.
//!
//! Both are advisory: readers that predate them read files identically, and a reader that finds an
//! entry whose size or checksum does not match falls back to reading every page or stripe.

use std::borrow::Cow;
use std::collections::HashSet;

use bytes::Bytes;
use goose_function::predicate::EarlyPredicate;
use goose_function::predicate::MAX_BLOOM_PROBES;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::hash::hash_bytes;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::runtime_filter::SBBF_BLOCK_BYTES;
use goose_vector::runtime_filter::Sbbf256;

/// Largest dictionary that receives a page-level inverted bitmap.
pub(crate) const MAX_PAGE_DICT_MASK_CODES: usize = 4_096;
/// Upper bound on one column chunk's page-level dictionary bitmap, which keeps the read that a
/// filtered scan adds for it small. Readers treat a longer span as absent.
pub(crate) const MAX_PAGE_DICT_MASK_BYTES: usize = 4 << 10;
/// Fewest bucket rows a bucketed page-level bitmap has. With fewer, each row unions so many codes
/// that it rarely skips a page, so no bitmap is written.
const MIN_PAGE_DICT_MASK_BUCKETS: usize = 64;

const BLOOM_VERSION: u8 = 1;
const BLOOM_HASH_XXH3_64: u8 = 1;
const BLOOM_HEADER_BYTES: usize = 8;
const BLOOM_BLOCK_BITS: usize = SBBF_BLOCK_BYTES * 8;
/// Sizing target for a new filter.
const BLOOM_BITS_PER_KEY: usize = 10;
/// A filter that would fall below this density after hitting `MAX_BLOOM_BLOCKS` is not written.
const BLOOM_MIN_BITS_PER_KEY: usize = 8;
/// 256 KiB of filter blocks per column chunk.
const MAX_BLOOM_BLOCKS: usize = 8_192;
pub(crate) const MAX_BLOOM_KEYS: usize =
    MAX_BLOOM_BLOCKS * BLOOM_BLOCK_BITS / BLOOM_MIN_BITS_PER_KEY;
/// Largest encoded filter: the header and `MAX_BLOOM_BLOCKS` blocks.
pub(crate) const MAX_BLOOM_FILTER_BYTES: usize =
    BLOOM_HEADER_BYTES + MAX_BLOOM_BLOCKS * SBBF_BLOCK_BYTES;
/// Smaller chunks are cheap to scan and their zone maps are already tight.
const MIN_BLOOM_VALUES: usize = 1_024;
/// Smaller dictionaries already provide a cheap exact membership test.
const MIN_BLOOM_DICT_KEYS: usize = 32;

/// Number of bitmap rows for a dictionary of `dict_len` codes over pages of `stride` bitmap bytes:
/// one row per code when that fits the size bounds, otherwise the largest power-of-two bucket
/// count that does, or `None` when that leaves fewer than `MIN_PAGE_DICT_MASK_BUCKETS` buckets.
fn page_dict_mask_rows(dict_len: usize, stride: usize) -> Option<usize> {
    if dict_len <= MAX_PAGE_DICT_MASK_CODES
        && dict_len.checked_mul(stride)? <= MAX_PAGE_DICT_MASK_BYTES
    {
        return Some(dict_len);
    }
    let fit = MAX_PAGE_DICT_MASK_CODES.min(MAX_PAGE_DICT_MASK_BYTES / stride);
    let buckets = 1usize << fit.checked_ilog2()?;
    (buckets >= MIN_PAGE_DICT_MASK_BUCKETS && buckets < dict_len).then_some(buckets)
}

/// Bitmap row that holds `code` when the bitmap has `rows` rows for `dict_len` codes.
#[inline]
fn page_dict_mask_row(code: usize, rows: usize, dict_len: usize) -> usize {
    if rows == dict_len {
        code
    } else {
        code & (rows - 1)
    }
}

/// Builds the code-major page bitmap for a dictionary-encoded column chunk, bucketing codes when
/// the dictionary is too large for one row per code. Returns `None` when the chunk has one page,
/// its dictionary is empty, a code is out of range, or even the bucketed bitmap would be too
/// coarse to skip pages.
pub(crate) fn build_page_dict_masks(
    codes: &[u32],
    nulls: Option<&Bitmap>,
    page_rows: usize,
    dict_len: usize,
) -> Option<Bytes> {
    let page_rows = page_rows.max(1);
    let num_pages = codes.len().div_ceil(page_rows);
    if num_pages < 2 || dict_len == 0 {
        return None;
    }
    let stride = num_pages.div_ceil(8);
    let rows = page_dict_mask_rows(dict_len, stride)?;
    let mut out = vec![0u8; rows * stride];
    for (row, &code) in codes.iter().enumerate() {
        if nulls.is_some_and(|b| !b.is_set(row)) {
            continue;
        }
        let code = code as usize;
        if code >= dict_len {
            return None;
        }
        let page = row / page_rows;
        out[page_dict_mask_row(code, rows, dict_len) * stride + page / 8] |= 1 << (page % 8);
    }
    Some(Bytes::from(out))
}

/// Returns, per page, whether the page may hold any dictionary code selected by `dict_mask`.
/// Returns `None` when the bitmap length is neither `dict_mask.len() * ceil(num_pages / 8)` nor a
/// bucketed layout: a power-of-two count of at least `MIN_PAGE_DICT_MASK_BUCKETS` rows that is
/// smaller than the dictionary.
pub fn pages_with_selected_codes(
    masks: &[u8],
    dict_mask: &[bool],
    num_pages: usize,
) -> Option<Vec<bool>> {
    let stride = num_pages.div_ceil(8);
    if stride == 0 || !masks.len().is_multiple_of(stride) {
        return None;
    }
    let rows = masks.len() / stride;
    let dict_len = dict_mask.len();
    if rows != dict_len
        && !(rows >= MIN_PAGE_DICT_MASK_BUCKETS && rows.is_power_of_two() && rows < dict_len)
    {
        return None;
    }
    let mut union = vec![0u8; stride];
    for (code, _) in dict_mask
        .iter()
        .enumerate()
        .filter(|&(_, &selected)| selected)
    {
        let start = page_dict_mask_row(code, rows, dict_len) * stride;
        for (acc, &bits) in union.iter_mut().zip(&masks[start..start + stride]) {
            *acc |= bits;
        }
    }
    Some(
        (0..num_pages)
            .map(|p| union[p / 8] & (1 << (p % 8)) != 0)
            .collect(),
    )
}

/// True when every predicate is false for a NULL value, so a NULL row can never be selected.
pub fn predicates_reject_nulls(preds: &[EarlyPredicate]) -> bool {
    !preds.is_empty()
        && preds.iter().all(|p| match p {
            EarlyPredicate::IsNull => false,
            EarlyPredicate::Cmp { op, .. } => op.is_comparison(),
            EarlyPredicate::IsNotNull
            | EarlyPredicate::Runtime(_)
            | EarlyPredicate::Between { .. }
            | EarlyPredicate::InSet(_)
            | EarlyPredicate::Like(_)
            | EarlyPredicate::NotLike(_) => true,
        })
}

fn bloom_supported(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Int32
            | DataType::Date32
            | DataType::Int64
            | DataType::UInt64
            | DataType::Decimal(..)
            | DataType::Utf8
            | DataType::Binary
    )
}

/// Hashes the non-null value at `row` in its canonical byte form: little-endian `i64` (`Int32`
/// and `Date32` values widened to their physical `Int64` storage), `u64` or `i128` (decimal
/// mantissa), or the raw UTF-8/binary bytes.
fn hash_row(data_type: &DataType, flat: &FlatVector, row: usize) -> Option<u64> {
    Some(match (data_type, flat) {
        (DataType::Int32, FlatVector::Int32 { values, .. })
        | (DataType::Date32, FlatVector::Date32 { values, .. }) => {
            hash_bytes(&i64::from(values.as_slice()[row]).to_le_bytes())
        }
        (DataType::Int64, FlatVector::Int64 { values, .. }) => {
            hash_bytes(&values.as_slice()[row].to_le_bytes())
        }
        (DataType::UInt64, FlatVector::UInt64 { values, .. }) => {
            hash_bytes(&values.as_slice()[row].to_le_bytes())
        }
        (DataType::Decimal(..), FlatVector::Decimal128 { values, .. }) => {
            hash_bytes(&values.as_slice()[row].to_le_bytes())
        }
        (DataType::Utf8, FlatVector::Utf8 { views, buffers, .. }) => {
            hash_bytes(views.as_slice()[row].as_bytes(buffers))
        }
        (DataType::Binary, FlatVector::Binary { views, buffers, .. }) => {
            hash_bytes(views.as_slice()[row].0.as_bytes(buffers))
        }
        _ => return None,
    })
}

/// Hashes a normalized probe exactly as [`hash_row`] hashes an equal column value.
fn hash_literal(value: &ScalarValue) -> Option<u64> {
    Some(match value {
        ScalarValue::Int32(v) | ScalarValue::Date32(v) => hash_bytes(&i64::from(*v).to_le_bytes()),
        ScalarValue::Int64(v) => hash_bytes(&v.to_le_bytes()),
        ScalarValue::UInt64(v) => hash_bytes(&v.to_le_bytes()),
        ScalarValue::Decimal128(v, ..) => hash_bytes(&v.to_le_bytes()),
        ScalarValue::Utf8(s) => hash_bytes(s.as_bytes()),
        ScalarValue::Binary(b) => hash_bytes(b),
        _ => return None,
    })
}

/// Builds a stripe Bloom filter for a non-dictionary column chunk of a supported type when it has
/// at least `MIN_BLOOM_VALUES` non-null values and few enough distinct values to keep
/// `BLOOM_MIN_BITS_PER_KEY` within `MAX_BLOOM_BLOCKS`.
pub(crate) fn build_flat_bloom(
    data_type: &DataType,
    flat: &FlatVector,
    nulls: Option<&Bitmap>,
) -> Option<Bytes> {
    if !bloom_supported(data_type) {
        return None;
    }
    let rows = flat.len();
    let non_null = nulls.map_or(rows, Bitmap::count_ones);
    if non_null < MIN_BLOOM_VALUES {
        return None;
    }
    let mut hashes = HashSet::with_capacity(non_null.min(MAX_BLOOM_KEYS + 1));
    for row in 0..rows {
        if nulls.is_some_and(|b| !b.is_set(row)) {
            continue;
        }
        hashes.insert(hash_row(data_type, flat, row)?);
        if hashes.len() > MAX_BLOOM_KEYS {
            return None;
        }
    }
    if hashes.len() < 2 {
        return None;
    }
    Some(encode_bloom(hashes.into_iter()))
}

/// Distinct dictionary entries are already deduplicated. Hash them directly into the blocks.
pub(crate) fn build_stripe_bloom(
    non_null: u64,
    hashes: impl ExactSizeIterator<Item = u64>,
) -> Option<Bytes> {
    (non_null >= MIN_BLOOM_VALUES as u64
        && (MIN_BLOOM_DICT_KEYS..=MAX_BLOOM_KEYS).contains(&hashes.len()))
    .then(|| encode_bloom(hashes))
}

fn encode_bloom(hashes: impl ExactSizeIterator<Item = u64>) -> Bytes {
    let num_blocks = (hashes.len() * BLOOM_BITS_PER_KEY)
        .div_ceil(BLOOM_BLOCK_BITS)
        .clamp(1, MAX_BLOOM_BLOCKS);
    let mut out = vec![0; BLOOM_HEADER_BYTES + num_blocks * SBBF_BLOCK_BYTES];
    out[0] = BLOOM_VERSION;
    out[1] = BLOOM_HASH_XXH3_64;
    out[4..8].copy_from_slice(&(num_blocks as u32).to_le_bytes());
    let mut filter = Sbbf256::new(&mut out[BLOOM_HEADER_BYTES..]).expect("bounded whole blocks");
    for hash in hashes {
        filter.insert(hash);
    }
    Bytes::from(out)
}

fn decode_bloom(filter: &[u8]) -> Option<Sbbf256<&[u8]>> {
    let (header, body) = filter.split_first_chunk::<BLOOM_HEADER_BYTES>()?;
    if header[0] != BLOOM_VERSION || header[1] != BLOOM_HASH_XXH3_64 {
        return None;
    }
    let num_blocks = u32::from_le_bytes([header[4], header[5], header[6], header[7]]) as usize;
    if num_blocks > MAX_BLOOM_BLOCKS || body.len() != num_blocks * SBBF_BLOCK_BYTES {
        return None;
    }
    Sbbf256::new(body)
}

fn bloom_candidates<'a>(
    data_type: &'a DataType,
    preds: &'a [EarlyPredicate],
) -> impl Iterator<Item = Cow<'a, [ScalarValue]>> {
    let eligible = bloom_supported(data_type) && predicates_reject_nulls(preds);
    let candidates = if eligible { preds } else { &[] };
    candidates
        .iter()
        .filter_map(move |pred| pred.bloom_probes(data_type, MAX_BLOOM_PROBES))
}

/// True when a filter of a `data_type` column could prune a stripe for `preds`: the type is
/// supported, no predicate can select NULL rows, and some conjunct is an equality or a bounded
/// `IN` list. Planning reads a stripe's filter only when this holds.
pub fn bloom_can_prune(data_type: &DataType, preds: &[EarlyPredicate]) -> bool {
    bloom_candidates(data_type, preds).next().is_some()
}

/// True when some conjunct is an equality or `IN` list whose every literal is definitely absent
/// from the stripe. Never prunes when a predicate can select NULL rows, the type is unsupported,
/// a literal does not convert exactly, or the filter is malformed.
pub fn bloom_excludes(filter: &[u8], data_type: &DataType, preds: &[EarlyPredicate]) -> bool {
    let Some(filter) = decode_bloom(filter) else {
        return false;
    };
    bloom_candidates(data_type, preds).any(|values| {
        values
            .iter()
            .all(|v| hash_literal(v).is_some_and(|h| !filter.might_contain(h)))
    })
}
