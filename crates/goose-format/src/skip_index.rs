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
//!   pages holding a matching code.
//! - Stripe-level Split-Block Bloom Filters (256-bit blocks, XXH3-64 hashes) over the non-null
//!   values of a selective column let planning skip a whole stripe when every probed literal
//!   misses.

use bytes::Bytes;

/// Byte width of one Split-Block Bloom Filter block (256 bits = 8 x `u32`).
const SBBF_BLOCK_BYTES: usize = 32;

/// Parquet-compatible 256-bit Split-Block Bloom Filter over a contiguous byte slice.
pub struct Sbbf256<B>(B);

impl<B: AsRef<[u8]>> Sbbf256<B> {
    /// Each block must be complete and addressable by the upper 32 hash bits.
    fn new(bytes: B) -> Option<Self> {
        let len = bytes.as_ref().len();
        let blocks = u32::try_from(len / SBBF_BLOCK_BYTES).ok()?;
        (blocks != 0 && len.is_multiple_of(SBBF_BLOCK_BYTES)).then_some(Self(bytes))
    }

    #[inline]
    fn probe(&self, hash: u64) -> (usize, [u32; 8]) {
        const SALT: [u32; 8] = [
            0x47b6_137b,
            0x4497_4d91,
            0x8824_ad5b,
            0xa2b7_289d,
            0x7054_95c7,
            0x2df1_424b,
            0x9efc_4947,
            0x5c6b_fb31,
        ];
        let blocks = self.0.as_ref().len() / SBBF_BLOCK_BYTES;
        let index = (((hash >> 32) * blocks as u64) >> 32) as usize;
        let bits = SALT.map(|salt| 1u32 << ((hash as u32).wrapping_mul(salt) >> 27));
        (index, bits)
    }

    #[inline]
    fn might_contain(&self, hash: u64) -> bool {
        let (index, bits) = self.probe(hash);
        let (blocks, _) = self.0.as_ref().as_chunks::<SBBF_BLOCK_BYTES>();
        let (words, _) = blocks[index].as_chunks::<4>();
        words
            .iter()
            .zip(bits)
            .all(|(word, bit)| u32::from_le_bytes(*word) & bit != 0)
    }
}

impl<B: AsRef<[u8]> + AsMut<[u8]>> Sbbf256<B> {
    #[inline]
    fn insert(&mut self, hash: u64) {
        let (index, bits) = self.probe(hash);
        let (blocks, _) = self.0.as_mut().as_chunks_mut::<SBBF_BLOCK_BYTES>();
        let (words, _) = blocks[index].as_chunks_mut::<4>();
        for (word, bit) in words.iter_mut().zip(bits) {
            *word = (u32::from_le_bytes(*word) | bit).to_le_bytes();
        }
    }
}

/// Largest dictionary that receives a page-level inverted bitmap.
pub(crate) const MAX_PAGE_DICT_MASK_CODES: usize = 4_096;
/// Upper bound on one column chunk's page-level dictionary bitmap.
pub(crate) const MAX_PAGE_DICT_MASK_BYTES: usize = 4 << 10;
const MIN_PAGE_DICT_MASK_BUCKETS: usize = 64;

const BLOOM_VERSION: u8 = 1;
const BLOOM_HASH_XXH3_64: u8 = 1;
const BLOOM_HEADER_BYTES: usize = 8;
const BLOOM_BLOCK_BITS: usize = SBBF_BLOCK_BYTES * 8;
const BLOOM_BITS_PER_KEY: usize = 10;
const BLOOM_MIN_BITS_PER_KEY: usize = 8;
const MAX_BLOOM_BLOCKS: usize = 8_192;
pub(crate) const MAX_BLOOM_KEYS: usize =
    MAX_BLOOM_BLOCKS * BLOOM_BLOCK_BITS / BLOOM_MIN_BITS_PER_KEY;
pub(crate) const MAX_BLOOM_FILTER_BYTES: usize =
    BLOOM_HEADER_BYTES + MAX_BLOOM_BLOCKS * SBBF_BLOCK_BYTES;
const MIN_BLOOM_VALUES: usize = 1_024;
const MIN_BLOOM_DICT_KEYS: usize = 32;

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

#[inline]
fn page_dict_mask_row(code: usize, rows: usize, dict_len: usize) -> usize {
    if rows == dict_len {
        code
    } else {
        code & (rows - 1)
    }
}

/// Builds the code-major page bitmap for a dictionary-encoded column chunk.
pub fn build_page_dict_masks_with(
    codes: &[u32],
    is_valid: impl Fn(usize) -> bool,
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
        if !is_valid(row) {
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

/// Distinct dictionary entries are already deduplicated. Hash them directly into the blocks.
pub(crate) fn build_stripe_bloom(
    non_null: u64,
    hashes: impl ExactSizeIterator<Item = u64>,
) -> Option<Bytes> {
    (non_null >= MIN_BLOOM_VALUES as u64
        && (MIN_BLOOM_DICT_KEYS..=MAX_BLOOM_KEYS).contains(&hashes.len()))
    .then(|| encode_bloom(hashes))
}

/// Encodes a set of distinct XXH3-64 hashes into a `.goose` Split-Block Bloom Filter.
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

/// Parses a `.goose` Split-Block Bloom Filter header and returns a read-only filter view.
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

/// Builds a stripe Bloom filter for a non-dictionary [`crate::paged::ColumnInput`] of a
/// Bloom-supported type (`Int32`, `Date32`, `Int64`, `UInt64`, `Decimal128`, `Utf8`, `Binary`).
pub fn build_column_bloom(input: &crate::paged::ColumnInput<'_>) -> Option<Bytes> {
    use std::collections::HashSet;

    use hashcrew::xxhash::xxh3_64;

    use crate::paged::ColumnInput;

    fn collect_bloom(
        rows: usize,
        nulls: Option<crate::paged::BitSlice<'_>>,
        non_null: usize,
        mut hash_at: impl FnMut(usize) -> u64,
    ) -> Option<Bytes> {
        let mut hashes = HashSet::with_capacity(non_null.min(MAX_BLOOM_KEYS + 1));
        for row in 0..rows {
            if nulls.is_some_and(|b| !b.is_set(row)) {
                continue;
            }
            hashes.insert(hash_at(row));
            if hashes.len() > MAX_BLOOM_KEYS {
                return None;
            }
        }
        (hashes.len() >= 2).then(|| encode_bloom(hashes.into_iter()))
    }

    let nulls = input.nulls();
    let rows = input.len();
    let non_null = nulls.map_or(rows, |b| b.count_ones());
    if non_null < MIN_BLOOM_VALUES {
        return None;
    }
    match input {
        ColumnInput::Int32 { values, .. } | ColumnInput::Date32 { values, .. } => {
            collect_bloom(rows, nulls, non_null, |r| {
                xxh3_64(&i64::from(values[r]).to_le_bytes())
            })
        }
        ColumnInput::Int64 { values, .. } => {
            collect_bloom(rows, nulls, non_null, |r| xxh3_64(&values[r].to_le_bytes()))
        }
        ColumnInput::UInt64 { values, .. } => {
            collect_bloom(rows, nulls, non_null, |r| xxh3_64(&values[r].to_le_bytes()))
        }
        ColumnInput::Decimal128 { values, .. } => {
            collect_bloom(rows, nulls, non_null, |r| xxh3_64(&values[r].to_le_bytes()))
        }
        ColumnInput::Utf8 { get, .. } | ColumnInput::Binary { get, .. } => {
            collect_bloom(rows, nulls, non_null, |r| xxh3_64(get.get(r)))
        }
        _ => None,
    }
}

/// Returns `true` when `.goose` builds and probes stripe Bloom filters for `field`.
pub fn bloom_supported_field(field: &crate::schema::GooseField) -> bool {
    use crate::schema::GooseLogicalType;
    use crate::schema::PhysicalType;

    matches!(
        (field.physical_type, &field.logical_type),
        (
            PhysicalType::Int64,
            GooseLogicalType::Int {
                bit_width: 32 | 64,
                is_signed: true,
            } | GooseLogicalType::None
                | GooseLogicalType::Date
                | GooseLogicalType::Decimal { .. }
        ) | (PhysicalType::UInt64, _)
            | (PhysicalType::Int128, GooseLogicalType::Decimal { .. })
            | (
                PhysicalType::Binary,
                GooseLogicalType::Utf8 | GooseLogicalType::None
            )
    )
}

/// Computes the canonical xxh3_64 Bloom probe hash for a portable literal scalar.
pub fn hash_format_scalar(value: crate::pruning::FormatScalarRef<'_>) -> Option<u64> {
    use hashcrew::xxhash::xxh3_64;

    use crate::pruning::FormatScalarRef;

    Some(match value {
        FormatScalarRef::Int32(v) | FormatScalarRef::Date32(v) => {
            xxh3_64(&i64::from(v).to_le_bytes())
        }
        FormatScalarRef::Int64(v) => xxh3_64(&v.to_le_bytes()),
        FormatScalarRef::UInt64(v) => xxh3_64(&v.to_le_bytes()),
        FormatScalarRef::Decimal128(v, ..) => xxh3_64(&v.to_le_bytes()),
        FormatScalarRef::Utf8(s) => xxh3_64(s.as_bytes()),
        FormatScalarRef::Binary(b) => xxh3_64(b),
        _ => return None,
    })
}

/// Returns `true` when `filter` decodes cleanly and at least one probe set has every probe hash
/// absent from the Bloom filter.
pub fn bloom_excludes_probe_sets<I, J>(filter: &[u8], probe_sets: I) -> bool
where
    I: IntoIterator<Item = J>,
    J: IntoIterator<Item = Option<u64>>,
{
    let Some(bf) = decode_bloom(filter) else {
        return false;
    };
    probe_sets.into_iter().any(|set| {
        set.into_iter()
            .all(|h| h.is_some_and(|h| !bf.might_contain(h)))
    })
}
