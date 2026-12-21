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

//! Side-effect-free selection compaction using `u64::count_ones` prefix offsets.

/// Compacts active row indices from bit-packed `mask_words` (`len` logical rows)
/// into pre-allocated `out_indices`. Returns the number of surviving rows written.
#[inline]
pub fn selection_compact(mask_words: &[u64], len: usize, out_indices: &mut [u32]) -> usize {
    if len == 0 {
        return 0;
    }
    let num_words = len.div_ceil(64);
    debug_assert!(mask_words.len() >= num_words);
    debug_assert!(out_indices.len() >= len);

    let mut out_pos = 0usize;
    for (wi, &raw_word) in mask_words.iter().take(num_words).enumerate() {
        let base = wi << 6;
        let rem = len - base;
        let word = if rem >= 64 {
            raw_word
        } else {
            raw_word & ((1u64 << rem) - 1)
        };
        if word == 0 {
            continue;
        }
        let count = word.count_ones() as usize;
        if word == u64::MAX {
            let dst = &mut out_indices[out_pos..out_pos + 64];
            let base32 = base as u32;
            for (i, slot) in dst.iter_mut().enumerate() {
                *slot = base32 + i as u32;
            }
            out_pos += 64;
            continue;
        }
        let dst = &mut out_indices[out_pos..out_pos + count];
        let mut w = word;
        let base32 = base as u32;
        for slot in dst.iter_mut() {
            let tz = w.trailing_zeros();
            *slot = base32 + tz;
            w &= w - 1;
        }
        out_pos += count;
    }
    out_pos
}

/// Compacts a single 64-lane predicate `word` starting at `base_row` into
/// `out_indices[out_pos..]`, returning the number of rows appended.
#[inline(always)]
pub fn compact_tile_mask(
    word: u64,
    base_row: u32,
    tile_len: usize,
    out_indices: &mut [u32],
    out_pos: usize,
) -> usize {
    let masked = if tile_len >= 64 {
        word
    } else {
        word & ((1u64 << tile_len) - 1)
    };
    if masked == 0 {
        return 0;
    }
    let count = masked.count_ones() as usize;
    if masked == u64::MAX {
        let dst = &mut out_indices[out_pos..out_pos + 64];
        for (i, slot) in dst.iter_mut().enumerate() {
            *slot = base_row + i as u32;
        }
        return 64;
    }
    let dst = &mut out_indices[out_pos..out_pos + count];
    let mut w = masked;
    for slot in dst.iter_mut() {
        let tz = w.trailing_zeros();
        *slot = base_row + tz;
        w &= w - 1;
    }
    count
}

/// Compacts an existing selection vector `in_sel` according to bit-packed `mask_words`
/// (one bit per element of `in_sel`) into pre-allocated `out_indices`.
#[inline]
pub fn selection_compact_from_sel(
    mask_words: &[u64],
    in_sel: &[u32],
    out_indices: &mut [u32],
) -> usize {
    let len = in_sel.len();
    if len == 0 {
        return 0;
    }
    let num_words = len.div_ceil(64);
    debug_assert!(mask_words.len() >= num_words);
    debug_assert!(out_indices.len() >= len);

    let mut out_pos = 0usize;
    for (wi, &raw_word) in mask_words.iter().take(num_words).enumerate() {
        let base = wi << 6;
        let rem = len - base;
        let word = if rem >= 64 {
            raw_word
        } else {
            raw_word & ((1u64 << rem) - 1)
        };
        if word == 0 {
            continue;
        }
        let count = word.count_ones() as usize;
        if word == u64::MAX {
            out_indices[out_pos..out_pos + 64].copy_from_slice(&in_sel[base..base + 64]);
            out_pos += 64;
            continue;
        }
        let dst = &mut out_indices[out_pos..out_pos + count];
        let mut w = word;
        for slot in dst.iter_mut() {
            let tz = w.trailing_zeros() as usize;
            *slot = in_sel[base + tz];
            w &= w - 1;
        }
        out_pos += count;
    }
    out_pos
}
