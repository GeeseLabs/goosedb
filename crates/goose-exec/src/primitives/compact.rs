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

//! Side-effect-free selection compaction using `u64::count_ones` prefix offsets and a
//! 2 KiB L1-resident branchless 8-bit lookup table for medium/dense selectivity masks.

const fn build_compact_lut() -> [[u8; 8]; 256] {
    let mut table = [[0u8; 8]; 256];
    let mut mask = 0usize;
    while mask < 256 {
        let mut pos = 0usize;
        let mut bit = 0u8;
        while bit < 8 {
            if (mask & (1usize << bit)) != 0 {
                table[mask][pos] = bit;
                pos += 1;
            }
            bit += 1;
        }
        mask += 1;
    }
    table
}

static COMPACT_LUT: [[u8; 8]; 256] = build_compact_lut();

/// Decodes set bit positions of a non-zero 64-lane `mask` into `out[..count]` once per tile.
#[inline(always)]
pub(crate) fn decode_mask_lanes(mask: u64, out: &mut [u8; 64]) -> usize {
    let count = mask.count_ones() as usize;
    if count <= 8 {
        let mut m = mask;
        let mut k = 0usize;
        while m != 0 {
            out[k] = m.trailing_zeros() as u8;
            k += 1;
            m &= m - 1;
        }
        return count;
    }
    let mut p = 0usize;
    for byte_idx in 0..8usize {
        let byte = ((mask >> (byte_idx * 8)) & 0xFF) as usize;
        let lut = COMPACT_LUT[byte];
        // Before group i at most 8*i lanes have been written. All eight
        // bytes fit, and adding a base of at most 56 cannot carry.
        let base = (byte_idx as u64) * 0x0808_0808_0808_0808;
        out[p..p + 8].copy_from_slice(&(u64::from_ne_bytes(lut) + base).to_ne_bytes());
        p += byte.count_ones() as usize;
    }
    p
}

/// Branchless 64-lane compaction into `dst` (caller guarantees `dst.len() >= word.count_ones()`).
/// For sparse masks (`count <= 8`), uses `trailing_zeros`; for medium/dense masks (`9..64`),
/// scatters 8-lane LUT vectors into a fixed stack scratch array and copies once without branches.
#[inline(always)]
fn compact_word_into(word: u64, base_row: u32, dst: &mut [u32]) -> usize {
    if word == 0 {
        return 0;
    }
    if word == u64::MAX {
        let out: &mut [u32; 64] = (&mut dst[..64]).try_into().unwrap();
        for (i, slot) in out.iter_mut().enumerate() {
            *slot = base_row + i as u32;
        }
        return 64;
    }
    let count = word.count_ones() as usize;
    if count <= 8 {
        let out = &mut dst[..count];
        let mut w = word;
        for slot in out.iter_mut() {
            let tz = w.trailing_zeros();
            *slot = base_row + tz;
            w &= w - 1;
        }
        return count;
    }
    let mut tmp = [0u32; 72];
    let mut p = 0usize;
    for byte_idx in 0..8usize {
        let byte = ((word >> (byte_idx * 8)) & 0xFF) as usize;
        let lut = COMPACT_LUT[byte];
        let b_base = base_row + (byte_idx as u32) * 8;
        let slot: &mut [u32; 8] = (&mut tmp[p..p + 8]).try_into().unwrap();
        for j in 0..8 {
            slot[j] = b_base + u32::from(lut[j]);
        }
        p += byte.count_ones() as usize;
    }
    dst[..p].copy_from_slice(&tmp[..p]);
    p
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
    compact_word_into(masked, base_row, &mut out_indices[out_pos..])
}
