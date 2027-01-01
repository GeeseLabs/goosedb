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

//! Clustered run-length dictionary page encoding (`PageEncoding::DictRle = 13`).
//!
//! Wire layout after `NullHeader` (all integers little-endian):
//!
//! | Field       | Bytes                              | Meaning                                       |
//! |-------------|------------------------------------|-----------------------------------------------|
//! | `num_runs`  | 2                                  | `u16` run count (`0` only when `num_rows==0`) |
//! | `code_bw`   | 1                                  | bit width of `run_codes` (`0..=32`)           |
//! | `reserved`  | 1                                  | must be `0`                                   |
//! | `run_ends`  | `2 * num_runs`                     | strictly increasing exclusive `u16` row ends  |
//! | `run_codes` | `ceil(num_runs * code_bw / 8)`     | LSB-first bit-packed dictionary codes         |
//!
//! Supports O(log `num_runs`) binary search to any 64-lane tile or single row, plus a constant-run
//! fast path when an entire 64-lane tile falls within one run.

use exn::Result;

use crate::FormatError;
use crate::paged::BitSlice;
use crate::paged::NullHeaderRaw;
use crate::paged::SelectionWords;
use crate::paged::bitpack::bit_width_u64;
use crate::paged::bitpack::decode_null_header_raw;
use crate::paged::bitpack::low_bits_mask;
use crate::paged::bitpack::pack_u64_lanes;
use crate::paged::bitpack::read_packed_bits;

/// Maximum runs per 4,096-row page for automatic `DictRle` selection.
pub const MAX_DICT_RLE_RUNS: usize = 512;
const DICT_RLE_HEADER_BYTES: usize = 4;

/// Attempts to encode `codes` (`len <= u16::MAX`, optional validity `is_valid`) as a `DictRle`
/// page body when the page has at most [`MAX_DICT_RLE_RUNS`] runs and strictly beats a
/// `DictBitPack` body in byte length.
///
/// Null slots inherit the active run's code so isolated NULLs do not fragment clustered runs.
pub fn try_encode_dict_rle_body(
    codes: &[u32],
    has_nulls: bool,
    is_valid: impl Fn(usize) -> bool,
    bitpack_body_bytes: usize,
    out: &mut Vec<u8>,
) -> bool {
    let num_rows = codes.len();
    if num_rows == 0 || num_rows > usize::from(u16::MAX) {
        return false;
    }
    let mut run_ends: Vec<u16> = Vec::with_capacity(64);
    let mut run_codes: Vec<u64> = Vec::with_capacity(64);
    let mut cur_code: Option<u32> = None;
    let mut max_code = 0u32;

    for (i, &c) in codes.iter().enumerate() {
        let valid = !has_nulls || is_valid(i);
        if valid {
            match cur_code {
                None => {
                    cur_code = Some(c);
                    max_code = max_code.max(c);
                }
                Some(prev) if prev == c => {}
                Some(prev) => {
                    if run_ends.len() + 1 >= MAX_DICT_RLE_RUNS {
                        return false;
                    }
                    run_ends.push(i as u16);
                    run_codes.push(u64::from(prev));
                    cur_code = Some(c);
                    max_code = max_code.max(c);
                }
            }
        }
    }
    let final_code = cur_code.unwrap_or(0);
    run_ends.push(num_rows as u16);
    run_codes.push(u64::from(final_code));

    let num_runs = run_ends.len();
    if num_runs > MAX_DICT_RLE_RUNS {
        return false;
    }
    let code_bw = bit_width_u64(u64::from(max_code));
    let encoded_bytes =
        DICT_RLE_HEADER_BYTES + num_runs * 2 + (num_runs * usize::from(code_bw)).div_ceil(8);
    if encoded_bytes >= bitpack_body_bytes {
        return false;
    }

    encode_dict_rle_runs(&run_ends, &run_codes, code_bw, out);
    true
}

fn encode_dict_rle_runs(run_ends: &[u16], run_codes: &[u64], code_bw: u8, out: &mut Vec<u8>) {
    let num_runs = run_ends.len() as u16;
    out.extend_from_slice(&num_runs.to_le_bytes());
    out.push(code_bw);
    out.push(0); // reserved
    for &end in run_ends {
        out.extend_from_slice(&end.to_le_bytes());
    }
    pack_u64_lanes(run_codes, code_bw, out);
}

/// Validated zero-copy borrowed view over a `PageEncoding::DictRle` page.
#[derive(Clone, Copy, Debug)]
pub struct DictRlePage<'a> {
    nulls: NullHeaderRaw<'a>,
    num_rows: usize,
    num_runs: usize,
    code_bw: u8,
    dict_len: usize,
    run_ends: &'a [u8],
    run_codes: &'a [u8],
}

impl<'a> DictRlePage<'a> {
    /// Parses a full uncompressed `DictRle` page (`[NullHeader][DictRleBody]`).
    pub fn parse(raw: &'a [u8], num_rows: usize, dict_len: usize) -> Result<Self, FormatError> {
        let (nulls, body_start) = decode_null_header_raw(raw, num_rows)?;
        Self::parse_body_with_nulls(&raw[body_start..], nulls, num_rows, dict_len)
    }

    /// Parses a `DictRle` body after `NullHeader` has already been stripped.
    pub fn parse_body(
        body: &'a [u8],
        num_rows: usize,
        dict_len: usize,
    ) -> Result<Self, FormatError> {
        Self::parse_body_with_nulls(body, NullHeaderRaw::AllValid, num_rows, dict_len)
    }

    fn parse_body_with_nulls(
        body: &'a [u8],
        nulls: NullHeaderRaw<'a>,
        num_rows: usize,
        dict_len: usize,
    ) -> Result<Self, FormatError> {
        let Some(hdr) = body.first_chunk::<DICT_RLE_HEADER_BYTES>() else {
            exn::bail!(FormatError::data_corruption("Truncated DictRle header"));
        };
        let num_runs = usize::from(u16::from_le_bytes([hdr[0], hdr[1]]));
        let code_bw = hdr[2];
        let reserved = hdr[3];
        if reserved != 0 {
            exn::bail!(FormatError::data_corruption(
                "Non-zero reserved byte in DictRle header"
            ));
        }
        if code_bw > 16 {
            exn::bail!(FormatError::data_corruption("Invalid DictRle bit width"));
        }
        if num_rows == 0 {
            if num_runs != 0 || body.len() != DICT_RLE_HEADER_BYTES {
                exn::bail!(FormatError::data_corruption(
                    "Invalid empty DictRle page body"
                ));
            }
            return Ok(Self {
                nulls,
                num_rows: 0,
                num_runs: 0,
                code_bw,
                dict_len,
                run_ends: &[],
                run_codes: &[],
            });
        }
        if num_runs == 0
            || num_runs > MAX_DICT_RLE_RUNS
            || num_runs > num_rows
            || num_rows > usize::from(u16::MAX)
        {
            exn::bail!(FormatError::data_corruption("Invalid DictRle run count"));
        }
        let ends_bytes = num_runs
            .checked_mul(2)
            .ok_or_else(|| FormatError::data_corruption("DictRle run_ends overflow"))?;
        let codes_bytes = num_runs
            .checked_mul(usize::from(code_bw))
            .ok_or_else(|| FormatError::data_corruption("DictRle run_codes overflow"))?
            .div_ceil(8);
        let expected_len = DICT_RLE_HEADER_BYTES
            .checked_add(ends_bytes)
            .and_then(|v| v.checked_add(codes_bytes))
            .ok_or_else(|| FormatError::data_corruption("DictRle length overflow"))?;
        if body.len() < expected_len {
            exn::bail!(FormatError::data_corruption("Truncated DictRle page body"));
        }
        let run_ends = &body[DICT_RLE_HEADER_BYTES..DICT_RLE_HEADER_BYTES + ends_bytes];
        let run_codes = &body
            [DICT_RLE_HEADER_BYTES + ends_bytes..DICT_RLE_HEADER_BYTES + ends_bytes + codes_bytes];

        // Validate strictly increasing run_ends terminating at num_rows and in-bounds codes.
        let mut prev_end = 0usize;
        let mask = low_bits_mask(code_bw);
        let bw_usize = usize::from(code_bw);
        for k in 0..num_runs {
            let end = usize::from(u16::from_le_bytes([run_ends[2 * k], run_ends[2 * k + 1]]));
            if end <= prev_end || end > num_rows {
                exn::bail!(FormatError::data_corruption(
                    "Non-monotonic or out-of-range DictRle run_ends"
                ));
            }
            prev_end = end;
            let code = if code_bw == 0 {
                0usize
            } else {
                read_packed_bits(run_codes, k * bw_usize, mask) as usize
            };
            if code >= dict_len {
                exn::bail!(FormatError::data_corruption("DictRle code out of bounds"));
            }
        }
        if prev_end != num_rows {
            exn::bail!(FormatError::data_corruption(
                "DictRle final run_end does not match page num_rows"
            ));
        }

        Ok(Self {
            nulls,
            num_rows,
            num_runs,
            code_bw,
            dict_len,
            run_ends,
            run_codes,
        })
    }

    #[inline]
    pub fn nulls(&self) -> NullHeaderRaw<'a> {
        self.nulls
    }

    #[inline]
    pub fn num_rows(&self) -> usize {
        self.num_rows
    }

    #[inline]
    pub fn num_runs(&self) -> usize {
        self.num_runs
    }

    #[inline]
    pub fn code_bit_width(&self) -> u8 {
        self.code_bw
    }

    #[inline]
    pub fn dict_len(&self) -> usize {
        self.dict_len
    }

    #[inline]
    pub fn run_end(&self, run_idx: usize) -> usize {
        usize::from(u16::from_le_bytes([
            self.run_ends[2 * run_idx],
            self.run_ends[2 * run_idx + 1],
        ]))
    }

    #[inline]
    pub fn run_range(&self, run_idx: usize) -> (usize, usize) {
        let start = if run_idx == 0 {
            0
        } else {
            self.run_end(run_idx - 1)
        };
        (start, self.run_end(run_idx))
    }

    #[inline]
    pub fn run_code(&self, run_idx: usize) -> u32 {
        if self.code_bw == 0 {
            0
        } else {
            read_packed_bits(
                self.run_codes,
                run_idx * usize::from(self.code_bw),
                low_bits_mask(self.code_bw),
            ) as u32
        }
    }

    /// Locates the run containing `row_idx` in O(log `num_runs`) binary search.
    #[inline]
    pub fn find_run(&self, row_idx: usize) -> usize {
        let (mut lo, mut hi) = (0usize, self.num_runs);
        while lo < hi {
            let mid = (lo + hi) / 2;
            if self.run_end(mid) <= row_idx {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        lo
    }

    /// Returns the dictionary code at `row_idx` in O(log `num_runs`).
    #[inline]
    pub fn get_code(&self, row_idx: usize) -> u32 {
        debug_assert!(row_idx < self.num_rows);
        let r = self.find_run(row_idx);
        self.run_code(r)
    }

    /// Constant-run fast path: returns `Some(dict_code)` if every row of 64-lane tile `tile_idx`
    /// falls inside a single run.
    #[inline]
    pub fn tile_constant_code(&self, tile_idx: usize) -> Option<u32> {
        let start = tile_idx.saturating_mul(64);
        if start >= self.num_rows {
            return None;
        }
        let end = (start + 64).min(self.num_rows);
        let r = self.find_run(start);
        (self.run_end(r) >= end).then(|| self.run_code(r))
    }

    /// Unpacks 64-lane tile `tile_idx` into `out` (`[u32; 64]`), returning decoded lane count.
    #[inline]
    pub fn unpack_tile_codes(&self, tile_idx: usize, out: &mut [u32; 64]) -> usize {
        let start = tile_idx.saturating_mul(64);
        if start >= self.num_rows {
            return 0;
        }
        let count = (self.num_rows - start).min(64);
        let end = start + count;
        let mut r = self.find_run(start);
        let mut pos = start;
        while pos < end {
            let run_end = self.run_end(r).min(end);
            let code = self.run_code(r);
            out[pos - start..run_end - start].fill(code);
            pos = run_end;
            r += 1;
        }
        count
    }

    /// Unpacks all `num_rows` dictionary codes into `out` (`out.len() == num_rows`).
    pub fn decode_all_into(&self, out: &mut [u32]) {
        debug_assert_eq!(out.len(), self.num_rows);
        let mut start = 0usize;
        for r in 0..self.num_runs {
            let end = self.run_end(r);
            out[start..end].fill(self.run_code(r));
            start = end;
        }
    }

    /// Unpacks only sorted `active_rows` into `out` (`out.len() == active_rows.len()`).
    pub fn decode_selected_into(&self, active_rows: &[u32], out: &mut [u32]) {
        debug_assert_eq!(out.len(), active_rows.len());
        let mut run = 0usize;
        for (slot, &row) in out.iter_mut().zip(active_rows) {
            let r_usize = row as usize;
            if run < self.num_runs && self.run_end(run) <= r_usize {
                if run + 1 < self.num_runs && self.run_end(run + 1) > r_usize {
                    run += 1;
                } else {
                    run = self.find_run(r_usize);
                }
            }
            *slot = self.run_code(run);
        }
    }

    /// Evaluates a per-dictionary-code predicate bitmap `mask` directly on runs into 64-bit
    /// selection words, intersected with `nulls` and optional `active_bm` / `sparse_rows`.
    pub fn select_matching_words(
        &self,
        mask: &[bool],
        nulls: Option<BitSlice<'_>>,
        active_bm: Option<BitSlice<'_>>,
        sparse_rows: Option<&[u32]>,
    ) -> SelectionWords {
        let nwords = self.num_rows.div_ceil(64);
        let mut words = vec![0u64; nwords];
        if let Some(rows) = sparse_rows {
            let mut run = 0usize;
            for &row in rows {
                let r = row as usize;
                if nulls.is_some_and(|n| !n.is_set(r)) {
                    continue;
                }
                if run < self.num_runs && self.run_end(run) <= r {
                    run = self.find_run(r);
                }
                let code = self.run_code(run) as usize;
                if mask.get(code).copied().unwrap_or(false) {
                    words[r >> 6] |= 1u64 << (r & 63);
                }
            }
            return SelectionWords::from_words(words, self.num_rows);
        }

        let mut start = 0usize;
        for r in 0..self.num_runs {
            let end = self.run_end(r);
            let code = self.run_code(r) as usize;
            if mask.get(code).copied().unwrap_or(false) {
                set_bit_range(&mut words, start, end);
            }
            start = end;
        }
        if let Some(n) = nulls {
            for (w, word) in words.iter_mut().enumerate() {
                *word &= bit_slice_word(n, w, self.num_rows);
            }
        }
        if let Some(a) = active_bm {
            for (w, word) in words.iter_mut().enumerate() {
                *word &= bit_slice_word(a, w, self.num_rows);
            }
        }
        SelectionWords::from_words(words, self.num_rows)
    }
}

fn set_bit_range(words: &mut [u64], start: usize, end: usize) {
    if start >= end {
        return;
    }
    let w_start = start >> 6;
    let w_end = (end - 1) >> 6;
    let lo_mask = u64::MAX << (start & 63);
    let hi_bits = end & 63;
    let hi_mask = if hi_bits == 0 {
        u64::MAX
    } else {
        (1u64 << hi_bits) - 1
    };
    if w_start == w_end {
        words[w_start] |= lo_mask & hi_mask;
    } else {
        words[w_start] |= lo_mask;
        for w in &mut words[w_start + 1..w_end] {
            *w = u64::MAX;
        }
        words[w_end] |= hi_mask;
    }
}

fn bit_slice_word(slice: BitSlice<'_>, word_idx: usize, num_rows: usize) -> u64 {
    let start = word_idx * 64;
    let count = num_rows.saturating_sub(start).min(64);
    let mut w = 0u64;
    for i in 0..count {
        if slice.is_set(start + i) {
            w |= 1u64 << i;
        }
    }
    w
}
