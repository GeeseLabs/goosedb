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

//! Patched frame-of-reference pages (`PageEncoding::PforFastLanes1024`).
//!
//! A page stores every value as `delta = value - base` (`base` is the minimum valid value; NULL
//! slots store delta `0`). The low `bw` bits of every delta go into 1,024-lane transposed
//! bit-packing (see `fastlanes`); the few deltas wider than `bw` are exceptions whose upper bits
//! are patched in after the lanes decode, so one outlier no longer widens every row of the page.
//!
//! Body layout after the page null header (all integers little-endian):
//!
//! | Field        | Bytes                                   | Meaning                          |
//! |--------------|-----------------------------------------|----------------------------------|
//! | `base`       | 8                                       | `i64` frame of reference         |
//! | `bw`         | 1                                       | lane bit width, `0..=64`         |
//! | `exc_count`  | 2                                       | `u16` number of exceptions       |
//! | lanes        | `fastlanes_packed_len(num_rows, bw)`    | `delta & (2^bw - 1)` per row     |
//! | `exc_bw`     | 1 (only when `exc_count > 0`)           | width of `delta >> bw`           |
//! | `exc_rows`   | `2 * exc_count`                         | strictly increasing `u16` rows   |
//! | `exc_high`   | `ceil(exc_count * exc_bw / 8)`          | `delta >> bw`, LSB-first packed  |
//!
//! Without exceptions the body costs 2 bytes more than a plain frame-of-reference body of the
//! same width.

use exn::Result;

use crate::FormatError;
use crate::paged::bitpack::NullHeaderRaw;
use crate::paged::bitpack::bit_width_u64;
use crate::paged::bitpack::decode_null_header_raw;
use crate::paged::bitpack::low_bits_mask;
use crate::paged::bitpack::pack_u64_lanes;
use crate::paged::bitpack::read_packed_bits;
use crate::paged::fastlanes::FlPredicate;
use crate::paged::fastlanes::PackedLanes;
use crate::paged::fastlanes::decode_fastlanes_1024;
use crate::paged::fastlanes::eval_fastlanes_1024_cmp_words;
use crate::paged::fastlanes::fastlanes_packed_len;
use crate::paged::fastlanes::pack_fastlanes_1024;
use crate::paged::fastlanes::unpack_fastlanes_1024_selected;

/// `base` + `bw` + `exc_count`.
const PFOR_HEADER_BYTES: usize = 8 + 1 + 2;
/// Exception rows are stored as `u16`, so pages above this many rows never patch.
const MAX_PFOR_PATCHED_ROWS: usize = 1 << 16;
/// At most one exception per this many rows, which bounds the scatter work of a decode.
const ROWS_PER_EXCEPTION: usize = 16;

/// Bytes spent on `exc` exceptions whose high parts are `exc_bw` bits wide.
fn exception_bytes(exc: usize, exc_bw: usize) -> usize {
    if exc == 0 {
        0
    } else {
        1usize
            .saturating_add(exc.saturating_mul(2))
            .saturating_add(exc.saturating_mul(exc_bw).div_ceil(8))
    }
}

/// Picks the lane width minimizing the body size from `hist[w]`, the number of deltas whose bit
/// width is exactly `w`. Ties keep the wider lanes (fewer patches). Returns
/// `(bw, exceptions, total_body_bytes)`.
fn choose_bit_width_with_cost(hist: &[usize; 65], n: usize) -> (u8, usize, usize) {
    let bw_max = hist.iter().rposition(|&c| c > 0).unwrap_or(0);
    let max_exc = if n <= MAX_PFOR_PATCHED_ROWS {
        n / ROWS_PER_EXCEPTION
    } else {
        0
    };
    let size = |bw: usize, exc: usize| {
        PFOR_HEADER_BYTES
            .saturating_add(fastlanes_packed_len(n, bw as u8).unwrap_or(usize::MAX))
            .saturating_add(exception_bytes(exc, bw_max - bw))
    };
    let mut best = (bw_max, 0, size(bw_max, 0));
    let mut exc = 0usize;
    for bw in (0..bw_max).rev() {
        exc = exc.saturating_add(hist[bw + 1]);
        if exc > max_exc {
            break;
        }
        let cost = size(bw, exc);
        if cost < best.2 {
            best = (bw, exc, cost);
        }
    }
    (best.0 as u8, best.1, best.2)
}

fn choose_bit_width(hist: &[usize; 65], n: usize) -> (u8, usize) {
    let (bw, exc, _) = choose_bit_width_with_cost(hist, n);
    (bw, exc)
}

/// Appends the PFOR body of `vals` (rows `start..start + vals.len()` of `nulls`).
pub fn encode_pfor_body(vals: &[i64], is_valid: impl Fn(usize) -> bool, out: &mut Vec<u8>) {
    let valid = is_valid;
    let base = vals
        .iter()
        .enumerate()
        .filter(|&(i, _)| valid(i))
        .map(|(_, &v)| v)
        .min()
        .unwrap_or(0);
    let mut hist = [0usize; 65];
    let deltas: Vec<u64> = vals
        .iter()
        .enumerate()
        .map(|(i, &v)| {
            let d = if valid(i) {
                (v as u64).wrapping_sub(base as u64)
            } else {
                0
            };
            hist[usize::from(bit_width_u64(d))] += 1;
            d
        })
        .collect();
    let (bw, exc) = choose_bit_width(&hist, vals.len());
    out.extend_from_slice(&base.to_le_bytes());
    out.push(bw);
    out.extend_from_slice(&(exc as u16).to_le_bytes());
    pack_fastlanes_1024(&deltas, bw, out);
    if exc > 0 {
        let exc_bw = bit_width_u64(deltas.iter().fold(0, |m, &d| m.max(d >> bw)));
        out.push(exc_bw);
        let mut high = Vec::with_capacity(exc);
        for (row, &d) in deltas.iter().enumerate() {
            if d >> bw != 0 {
                out.extend_from_slice(&(row as u16).to_le_bytes());
                high.push(d >> bw);
            }
        }
        debug_assert_eq!(high.len(), exc);
        pack_u64_lanes(&high, exc_bw, out);
    }
}

/// A validated PFOR page body of `num_rows` rows.
#[derive(Clone, Copy, Debug)]
pub struct PforPage<'a> {
    base: i64,
    lanes: PackedLanes<'a>,
    exc_count: usize,
    exc_rows: &'a [u8],
    exc_high: &'a [u8],
    exc_bw: u8,
}

impl<'a> PforPage<'a> {
    pub fn parse(body: &'a [u8], num_rows: usize) -> Result<Self, FormatError> {
        let truncated = || FormatError::data_corruption("Truncated PFOR page");
        let header = body
            .first_chunk::<PFOR_HEADER_BYTES>()
            .ok_or_else(truncated)?;
        let base = i64::from_le_bytes(header[..8].try_into().unwrap());
        let bw = header[8];
        let exc_count = usize::from(u16::from_le_bytes([header[9], header[10]]));
        let lanes = PackedLanes::new(&body[PFOR_HEADER_BYTES..], num_rows, bw)?;
        let mut page = Self {
            base,
            lanes,
            exc_count,
            exc_rows: &[],
            exc_high: &[],
            exc_bw: 0,
        };
        if exc_count == 0 {
            return Ok(page);
        }
        let rest = &body[PFOR_HEADER_BYTES + lanes.byte_len()..];
        let (&exc_bw, rest) = rest.split_first().ok_or_else(truncated)?;
        if exc_count > num_rows || bw >= 64 || u32::from(bw) + u32::from(exc_bw) > 64 {
            exn::bail!(FormatError::data_corruption(
                "Invalid PFOR exception header"
            ));
        }
        let rows_len = 2 * exc_count;
        let high_len = (exc_count * usize::from(exc_bw)).div_ceil(8);
        if rest.len() < rows_len + high_len {
            exn::bail!(truncated());
        }
        page.exc_rows = &rest[..rows_len];
        page.exc_high = &rest[rows_len..rows_len + high_len];
        page.exc_bw = exc_bw;
        let mut prev = None;
        for k in 0..exc_count {
            let row = page.exc_row(k);
            if row >= num_rows || prev.is_some_and(|p| p >= row) {
                exn::bail!(FormatError::data_corruption("Invalid PFOR exception row"));
            }
            prev = Some(row);
        }
        Ok(page)
    }

    pub fn len(&self) -> usize {
        self.lanes.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn base(&self) -> i64 {
        self.base
    }

    pub fn lanes(&self) -> PackedLanes<'a> {
        self.lanes
    }

    pub fn exc_count(&self) -> usize {
        self.exc_count
    }

    fn exc_row(&self, k: usize) -> usize {
        usize::from(u16::from_le_bytes([
            self.exc_rows[2 * k],
            self.exc_rows[2 * k + 1],
        ]))
    }

    /// Row and full delta of exception `k`.
    pub fn exception(&self, k: usize) -> (usize, u64) {
        let row = self.exc_row(k);
        let bw = self.lanes.bit_width();
        let high = read_packed_bits(
            self.exc_high,
            k * usize::from(self.exc_bw),
            low_bits_mask(self.exc_bw),
        );
        // `parse` guarantees `bw < 64` and `bw + exc_bw <= 64`, so no high bit is lost.
        (row, self.lanes.get(row) | (high << bw))
    }

    pub fn exceptions(&self) -> impl Iterator<Item = (usize, u64)> + '_ {
        (0..self.exc_count).map(|k| self.exception(k))
    }

    /// Index of the exception at `row`, by binary search over the sorted exception rows.
    pub fn find_exception(&self, row: usize) -> Option<usize> {
        let (mut lo, mut hi) = (0, self.exc_count);
        while lo < hi {
            let mid = (lo + hi) / 2;
            match self.exc_row(mid).cmp(&row) {
                std::cmp::Ordering::Less => lo = mid + 1,
                std::cmp::Ordering::Greater => hi = mid,
                std::cmp::Ordering::Equal => return Some(mid),
            }
        }
        None
    }

    pub fn value(&self, delta: u64) -> i64 {
        (self.base as u64).wrapping_add(delta) as i64
    }

    /// Parses a full uncompressed `PforFastLanes1024` page (`[NullHeader][PforBody]`) without
    /// allocating, returning both the borrowed validity header and validated `PforPage`.
    pub fn parse_with_nulls(
        raw: &'a [u8],
        num_rows: usize,
    ) -> Result<(NullHeaderRaw<'a>, Self), FormatError> {
        let (nulls, body_start) = decode_null_header_raw(raw, num_rows)?;
        let page = Self::parse(&raw[body_start..], num_rows)?;
        Ok((nulls, page))
    }

    #[inline]
    pub fn bit_width(&self) -> u8 {
        self.lanes.bit_width()
    }

    #[inline]
    pub fn exc_bit_width(&self) -> u8 {
        self.exc_bw
    }

    /// Reconstructs the full delta for a single row in O(log exc_count).
    #[inline]
    pub fn get_delta(&self, row: usize) -> u64 {
        if self.exc_count > 0
            && let Some(k) = self.find_exception(row)
        {
            return self.exception(k).1;
        }
        self.lanes.get(row)
    }

    /// Reconstructs the `i64` value for a single row in O(log exc_count).
    #[inline]
    pub fn get_i64(&self, row: usize) -> i64 {
        self.value(self.get_delta(row))
    }

    /// Creates an ascending exception cursor for sequential tile-skipping scans.
    #[inline]
    pub fn exception_cursor(&self) -> PforExceptionCursor<'a> {
        PforExceptionCursor {
            page: *self,
            pos: 0,
        }
    }

    /// Unpacks 64-lane tile `tile_idx` straight into `out` (`[i64; 64]`), advancing `cursor`
    /// over only the exceptions that fall inside this tile. Returns the number of lanes decoded.
    #[inline]
    pub fn unpack_tile_i64_with_cursor(
        &self,
        tile_idx: usize,
        cursor: &mut PforExceptionCursor<'a>,
        out: &mut [i64; 64],
    ) -> usize {
        let mut deltas = [0u64; 64];
        let count = self.lanes.unpack_tile_deltas(tile_idx, &mut deltas);
        if count == 0 {
            return 0;
        }
        let tile_start = tile_idx * 64;
        cursor.patch_tile_deltas(tile_start, count, &mut deltas);
        let base = self.base as u64;
        for i in 0..count {
            out[i] = base.wrapping_add(deltas[i]) as i64;
        }
        count
    }
}

/// Ascending cursor over a [`PforPage`]'s sorted exception rows, allowing tile-skipping scans to
/// patch surviving 64-lane tiles in amortized O(1) without rescanning skipped regions.
#[derive(Clone, Copy, Debug)]
pub struct PforExceptionCursor<'a> {
    page: PforPage<'a>,
    pos: usize,
}

impl<'a> PforExceptionCursor<'a> {
    /// Advances the cursor to the first exception at or after `row_start`.
    #[inline]
    pub fn advance_to(&mut self, row_start: usize) {
        while self.pos < self.page.exc_count && self.page.exc_row(self.pos) < row_start {
            self.pos += 1;
        }
    }

    /// Patches `deltas[..tile_len]` for rows `tile_start..tile_start + tile_len`, advancing the
    /// cursor past the tile.
    #[inline]
    pub fn patch_tile_deltas(&mut self, tile_start: usize, tile_len: usize, deltas: &mut [u64]) {
        if self.pos >= self.page.exc_count {
            return;
        }
        self.advance_to(tile_start);
        let tile_end = tile_start + tile_len;
        let bw = self.page.lanes.bit_width();
        let exc_bw = usize::from(self.page.exc_bw);
        let mask = low_bits_mask(self.page.exc_bw);
        while self.pos < self.page.exc_count {
            let row = self.page.exc_row(self.pos);
            if row >= tile_end {
                break;
            }
            let high = read_packed_bits(self.page.exc_high, self.pos * exc_bw, mask);
            deltas[row - tile_start] |= high << bw;
            self.pos += 1;
        }
    }

    /// Invokes `on_exc(in_tile_lane, full_value)` for every exception in `tile_start..tile_start +
    /// tile_len`.
    #[inline]
    pub fn for_each_in_tile(
        &mut self,
        tile_start: usize,
        tile_len: usize,
        mut on_exc: impl FnMut(usize, i64),
    ) {
        if self.pos >= self.page.exc_count {
            return;
        }
        self.advance_to(tile_start);
        let tile_end = tile_start + tile_len;
        while self.pos < self.page.exc_count {
            let row = self.page.exc_row(self.pos);
            if row >= tile_end {
                break;
            }
            let (_, delta) = self.page.exception(self.pos);
            on_exc(row - tile_start, self.page.value(delta));
            self.pos += 1;
        }
    }
}

/// Decodes every row of a PFOR page body directly into `out` via `conv`.
pub fn decode_pfor_into<T: Copy>(
    body: &[u8],
    num_rows: usize,
    out: &mut [T],
    conv: impl Fn(i64) -> T + Copy,
) -> Result<(), FormatError> {
    let page = PforPage::parse(body, num_rows)?;
    decode_fastlanes_1024(page.lanes(), page.base(), out, conv)?;
    for (row, delta) in page.exceptions() {
        out[row] = conv(page.value(delta));
    }
    Ok(())
}

/// Decodes only sorted `active_rows` of a PFOR page body directly into `out` via `conv`.
pub fn decode_pfor_selected_into<T: Copy>(
    body: &[u8],
    num_rows: usize,
    active_rows: &[u32],
    out: &mut [T],
    conv: impl Fn(i64) -> T + Copy,
) -> Result<(), FormatError> {
    let page = PforPage::parse(body, num_rows)?;
    unpack_fastlanes_1024_selected(page.lanes(), page.base(), active_rows, out, conv)?;
    if page.exc_count() > 0 {
        for (slot, &row) in out.iter_mut().zip(active_rows) {
            if let Some(k) = page.find_exception(row as usize) {
                *slot = conv(page.value(page.exception(k).1));
            }
        }
    }
    Ok(())
}

/// Evaluates `pred` on every row of `page` into LSB-first 64-bit words (NULL slots unmasked),
/// patching each exception bit with the exact result on its reconstructed value.
pub fn eval_pfor_predicate_words(page: &PforPage<'_>, pred: &FlPredicate<'_>) -> Vec<u64> {
    let mut words = eval_fastlanes_1024_cmp_words(page.lanes(), page.base(), pred);
    for (row, delta) in page.exceptions() {
        let word = &mut words[row >> 6];
        let bit = 1u64 << (row & 63);
        if pred.matches(page.value(delta)) {
            *word |= bit;
        } else {
            *word &= !bit;
        }
    }
    words
}
