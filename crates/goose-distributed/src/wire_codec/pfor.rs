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

//! Patched frame-of-reference over FastLanes-1024 transposed bit-packing for
//! distributed shuffle wire columns.

use exn::Result;
use goose_vector::Bitmap;
use goose_vector::VectorError;

use crate::wire_codec::bitpack::bit_width_u64;
use crate::wire_codec::bitpack::low_bits_mask;
use crate::wire_codec::bitpack::pack_u64_lanes;
use crate::wire_codec::bitpack::read_packed_bits;

/// Values per FastLanes transposed block.
const FL_BLOCK: usize = 1024;
/// Independent `u64` lanes per FastLanes block.
const FL_LANES: usize = 16;
/// Values held by each lane of a FastLanes block.
const FL_LANE_ROWS: usize = FL_BLOCK / FL_LANES;
/// Bytes of one full FastLanes block per bit of width.
const FL_BLOCK_BYTES_PER_BIT: usize = FL_BLOCK / 8;

/// `base` + `bw` + `exc_count`.
const PFOR_HEADER_BYTES: usize = 8 + 1 + 2;
/// Exception rows are stored as `u16`, so wire chunks above this many rows never patch.
pub(crate) const MAX_PFOR_PATCHED_ROWS: usize = 1 << 16;
/// At most one exception per this many rows, bounding scatter work on decode.
const ROWS_PER_EXCEPTION: usize = 16;

fn fastlanes_packed_len(n: usize, bw: u8) -> Option<usize> {
    let bw = usize::from(bw);
    let full = (n / FL_BLOCK).checked_mul(bw * FL_BLOCK_BYTES_PER_BIT)?;
    full.checked_add(((n % FL_BLOCK) * bw).div_ceil(8))
}

fn pack_fastlanes_1024(vals: &[u64], bw: u8, out: &mut Vec<u8>) {
    debug_assert!(bw <= 64);
    if bw == 0 {
        return;
    }
    let bw_bits = usize::from(bw);
    let mask = low_bits_mask(bw);
    out.reserve(fastlanes_packed_len(vals.len(), bw).unwrap_or(0));
    let (blocks, tail) = vals.as_chunks::<FL_BLOCK>();
    let mut words = [0u64; FL_BLOCK];
    for block in blocks {
        let words = &mut words[..bw_bits * FL_LANES];
        words.fill(0);
        for (r, row) in block.as_chunks::<FL_LANES>().0.iter().enumerate() {
            let bit = r * bw_bits;
            let k = bit / 64 * FL_LANES;
            let off = (bit % 64) as u32;
            for (w, &v) in words[k..k + FL_LANES].iter_mut().zip(row) {
                *w |= (v & mask) << off;
            }
            if off as usize + bw_bits > 64 {
                for (w, &v) in words[k + FL_LANES..k + 2 * FL_LANES].iter_mut().zip(row) {
                    *w |= (v & mask) >> (64 - off);
                }
            }
        }
        for w in words.iter() {
            out.extend_from_slice(&w.to_le_bytes());
        }
    }
    pack_u64_lanes(tail, bw, out);
}

#[inline(always)]
fn lane_row(words: &[[u8; 8]], bw: usize, mask: u64, r: usize) -> [u64; FL_LANES] {
    let bit = r * bw;
    let k = bit / 64 * FL_LANES;
    let off = (bit % 64) as u32;
    let lo: &[[u8; 8]; FL_LANES] = (&words[k..k + FL_LANES]).try_into().unwrap();
    let mut row = [0u64; FL_LANES];
    if off as usize + bw <= 64 {
        for i in 0..FL_LANES {
            row[i] = (u64::from_le_bytes(lo[i]) >> off) & mask;
        }
    } else {
        let hi: &[[u8; 8]; FL_LANES] = (&words[k + FL_LANES..k + 2 * FL_LANES]).try_into().unwrap();
        let spill = 64 - off;
        for i in 0..FL_LANES {
            row[i] =
                ((u64::from_le_bytes(lo[i]) >> off) | (u64::from_le_bytes(hi[i]) << spill)) & mask;
        }
    }
    row
}

#[derive(Clone, Copy, Debug)]
struct PackedLanes<'a> {
    src: &'a [u8],
    n: usize,
    bw: u8,
}

impl<'a> PackedLanes<'a> {
    fn new(src: &'a [u8], n: usize, bw: u8) -> Result<Self, VectorError> {
        if bw > 64 {
            exn::bail!(VectorError::data_corruption(format!(
                "Invalid transposed bit-pack width {bw}"
            )));
        }
        let len = fastlanes_packed_len(n, bw)
            .filter(|&len| len <= src.len())
            .ok_or_else(|| {
                VectorError::data_corruption("Truncated transposed bit-packed payload")
            })?;
        Ok(Self {
            src: &src[..len],
            n,
            bw,
        })
    }

    fn byte_len(&self) -> usize {
        self.src.len()
    }

    fn block_bytes(&self) -> usize {
        usize::from(self.bw) * FL_BLOCK_BYTES_PER_BIT
    }

    #[inline]
    fn get(&self, row: usize) -> u64 {
        debug_assert!(row < self.n);
        if self.bw == 0 {
            return 0;
        }
        let bw = usize::from(self.bw);
        let mask = low_bits_mask(self.bw);
        let full_rows = self.n / FL_BLOCK * FL_BLOCK;
        if row >= full_rows {
            let tail = &self.src[full_rows / FL_BLOCK * self.block_bytes()..];
            return read_packed_bits(tail, (row - full_rows) * bw, mask);
        }
        let block = &self.src[row / FL_BLOCK * self.block_bytes()..];
        let j = row % FL_BLOCK;
        let (r, l) = (j / FL_LANES, j % FL_LANES);
        let bit = r * bw;
        let off = (bit % 64) as u32;
        let word = |k: usize| {
            let at = (k * FL_LANES + l) * 8;
            u64::from_le_bytes(*block[at..].first_chunk::<8>().unwrap())
        };
        let mut v = word(bit / 64) >> off;
        if off as usize + bw > 64 {
            v |= word(bit / 64 + 1) << (64 - off);
        }
        v & mask
    }

    fn decode_into<T: Copy>(
        &self,
        base: i64,
        out: &mut [T],
        conv: impl Fn(i64) -> T + Copy,
    ) -> Result<(), VectorError> {
        if out.len() != self.n {
            exn::bail!(VectorError::data_corruption(
                "Transposed bit-pack output length mismatch"
            ));
        }
        let full = self.n / FL_BLOCK;
        let bw = usize::from(self.bw);
        let add_base = |delta: u64| conv((base as u64).wrapping_add(delta) as i64);
        if bw == 0 {
            out[..full * FL_BLOCK].fill(add_base(0));
        } else {
            let mask = low_bits_mask(self.bw);
            let block_bytes = self.block_bytes();
            for b in 0..full {
                let words = self.src[b * block_bytes..(b + 1) * block_bytes]
                    .as_chunks::<8>()
                    .0;
                for r in 0..FL_LANE_ROWS {
                    let start = b * FL_BLOCK + r * FL_LANES;
                    let row = lane_row(words, bw, mask, r);
                    let dst: &mut [T; FL_LANES] =
                        (&mut out[start..start + FL_LANES]).try_into().unwrap();
                    for (d, &delta) in dst.iter_mut().zip(&row) {
                        *d = add_base(delta);
                    }
                }
            }
        }
        let mask = low_bits_mask(self.bw);
        let tail = &self.src[full * self.block_bytes()..];
        for (j, i) in (full * FL_BLOCK..self.n).enumerate() {
            out[i] = add_base(read_packed_bits(tail, j * bw, mask));
        }
        Ok(())
    }
}

fn exception_bytes(exc: usize, exc_bw: usize) -> usize {
    if exc == 0 {
        0
    } else {
        1usize
            .saturating_add(exc.saturating_mul(2))
            .saturating_add(exc.saturating_mul(exc_bw).div_ceil(8))
    }
}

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

/// Estimates the exact encoded PFOR body size from a `min`-referenced unsigned delta bit-width
/// histogram (`hist[w]` = count of rows with `bit_width_u64(delta) == w`).
pub(crate) fn estimate_pfor_body_bytes(hist: &[u32; 65], n: usize) -> usize {
    let counts = hist.map(|c| c as usize);
    choose_bit_width_with_cost(&counts, n).2
}

pub(crate) fn encode_pfor_body(vals: &[i64], nulls: Option<&Bitmap>, out: &mut Vec<u8>) {
    let valid = |i: usize| nulls.is_none_or(|b| b.is_set(i));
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
    let (bw, exc, _) = choose_bit_width_with_cost(&hist, vals.len());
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

/// Validated wire PFOR-FastLanes1024 body for `num_rows` rows.
#[derive(Clone, Copy, Debug)]
pub(crate) struct WirePforPage<'a> {
    base: i64,
    lanes: PackedLanes<'a>,
    exc_count: usize,
    exc_rows: &'a [u8],
    exc_high: &'a [u8],
    exc_bw: u8,
}

impl<'a> WirePforPage<'a> {
    pub(crate) fn parse(body: &'a [u8], num_rows: usize) -> Result<Self, VectorError> {
        let truncated = || VectorError::data_corruption("Truncated wire PFOR column");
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
            exn::bail!(VectorError::data_corruption(
                "Invalid wire PFOR exception header"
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
                exn::bail!(VectorError::data_corruption(
                    "Invalid wire PFOR exception row"
                ));
            }
            prev = Some(row);
        }
        Ok(page)
    }

    pub(crate) fn encoded_byte_len(&self) -> usize {
        PFOR_HEADER_BYTES
            + self.lanes.byte_len()
            + exception_bytes(self.exc_count, usize::from(self.exc_bw))
    }

    fn exc_row(&self, k: usize) -> usize {
        usize::from(u16::from_le_bytes([
            self.exc_rows[2 * k],
            self.exc_rows[2 * k + 1],
        ]))
    }

    pub(crate) fn fill<T: Copy>(
        &self,
        out: &mut [T],
        conv: impl Fn(i64) -> T + Copy,
    ) -> Result<(), VectorError> {
        self.lanes.decode_into(self.base, out, conv)?;
        let bw = self.lanes.bw;
        let exc_mask = low_bits_mask(self.exc_bw);
        let exc_bw = usize::from(self.exc_bw);
        for k in 0..self.exc_count {
            let row = self.exc_row(k);
            let high = read_packed_bits(self.exc_high, k * exc_bw, exc_mask);
            let delta = self.lanes.get(row) | (high << bw);
            out[row] = conv((self.base as u64).wrapping_add(delta) as i64);
        }
        Ok(())
    }
}
