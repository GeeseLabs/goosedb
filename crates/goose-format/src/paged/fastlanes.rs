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

//! 1,024-value transposed bit-packing of unsigned deltas (`0..=64` bits per value).
//!
//! # Byte layout
//!
//! A stream of `n` values at bit width `bw` is `n / 1024` full blocks followed by one tail:
//!
//! - **Full block** (`bw * 128` bytes): `bw * 16` little-endian `u64` words. Logical value `j in
//!   0..1024` of the block lives in lane `l = j % 16` at lane row `r = j / 16`. Lane `l` packs its
//!   64 values LSB-first into its own `bw` words: lane bit `r * bw` sits in lane word `k = r * bw /
//!   64` at offset `r * bw % 64`, and a value that crosses a word boundary continues at bit 0 of
//!   lane word `k + 1`. Lane word `k` of lane `l` is stored at block word `k * 16 + l`, so the 16
//!   lanes advance in lockstep and never carry bits into each other. With `bw = 64` this
//!   degenerates to plain little-endian values in logical order.
//! - **Tail** (`ceil((n % 1024) * bw / 8)` bytes): the remaining values packed LSB-first into one
//!   contiguous bit stream, exactly like the `ForBitPack` page body.
//!
//! Width `0` stores no bytes and decodes every value as `0`.
//!
//! Every kernel processes one lane row (`[u64; 16]`: 16 consecutive logical values) at a time
//! with the same shift and mask for all lanes, so the fixed-size inner loops compile to plain
//! vector shifts, masks, adds and compares without architecture-specific code.

use exn::Result;

use crate::FormatError;
use crate::paged::bitpack::low_bits_mask;
use crate::paged::bitpack::pack_u64_lanes;
use crate::paged::bitpack::read_packed_bits;

/// Values per transposed block.
pub const FL_BLOCK: usize = 1024;
/// Independent `u64` lanes per block.
const FL_LANES: usize = 16;
/// Values held by each lane of a block.
const FL_LANE_ROWS: usize = FL_BLOCK / FL_LANES;
/// Bytes of one full block per bit of width.
const FL_BLOCK_BYTES_PER_BIT: usize = FL_BLOCK / 8;

/// Byte length of `n` values packed at width `bw`, or `None` on overflow.
pub fn fastlanes_packed_len(n: usize, bw: u8) -> Option<usize> {
    let bw = usize::from(bw);
    let full = (n / FL_BLOCK).checked_mul(bw * FL_BLOCK_BYTES_PER_BIT)?;
    full.checked_add(((n % FL_BLOCK) * bw).div_ceil(8))
}

/// Appends `vals` in the transposed layout described in the module docs. Only the low `bw`
/// bits of each value are stored.
pub fn pack_fastlanes_1024(vals: &[u64], bw: u8, out: &mut Vec<u8>) {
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

/// Lane row `r` (logical values `16 * r .. 16 * r + 16`) of one full block of `bw >= 1` bits.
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

/// A validated view of `n` values packed by [`pack_fastlanes_1024`].
#[derive(Clone, Copy, Debug)]
pub struct PackedLanes<'a> {
    src: &'a [u8],
    n: usize,
    bw: u8,
}

impl<'a> PackedLanes<'a> {
    /// Checks that `src` holds `n` values of width `bw`; trailing bytes are not part of the view.
    pub fn new(src: &'a [u8], n: usize, bw: u8) -> Result<Self, FormatError> {
        if bw > 64 {
            exn::bail!(FormatError::data_corruption(format!(
                "Invalid transposed bit-pack width {bw}"
            )));
        }
        let len = fastlanes_packed_len(n, bw)
            .filter(|&len| len <= src.len())
            .ok_or_else(|| {
                FormatError::data_corruption("Truncated transposed bit-packed payload")
            })?;
        Ok(Self {
            src: &src[..len],
            n,
            bw,
        })
    }

    pub fn len(&self) -> usize {
        self.n
    }

    pub fn is_empty(&self) -> bool {
        self.n == 0
    }

    pub fn bit_width(&self) -> u8 {
        self.bw
    }

    /// Bytes covered by the view.
    pub fn byte_len(&self) -> usize {
        self.src.len()
    }

    fn block_bytes(&self) -> usize {
        usize::from(self.bw) * FL_BLOCK_BYTES_PER_BIT
    }

    /// Number of complete 1,024-row transposed blocks in this view.
    #[inline]
    pub fn full_block_count(&self) -> usize {
        self.n / FL_BLOCK
    }

    /// Byte range `(offset, len)` within the packed lanes payload for full 1,024-row block
    /// `block_idx`, or `None` if `block_idx >= full_block_count()`.
    #[inline]
    pub fn block_byte_range(&self, block_idx: usize) -> Option<(usize, usize)> {
        if block_idx >= self.full_block_count() {
            return None;
        }
        let len = self.block_bytes();
        Some((block_idx * len, len))
    }

    /// Unpacks ONLY the `<= 64` deltas of 64-lane tile `tile_idx` directly into `out`, returning
    /// the number of valid lanes populated. Skips all preceding blocks and tiles in O(1).
    #[inline]
    pub fn unpack_tile_deltas(&self, tile_idx: usize, out: &mut [u64; 64]) -> usize {
        let start = tile_idx.saturating_mul(64);
        if start >= self.n {
            return 0;
        }
        let count = (self.n - start).min(64);
        if self.bw == 0 {
            out[..count].fill(0);
            return count;
        }
        let bw = usize::from(self.bw);
        let mask = low_bits_mask(self.bw);
        let block_bytes = self.block_bytes();
        let full_rows = (self.n / FL_BLOCK) * FL_BLOCK;
        if start + 64 <= full_rows {
            let b = start / FL_BLOCK;
            let r0 = (start % FL_BLOCK) / FL_LANES;
            let words = self.src[b * block_bytes..(b + 1) * block_bytes]
                .as_chunks::<8>()
                .0;
            for t in 0..4 {
                let row = lane_row(words, bw, mask, r0 + t);
                out[t * FL_LANES..(t + 1) * FL_LANES].copy_from_slice(&row);
            }
            return 64;
        }
        let tail = &self.src[(full_rows / FL_BLOCK) * block_bytes..];
        let rel = start - full_rows;
        for (i, slot) in out[..count].iter_mut().enumerate() {
            *slot = read_packed_bits(tail, (rel + i) * bw, mask);
        }
        count
    }

    /// The delta at `row < len()` in O(1), reading at most two words.
    #[inline]
    pub fn get(&self, row: usize) -> u64 {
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

    /// Calls `run(start, row)` for each 16-value lane row of the full blocks, in logical order;
    /// `row` holds the deltas of values `start..start + 16`.
    #[inline(always)]
    fn for_each_run(&self, mut run: impl FnMut(usize, &[u64; FL_LANES])) {
        let full = self.n / FL_BLOCK;
        let bw = usize::from(self.bw);
        if bw == 0 {
            let zeros = [0u64; FL_LANES];
            for start in (0..full * FL_BLOCK).step_by(FL_LANES) {
                run(start, &zeros);
            }
            return;
        }
        let mask = low_bits_mask(self.bw);
        let block_bytes = self.block_bytes();
        for b in 0..full {
            let words = self.src[b * block_bytes..(b + 1) * block_bytes]
                .as_chunks::<8>()
                .0;
            for r in 0..FL_LANE_ROWS {
                run(b * FL_BLOCK + r * FL_LANES, &lane_row(words, bw, mask, r));
            }
        }
    }

    /// Calls `single(i, delta)` for each value of the tail after the last full block.
    #[inline(always)]
    fn for_each_tail(&self, mut single: impl FnMut(usize, u64)) {
        let full = self.n / FL_BLOCK;
        let bw = usize::from(self.bw);
        let mask = low_bits_mask(self.bw);
        let tail = &self.src[full * self.block_bytes()..];
        for (j, i) in (full * FL_BLOCK..self.n).enumerate() {
            single(i, read_packed_bits(tail, j * bw, mask));
        }
    }
}

#[inline(always)]
fn add_base(base: i64, delta: u64) -> i64 {
    (base as u64).wrapping_add(delta) as i64
}

/// Decodes every value as `conv(base + delta)` straight into `out` (`out.len() == lanes.len()`)
/// in one pass, without an intermediate buffer.
pub fn decode_fastlanes_1024<T: Copy>(
    lanes: PackedLanes<'_>,
    base: i64,
    out: &mut [T],
    conv: impl Fn(i64) -> T + Copy,
) -> Result<(), FormatError> {
    if out.len() != lanes.len() {
        exn::bail!(FormatError::internal(
            "Transposed bit-pack output length mismatch"
        ));
    }
    lanes.for_each_run(|start, row| {
        let dst: &mut [T; FL_LANES] = (&mut out[start..start + FL_LANES]).try_into().unwrap();
        for (d, &delta) in dst.iter_mut().zip(row) {
            *d = conv(add_base(base, delta));
        }
    });
    lanes.for_each_tail(|i, delta| out[i] = conv(add_base(base, delta)));
    Ok(())
}

/// Decodes only `rows` (each `< lanes.len()`) as `conv(base + delta)` into `out[k]` for
/// `rows[k]`, locating each value in O(1) without unpacking the rest of its block.
pub fn unpack_fastlanes_1024_selected<T: Copy>(
    lanes: PackedLanes<'_>,
    base: i64,
    rows: &[u32],
    out: &mut [T],
    conv: impl Fn(i64) -> T,
) -> Result<(), FormatError> {
    if out.len() != rows.len() {
        exn::bail!(FormatError::internal(
            "Transposed bit-pack selected output length mismatch"
        ));
    }
    for (d, &row) in out.iter_mut().zip(rows) {
        let row = row as usize;
        if row >= lanes.len() {
            exn::bail!(FormatError::data_corruption(
                "Selected row outside bit-packed page"
            ));
        }
        *d = conv(add_base(base, lanes.get(row)));
    }
    Ok(())
}

/// Comparison operators evaluated in the packed delta domain.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FlCmp {
    Eq,
    NotEq,
    Lt,
    LtEq,
    Gt,
    GtEq,
}

impl FlCmp {
    #[inline(always)]
    fn eval<T: Ord>(self, v: T, threshold: T) -> bool {
        match self {
            Self::Eq => v == threshold,
            Self::NotEq => v != threshold,
            Self::Lt => v < threshold,
            Self::LtEq => v <= threshold,
            Self::Gt => v > threshold,
            Self::GtEq => v >= threshold,
        }
    }
}

/// A predicate on decoded `i64` values that rejects NULL; the caller applies validity.
#[derive(Clone, Copy, Debug)]
pub enum FlPredicate<'a> {
    Cmp(FlCmp, i64),
    InSet(&'a [i64]),
}

impl FlPredicate<'_> {
    /// Exact evaluation on one decoded value.
    pub fn matches(&self, v: i64) -> bool {
        match *self {
            Self::Cmp(op, threshold) => op.eval(v, threshold),
            Self::InSet(set) => set.contains(&v),
        }
    }
}

/// A predicate rewritten against deltas in `0..=max_delta` of a page with frame `base`.
enum DeltaTest {
    Const(bool),
    Cmp(FlCmp, u64),
    InSet(Vec<u64>),
}

impl DeltaTest {
    fn plan(pred: &FlPredicate<'_>, base: i64, max_delta: u64) -> Self {
        // Where `threshold` falls relative to the frame `[base, base + max_delta]`.
        enum Place {
            Below,
            Inside(u64),
            Above,
        }
        let locate = |threshold: i64| {
            let delta = i128::from(threshold) - i128::from(base);
            if delta < 0 {
                Place::Below
            } else if delta > i128::from(max_delta) {
                Place::Above
            } else {
                Place::Inside(delta as u64)
            }
        };
        match *pred {
            FlPredicate::Cmp(op, threshold) => match locate(threshold) {
                Place::Inside(delta) => Self::Cmp(op, delta),
                // Every value is below `threshold`.
                Place::Above => Self::Const(matches!(op, FlCmp::NotEq | FlCmp::Lt | FlCmp::LtEq)),
                // Every value is above `threshold`.
                Place::Below => Self::Const(matches!(op, FlCmp::NotEq | FlCmp::Gt | FlCmp::GtEq)),
            },
            FlPredicate::InSet(set) => {
                let mut deltas: Vec<u64> = set
                    .iter()
                    .filter_map(|&v| match locate(v) {
                        Place::Inside(delta) => Some(delta),
                        Place::Below | Place::Above => None,
                    })
                    .collect();
                deltas.sort_unstable();
                deltas.dedup();
                match deltas.as_slice() {
                    [] => Self::Const(false),
                    &[only] => Self::Cmp(FlCmp::Eq, only),
                    _ => Self::InSet(deltas),
                }
            }
        }
    }
}

#[inline(always)]
fn pack_bool16(flags: &[u8; FL_LANES]) -> u64 {
    const PACK_MUL: u64 = 0x0102_0408_1020_4080;
    let chunks = flags.as_chunks::<8>().0;
    let lo = u64::from_le_bytes(chunks[0]).wrapping_mul(PACK_MUL) >> 56;
    let hi = u64::from_le_bytes(chunks[1]).wrapping_mul(PACK_MUL) >> 56;
    lo | (hi << 8)
}

fn eval_into_words(lanes: PackedLanes<'_>, words: &mut [u64], test: impl Fn(u64) -> bool) {
    lanes.for_each_run(|start, row| {
        let mut flags = [0u8; FL_LANES];
        for l in 0..FL_LANES {
            flags[l] = u8::from(test(row[l]));
        }
        let bits = pack_bool16(&flags);
        // A lane row starts at a multiple of 16, so its 16 bits never straddle a word.
        words[start / 64] |= bits << (start % 64);
    });
    lanes.for_each_tail(|i, d| words[i / 64] |= u64::from(test(d)) << (i % 64));
}

/// Evaluates `pred` on `base + delta` for every packed value directly on the lanes, without
/// materializing values. Bit `i` is the predicate on value `i`; NULL slots are not masked.
///
/// The threshold `threshold` becomes the unsigned delta `threshold - base` after a range check
/// against `[base, base + max_delta]`, so each lane compares raw deltas; a threshold outside the
/// frame resolves to a constant answer without reading the lanes.
pub fn eval_fastlanes_1024_cmp_words(
    lanes: PackedLanes<'_>,
    base: i64,
    pred: &FlPredicate<'_>,
) -> Vec<u64> {
    let n = lanes.len();
    let mut words = vec![0u64; n.div_ceil(64)];
    match DeltaTest::plan(pred, base, low_bits_mask(lanes.bit_width())) {
        DeltaTest::Const(false) => {}
        DeltaTest::Const(true) => words.fill(u64::MAX),
        DeltaTest::Cmp(op, threshold) => match op {
            FlCmp::Eq => eval_into_words(lanes, &mut words, |d| d == threshold),
            FlCmp::NotEq => eval_into_words(lanes, &mut words, |d| d != threshold),
            FlCmp::Lt => eval_into_words(lanes, &mut words, |d| d < threshold),
            FlCmp::LtEq => eval_into_words(lanes, &mut words, |d| d <= threshold),
            FlCmp::Gt => eval_into_words(lanes, &mut words, |d| d > threshold),
            FlCmp::GtEq => eval_into_words(lanes, &mut words, |d| d >= threshold),
        },
        DeltaTest::InSet(set) => {
            eval_into_words(lanes, &mut words, |d| set.binary_search(&d).is_ok());
        }
    }
    let rem = n & 63;
    if rem != 0 && !words.is_empty() {
        let last = words.len() - 1;
        words[last] &= (1u64 << rem) - 1;
    }
    words
}
