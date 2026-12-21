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

//! Adaptive lossless decimal-scaled floating-point page codec.
//!
//! Decimal-origin floats (`0.04`, `199.95`, sensor readings) become small integers once scaled
//! by a power of ten: `enc = round(v * 10^e * 10^-f)`. A page stores those integers as
//! frame-of-reference deltas in a 16-lane transposed bit-packed layout and rebuilds every value
//! with `enc * 10^f * 10^-e`. A value is encoded only when that reconstruction reproduces its
//! exact IEEE-754 bit pattern; every other value (`-0.0`, NaN payloads, infinities, subnormals,
//! binary rounding drift) is stored verbatim in an exception table, so the codec is lossless.
//!
//! Body layout (all integers little-endian):
//!
//! | field       | size                      | meaning                                       |
//! |-------------|---------------------------|-----------------------------------------------|
//! | `flags`     | 1                         | bit 0: `0` = `f64`, `1` = `f32`; others zero  |
//! | `e`         | 1                         | scale-up exponent                             |
//! | `f`         | 1                         | scale-down exponent, `f <= e`                 |
//! | `bw`        | 1                         | delta bit width                               |
//! | `min_enc`   | 8 (`f64`) / 4 (`f32`)     | frame of reference (`i64` / `i32`)            |
//! | `exc_count` | 2                         | number of exceptions                          |
//! | lanes       | `16 * ceil(blocks*bw/8)`  | transposed deltas of rows `0..blocks*16`      |
//! | tail        | `ceil((rows%16)*bw/8)`    | sequential deltas of the last `rows%16` rows  |
//! | exc rows    | `2 * exc_count`           | strictly increasing `u16` row indices         |
//! | exc bits    | `8 / 4 * exc_count`       | raw IEEE-754 bit patterns                     |
//!
//! With `blocks = rows / 16`, lane `l` holds rows `i * 16 + l` as one bit stream that starts at
//! bit `i * bw`. Lane streams are interleaved word by word: word `k` of lane `l` sits at byte
//! `(k * 16 + l) * 8`. When a lane stream does not end on a word boundary, the last word of
//! every lane keeps only its `ceil(blocks*bw/8) % 8` low bytes, stored lane after lane.

use exn::Result;
use goose_vector::Bitmap;
use goose_vector::MutableBuffer;

use crate::IoError;

/// Number of interleaved bit-packing lanes.
const LANES: usize = 16;
/// Bytes in one interleaved row of lane words.
const LANE_ROW_BYTES: usize = LANES * 8;
/// Maximum number of values sampled to choose the exponents.
const MAX_SAMPLES: usize = 64;
/// Exception rows are `u16`, so a page holds at most this many rows.
const MAX_PAGE_ROWS: usize = u16::MAX as usize;
/// Sentinel for rows without an encoded integer (nulls and exceptions).
const NO_ENC: i64 = i64::MIN;

const POW10_F64: [f64; 23] = [
    1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16,
    1e17, 1e18, 1e19, 1e20, 1e21, 1e22,
];
const INV_POW10_F64: [f64; 23] = [
    1e0, 1e-1, 1e-2, 1e-3, 1e-4, 1e-5, 1e-6, 1e-7, 1e-8, 1e-9, 1e-10, 1e-11, 1e-12, 1e-13, 1e-14,
    1e-15, 1e-16, 1e-17, 1e-18, 1e-19, 1e-20, 1e-21, 1e-22,
];
const POW10_F32: [f32; 11] = [1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10];
const INV_POW10_F32: [f32; 11] = [
    1e0, 1e-1, 1e-2, 1e-3, 1e-4, 1e-5, 1e-6, 1e-7, 1e-8, 1e-9, 1e-10,
];

/// `2^52`: every integer in `[-2^52, 2^52]` converts between `i64` and `f64` exactly.
const F64_INT_LIMIT: f64 = 4_503_599_627_370_496.0;
/// `[-2^31, 2^31)`: the `f32` integers that convert to `i32` without saturation.
const F32_INT_LO: f32 = -2_147_483_648.0;
const F32_INT_HI: f32 = 2_147_483_648.0;

/// Per-width behavior of the codec. Encoder verification and decoder reconstruction both call
/// [`AlpFloat::reconstruct`], so an accepted value always decodes to identical bits.
trait AlpFloat: Copy + Default + Send + Sync + 'static {
    /// Value of the `flags` byte.
    const FLAGS: u8;
    /// Largest `e` (and therefore `f`).
    const MAX_EXP: u8;
    /// Largest delta bit width a valid body can carry.
    const MAX_BW: u8;
    /// Width of `min_enc` on the wire.
    const MIN_ENC_BYTES: usize;
    /// Width of one raw exception bit pattern on the wire.
    const RAW_BYTES: usize;
    /// The encoder declines when the body would reach this many bytes per row.
    const BAIL_BYTES_PER_VALUE: usize;
    const LABEL: &'static str;

    /// `(10^e, 10^-f)` used to scale a value up to an integer.
    fn scale_factors(e: u8, f: u8) -> (Self, Self);
    /// `(10^f, 10^-e)` used to rebuild a value from its integer.
    fn unscale_factors(e: u8, f: u8) -> (f64, f64);
    /// Rounded `self * mul * div` when it lies in the lossless integer range.
    fn scaled_int(self, mul: Self, div: Self) -> Option<i64>;
    fn reconstruct(enc: i64, fac: f64, inv: f64) -> Self;
    fn is_finite_value(self) -> bool;
    fn raw_bits(self) -> u64;
    fn from_raw_bits(bits: u64) -> Self;
    fn read_min_enc(bytes: &[u8]) -> i64;
    fn write_min_enc(min_enc: i64, out: &mut Vec<u8>);
}

impl AlpFloat for f64 {
    const FLAGS: u8 = 0;
    const MAX_EXP: u8 = 22;
    const MAX_BW: u8 = 64;
    const MIN_ENC_BYTES: usize = 8;
    const RAW_BYTES: usize = 8;
    const BAIL_BYTES_PER_VALUE: usize = 6;
    const LABEL: &'static str = "Float64";

    #[inline]
    fn scale_factors(e: u8, f: u8) -> (Self, Self) {
        (POW10_F64[usize::from(e)], INV_POW10_F64[usize::from(f)])
    }

    #[inline]
    fn unscale_factors(e: u8, f: u8) -> (f64, f64) {
        (POW10_F64[usize::from(f)], INV_POW10_F64[usize::from(e)])
    }

    #[inline]
    fn scaled_int(self, mul: Self, div: Self) -> Option<i64> {
        let scaled = (self * mul * div).round();
        (-F64_INT_LIMIT..=F64_INT_LIMIT)
            .contains(&scaled)
            .then_some(scaled as i64)
    }

    #[inline]
    fn reconstruct(enc: i64, fac: f64, inv: f64) -> Self {
        (enc as f64) * fac * inv
    }

    #[inline]
    fn is_finite_value(self) -> bool {
        self.is_finite()
    }

    #[inline]
    fn raw_bits(self) -> u64 {
        self.to_bits()
    }

    #[inline]
    fn from_raw_bits(bits: u64) -> Self {
        f64::from_bits(bits)
    }

    #[inline]
    fn read_min_enc(bytes: &[u8]) -> i64 {
        let mut buf = [0u8; 8];
        buf.copy_from_slice(&bytes[..8]);
        i64::from_le_bytes(buf)
    }

    #[inline]
    fn write_min_enc(min_enc: i64, out: &mut Vec<u8>) {
        out.extend_from_slice(&min_enc.to_le_bytes());
    }
}

impl AlpFloat for f32 {
    const FLAGS: u8 = 1;
    const MAX_EXP: u8 = 10;
    const MAX_BW: u8 = 32;
    const MIN_ENC_BYTES: usize = 4;
    const RAW_BYTES: usize = 4;
    const BAIL_BYTES_PER_VALUE: usize = 3;
    const LABEL: &'static str = "Float32";

    #[inline]
    fn scale_factors(e: u8, f: u8) -> (Self, Self) {
        (POW10_F32[usize::from(e)], INV_POW10_F32[usize::from(f)])
    }

    /// Reconstruction runs in `f64` and narrows once: `f32` inverse powers of ten carry too
    /// little precision to rebuild most decimal values exactly.
    #[inline]
    fn unscale_factors(e: u8, f: u8) -> (f64, f64) {
        (POW10_F64[usize::from(f)], INV_POW10_F64[usize::from(e)])
    }

    #[inline]
    fn scaled_int(self, mul: Self, div: Self) -> Option<i64> {
        let scaled = (self * mul * div).round();
        (F32_INT_LO..F32_INT_HI)
            .contains(&scaled)
            .then_some(i64::from(scaled as i32))
    }

    #[inline]
    fn reconstruct(enc: i64, fac: f64, inv: f64) -> Self {
        (f64::from(enc as i32) * fac * inv) as f32
    }

    #[inline]
    fn is_finite_value(self) -> bool {
        self.is_finite()
    }

    #[inline]
    fn raw_bits(self) -> u64 {
        u64::from(self.to_bits())
    }

    #[inline]
    fn from_raw_bits(bits: u64) -> Self {
        f32::from_bits(bits as u32)
    }

    #[inline]
    fn read_min_enc(bytes: &[u8]) -> i64 {
        let mut buf = [0u8; 4];
        buf.copy_from_slice(&bytes[..4]);
        i64::from(i32::from_le_bytes(buf))
    }

    #[inline]
    fn write_min_enc(min_enc: i64, out: &mut Vec<u8>) {
        out.extend_from_slice(&(min_enc as i32).to_le_bytes());
    }
}

/// Scale and reconstruction factors for one `(e, f)` pair.
#[derive(Clone, Copy)]
struct Factors<T> {
    mul: T,
    div: T,
    fac: f64,
    inv: f64,
}

impl<T: AlpFloat> Factors<T> {
    #[inline]
    fn new(e: u8, f: u8) -> Self {
        let (mul, div) = T::scale_factors(e, f);
        let (fac, inv) = T::unscale_factors(e, f);
        Self { mul, div, fac, inv }
    }

    /// The integer for `v` when it reconstructs to the identical bit pattern.
    #[inline]
    fn encode_exact(&self, v: T) -> Option<i64> {
        if !v.is_finite_value() {
            return None;
        }
        let enc = v.scaled_int(self.mul, self.div)?;
        (T::reconstruct(enc, self.fac, self.inv).raw_bits() == v.raw_bits()).then_some(enc)
    }
}

#[inline]
fn bit_width(v: u64) -> u8 {
    (u64::BITS - v.leading_zeros()) as u8
}

#[inline]
fn low_mask(bw: u8) -> u64 {
    if bw >= 64 { u64::MAX } else { (1u64 << bw) - 1 }
}

#[inline]
fn header_len<T: AlpFloat>() -> usize {
    4 + T::MIN_ENC_BYTES + 2
}

/// Byte geometry of the packed delta section for `rows` rows at width `bw`.
#[derive(Clone, Copy)]
struct PackedLayout {
    bw: u8,
    blocks: usize,
    lane_bytes: usize,
    tail_bytes: usize,
}

impl PackedLayout {
    #[inline]
    fn new(rows: usize, bw: u8) -> Self {
        let bw_usize = usize::from(bw);
        let blocks = rows / LANES;
        Self {
            bw,
            blocks,
            lane_bytes: (blocks * bw_usize).div_ceil(8),
            tail_bytes: ((rows % LANES) * bw_usize).div_ceil(8),
        }
    }

    #[inline]
    fn lane_region_len(self) -> usize {
        LANES * self.lane_bytes
    }

    #[inline]
    fn total_len(self) -> usize {
        self.lane_region_len() + self.tail_bytes
    }

    /// Lane words stored at full width.
    #[inline]
    fn full_words(self) -> usize {
        self.lane_bytes / 8
    }

    /// Bytes kept from each lane's last word, or zero when every word is full.
    #[inline]
    fn partial_bytes(self) -> usize {
        self.lane_bytes % 8
    }
}

/// Picks `(e, f)` from up to [`MAX_SAMPLES`] evenly spaced non-null finite values, minimizing
/// the estimated packed bits plus exception overhead.
fn choose_exponents<T: AlpFloat>(vals: &[T], nulls: Option<&Bitmap>, start: usize) -> (u8, u8) {
    let eligible =
        |i: usize, v: T| v.is_finite_value() && nulls.is_none_or(|b| b.is_set(start + i));
    let count = vals
        .iter()
        .enumerate()
        .filter(|&(i, &v)| eligible(i, v))
        .count();
    let take = count.min(MAX_SAMPLES);
    if take == 0 {
        return (0, 0);
    }
    let mut samples = Vec::with_capacity(take);
    let mut seen = 0usize;
    for (i, &v) in vals.iter().enumerate() {
        if samples.len() == take {
            break;
        }
        if !eligible(i, v) {
            continue;
        }
        if seen == samples.len() * count / take {
            samples.push(v);
        }
        seen += 1;
    }

    let exception_bits = 16 + 8 * T::RAW_BYTES;
    let mut best = (0u8, 0u8);
    let mut best_cost = usize::MAX;
    for e in 0..=T::MAX_EXP {
        for f in 0..=e {
            let factors = Factors::<T>::new(e, f);
            let mut min = i64::MAX;
            let mut max = i64::MIN;
            let mut exceptions = 0usize;
            for &v in &samples {
                match factors.encode_exact(v) {
                    Some(enc) => {
                        min = min.min(enc);
                        max = max.max(enc);
                    }
                    None => exceptions += 1,
                }
            }
            let bw = if min <= max {
                bit_width((max as u64).wrapping_sub(min as u64))
            } else {
                0
            };
            let cost = samples.len() * usize::from(bw) + exceptions * exception_bits;
            if cost < best_cost {
                best_cost = cost;
                best = (e, f);
            }
        }
    }
    best
}

/// Packs rows `0..blocks*16` into interleaved lane words, then the remaining rows sequentially.
fn pack_deltas(deltas: &[u64], bw: u8, out: &mut Vec<u8>) {
    if bw == 0 {
        return;
    }
    let layout = PackedLayout::new(deltas.len(), bw);
    let bw_usize = usize::from(bw);
    let (chunks, tail) = deltas.as_chunks::<LANES>();
    let mut words = vec![[0u64; LANES]; (layout.blocks * bw_usize).div_ceil(64)];
    for (i, chunk) in chunks.iter().enumerate() {
        let bit = i * bw_usize;
        let k = bit / 64;
        let off = (bit % 64) as u32;
        for (w, &d) in words[k].iter_mut().zip(chunk) {
            *w |= d << off;
        }
        if off as usize + bw_usize > 64 {
            let spill = 64 - off;
            for (w, &d) in words[k + 1].iter_mut().zip(chunk) {
                *w |= d >> spill;
            }
        }
    }
    let full = layout.full_words();
    for row in &words[..full] {
        for w in row {
            out.extend_from_slice(&w.to_le_bytes());
        }
    }
    let partial = layout.partial_bytes();
    if partial > 0 {
        for w in &words[full] {
            out.extend_from_slice(&w.to_le_bytes()[..partial]);
        }
    }
    pack_sequential(tail, bw, out);
}

/// LSB-first sequential packing of fewer than [`LANES`] trailing values.
fn pack_sequential(vals: &[u64], bw: u8, out: &mut Vec<u8>) {
    let mut acc = 0u128;
    let mut bits = 0u32;
    for &v in vals {
        acc |= u128::from(v) << bits;
        bits += u32::from(bw);
        while bits >= 8 {
            out.push(acc as u8);
            acc >>= 8;
            bits -= 8;
        }
    }
    if bits > 0 {
        out.push(acc as u8);
    }
}

fn try_encode_body<T: AlpFloat>(
    vals: &[T],
    nulls: Option<&Bitmap>,
    start: usize,
    out: &mut Vec<u8>,
) -> bool {
    let n = vals.len();
    if n > MAX_PAGE_ROWS
        || nulls.is_some_and(|b| start.checked_add(n).is_none_or(|end| b.len() < end))
    {
        return false;
    }
    let entry = out.len();
    let (e, f) = choose_exponents(vals, nulls, start);
    let factors = Factors::<T>::new(e, f);
    let exception_limit = n / 8 + 4;

    let mut encs = vec![NO_ENC; n];
    let mut exc_rows: Vec<u16> = Vec::new();
    let mut exc_bits: Vec<u64> = Vec::new();
    let mut min = i64::MAX;
    let mut max = i64::MIN;
    for (i, (&v, slot)) in vals.iter().zip(encs.iter_mut()).enumerate() {
        if nulls.is_some_and(|b| !b.is_set(start + i)) {
            continue;
        }
        if let Some(enc) = factors.encode_exact(v) {
            *slot = enc;
            min = min.min(enc);
            max = max.max(enc);
        } else {
            if exc_rows.len() == exception_limit {
                return false;
            }
            exc_rows.push(i as u16);
            exc_bits.push(v.raw_bits());
        }
    }
    if min > max {
        min = 0;
        max = 0;
    }
    let bw = bit_width((max as u64).wrapping_sub(min as u64));
    let layout = PackedLayout::new(n, bw);
    let total = header_len::<T>() + layout.total_len() + exc_rows.len() * (2 + T::RAW_BYTES);
    if total >= n * T::BAIL_BYTES_PER_VALUE {
        return false;
    }
    let deltas: Vec<u64> = encs
        .iter()
        .map(|&enc| {
            if enc == NO_ENC {
                0
            } else {
                (enc as u64).wrapping_sub(min as u64)
            }
        })
        .collect();

    out.reserve(total);
    out.extend_from_slice(&[T::FLAGS, e, f, bw]);
    T::write_min_enc(min, out);
    out.extend_from_slice(&(exc_rows.len() as u16).to_le_bytes());
    pack_deltas(&deltas, bw, out);
    for row in &exc_rows {
        out.extend_from_slice(&row.to_le_bytes());
    }
    for bits in &exc_bits {
        out.extend_from_slice(&bits.to_le_bytes()[..T::RAW_BYTES]);
    }
    if out.len() - entry != total {
        out.truncate(entry);
        return false;
    }
    true
}

/// Encodes `vals` as an adaptive lossless decimal-scaled `f64` page body appended to `out`.
///
/// Row `i` is null when `nulls` is present and bit `start + i` is unset. Returns `false` and
/// leaves `out` unchanged when the page has more than `u16::MAX` rows, too many exceptions, or
/// would not shrink below 6 bytes per row.
pub fn try_encode_alp_f64_body(
    vals: &[f64],
    nulls: Option<&Bitmap>,
    start: usize,
    out: &mut Vec<u8>,
) -> bool {
    try_encode_body(vals, nulls, start, out)
}

/// `f32` counterpart of [`try_encode_alp_f64_body`]; declines at 3 bytes per row.
pub fn try_encode_alp_f32_body(
    vals: &[f32],
    nulls: Option<&Bitmap>,
    start: usize,
    out: &mut Vec<u8>,
) -> bool {
    try_encode_body(vals, nulls, start, out)
}

/// A validated body.
struct ParsedBody<'a> {
    e: u8,
    f: u8,
    min_enc: i64,
    layout: PackedLayout,
    lanes: &'a [u8],
    tail: &'a [u8],
    exc_rows: Vec<u16>,
    exc_raw: &'a [u8],
}

impl ParsedBody<'_> {
    #[inline]
    fn exception<T: AlpFloat>(&self, j: usize) -> T {
        let mut buf = [0u8; 8];
        let at = j * T::RAW_BYTES;
        buf[..T::RAW_BYTES].copy_from_slice(&self.exc_raw[at..at + T::RAW_BYTES]);
        T::from_raw_bits(u64::from_le_bytes(buf))
    }

    /// Word `k` of lane `lane`, zero-extended when it is a shortened last word.
    #[inline]
    fn lane_word(&self, k: usize, lane: usize) -> u64 {
        let full = self.layout.full_words();
        let mut buf = [0u8; 8];
        if k < full {
            let at = (k * LANES + lane) * 8;
            if let Some(bytes) = self.lanes.get(at..at + 8) {
                buf.copy_from_slice(bytes);
            }
        } else {
            let partial = self.layout.partial_bytes();
            let at = full * LANE_ROW_BYTES + lane * partial;
            if let Some(bytes) = self.lanes.get(at..at + partial) {
                buf[..partial].copy_from_slice(bytes);
            }
        }
        u64::from_le_bytes(buf)
    }

    /// The delta stored for `row`.
    #[inline]
    fn delta_at(&self, row: usize) -> u64 {
        let bw = self.layout.bw;
        if bw == 0 {
            return 0;
        }
        let bw_usize = usize::from(bw);
        if row < self.layout.blocks * LANES {
            let bit = (row / LANES) * bw_usize;
            let lane = row % LANES;
            let k = bit / 64;
            let off = bit % 64;
            let mut v = self.lane_word(k, lane) >> off;
            if off + bw_usize > 64 {
                v |= self.lane_word(k + 1, lane) << (64 - off);
            }
            v & low_mask(bw)
        } else {
            read_bits(self.tail, (row - self.layout.blocks * LANES) * bw_usize, bw)
        }
    }

    /// Loads a full interleaved lane-word row straight into a fixed stack array.
    #[inline(always)]
    fn load_full_row(row: &[u8; LANE_ROW_BYTES]) -> [u64; LANES] {
        let chunks = row.as_chunks::<8>().0;
        let mut w = [0u64; LANES];
        for i in 0..LANES {
            w[i] = u64::from_le_bytes(chunks[i]);
        }
        w
    }

    /// Loads the shortened final lane-word row (when `partial_bytes() > 0`), zero-extended.
    #[inline]
    fn load_partial_row(rest: &[u8], partial: usize) -> [u64; LANES] {
        let mut w = [0u64; LANES];
        for (dst, bytes) in w.iter_mut().zip(rest.chunks_exact(partial)) {
            let mut buf = [0u8; 8];
            buf[..partial].copy_from_slice(bytes);
            *dst = u64::from_le_bytes(buf);
        }
        w
    }
}

/// Reads `bw` bits starting at `bit_pos` from an LSB-first stream; bits past the end read as 0.
#[inline]
fn read_bits(src: &[u8], bit_pos: usize, bw: u8) -> u64 {
    let at = bit_pos / 8;
    let mut buf = [0u8; 16];
    if at < src.len() {
        let end = (at + 9).min(src.len());
        buf[..end - at].copy_from_slice(&src[at..end]);
    }
    ((u128::from_le_bytes(buf) >> (bit_pos % 8)) as u64) & low_mask(bw)
}

fn corrupt<T: AlpFloat>(what: &str) -> IoError {
    IoError::data_corruption(format!("Invalid decimal-scaled {} page: {what}", T::LABEL))
}

fn parse_body<T: AlpFloat>(body: &[u8], num_rows: usize) -> Result<ParsedBody<'_>, IoError> {
    if num_rows > MAX_PAGE_ROWS {
        exn::bail!(corrupt::<T>("row count exceeds page limit"));
    }
    let Some((fixed, rest)) = body.split_at_checked(header_len::<T>()) else {
        exn::bail!(corrupt::<T>("truncated header"));
    };
    let (flags, e, f, bw) = (fixed[0], fixed[1], fixed[2], fixed[3]);
    if flags != T::FLAGS {
        exn::bail!(corrupt::<T>("unexpected flags"));
    }
    if e > T::MAX_EXP || f > e {
        exn::bail!(corrupt::<T>("exponent out of range"));
    }
    if bw > T::MAX_BW {
        exn::bail!(corrupt::<T>("bit width out of range"));
    }
    let min_enc = T::read_min_enc(&fixed[4..4 + T::MIN_ENC_BYTES]);
    let exc_at = 4 + T::MIN_ENC_BYTES;
    let exc_count = usize::from(u16::from_le_bytes([fixed[exc_at], fixed[exc_at + 1]]));
    if exc_count > num_rows {
        exn::bail!(corrupt::<T>("exception count exceeds row count"));
    }
    let layout = PackedLayout::new(num_rows, bw);
    if rest.len() != layout.total_len() + exc_count * (2 + T::RAW_BYTES) {
        exn::bail!(corrupt::<T>("body length mismatch"));
    }
    let (lanes, rest) = rest.split_at(layout.lane_region_len());
    let (tail, rest) = rest.split_at(layout.tail_bytes);
    let (exc_row_bytes, exc_raw) = rest.split_at(exc_count * 2);
    let mut exc_rows = Vec::with_capacity(exc_count);
    for bytes in exc_row_bytes.as_chunks::<2>().0 {
        let row = u16::from_le_bytes(*bytes);
        if usize::from(row) >= num_rows || exc_rows.last().is_some_and(|&prev| row <= prev) {
            exn::bail!(corrupt::<T>("exception rows unsorted or out of range"));
        }
        exc_rows.push(row);
    }
    Ok(ParsedBody {
        e,
        f,
        min_enc,
        layout,
        lanes,
        tail,
        exc_rows,
        exc_raw,
    })
}

fn decode_body<T: AlpFloat>(body: &[u8], num_rows: usize) -> Result<MutableBuffer<T>, IoError> {
    let parsed = parse_body::<T>(body, num_rows)?;
    let (fac, inv) = T::unscale_factors(parsed.e, parsed.f);
    let min_enc = parsed.min_enc;
    let mut buf = MutableBuffer::<T>::zeroed(num_rows);
    let dst = buf.as_mut_slice();
    let bw = parsed.layout.bw;
    if bw == 0 {
        dst.fill(T::reconstruct(min_enc, fac, inv));
    } else {
        let bw_usize = usize::from(bw);
        let mask = low_mask(bw);
        let (full_rows, rest) = parsed.lanes.as_chunks::<LANE_ROW_BYTES>();
        let partial = parsed.layout.partial_bytes();
        let partial_row = if partial > 0 {
            ParsedBody::load_partial_row(rest, partial)
        } else {
            [0u64; LANES]
        };
        let load_row = |k: usize| -> [u64; LANES] {
            if k < full_rows.len() {
                ParsedBody::load_full_row(&full_rows[k])
            } else {
                partial_row
            }
        };
        let (blocks, tail_dst) = dst.as_chunks_mut::<LANES>();
        for (i, block) in blocks.iter_mut().enumerate() {
            let bit = i * bw_usize;
            let k = bit / 64;
            let off = (bit % 64) as u32;
            let lo = load_row(k);
            let mut enc = [0i64; LANES];
            if off as usize + bw_usize <= 64 {
                for l in 0..LANES {
                    let delta = (lo[l] >> off) & mask;
                    enc[l] = min_enc.wrapping_add(delta as i64);
                }
            } else {
                let hi = load_row(k + 1);
                let spill = 64 - off;
                for l in 0..LANES {
                    let delta = ((lo[l] >> off) | (hi[l] << spill)) & mask;
                    enc[l] = min_enc.wrapping_add(delta as i64);
                }
            }
            for l in 0..LANES {
                block[l] = T::reconstruct(enc[l], fac, inv);
            }
        }
        for (t, out) in tail_dst.iter_mut().enumerate() {
            let delta = read_bits(parsed.tail, t * bw_usize, bw);
            *out = T::reconstruct(min_enc.wrapping_add(delta as i64), fac, inv);
        }
    }
    for (j, &row) in parsed.exc_rows.iter().enumerate() {
        dst[usize::from(row)] = parsed.exception::<T>(j);
    }
    Ok(buf)
}

fn decode_body_selected<T: AlpFloat>(
    body: &[u8],
    num_rows: usize,
    active_rows: &[u32],
) -> Result<MutableBuffer<T>, IoError> {
    let parsed = parse_body::<T>(body, num_rows)?;
    if active_rows.iter().any(|&r| r as usize >= num_rows) {
        exn::bail!(corrupt::<T>("selected row out of range"));
    }
    let (fac, inv) = T::unscale_factors(parsed.e, parsed.f);
    let mut buf = MutableBuffer::<T>::zeroed(active_rows.len());
    let dst = buf.as_mut_slice();
    for (out, &row) in dst.iter_mut().zip(active_rows) {
        let delta = parsed.delta_at(row as usize);
        *out = T::reconstruct(parsed.min_enc.wrapping_add(delta as i64), fac, inv);
    }
    let exc_rows = &parsed.exc_rows;
    if exc_rows.is_empty() {
        return Ok(buf);
    }
    if active_rows.is_sorted() {
        let mut j = 0usize;
        for (out, &row) in dst.iter_mut().zip(active_rows) {
            while j < exc_rows.len() && u32::from(exc_rows[j]) < row {
                j += 1;
            }
            if j == exc_rows.len() {
                break;
            }
            if u32::from(exc_rows[j]) == row {
                *out = parsed.exception::<T>(j);
            }
        }
    } else {
        for (out, &row) in dst.iter_mut().zip(active_rows) {
            if let Ok(j) = u16::try_from(row).map_or(Err(0), |r| exc_rows.binary_search(&r)) {
                *out = parsed.exception::<T>(j);
            }
        }
    }
    Ok(buf)
}

/// Decodes a body written by [`try_encode_alp_f64_body`] into `num_rows` values. Null rows
/// hold unspecified values.
pub fn decode_alp_f64_to_buffer(
    body: &[u8],
    num_rows: usize,
) -> Result<MutableBuffer<f64>, IoError> {
    decode_body(body, num_rows)
}

/// Decodes a body written by [`try_encode_alp_f32_body`] into `num_rows` values.
pub fn decode_alp_f32_to_buffer(
    body: &[u8],
    num_rows: usize,
) -> Result<MutableBuffer<f32>, IoError> {
    decode_body(body, num_rows)
}

/// Decodes only `active_rows` (in the given order) from an `f64` body, without unpacking the
/// other rows.
pub fn decode_alp_f64_selected(
    body: &[u8],
    num_rows: usize,
    active_rows: &[u32],
) -> Result<MutableBuffer<f64>, IoError> {
    decode_body_selected(body, num_rows, active_rows)
}

/// `f32` counterpart of [`decode_alp_f64_selected`].
pub fn decode_alp_f32_selected(
    body: &[u8],
    num_rows: usize,
    active_rows: &[u32],
) -> Result<MutableBuffer<f32>, IoError> {
    decode_body_selected(body, num_rows, active_rows)
}
