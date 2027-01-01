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

//! Parallel MSD/LSD radix sort kernels parameterized over [`RadixKey`] for `u64`, `u128`, and
//! fixed-width byte keys `[u8; K]`.

use std::mem::MaybeUninit;

use parking_lot::Mutex;

use crate::operators::ordering::sort_row_indices;
use crate::operators::sort::radix::PARALLEL_RADIX_MIN_ROWS;
use crate::operators::sort::radix::SMALL_BUCKET_LIMIT;
use crate::pool::MorselThreadPool;

type ScatterTargets<'a, T> = Vec<&'a mut [MaybeUninit<T>]>;
type BucketSlice<'a, T> = Mutex<&'a mut [T]>;

mod sealed {
    pub trait Sealed {}
    impl Sealed for u64 {}
    impl Sealed for u128 {}
    impl<const K: usize> Sealed for [u8; K] {}
}

/// Bit-aligned 8-bit digit descriptor for `[u8; K]` MSD scatter and byte-aligned passes.
#[derive(Clone, Copy)]
struct BytesDigit {
    byte_idx: usize,
    bit_shift: u32,
    use_u16: bool,
}

impl BytesDigit {
    #[inline(always)]
    const fn byte(byte_idx: usize) -> Self {
        Self {
            byte_idx,
            bit_shift: 0,
            use_u16: false,
        }
    }
}

/// Sealed trait describing normalized big-endian radix sort keys (`u64`, `u128`, `[u8; K]`).
trait RadixKey: sealed::Sealed + Copy + Ord + Send + Sync + 'static {
    /// Minimum bucket size to prefer recursive MSD ping-pong over LSD passes when >2 passes differ.
    const MSD_MIN_ROWS: usize;
    /// Static per-call context (`()` for integer keys; active byte width for `[u8; K]`).
    type Ctx: Copy + Send + Sync;
    /// Bitwise difference mask across a slice of keys.
    type Diff: Copy;
    /// Remaining key range after an MSD pass (`top_shift` bit bound or `start_byte` index).
    type Level: Copy + Send + Sync;
    /// 8-bit digit extractor for MSD scatter and recursive ping-pong.
    type Digit: Copy + Send + Sync;
    /// 8-bit digit extractor for byte-aligned LSD passes.
    type Pass: Copy;
    /// Stack-allocated buffer holding the active LSD passes for a key width.
    type PassBuf: AsRef<[Self::Pass]> + AsMut<[Self::Pass]>;

    fn initial_level(ctx: Self::Ctx) -> Self::Level;
    fn is_empty_width(ctx: Self::Ctx) -> bool;

    /// Scans `items` in one pass, returning `(diff_mask, has_any_diff, already_sorted)`.
    fn scan_stats(
        items: &[(Self, u32)],
        ctx: Self::Ctx,
        rows_ascending: bool,
    ) -> (Self::Diff, bool, bool);

    /// Selects the highest differing 8-bit MSD digit below/from `level`, returning
    /// `(digit, remaining_level)`. `remaining_level` is `None` when this digit resolves all
    /// remaining key bits.
    fn msd_digit(
        diff: &Self::Diff,
        level: Self::Level,
        ctx: Self::Ctx,
    ) -> Option<(Self::Digit, Option<Self::Level>)>;

    /// Selects the next MSD digit during recursive ping-pong bucket sorting, returning `None`
    /// when `src` is already sorted or all remaining bits are identical.
    fn next_pingpong_digit(
        src: &[(Self, u32)],
        level: Self::Level,
        ctx: Self::Ctx,
    ) -> Option<(Self::Digit, Option<Self::Level>)>;

    /// Collects active 8-bit LSD passes in least-significant-to-most-significant order.
    fn lsd_passes(diff: &Self::Diff, level: Self::Level, ctx: Self::Ctx) -> (Self::PassBuf, usize);

    /// Computes the remaining `diff` and `level` for a bucket after top-level parallel MSD scatter.
    fn bucket_stats_after_msd(
        bucket: &[(Self, u32)],
        level: Self::Level,
        ctx: Self::Ctx,
    ) -> Option<(Self::Diff, Self::Level)>;

    fn extract_digit(&self, digit: Self::Digit) -> usize;

    fn extract_pass(&self, pass: Self::Pass) -> usize;
}

impl RadixKey for u64 {
    const MSD_MIN_ROWS: usize = 1024;
    type Ctx = ();
    type Diff = u64;
    type Level = u32;
    type Digit = u32;
    type Pass = u32;
    type PassBuf = [u32; 8];

    #[inline(always)]
    fn initial_level(_ctx: ()) -> u32 {
        64
    }

    #[inline(always)]
    fn is_empty_width(_ctx: ()) -> bool {
        false
    }

    fn scan_stats(items: &[(u64, u32)], _ctx: (), rows_ascending: bool) -> (u64, bool, bool) {
        let mut all_and = items[0].0;
        let mut all_or = all_and;
        let mut prev = items[0];
        let mut sorted = true;
        for &cur in &items[1..] {
            all_and &= cur.0;
            all_or |= cur.0;
            sorted &= if rows_ascending {
                prev.0 <= cur.0
            } else {
                prev <= cur
            };
            prev = cur;
        }
        let diff = all_and ^ all_or;
        (diff, diff != 0, sorted)
    }

    #[inline]
    fn msd_digit(diff: &u64, level: u32, _ctx: ()) -> Option<(u32, Option<u32>)> {
        let mask = if level >= 64 {
            u64::MAX
        } else {
            (1u64 << level) - 1
        };
        let rem = *diff & mask;
        if rem == 0 {
            return None;
        }
        let top_bit = 63 - rem.leading_zeros();
        let shift = top_bit.saturating_sub(7);
        Some((shift, (shift > 0).then_some(shift)))
    }

    fn next_pingpong_digit(src: &[(u64, u32)], level: u32, _ctx: ()) -> Option<(u32, Option<u32>)> {
        let (diff, _, sorted) = Self::scan_stats(src, (), true);
        if sorted {
            return None;
        }
        Self::msd_digit(&diff, level, ())
    }

    fn lsd_passes(diff: &u64, level: u32, _ctx: ()) -> ([u32; 8], usize) {
        let mut passes = [0u32; 8];
        let mut num_passes = 0usize;
        let mut shift = 0u32;
        while shift < level {
            if ((*diff >> shift) & 0xFF) != 0 {
                passes[num_passes] = shift;
                num_passes += 1;
            }
            shift += 8;
        }
        (passes, num_passes)
    }

    fn bucket_stats_after_msd(bucket: &[(u64, u32)], level: u32, _ctx: ()) -> Option<(u64, u32)> {
        let (diff, has_diff, sorted) = Self::scan_stats(bucket, (), true);
        (!sorted && has_diff).then_some((diff, level))
    }

    #[inline(always)]
    fn extract_digit(&self, digit: u32) -> usize {
        ((*self >> digit) & 0xFF) as usize
    }

    #[inline(always)]
    fn extract_pass(&self, pass: u32) -> usize {
        ((*self >> pass) & 0xFF) as usize
    }
}

impl RadixKey for u128 {
    const MSD_MIN_ROWS: usize = 1024;
    type Ctx = ();
    type Diff = u128;
    type Level = u32;
    type Digit = u32;
    type Pass = u32;
    type PassBuf = [u32; 16];

    #[inline(always)]
    fn initial_level(_ctx: ()) -> u32 {
        128
    }

    #[inline(always)]
    fn is_empty_width(_ctx: ()) -> bool {
        false
    }

    fn scan_stats(items: &[(u128, u32)], _ctx: (), rows_ascending: bool) -> (u128, bool, bool) {
        let mut all_and = items[0].0;
        let mut all_or = all_and;
        let mut prev = items[0];
        let mut sorted = true;
        for &cur in &items[1..] {
            all_and &= cur.0;
            all_or |= cur.0;
            sorted &= if rows_ascending {
                prev.0 <= cur.0
            } else {
                prev <= cur
            };
            prev = cur;
        }
        let diff = all_and ^ all_or;
        (diff, diff != 0, sorted)
    }

    #[inline]
    fn msd_digit(diff: &u128, level: u32, _ctx: ()) -> Option<(u32, Option<u32>)> {
        let mask = if level >= 128 {
            u128::MAX
        } else {
            (1u128 << level) - 1
        };
        let rem = *diff & mask;
        if rem == 0 {
            return None;
        }
        let top_bit = 127 - rem.leading_zeros();
        let shift = top_bit.saturating_sub(7);
        Some((shift, (shift > 0).then_some(shift)))
    }

    fn next_pingpong_digit(
        src: &[(u128, u32)],
        level: u32,
        _ctx: (),
    ) -> Option<(u32, Option<u32>)> {
        let (diff, _, sorted) = Self::scan_stats(src, (), true);
        if sorted {
            return None;
        }
        Self::msd_digit(&diff, level, ())
    }

    fn lsd_passes(diff: &u128, level: u32, _ctx: ()) -> ([u32; 16], usize) {
        let mut passes = [0u32; 16];
        let mut num_passes = 0usize;
        let mut shift = 0u32;
        while shift < level {
            if ((*diff >> shift) & 0xFF) != 0 {
                passes[num_passes] = shift;
                num_passes += 1;
            }
            shift += 8;
        }
        (passes, num_passes)
    }

    fn bucket_stats_after_msd(bucket: &[(u128, u32)], level: u32, _ctx: ()) -> Option<(u128, u32)> {
        let (diff, has_diff, sorted) = Self::scan_stats(bucket, (), true);
        (!sorted && has_diff).then_some((diff, level))
    }

    #[inline(always)]
    fn extract_digit(&self, digit: u32) -> usize {
        ((*self >> digit) & 0xFF) as usize
    }

    #[inline(always)]
    fn extract_pass(&self, pass: u32) -> usize {
        ((*self >> pass) & 0xFF) as usize
    }
}

impl<const K: usize> RadixKey for [u8; K] {
    const MSD_MIN_ROWS: usize = 512;
    type Ctx = usize;
    type Diff = [u8; K];
    type Level = usize;
    type Digit = BytesDigit;
    type Pass = usize;
    type PassBuf = [usize; K];

    #[inline(always)]
    fn initial_level(_ctx: usize) -> usize {
        0
    }

    #[inline(always)]
    fn is_empty_width(width: usize) -> bool {
        width == 0
    }

    fn scan_stats(
        items: &[([u8; K], u32)],
        width: usize,
        rows_ascending: bool,
    ) -> ([u8; K], bool, bool) {
        let mut all_and = items[0].0;
        let mut all_or = items[0].0;
        let mut prev = &items[0];
        let mut sorted = true;
        for cur in &items[1..] {
            for j in 0..width {
                all_and[j] &= cur.0[j];
                all_or[j] |= cur.0[j];
            }
            sorted &= if rows_ascending {
                prev.0[..width] <= cur.0[..width]
            } else {
                prev <= cur
            };
            prev = cur;
        }
        let mut diff = [0u8; K];
        let mut has_diff = false;
        for j in 0..width {
            diff[j] = all_and[j] ^ all_or[j];
            has_diff |= diff[j] != 0;
        }
        (diff, has_diff, sorted)
    }

    #[inline]
    fn msd_digit(
        diff: &[u8; K],
        level: usize,
        width: usize,
    ) -> Option<(BytesDigit, Option<usize>)> {
        let msd_byte = (level..width).find(|&j| diff[j] != 0)?;
        // Extract an 8-bit bit-aligned MSD digit starting at the highest differing bit so narrow
        // leading bytes (e.g. an integer with only 1-2 varying bits in `msd_byte`) still fan out
        // evenly across all 256 buckets instead of concentrating into 2 heavy buckets.
        let lead = diff[msd_byte].leading_zeros();
        let digit = if lead == 0 || msd_byte + 1 >= width {
            BytesDigit::byte(msd_byte)
        } else {
            BytesDigit {
                byte_idx: msd_byte,
                bit_shift: 8 - lead,
                use_u16: true,
            }
        };
        let next = (msd_byte + 1 < width).then_some(msd_byte + 1);
        Some((digit, next))
    }

    fn next_pingpong_digit(
        src: &[([u8; K], u32)],
        start_byte: usize,
        width: usize,
    ) -> Option<(BytesDigit, Option<usize>)> {
        let mut byte_idx = start_byte;
        while byte_idx < width {
            let first = src[0].0[byte_idx];
            if src[1..].iter().any(|(k, _)| k[byte_idx] != first) {
                break;
            }
            byte_idx += 1;
        }
        if byte_idx >= width {
            return None;
        }
        let next = (byte_idx + 1 < width).then_some(byte_idx + 1);
        Some((BytesDigit::byte(byte_idx), next))
    }

    fn lsd_passes(diff: &[u8; K], start_byte: usize, width: usize) -> ([usize; K], usize) {
        let mut passes = [0usize; K];
        let mut num_passes = 0usize;
        for byte_idx in (start_byte..width).rev() {
            if diff[byte_idx] != 0 {
                passes[num_passes] = byte_idx;
                num_passes += 1;
            }
        }
        (passes, num_passes)
    }

    fn bucket_stats_after_msd(
        bucket: &[([u8; K], u32)],
        level: usize,
        width: usize,
    ) -> Option<([u8; K], usize)> {
        let (diff, has_diff, sorted) = Self::scan_stats(bucket, width, true);
        if sorted || !has_diff {
            return None;
        }
        let first = (level..width).find(|&j| diff[j] != 0)?;
        Some((diff, first))
    }

    #[inline(always)]
    fn extract_digit(&self, digit: BytesDigit) -> usize {
        if !digit.use_u16 {
            self[digit.byte_idx] as usize
        } else {
            let w = u16::from_be_bytes([self[digit.byte_idx], self[digit.byte_idx + 1]]);
            ((w >> digit.bit_shift) & 0xFF) as usize
        }
    }

    #[inline(always)]
    fn extract_pass(&self, pass: usize) -> usize {
        self[pass] as usize
    }
}

/// Scatters `items` into 256 per-bucket target slices through a stack-allocated software
/// write-combining buffer (`SLOTS` items per bucket), flushing contiguous cache-line blocks to
/// avoid L1 dTLB thrashing and set-associativity conflicts on 256-way scatter.
fn scatter_chunk_swcb<T: Copy, const SLOTS: usize>(
    items: &[T],
    targets: &mut [&mut [MaybeUninit<T>]],
    mut bucket_of: impl FnMut(&T) -> usize,
) {
    let mut buf = [[const { MaybeUninit::<T>::uninit() }; SLOTS]; 256];
    let mut fill = [0u8; 256];
    let mut pos = [0usize; 256];

    for item in items {
        let b = bucket_of(item);
        let f = fill[b] as usize;
        buf[b][f].write(*item);
        if f + 1 == SLOTS {
            let p = pos[b];
            targets[b][p..p + SLOTS].copy_from_slice(&buf[b]);
            pos[b] = p + SLOTS;
            fill[b] = 0;
        } else {
            fill[b] = (f + 1) as u8;
        }
    }
    for b in 0..256 {
        let f = fill[b] as usize;
        if f > 0 {
            let p = pos[b];
            targets[b][p..p + f].copy_from_slice(&buf[b][..f]);
        }
    }
}

/// Sorts `(K, u32)` pairs via adaptive parallel MSD scatter + per-bucket LSD/MSD radix sort,
/// preserving input row order on ties when `rows_ascending` is true.
fn radix_sort_generic<K: RadixKey, const SLOTS: usize>(
    mut items: Vec<(K, u32)>,
    ctx: K::Ctx,
    rows_ascending: bool,
    drivers: usize,
) -> Vec<(K, u32)> {
    let n = items.len();
    if n <= 1 || K::is_empty_width(ctx) {
        return items;
    }
    let (diff, has_diff, sorted) = K::scan_stats(&items, ctx, rows_ascending);
    if sorted {
        return items;
    }
    if !has_diff {
        if !rows_ascending {
            sort_row_indices(&mut items, drivers, |a, b| a.1.cmp(&b.1));
        }
        return items;
    }
    if n <= SMALL_BUCKET_LIMIT {
        items.sort_unstable();
        return items;
    }
    let initial = K::initial_level(ctx);
    let Some((msd_digit, next_level)) = K::msd_digit(&diff, initial, ctx) else {
        if !rows_ascending {
            sort_row_indices(&mut items, drivers, |a, b| a.1.cmp(&b.1));
        }
        return items;
    };
    let eff = MorselThreadPool::effective_workers(n, 32, drivers);
    if eff <= 1 || n < PARALLEL_RADIX_MIN_ROWS || !rows_ascending {
        if !rows_ascending {
            sort_row_indices(&mut items, drivers, |a, b| a.cmp(b));
        } else {
            lsd_sort_bucket(&mut items, &diff, initial, ctx);
        }
        return items;
    }
    let pool = MorselThreadPool::current();
    let num_chunks = eff.min(n / 4096).max(1);
    let chunk_size = n.div_ceil(num_chunks);
    let active_chunks = n.div_ceil(chunk_size);
    let hists: Vec<[usize; 256]> = pool.map(active_chunks, eff, |ci| {
        let start = ci * chunk_size;
        let end = (start + chunk_size).min(n);
        let mut h = [0usize; 256];
        for (k, _) in &items[start..end] {
            h[k.extract_digit(msd_digit)] += 1;
        }
        h
    });
    let mut bucket_lens = [0usize; 256];
    for h in &hists {
        for b in 0..256 {
            bucket_lens[b] += h[b];
        }
    }
    let mut spare: Vec<(K, u32)> = Vec::with_capacity(n);
    {
        let mut rem = &mut spare.spare_capacity_mut()[..n];
        let mut chunk_targets: Vec<ScatterTargets<'_, (K, u32)>> = (0..active_chunks)
            .map(|_| Vec::with_capacity(256))
            .collect();
        for b in 0..256 {
            let (mut b_rem, rest) = rem.split_at_mut(bucket_lens[b]);
            rem = rest;
            for ci in 0..active_chunks {
                let (part, tail) = b_rem.split_at_mut(hists[ci][b]);
                chunk_targets[ci].push(part);
                b_rem = tail;
            }
        }
        let target_locks: Vec<_> = chunk_targets.into_iter().map(Mutex::new).collect();
        pool.scope(active_chunks, &|ci| {
            let start = ci * chunk_size;
            let end = (start + chunk_size).min(n);
            let mut targets = target_locks[ci].lock();
            scatter_chunk_swcb::<(K, u32), SLOTS>(&items[start..end], &mut targets, |item| {
                item.0.extract_digit(msd_digit)
            });
        });
    }
    // SAFETY: histograms partitioned `0..n` exactly and every chunk initialized its slots.
    unsafe { spare.set_len(n) };
    drop(items);
    let Some(next_level) = next_level else {
        return spare;
    };
    let mut normal: Vec<BucketSlice<'_, (K, u32)>> = Vec::with_capacity(256);
    let mut heavy: Vec<&mut [(K, u32)]> = Vec::new();
    let heavy_threshold = (n / eff).max(65_536);
    let mut rem = spare.as_mut_slice();
    for &blen in &bucket_lens {
        let (head, tail) = rem.split_at_mut(blen);
        rem = tail;
        if blen <= 1 {
            continue;
        }
        if blen >= heavy_threshold {
            heavy.push(head);
        } else {
            normal.push(Mutex::new(head));
        }
    }
    if !normal.is_empty() {
        pool.scope(normal.len(), &|i| {
            let mut guard = normal[i].lock();
            if let Some((b_diff, b_level)) = K::bucket_stats_after_msd(&guard, next_level, ctx) {
                lsd_sort_bucket(&mut guard, &b_diff, b_level, ctx);
            }
        });
    }
    drop(normal);
    for bucket in heavy {
        sort_row_indices(bucket, drivers, |a, b| a.cmp(b));
    }
    spare
}

fn msd_sort_pingpong<K: RadixKey>(
    src: &mut [(K, u32)],
    dst: &mut [(K, u32)],
    level: K::Level,
    ctx: K::Ctx,
    write_to_dst: bool,
) {
    let n = src.len();
    if n <= 1 {
        if write_to_dst && n == 1 {
            dst[0] = src[0];
        }
        return;
    }
    if n <= SMALL_BUCKET_LIMIT {
        src.sort_unstable();
        if write_to_dst {
            dst.copy_from_slice(src);
        }
        return;
    }
    let Some((digit, next_level)) = K::next_pingpong_digit(src, level, ctx) else {
        if write_to_dst {
            dst.copy_from_slice(src);
        }
        return;
    };
    let mut counts = [0usize; 256];
    for (k, _) in src.iter() {
        counts[k.extract_digit(digit)] += 1;
    }
    let mut offsets = [0usize; 256];
    let mut sum = 0usize;
    for b in 0..256 {
        offsets[b] = sum;
        sum += counts[b];
    }
    for &item in src.iter() {
        let b = item.0.extract_digit(digit);
        dst[offsets[b]] = item;
        offsets[b] += 1;
    }
    let Some(next_level) = next_level else {
        if !write_to_dst {
            src.copy_from_slice(dst);
        }
        return;
    };
    let mut start = 0usize;
    for &c in &counts {
        if c == 1 {
            if !write_to_dst {
                src[start] = dst[start];
            }
        } else if c > 1 {
            msd_sort_pingpong(
                &mut dst[start..start + c],
                &mut src[start..start + c],
                next_level,
                ctx,
                !write_to_dst,
            );
        }
        start += c;
    }
}

fn lsd_sort_bucket<K: RadixKey>(
    bucket: &mut [(K, u32)],
    diff: &K::Diff,
    level: K::Level,
    ctx: K::Ctx,
) {
    let n = bucket.len();
    if n <= 1 {
        return;
    }
    if n <= SMALL_BUCKET_LIMIT {
        bucket.sort_unstable();
        return;
    }
    let (passes_buf, num_passes) = K::lsd_passes(diff, level, ctx);
    let passes = &passes_buf.as_ref()[..num_passes];
    if num_passes == 0 {
        return;
    }
    // Recursive 8-bit MSD avoids scanning trailing key bytes when leading digits resolve ties.
    if num_passes > 2 && n >= K::MSD_MIN_ROWS {
        let Some((digit, next_level)) = K::msd_digit(diff, level, ctx) else {
            return;
        };
        let mut counts = [0usize; 256];
        for (k, _) in bucket.iter() {
            counts[k.extract_digit(digit)] += 1;
        }
        let mut offsets = [0usize; 256];
        let mut sum = 0usize;
        for b in 0..256 {
            offsets[b] = sum;
            sum += counts[b];
        }
        let mut tmp: Vec<(K, u32)> = Vec::with_capacity(n);
        {
            let dst = &mut tmp.spare_capacity_mut()[..n];
            for &item in bucket.iter() {
                let b = item.0.extract_digit(digit);
                dst[offsets[b]].write(item);
                offsets[b] += 1;
            }
        }
        // SAFETY: `counts` partitioned `0..n` exactly and every slot in `0..n` was written.
        unsafe { tmp.set_len(n) };
        let Some(next_level) = next_level else {
            bucket.copy_from_slice(&tmp);
            return;
        };
        let mut start = 0usize;
        for &c in &counts {
            if c == 1 {
                bucket[start] = tmp[start];
            } else if c > 1 {
                msd_sort_pingpong(
                    &mut tmp[start..start + c],
                    &mut bucket[start..start + c],
                    next_level,
                    ctx,
                    true,
                );
            }
            start += c;
        }
        return;
    }
    let mut tmp: Vec<(K, u32)> = Vec::with_capacity(n);
    {
        let pass = passes[0];
        let mut counts = [0usize; 256];
        for (k, _) in bucket.iter() {
            counts[k.extract_pass(pass)] += 1;
        }
        let mut offsets = [0usize; 256];
        let mut sum = 0usize;
        for b in 0..256 {
            offsets[b] = sum;
            sum += counts[b];
        }
        let dst = &mut tmp.spare_capacity_mut()[..n];
        for &item in bucket.iter() {
            let b = item.0.extract_pass(pass);
            dst[offsets[b]].write(item);
            offsets[b] += 1;
        }
    }
    // SAFETY: `counts` partitioned `0..n` exactly and every slot in `0..n` was written.
    unsafe { tmp.set_len(n) };
    let mut src_is_bucket = false;
    for &pass in &passes[1..] {
        let (src, dst) = if src_is_bucket {
            (&*bucket, tmp.as_mut_slice())
        } else {
            (tmp.as_slice(), &mut *bucket)
        };
        let mut counts = [0usize; 256];
        for (k, _) in src {
            counts[k.extract_pass(pass)] += 1;
        }
        let mut offsets = [0usize; 256];
        let mut sum = 0usize;
        for b in 0..256 {
            offsets[b] = sum;
            sum += counts[b];
        }
        for &item in src {
            let b = item.0.extract_pass(pass);
            dst[offsets[b]] = item;
            offsets[b] += 1;
        }
        src_is_bucket = !src_is_bucket;
    }
    if !src_is_bucket {
        bucket.copy_from_slice(&tmp);
    }
}

/// Sorts `(u64, u32)` pairs in ascending `(key, row)` order, preserving input row order on ties
/// when `rows_ascending` is true.
pub fn radix_sort_u64(
    items: Vec<(u64, u32)>,
    rows_ascending: bool,
    drivers: usize,
) -> Vec<(u64, u32)> {
    radix_sort_generic::<u64, 8>(items, (), rows_ascending, drivers)
}

/// Sorts `(u128, u32)` pairs via adaptive parallel MSD scatter + per-bucket LSD radix sort.
pub fn radix_sort_u128(
    items: Vec<(u128, u32)>,
    rows_ascending: bool,
    drivers: usize,
) -> Vec<(u128, u32)> {
    radix_sort_generic::<u128, 4>(items, (), rows_ascending, drivers)
}

/// Sorts `([u8; K], u32)` pairs via adaptive parallel MSD scatter + per-bucket LSD radix sort.
pub fn radix_sort_fixed_bytes<const K: usize>(
    items: Vec<([u8; K], u32)>,
    active_bytes: usize,
    rows_ascending: bool,
    drivers: usize,
) -> Vec<([u8; K], u32)> {
    radix_sort_generic::<[u8; K], 4>(items, active_bytes.min(K), rows_ascending, drivers)
}
