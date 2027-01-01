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

//! Parallel MSD/LSD radix sort kernels for u64, u128, and fixed-width byte keys.

use std::mem::MaybeUninit;

use parking_lot::Mutex;

use crate::operators::ordering::sort_row_indices;
use crate::operators::sort::radix::PARALLEL_RADIX_MIN_ROWS;
use crate::operators::sort::radix::SMALL_BUCKET_LIMIT;
use crate::pool::MorselThreadPool;

type ScatterTargets<'a, T> = Vec<&'a mut [MaybeUninit<T>]>;
type BucketSlice<'a, T> = Mutex<&'a mut [T]>;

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

/// Sorts `(u64, u32)` pairs in ascending `(key, row)` order, preserving input row order on ties
/// when `rows_ascending` is true.
pub fn radix_sort_u64(
    mut items: Vec<(u64, u32)>,
    rows_ascending: bool,
    drivers: usize,
) -> Vec<(u64, u32)> {
    let n = items.len();
    if n <= 1 {
        return items;
    }
    let (all_and, all_or, sorted) = scan_u64_stats(&items, rows_ascending);
    if sorted {
        return items;
    }
    let diff = all_and ^ all_or;
    if diff == 0 {
        if !rows_ascending {
            sort_row_indices(&mut items, drivers, |a, b| a.1.cmp(&b.1));
        }
        return items;
    }
    if n <= SMALL_BUCKET_LIMIT {
        items.sort_unstable();
        return items;
    }
    let top_bit = 63 - diff.leading_zeros();
    let shift = top_bit.saturating_sub(7);
    let eff = MorselThreadPool::effective_workers(n, 32, drivers);
    if eff <= 1 || n < PARALLEL_RADIX_MIN_ROWS || !rows_ascending {
        if !rows_ascending {
            sort_row_indices(&mut items, drivers, |a, b| a.cmp(b));
        } else {
            lsd_sort_u64_bucket(&mut items, 64);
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
        for &(k, _) in &items[start..end] {
            h[((k >> shift) & 0xFF) as usize] += 1;
        }
        h
    });
    let mut bucket_lens = [0usize; 256];
    for h in &hists {
        for b in 0..256 {
            bucket_lens[b] += h[b];
        }
    }
    let mut spare: Vec<(u64, u32)> = Vec::with_capacity(n);
    {
        let mut rem = &mut spare.spare_capacity_mut()[..n];
        let mut chunk_targets: Vec<ScatterTargets<'_, (u64, u32)>> = (0..active_chunks)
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
            scatter_chunk_swcb::<(u64, u32), 8>(&items[start..end], &mut targets, |item| {
                ((item.0 >> shift) & 0xFF) as usize
            });
        });
    }
    // SAFETY: histograms partitioned `0..n` exactly and every chunk initialized its slots.
    unsafe { spare.set_len(n) };
    drop(items);
    if shift == 0 {
        return spare;
    }
    let mut normal: Vec<Mutex<&mut [(u64, u32)]>> = Vec::with_capacity(256);
    let mut heavy: Vec<&mut [(u64, u32)]> = Vec::new();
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
            lsd_sort_u64_bucket(&mut normal[i].lock(), shift);
        });
    }
    drop(normal);
    for bucket in heavy {
        sort_row_indices(bucket, drivers, |a, b| a.cmp(b));
    }
    spare
}

fn scan_u64_stats(items: &[(u64, u32)], rows_ascending: bool) -> (u64, u64, bool) {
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
    (all_and, all_or, sorted)
}

fn msd_sort_u64_pingpong(
    src: &mut [(u64, u32)],
    dst: &mut [(u64, u32)],
    top_shift: u32,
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
    let (all_and, all_or, sorted) = scan_u64_stats(src, true);
    let diff = all_and ^ all_or;
    let mask = if top_shift >= 64 {
        u64::MAX
    } else {
        (1u64 << top_shift) - 1
    };
    let rem_diff = diff & mask;
    if sorted || rem_diff == 0 {
        if write_to_dst {
            dst.copy_from_slice(src);
        }
        return;
    }
    let top_bit = 63 - rem_diff.leading_zeros();
    let shift = top_bit.saturating_sub(7);
    let mut counts = [0usize; 256];
    for &(k, _) in src.iter() {
        counts[((k >> shift) & 0xFF) as usize] += 1;
    }
    let mut offsets = [0usize; 256];
    let mut sum = 0usize;
    for b in 0..256 {
        offsets[b] = sum;
        sum += counts[b];
    }
    for &item in src.iter() {
        let b = ((item.0 >> shift) & 0xFF) as usize;
        dst[offsets[b]] = item;
        offsets[b] += 1;
    }
    if shift == 0 {
        if !write_to_dst {
            src.copy_from_slice(dst);
        }
        return;
    }
    let mut start = 0usize;
    for &c in &counts {
        if c == 1 {
            if !write_to_dst {
                src[start] = dst[start];
            }
        } else if c > 1 {
            msd_sort_u64_pingpong(
                &mut dst[start..start + c],
                &mut src[start..start + c],
                shift,
                !write_to_dst,
            );
        }
        start += c;
    }
}

fn lsd_sort_u64_bucket(bucket: &mut [(u64, u32)], top_shift: u32) {
    let n = bucket.len();
    if n <= 1 {
        return;
    }
    let (all_and, all_or, sorted) = scan_u64_stats(bucket, true);
    let diff = all_and ^ all_or;
    if sorted || diff == 0 {
        return;
    }
    if n <= SMALL_BUCKET_LIMIT {
        bucket.sort_unstable();
        return;
    }
    let mut passes = [0u32; 8];
    let mut num_passes = 0usize;
    let mut shift = 0u32;
    while shift < top_shift {
        if ((diff >> shift) & 0xFF) != 0 {
            passes[num_passes] = shift;
            num_passes += 1;
        }
        shift += 8;
    }
    if num_passes == 0 {
        return;
    }
    if num_passes > 2 && n >= 1024 {
        let mask = if top_shift >= 64 {
            u64::MAX
        } else {
            (1u64 << top_shift) - 1
        };
        let rem_diff = diff & mask;
        if rem_diff == 0 {
            return;
        }
        let top_bit = 63 - rem_diff.leading_zeros();
        let msd_shift = top_bit.saturating_sub(7);
        let mut counts = [0usize; 256];
        for &(k, _) in bucket.iter() {
            counts[((k >> msd_shift) & 0xFF) as usize] += 1;
        }
        let mut offsets = [0usize; 256];
        let mut sum = 0usize;
        for b in 0..256 {
            offsets[b] = sum;
            sum += counts[b];
        }
        let mut tmp: Vec<(u64, u32)> = Vec::with_capacity(n);
        {
            let dst = &mut tmp.spare_capacity_mut()[..n];
            for &item in bucket.iter() {
                let b = ((item.0 >> msd_shift) & 0xFF) as usize;
                dst[offsets[b]].write(item);
                offsets[b] += 1;
            }
        }
        // SAFETY: `counts` partitioned `0..n` exactly and every slot in `0..n` was written.
        unsafe { tmp.set_len(n) };
        if msd_shift == 0 {
            bucket.copy_from_slice(&tmp);
            return;
        }
        let mut start = 0usize;
        for &c in &counts {
            if c == 1 {
                bucket[start] = tmp[start];
            } else if c > 1 {
                msd_sort_u64_pingpong(
                    &mut tmp[start..start + c],
                    &mut bucket[start..start + c],
                    msd_shift,
                    true,
                );
            }
            start += c;
        }
        return;
    }
    let mut tmp: Vec<(u64, u32)> = Vec::with_capacity(n);
    {
        let pass_shift = passes[0];
        let mut counts = [0usize; 256];
        for &(k, _) in bucket.iter() {
            counts[((k >> pass_shift) & 0xFF) as usize] += 1;
        }
        let mut offsets = [0usize; 256];
        let mut sum = 0usize;
        for b in 0..256 {
            offsets[b] = sum;
            sum += counts[b];
        }
        let dst = &mut tmp.spare_capacity_mut()[..n];
        for &item in bucket.iter() {
            let b = ((item.0 >> pass_shift) & 0xFF) as usize;
            dst[offsets[b]].write(item);
            offsets[b] += 1;
        }
    }
    // SAFETY: `counts` partitioned `0..n` exactly and every slot in `0..n` was written.
    unsafe { tmp.set_len(n) };
    let mut src_is_bucket = false;
    for &pass_shift in &passes[1..num_passes] {
        let (src, dst) = if src_is_bucket {
            (&*bucket, tmp.as_mut_slice())
        } else {
            (tmp.as_slice(), &mut *bucket)
        };
        let mut counts = [0usize; 256];
        for &(k, _) in src {
            counts[((k >> pass_shift) & 0xFF) as usize] += 1;
        }
        let mut offsets = [0usize; 256];
        let mut sum = 0usize;
        for b in 0..256 {
            offsets[b] = sum;
            sum += counts[b];
        }
        for &item in src {
            let b = ((item.0 >> pass_shift) & 0xFF) as usize;
            dst[offsets[b]] = item;
            offsets[b] += 1;
        }
        src_is_bucket = !src_is_bucket;
    }
    if !src_is_bucket {
        bucket.copy_from_slice(&tmp);
    }
}

/// Sorts `(u128, u32)` pairs via adaptive parallel MSD scatter + per-bucket LSD radix sort.
pub fn radix_sort_u128(
    mut items: Vec<(u128, u32)>,
    rows_ascending: bool,
    drivers: usize,
) -> Vec<(u128, u32)> {
    let n = items.len();
    if n <= 1 {
        return items;
    }
    let (all_and, all_or, sorted) = scan_u128_stats(&items, rows_ascending);
    if sorted {
        return items;
    }
    let diff = all_and ^ all_or;
    if diff == 0 {
        if !rows_ascending {
            sort_row_indices(&mut items, drivers, |a, b| a.1.cmp(&b.1));
        }
        return items;
    }
    if n <= SMALL_BUCKET_LIMIT {
        items.sort_unstable();
        return items;
    }
    let top_bit = 127 - diff.leading_zeros();
    let shift = top_bit.saturating_sub(7);
    let eff = MorselThreadPool::effective_workers(n, 32, drivers);
    if eff <= 1 || n < PARALLEL_RADIX_MIN_ROWS || !rows_ascending {
        if !rows_ascending {
            sort_row_indices(&mut items, drivers, |a, b| a.cmp(b));
        } else {
            lsd_sort_u128_bucket(&mut items, 128);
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
        for &(k, _) in &items[start..end] {
            h[((k >> shift) & 0xFF) as usize] += 1;
        }
        h
    });
    let mut bucket_lens = [0usize; 256];
    for h in &hists {
        for b in 0..256 {
            bucket_lens[b] += h[b];
        }
    }
    let mut spare: Vec<(u128, u32)> = Vec::with_capacity(n);
    {
        let mut rem = &mut spare.spare_capacity_mut()[..n];
        let mut chunk_targets: Vec<ScatterTargets<'_, (u128, u32)>> = (0..active_chunks)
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
            scatter_chunk_swcb::<(u128, u32), 4>(&items[start..end], &mut targets, |item| {
                ((item.0 >> shift) & 0xFF) as usize
            });
        });
    }
    // SAFETY: histograms partitioned `0..n` exactly and every chunk initialized its slots.
    unsafe { spare.set_len(n) };
    drop(items);
    if shift == 0 {
        return spare;
    }
    let mut normal: Vec<Mutex<&mut [(u128, u32)]>> = Vec::with_capacity(256);
    let mut heavy: Vec<&mut [(u128, u32)]> = Vec::new();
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
            lsd_sort_u128_bucket(&mut normal[i].lock(), shift);
        });
    }
    drop(normal);
    for bucket in heavy {
        sort_row_indices(bucket, drivers, |a, b| a.cmp(b));
    }
    spare
}

fn scan_u128_stats(items: &[(u128, u32)], rows_ascending: bool) -> (u128, u128, bool) {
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
    (all_and, all_or, sorted)
}

fn msd_sort_u128_pingpong(
    src: &mut [(u128, u32)],
    dst: &mut [(u128, u32)],
    top_shift: u32,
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
    let (all_and, all_or, sorted) = scan_u128_stats(src, true);
    let diff = all_and ^ all_or;
    let mask = if top_shift >= 128 {
        u128::MAX
    } else {
        (1u128 << top_shift) - 1
    };
    let rem_diff = diff & mask;
    if sorted || rem_diff == 0 {
        if write_to_dst {
            dst.copy_from_slice(src);
        }
        return;
    }
    let top_bit = 127 - rem_diff.leading_zeros();
    let shift = top_bit.saturating_sub(7);
    let mut counts = [0usize; 256];
    for &(k, _) in src.iter() {
        counts[((k >> shift) & 0xFF) as usize] += 1;
    }
    let mut offsets = [0usize; 256];
    let mut sum = 0usize;
    for b in 0..256 {
        offsets[b] = sum;
        sum += counts[b];
    }
    for &item in src.iter() {
        let b = ((item.0 >> shift) & 0xFF) as usize;
        dst[offsets[b]] = item;
        offsets[b] += 1;
    }
    if shift == 0 {
        if !write_to_dst {
            src.copy_from_slice(dst);
        }
        return;
    }
    let mut start = 0usize;
    for &c in &counts {
        if c == 1 {
            if !write_to_dst {
                src[start] = dst[start];
            }
        } else if c > 1 {
            msd_sort_u128_pingpong(
                &mut dst[start..start + c],
                &mut src[start..start + c],
                shift,
                !write_to_dst,
            );
        }
        start += c;
    }
}

fn lsd_sort_u128_bucket(bucket: &mut [(u128, u32)], top_shift: u32) {
    let n = bucket.len();
    if n <= 1 {
        return;
    }
    let (all_and, all_or, sorted) = scan_u128_stats(bucket, true);
    let diff = all_and ^ all_or;
    if sorted || diff == 0 {
        return;
    }
    if n <= SMALL_BUCKET_LIMIT {
        bucket.sort_unstable();
        return;
    }
    let mut passes = [0u32; 16];
    let mut num_passes = 0usize;
    let mut shift = 0u32;
    while shift < top_shift {
        if ((diff >> shift) & 0xFF) != 0 {
            passes[num_passes] = shift;
            num_passes += 1;
        }
        shift += 8;
    }
    if num_passes == 0 {
        return;
    }
    if num_passes > 2 && n >= 1024 {
        let mask = if top_shift >= 128 {
            u128::MAX
        } else {
            (1u128 << top_shift) - 1
        };
        let rem_diff = diff & mask;
        if rem_diff == 0 {
            return;
        }
        let top_bit = 127 - rem_diff.leading_zeros();
        let msd_shift = top_bit.saturating_sub(7);
        let mut counts = [0usize; 256];
        for &(k, _) in bucket.iter() {
            counts[((k >> msd_shift) & 0xFF) as usize] += 1;
        }
        let mut offsets = [0usize; 256];
        let mut sum = 0usize;
        for b in 0..256 {
            offsets[b] = sum;
            sum += counts[b];
        }
        let mut tmp: Vec<(u128, u32)> = Vec::with_capacity(n);
        {
            let dst = &mut tmp.spare_capacity_mut()[..n];
            for &item in bucket.iter() {
                let b = ((item.0 >> msd_shift) & 0xFF) as usize;
                dst[offsets[b]].write(item);
                offsets[b] += 1;
            }
        }
        // SAFETY: `counts` partitioned `0..n` exactly and every slot in `0..n` was written.
        unsafe { tmp.set_len(n) };
        if msd_shift == 0 {
            bucket.copy_from_slice(&tmp);
            return;
        }
        let mut start = 0usize;
        for &c in &counts {
            if c == 1 {
                bucket[start] = tmp[start];
            } else if c > 1 {
                msd_sort_u128_pingpong(
                    &mut tmp[start..start + c],
                    &mut bucket[start..start + c],
                    msd_shift,
                    true,
                );
            }
            start += c;
        }
        return;
    }
    let mut tmp: Vec<(u128, u32)> = Vec::with_capacity(n);
    {
        let pass_shift = passes[0];
        let mut counts = [0usize; 256];
        for &(k, _) in bucket.iter() {
            counts[((k >> pass_shift) & 0xFF) as usize] += 1;
        }
        let mut offsets = [0usize; 256];
        let mut sum = 0usize;
        for b in 0..256 {
            offsets[b] = sum;
            sum += counts[b];
        }
        let dst = &mut tmp.spare_capacity_mut()[..n];
        for &item in bucket.iter() {
            let b = ((item.0 >> pass_shift) & 0xFF) as usize;
            dst[offsets[b]].write(item);
            offsets[b] += 1;
        }
    }
    // SAFETY: `counts` partitioned `0..n` exactly and every slot in `0..n` was written.
    unsafe { tmp.set_len(n) };
    let mut src_is_bucket = false;
    for &pass_shift in &passes[1..num_passes] {
        let (src, dst) = if src_is_bucket {
            (&*bucket, tmp.as_mut_slice())
        } else {
            (tmp.as_slice(), &mut *bucket)
        };
        let mut counts = [0usize; 256];
        for &(k, _) in src {
            counts[((k >> pass_shift) & 0xFF) as usize] += 1;
        }
        let mut offsets = [0usize; 256];
        let mut sum = 0usize;
        for b in 0..256 {
            offsets[b] = sum;
            sum += counts[b];
        }
        for &item in src {
            let b = ((item.0 >> pass_shift) & 0xFF) as usize;
            dst[offsets[b]] = item;
            offsets[b] += 1;
        }
        src_is_bucket = !src_is_bucket;
    }
    if !src_is_bucket {
        bucket.copy_from_slice(&tmp);
    }
}

/// Sorts `([u8; K], u32)` pairs via adaptive parallel MSD scatter + per-bucket LSD radix sort.
pub fn radix_sort_fixed_bytes<const K: usize>(
    mut items: Vec<([u8; K], u32)>,
    active_bytes: usize,
    rows_ascending: bool,
    drivers: usize,
) -> Vec<([u8; K], u32)> {
    let n = items.len();
    let width = active_bytes.min(K);
    if n <= 1 || width == 0 {
        return items;
    }
    let (diff_mask, first_diff, sorted) = scan_bytes_stats(&items, width, rows_ascending);
    if sorted {
        return items;
    }
    let Some(msd_byte) = first_diff else {
        if !rows_ascending {
            sort_row_indices(&mut items, drivers, |a, b| a.1.cmp(&b.1));
        }
        return items;
    };
    if n <= SMALL_BUCKET_LIMIT {
        items.sort_unstable();
        return items;
    }
    let eff = MorselThreadPool::effective_workers(n, 32, drivers);
    if eff <= 1 || n < PARALLEL_RADIX_MIN_ROWS || !rows_ascending {
        if !rows_ascending {
            sort_row_indices(&mut items, drivers, |a, b| a.cmp(b));
        } else {
            lsd_sort_bytes_bucket(&mut items, msd_byte, width, &diff_mask);
        }
        return items;
    }
    // Extract an 8-bit bit-aligned MSD digit starting at the highest differing bit so narrow
    // leading bytes (e.g. an integer with only 1–2 varying bits in `msd_byte`) still fan out
    // evenly across all 256 buckets instead of concentrating into 2 heavy buckets.
    let lead = diff_mask[msd_byte].leading_zeros();
    let digit_shift = 8 - lead;
    let msd_digit = |k: &[u8; K]| -> usize {
        if lead == 0 || msd_byte + 1 >= width {
            k[msd_byte] as usize
        } else {
            let w = u16::from_be_bytes([k[msd_byte], k[msd_byte + 1]]);
            ((w >> digit_shift) & 0xFF) as usize
        }
    };
    let pool = MorselThreadPool::current();
    let num_chunks = eff.min(n / 4096).max(1);
    let chunk_size = n.div_ceil(num_chunks);
    let active_chunks = n.div_ceil(chunk_size);
    let hists: Vec<[usize; 256]> = pool.map(active_chunks, eff, |ci| {
        let start = ci * chunk_size;
        let end = (start + chunk_size).min(n);
        let mut h = [0usize; 256];
        for (k, _) in &items[start..end] {
            h[msd_digit(k)] += 1;
        }
        h
    });
    let mut bucket_lens = [0usize; 256];
    for h in &hists {
        for b in 0..256 {
            bucket_lens[b] += h[b];
        }
    }
    let mut spare: Vec<([u8; K], u32)> = Vec::with_capacity(n);
    {
        let mut rem = &mut spare.spare_capacity_mut()[..n];
        let mut chunk_targets: Vec<ScatterTargets<'_, ([u8; K], u32)>> = (0..active_chunks)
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
            scatter_chunk_swcb::<([u8; K], u32), 4>(&items[start..end], &mut targets, |item| {
                msd_digit(&item.0)
            });
        });
    }
    // SAFETY: histograms partitioned `0..n` exactly and every chunk initialized its slots.
    unsafe { spare.set_len(n) };
    drop(items);
    if msd_byte + 1 >= width {
        return spare;
    }
    let mut normal: Vec<BucketSlice<'_, ([u8; K], u32)>> = Vec::with_capacity(256);
    let mut heavy: Vec<&mut [([u8; K], u32)]> = Vec::new();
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
            let (b_diff, b_first, b_sorted) = scan_bytes_stats(&guard, width, true);
            if !b_sorted
                && let Some(start_byte) = b_first
                && start_byte >= msd_byte
            {
                lsd_sort_bytes_bucket(&mut guard, start_byte, width, &b_diff);
            }
        });
    }
    drop(normal);
    for bucket in heavy {
        sort_row_indices(bucket, drivers, |a, b| a.cmp(b));
    }
    spare
}

fn scan_bytes_stats<const K: usize>(
    items: &[([u8; K], u32)],
    width: usize,
    rows_ascending: bool,
) -> ([u8; K], Option<usize>, bool) {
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
    let mut first = None;
    for j in 0..width {
        diff[j] = all_and[j] ^ all_or[j];
        if first.is_none() && diff[j] != 0 {
            first = Some(j);
        }
    }
    (diff, first, sorted)
}

fn lsd_sort_bytes_bucket<const K: usize>(
    bucket: &mut [([u8; K], u32)],
    start_byte: usize,
    width: usize,
    diff: &[u8; K],
) {
    let n = bucket.len();
    if n <= SMALL_BUCKET_LIMIT {
        bucket.sort_unstable();
        return;
    }
    let mut passes = [0usize; K];
    let mut num_passes = 0usize;
    for byte_idx in (start_byte..width).rev() {
        if diff[byte_idx] != 0 {
            passes[num_passes] = byte_idx;
            num_passes += 1;
        }
    }
    if num_passes == 0 {
        return;
    }
    // Recursive 8-bit MSD avoids scanning trailing key columns when leading bytes resolve ties.
    if num_passes > 2 && n >= 512 {
        let byte_idx = passes[num_passes - 1];
        let mut counts = [0usize; 256];
        for (k, _) in bucket.iter() {
            counts[k[byte_idx] as usize] += 1;
        }
        let mut offsets = [0usize; 256];
        let mut sum = 0usize;
        for b in 0..256 {
            offsets[b] = sum;
            sum += counts[b];
        }
        let mut tmp: Vec<([u8; K], u32)> = Vec::with_capacity(n);
        {
            let dst = &mut tmp.spare_capacity_mut()[..n];
            for &item in bucket.iter() {
                let b = item.0[byte_idx] as usize;
                dst[offsets[b]].write(item);
                offsets[b] += 1;
            }
        }
        // SAFETY: `counts` partitioned `0..n` exactly and every slot in `0..n` was written.
        unsafe { tmp.set_len(n) };
        if byte_idx + 1 >= width {
            bucket.copy_from_slice(&tmp);
            return;
        }
        let mut start = 0usize;
        for &c in &counts {
            if c == 1 {
                bucket[start] = tmp[start];
            } else if c > 1 {
                msd_sort_bytes_pingpong(
                    &mut tmp[start..start + c],
                    &mut bucket[start..start + c],
                    byte_idx + 1,
                    width,
                    true,
                );
            }
            start += c;
        }
        return;
    }
    let mut tmp: Vec<([u8; K], u32)> = Vec::with_capacity(n);
    {
        let byte_idx = passes[0];
        let mut counts = [0usize; 256];
        for (k, _) in bucket.iter() {
            counts[k[byte_idx] as usize] += 1;
        }
        let mut offsets = [0usize; 256];
        let mut sum = 0usize;
        for b in 0..256 {
            offsets[b] = sum;
            sum += counts[b];
        }
        let dst = &mut tmp.spare_capacity_mut()[..n];
        for &item in bucket.iter() {
            let b = item.0[byte_idx] as usize;
            dst[offsets[b]].write(item);
            offsets[b] += 1;
        }
    }
    // SAFETY: `counts` partitioned `0..n` exactly and every slot in `0..n` was written.
    unsafe { tmp.set_len(n) };
    let mut src_is_bucket = false;
    for &byte_idx in &passes[1..num_passes] {
        let (src, dst) = if src_is_bucket {
            (&*bucket, tmp.as_mut_slice())
        } else {
            (tmp.as_slice(), &mut *bucket)
        };
        let mut counts = [0usize; 256];
        for (k, _) in src {
            counts[k[byte_idx] as usize] += 1;
        }
        let mut offsets = [0usize; 256];
        let mut sum = 0usize;
        for b in 0..256 {
            offsets[b] = sum;
            sum += counts[b];
        }
        for &item in src {
            let b = item.0[byte_idx] as usize;
            dst[offsets[b]] = item;
            offsets[b] += 1;
        }
        src_is_bucket = !src_is_bucket;
    }
    if !src_is_bucket {
        bucket.copy_from_slice(&tmp);
    }
}

fn msd_sort_bytes_pingpong<const K: usize>(
    src: &mut [([u8; K], u32)],
    dst: &mut [([u8; K], u32)],
    start_byte: usize,
    width: usize,
    write_to_dst: bool,
) {
    let n = src.len();
    if n <= 1 || start_byte >= width {
        if write_to_dst && n > 0 {
            dst.copy_from_slice(src);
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
    // Find first differing byte starting at `start_byte`.
    let mut byte_idx = start_byte;
    while byte_idx < width {
        let first = src[0].0[byte_idx];
        if src[1..].iter().any(|(k, _)| k[byte_idx] != first) {
            break;
        }
        byte_idx += 1;
    }
    if byte_idx >= width {
        if write_to_dst {
            dst.copy_from_slice(src);
        }
        return;
    }
    let mut counts = [0usize; 256];
    for (k, _) in src.iter() {
        counts[k[byte_idx] as usize] += 1;
    }
    let mut offsets = [0usize; 256];
    let mut sum = 0usize;
    for b in 0..256 {
        offsets[b] = sum;
        sum += counts[b];
    }
    for &item in src.iter() {
        let b = item.0[byte_idx] as usize;
        dst[offsets[b]] = item;
        offsets[b] += 1;
    }
    if byte_idx + 1 >= width {
        if !write_to_dst {
            src.copy_from_slice(dst);
        }
        return;
    }
    let mut start = 0usize;
    for &c in &counts {
        if c == 1 {
            if !write_to_dst {
                src[start] = dst[start];
            }
        } else if c > 1 {
            msd_sort_bytes_pingpong(
                &mut dst[start..start + c],
                &mut src[start..start + c],
                byte_idx + 1,
                width,
                !write_to_dst,
            );
        }
        start += c;
    }
}

// =============================================================================
// High-Level Entry Points for Sort & Window
// =============================================================================
