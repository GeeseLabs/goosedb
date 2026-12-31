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

//! Multi-column normalized big-endian binary sort keys and adaptive parallel MSD/LSD radix sort.
//!
//! Each sortable column encodes into order-preserving big-endian bytes covering `Boolean`, signed
//! and unsigned integers, canonical IEEE-754 floats (`-0.0 == +0.0`, `NaN > +inf`), `Decimal128`,
//! `Date32`, `TimestampMicros`, and inline/prefix `Utf8`/`Binary` with explicit `NULLS FIRST/LAST`
//! and `ASC`/`DESC` bit flipping.
//!
//! When all sort columns are losslessly encoded (`exact == true`), sorting runs purely on compact
//! `(Key, u32)` tuples via parallel 8-bit MSD scatter + cache-local per-bucket LSD radix sort with
//! zero virtual comparator callbacks. When long strings/binaries or unsupported trailing columns
//! require tie-breaking (`exact == false`), equal-prefix runs resolve ties using the full SQL
//! order.

use std::cmp::Ordering;
use std::mem::MaybeUninit;

use goose_ir::SortExpr;
use goose_vector::FlatVector;
use parking_lot::Mutex;

use crate::error::ExecError;
use crate::memory_pool::MemoryReservation;
use crate::operators::ordering::sort_row_indices;
pub use crate::operators::sort::radix_kernels::radix_sort_fixed_bytes;
pub use crate::operators::sort::radix_kernels::radix_sort_u64;
pub use crate::operators::sort::radix_kernels::radix_sort_u128;
use crate::pool::MorselThreadPool;
pub use crate::primitives::key_pack::ColEncoding;
#[cfg(feature = "test-utils")]
pub use crate::primitives::key_pack::ColKeyLayout;
pub use crate::primitives::key_pack::KeyLayout;
pub use crate::primitives::key_pack::MAX_KEY_BYTES;

/// Minimum row count to launch parallel MSD scatter.
pub(crate) const PARALLEL_RADIX_MIN_ROWS: usize = 16_384;

/// Maximum bucket size handled by insertion/comparison sort before LSD passes.
pub(crate) const SMALL_BUCKET_LIMIT: usize = 256;

fn resolve_ties_in_place<K: Copy + Eq + Send + Sync>(
    items: &mut [(K, u32)],
    drivers: usize,
    tie_cmp: &(impl Fn(u32, u32) -> Ordering + Sync),
) {
    let n = items.len();
    if n <= 1 {
        return;
    }
    let mut runs: Vec<(usize, usize)> = Vec::new();
    let mut i = 0;
    while i < n {
        let key = items[i].0;
        let mut j = i + 1;
        while j < n && items[j].0 == key {
            j += 1;
        }
        if j - i > 1 {
            runs.push((i, j));
        }
        i = j;
    }
    if runs.is_empty() {
        return;
    }
    let cmp = |a: &(K, u32), b: &(K, u32)| tie_cmp(a.1, b.1).then_with(|| a.1.cmp(&b.1));
    if drivers <= 1 || runs.len() == 1 {
        for (lo, hi) in runs {
            sort_row_indices(&mut items[lo..hi], drivers, cmp);
        }
        return;
    }
    // Split out large runs so small tie groups execute in parallel without nested contention.
    let pool = MorselThreadPool::global();
    let mut small: Vec<Mutex<&mut [(K, u32)]>> = Vec::new();
    let mut large: Vec<&mut [(K, u32)]> = Vec::new();
    let mut cursor = 0usize;
    let mut rem = items;
    for (lo, hi) in runs {
        let (_, after_gap) = rem.split_at_mut(lo - cursor);
        let (run, rest) = after_gap.split_at_mut(hi - lo);
        rem = rest;
        cursor = hi;
        if hi - lo >= 8192 {
            large.push(run);
        } else {
            small.push(Mutex::new(run));
        }
    }
    if !small.is_empty() {
        pool.scope(small.len(), &|idx| {
            small[idx].lock().sort_unstable_by(cmp);
        });
    }
    drop(small);
    for run in large {
        sort_row_indices(run, drivers, cmp);
    }
}

fn select_and_sort_packed<K: Copy + Ord + Send + Sync>(
    mut items: Vec<(K, u32)>,
    start: usize,
    end: usize,
    exact: bool,
    drivers: usize,
    radix_full: impl FnOnce(Vec<(K, u32)>) -> Vec<(K, u32)>,
    tie_cmp: &(impl Fn(u32, u32) -> Ordering + Sync),
) -> Vec<u32> {
    let n = items.len();
    let partial = start > 0 || end < n;
    let sorted = if !partial || !exact || (end - start) * 2 >= n {
        let mut full = radix_full(items);
        if !exact {
            resolve_ties_in_place(&mut full, drivers, tie_cmp);
        }
        full
    } else {
        if start > 0 {
            items.select_nth_unstable(start);
        }
        let tail = &mut items[start..];
        if end < start + tail.len() {
            tail.select_nth_unstable(end - start);
        }
        sort_row_indices(&mut tail[..end - start], drivers, |a, b| a.cmp(b));
        items
    };
    sorted[start..end].iter().map(|&(_, r)| r).collect()
}

/// Bounds and worker parallelism for radix-sorting a slice of rows.
#[derive(Clone, Copy)]
pub struct RadixSortRange {
    pub start: usize,
    pub end: usize,
    pub drivers: usize,
}

/// Multi-batch flat key views passed to [`try_radix_sort_multi_batch`].
pub struct MultiBatchRadixKeys<'a> {
    pub batch_keys: &'a [Vec<FlatVector>],
    pub batch_selections: &'a [Option<Vec<u32>>],
    pub batch_offsets: &'a [usize],
    pub total_rows: usize,
}

/// Builds normalized keys and sorts `0..n` for a single flat-key batch, returning the sorted row
/// indices in `range.start..range.end`. Returns `None` if the sort keys cannot be encoded or do
/// not fit in `reservation`.
pub fn try_radix_sort_single_batch(
    keys: &[FlatVector],
    specs: &[SortExpr],
    n: usize,
    range: RadixSortRange,
    reservation: &mut MemoryReservation,
    tie_cmp: &(impl Fn(u32, u32) -> Ordering + Sync),
) -> Option<Vec<u32>> {
    let RadixSortRange {
        start,
        end,
        drivers,
    } = range;
    if n < 256 || start >= end {
        return None;
    }
    let layout = KeyLayout::plan(keys, specs)?;
    let need = layout.scratch_bytes(n, drivers);
    if reservation.try_grow(need).is_err() {
        return None;
    }
    let out = sort_with_layout_single(&layout, keys, n, start, end, drivers, tie_cmp);
    reservation.shrink(need);
    Some(out)
}

fn sort_with_layout_single(
    layout: &KeyLayout,
    keys: &[FlatVector],
    n: usize,
    start: usize,
    end: usize,
    drivers: usize,
    tie_cmp: &(impl Fn(u32, u32) -> Ordering + Sync),
) -> Vec<u32> {
    let eff = MorselThreadPool::effective_workers(n, 32, drivers);
    if layout.total_bytes <= 8 {
        let items = build_single_parallel(n, eff, |r| (layout.encode_row_u64(keys, r), r as u32));
        select_and_sort_packed(
            items,
            start,
            end,
            layout.exact,
            drivers,
            |v| radix_sort_u64(v, true, drivers),
            tie_cmp,
        )
    } else if layout.total_bytes <= 16 {
        let items = build_single_parallel(n, eff, |r| (layout.encode_row_u128(keys, r), r as u32));
        select_and_sort_packed(
            items,
            start,
            end,
            layout.exact,
            drivers,
            |v| radix_sort_u128(v, true, drivers),
            tie_cmp,
        )
    } else if layout.total_bytes <= 24 {
        let items = build_single_parallel(n, eff, |r| {
            (layout.encode_row_fixed::<24>(keys, r), r as u32)
        });
        let width = layout.total_bytes;
        select_and_sort_packed(
            items,
            start,
            end,
            layout.exact,
            drivers,
            |v| radix_sort_fixed_bytes(v, width, true, drivers),
            tie_cmp,
        )
    } else if layout.total_bytes <= 32 {
        let items = build_single_parallel(n, eff, |r| {
            (layout.encode_row_fixed::<32>(keys, r), r as u32)
        });
        let width = layout.total_bytes;
        select_and_sort_packed(
            items,
            start,
            end,
            layout.exact,
            drivers,
            |v| radix_sort_fixed_bytes(v, width, true, drivers),
            tie_cmp,
        )
    } else {
        let items = build_single_parallel(n, eff, |r| {
            (layout.encode_row_fixed::<48>(keys, r), r as u32)
        });
        let width = layout.total_bytes;
        select_and_sort_packed(
            items,
            start,
            end,
            layout.exact,
            drivers,
            |v| radix_sort_fixed_bytes(v, width, true, drivers),
            tie_cmp,
        )
    }
}

fn build_single_parallel<T: Copy + Send + Sync>(
    n: usize,
    eff: usize,
    encode: impl Fn(usize) -> T + Sync,
) -> Vec<T> {
    if eff <= 1 || n < PARALLEL_RADIX_MIN_ROWS {
        return (0..n).map(encode).collect();
    }
    let pool = MorselThreadPool::global();
    let chunk = n.div_ceil(eff).max(4096);
    let mut out: Vec<T> = Vec::with_capacity(n);
    {
        let slices: Vec<Mutex<&mut [MaybeUninit<T>]>> = out.spare_capacity_mut()[..n]
            .chunks_mut(chunk)
            .map(Mutex::new)
            .collect();
        pool.scope(slices.len(), &|ci| {
            let base = ci * chunk;
            let mut slice = slices[ci].lock();
            for (i, slot) in slice.iter_mut().enumerate() {
                slot.write(encode(base + i));
            }
        });
    }
    // SAFETY: every slot in `0..n` was written exactly once.
    unsafe { out.set_len(n) };
    out
}

/// Builds normalized keys across multiple flat-key batches without concatenating payload columns,
/// returning global sorted row indices (`0..input.total_rows`) in `range.start..range.end`.
/// Only unsupported keys return `Ok(None)`; reservation failures propagate as `ExecError`.
pub fn try_radix_sort_multi_batch(
    input: &MultiBatchRadixKeys<'_>,
    specs: &[SortExpr],
    range: RadixSortRange,
    reservation: &mut MemoryReservation,
    tie_cmp: &(impl Fn(u32, u32) -> Ordering + Sync),
) -> exn::Result<Option<Vec<u32>>, ExecError> {
    let MultiBatchRadixKeys {
        batch_keys,
        batch_selections,
        batch_offsets,
        total_rows,
    } = *input;
    let RadixSortRange {
        start,
        end,
        drivers,
    } = range;
    if total_rows == 0 || start >= end {
        return Ok(Some(Vec::new()));
    }
    let Some(layout) = KeyLayout::plan_multi(batch_keys, specs, MAX_KEY_BYTES) else {
        return Ok(None);
    };
    let need = layout.scratch_bytes(total_rows, drivers);
    reservation.try_grow(need)?;
    let eff = MorselThreadPool::effective_workers(total_rows, 32, drivers);
    let out = if layout.total_bytes <= 8 {
        let items = build_multi_parallel(
            batch_keys,
            batch_selections,
            batch_offsets,
            total_rows,
            eff,
            |keys, local, global| (layout.encode_row_u64(keys, local), global),
        );
        select_and_sort_packed(
            items,
            start,
            end,
            layout.exact,
            drivers,
            |v| radix_sort_u64(v, true, drivers),
            tie_cmp,
        )
    } else if layout.total_bytes <= 16 {
        let items = build_multi_parallel(
            batch_keys,
            batch_selections,
            batch_offsets,
            total_rows,
            eff,
            |keys, local, global| (layout.encode_row_u128(keys, local), global),
        );
        select_and_sort_packed(
            items,
            start,
            end,
            layout.exact,
            drivers,
            |v| radix_sort_u128(v, true, drivers),
            tie_cmp,
        )
    } else if layout.total_bytes <= 24 {
        let items = build_multi_parallel(
            batch_keys,
            batch_selections,
            batch_offsets,
            total_rows,
            eff,
            |keys, local, global| (layout.encode_row_fixed::<24>(keys, local), global),
        );
        let width = layout.total_bytes;
        select_and_sort_packed(
            items,
            start,
            end,
            layout.exact,
            drivers,
            |v| radix_sort_fixed_bytes(v, width, true, drivers),
            tie_cmp,
        )
    } else if layout.total_bytes <= 32 {
        let items = build_multi_parallel(
            batch_keys,
            batch_selections,
            batch_offsets,
            total_rows,
            eff,
            |keys, local, global| (layout.encode_row_fixed::<32>(keys, local), global),
        );
        let width = layout.total_bytes;
        select_and_sort_packed(
            items,
            start,
            end,
            layout.exact,
            drivers,
            |v| radix_sort_fixed_bytes(v, width, true, drivers),
            tie_cmp,
        )
    } else {
        let items = build_multi_parallel(
            batch_keys,
            batch_selections,
            batch_offsets,
            total_rows,
            eff,
            |keys, local, global| (layout.encode_row_fixed::<48>(keys, local), global),
        );
        let width = layout.total_bytes;
        select_and_sort_packed(
            items,
            start,
            end,
            layout.exact,
            drivers,
            |v| radix_sort_fixed_bytes(v, width, true, drivers),
            tie_cmp,
        )
    };
    reservation.shrink(need);
    Ok(Some(out))
}

fn build_multi_parallel<T: Copy + Send + Sync>(
    batch_keys: &[Vec<FlatVector>],
    batch_selections: &[Option<Vec<u32>>],
    batch_offsets: &[usize],
    total_rows: usize,
    eff: usize,
    encode: impl Fn(&[FlatVector], usize, u32) -> T + Sync,
) -> Vec<T> {
    let mut out: Vec<T> = Vec::with_capacity(total_rows);
    if eff <= 1 || batch_keys.len() <= 1 {
        for (bi, keys) in batch_keys.iter().enumerate() {
            let base = batch_offsets[bi];
            let count = batch_offsets[bi + 1] - base;
            if let Some(sel) = &batch_selections[bi] {
                for (i, &local) in sel.iter().enumerate() {
                    out.push(encode(keys, local as usize, (base + i) as u32));
                }
            } else {
                for local in 0..count {
                    out.push(encode(keys, local, (base + local) as u32));
                }
            }
        }
        return out;
    }
    let pool = MorselThreadPool::global();
    {
        let mut rem = &mut out.spare_capacity_mut()[..total_rows];
        let mut slices: Vec<Mutex<&mut [MaybeUninit<T>]>> = Vec::with_capacity(batch_keys.len());
        for bi in 0..batch_keys.len() {
            let count = batch_offsets[bi + 1] - batch_offsets[bi];
            let (part, rest) = rem.split_at_mut(count);
            rem = rest;
            slices.push(Mutex::new(part));
        }
        pool.scope(batch_keys.len(), &|bi| {
            let keys = &batch_keys[bi];
            let base = batch_offsets[bi];
            let mut slice = slices[bi].lock();
            if let Some(sel) = &batch_selections[bi] {
                for (i, (&local, slot)) in sel.iter().zip(slice.iter_mut()).enumerate() {
                    slot.write(encode(keys, local as usize, (base + i) as u32));
                }
            } else {
                for (local, slot) in slice.iter_mut().enumerate() {
                    slot.write(encode(keys, local, (base + local) as u32));
                }
            }
        });
    }
    // SAFETY: every batch initialized its exact contiguous slice covering `0..total_rows`.
    unsafe { out.set_len(total_rows) };
    out
}

/// Resolves a global row index into `(batch_idx, local_row)` using `batch_offsets` (`len == batches
/// + 1`).
#[inline]
pub fn locate_global_row(
    global_row: u32,
    batch_offsets: &[usize],
    batch_selections: &[Option<Vec<u32>>],
) -> (usize, usize) {
    let g = global_row as usize;
    let bi = batch_offsets
        .partition_point(|&off| off <= g)
        .saturating_sub(1);
    let rel = g - batch_offsets[bi];
    let local = batch_selections[bi]
        .as_ref()
        .map_or(rel, |sel| sel[rel] as usize);
    (bi, local)
}
