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

//! Packed order-key construction and per-partition sorting for window frames.

use std::cmp::Ordering;

use goose_ir::WindowExpr;
use goose_ir::WindowFunc;
use goose_vector::FlatVector;

use crate::memory_pool::MemoryReservation;
use crate::operators::window::ordered_prefix;
pub use crate::primitives::key_pack::OrderedKeyCol as PackedCol;

/// Maximum free pool headroom optional packed-order scratch must leave behind on bounded pools.
const PACKED_SCRATCH_HEADROOM_MAX: usize = 8 * 1024 * 1024;

/// Releases temporary packed-order scratch as soon as a partition finishes sorting/scanning.
pub(crate) struct PackedScratchGuard<'a>(&'a mut MemoryReservation);

impl Drop for PackedScratchGuard<'_> {
    fn drop(&mut self) {
        self.0.clear();
    }
}

/// Reserves optional packed-order scratch only if the bounded pool still retains headroom for
/// concurrent workers and exchanges, releasing the charge as soon as the guard drops.
pub(crate) fn acquire_packed_scratch<'a>(
    scratch: &'a mut MemoryReservation,
    bytes: usize,
) -> Option<PackedScratchGuard<'a>> {
    let headroom = scratch.pool().filter(|p| p.is_bounded()).map_or(0, |p| {
        (p.limit_bytes() / 8).min(PACKED_SCRATCH_HEADROOM_MAX)
    });
    scratch.clear();
    scratch.try_grow_with_headroom(bytes, headroom).ok()?;
    Some(PackedScratchGuard(scratch))
}

pub(crate) enum PackedOrder<'a> {
    One(PackedCol<'a>),
    Two(PackedCol<'a>, PackedCol<'a>),
}

impl<'a> PackedOrder<'a> {
    pub(crate) fn try_new(keys: &'a [FlatVector], specs: &[goose_ir::SortExpr]) -> Option<Self> {
        match (keys, specs) {
            ([v0], [s0]) => Some(Self::One(PackedCol::from_flat(v0, s0.asc)?)),
            ([v0, v1], [s0, s1]) => Some(Self::Two(
                PackedCol::from_flat(v0, s0.asc)?,
                PackedCol::from_flat(v1, s1.asc)?,
            )),
            _ => None,
        }
    }
}

fn order_partition_packed<K: Copy + Ord + Send + Sync>(
    rows: &mut [u32],
    mut packed: Vec<(K, u32)>,
    bound_func: Option<WindowFunc>,
    limit: Option<usize>,
    peers: &mut Vec<std::ops::Range<usize>>,
    workers: usize,
) -> usize {
    let mut len = packed.len();
    if let Some(k) = limit.filter(|k| *k > 0 && *k < packed.len())
        && matches!(bound_func, Some(WindowFunc::Rank | WindowFunc::RowNumber))
    {
        let (_, boundary, _) = packed.select_nth_unstable(k - 1);
        let boundary_key = boundary.0;
        if bound_func == Some(WindowFunc::RowNumber) {
            len = k;
        } else {
            let mut kept = 0;
            for pos in 0..packed.len() {
                if packed[pos].0 <= boundary_key {
                    packed.swap(kept, pos);
                    kept += 1;
                }
            }
            len = kept;
        }
    }
    let slice = &mut packed[..len];
    crate::operators::ordering::sort_row_indices(slice, workers, |a, b| a.cmp(b));
    peers.clear();
    let mut pos = 0;
    while pos < slice.len() {
        if bound_func == Some(WindowFunc::DenseRank) && limit.is_some_and(|k| peers.len() >= k) {
            len = pos;
            break;
        }
        let start = pos;
        let key = slice[start].0;
        pos += 1;
        while pos < slice.len() && slice[pos].0 == key {
            pos += 1;
        }
        peers.push(start..pos);
    }
    for (dst, &(_, row)) in rows[..len].iter_mut().zip(&slice[..len]) {
        *dst = row;
    }
    len
}

pub(crate) struct OrderPartitionOpts<'a> {
    pub(crate) first: &'a WindowExpr,
    pub(crate) bound_func: Option<WindowFunc>,
    pub(crate) limit: Option<usize>,
    pub(crate) packed: Option<&'a PackedOrder<'a>>,
    pub(crate) workers: usize,
    pub(crate) radix_sort: bool,
}

pub(crate) fn order_partition(
    rows: &mut [u32],
    opts: OrderPartitionOpts<'_>,
    compare: &(impl Fn(usize, usize) -> Ordering + Sync),
    peers: &mut Vec<std::ops::Range<usize>>,
    packed_scratch: &mut MemoryReservation,
) -> usize {
    let OrderPartitionOpts {
        first,
        bound_func,
        limit,
        packed,
        workers,
        radix_sort,
    } = opts;
    if rows.len() >= 16
        && !first.order_by.is_empty()
        && let Some(order) = packed
    {
        let scratch_factor = if workers > 1 && rows.len() >= 512 {
            2
        } else {
            1
        };
        match order {
            PackedOrder::One(c0) => {
                let bytes = rows
                    .len()
                    .saturating_mul(size_of::<(u64, u32)>())
                    .saturating_mul(scratch_factor);
                if let Some(_scratch) = acquire_packed_scratch(packed_scratch, bytes) {
                    if rows.len() >= 512 && radix_sort && limit.is_none() {
                        let (buf, min_key, max_key, is_sorted, rows_asc) =
                            ordered_prefix::build_packed_one(rows, c0, workers);
                        let sorted = ordered_prefix::radix_sort_packed(
                            buf, min_key, max_key, is_sorted, rows_asc, workers,
                        );
                        peers.clear();
                        let mut pos = 0;
                        while pos < sorted.len() {
                            let start = pos;
                            let key = sorted[start].0;
                            pos += 1;
                            while pos < sorted.len() && sorted[pos].0 == key {
                                pos += 1;
                            }
                            peers.push(start..pos);
                        }
                        ordered_prefix::scatter_packed_rows(&sorted, rows, workers);
                        return sorted.len();
                    }
                    let buf: Vec<(u64, u32)> =
                        rows.iter().map(|&r| (c0.key(r as usize), r)).collect();
                    return order_partition_packed(rows, buf, bound_func, limit, peers, workers);
                }
            }
            PackedOrder::Two(c0, c1) => {
                let bytes = rows
                    .len()
                    .saturating_mul(size_of::<((u64, u64), u32)>())
                    .saturating_mul(scratch_factor);
                if let Some(_scratch) = acquire_packed_scratch(packed_scratch, bytes) {
                    let buf: Vec<((u64, u64), u32)> = rows
                        .iter()
                        .map(|&r| {
                            let ru = r as usize;
                            ((c0.key(ru), c1.key(ru)), r)
                        })
                        .collect();
                    return order_partition_packed(rows, buf, bound_func, limit, peers, workers);
                }
            }
        }
    }
    let mut len = rows.len();
    let total_order = |a: &u32, b: &u32| compare(*a as usize, *b as usize).then_with(|| a.cmp(b));
    // The Kth row bounds RANK as well as ROW_NUMBER. RANK retains every peer
    // of that boundary. DENSE_RANK instead stops after K distinct keys.
    if let Some(k) = limit.filter(|k| *k > 0 && *k < rows.len())
        && matches!(bound_func, Some(WindowFunc::Rank | WindowFunc::RowNumber))
    {
        let (_, boundary, _) = rows.select_nth_unstable_by(k - 1, total_order);
        let boundary = *boundary as usize;
        if bound_func == Some(WindowFunc::RowNumber) {
            len = k;
        } else {
            let mut kept = 0;
            for pos in 0..rows.len() {
                if compare(rows[pos] as usize, boundary).is_le() {
                    rows.swap(kept, pos);
                    kept += 1;
                }
            }
            len = kept;
        }
    }
    let rows = &mut rows[..len];
    if !first.order_by.is_empty() || limit.is_some() {
        crate::operators::ordering::sort_row_indices(rows, workers, total_order);
    }
    peers.clear();
    let mut pos = 0;
    while pos < rows.len() {
        if bound_func == Some(WindowFunc::DenseRank) && limit.is_some_and(|k| peers.len() >= k) {
            len = pos;
            break;
        }
        let start = pos;
        pos += 1;
        while pos < rows.len()
            && compare(rows[start] as usize, rows[pos] as usize) == Ordering::Equal
        {
            pos += 1;
        }
        peers.push(start..pos);
    }

    len
}

// Return a clamped, half-open endpoint for ROWS bounds. Apply the exclusive-end
// adjustment before clamping so a frame entirely before the partition stays empty.
