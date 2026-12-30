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

//! Direct-mapped, serial salted, and sharded parallel hash-join lookup construction.

use std::mem::MaybeUninit;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::AtomicU32;
use std::sync::atomic::Ordering;

use goose_ir::DataType;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use parking_lot::Mutex;

use crate::config::FastPath;
use crate::config::FastPathSwitches;
use crate::error::ExecError;
use crate::operators::hash_join::EMPTY_BUCKET;
use crate::operators::hash_join::PARALLEL_INIT_MIN_ELEMS;
use crate::operators::hash_join::alloc_empty_buckets;
use crate::operators::hash_join::filter::IntKeyChunk;
use crate::operators::hash_join::filter::IntKeySource;
use crate::operators::hash_join::filter::fill_exact_bitset_chunks;
use crate::operators::hash_join::hash_u64;
#[cfg(feature = "test-utils")]
use crate::operators::hash_join::lookup::DEFAULT_MAX_DIRECT_BYTES;
use crate::operators::hash_join::lookup::EntryGeneric;
use crate::operators::hash_join::lookup::EntryU64;
use crate::operators::hash_join::lookup::EntryU128;
use crate::operators::hash_join::lookup::Lookup;
use crate::operators::hash_join::lookup::LookupUse;
use crate::operators::hash_join::lookup::SaltedTable;
use crate::operators::hash_join::lookup::Storage;
use crate::operators::hash_join::lookup::mix_directory_hash;
use crate::operators::hash_join::lookup::salted_bucket_count;
use crate::operators::hash_join::lookup::salted_tag;
use crate::operators::hash_join::lookup_pack::DomainField;
use crate::operators::hash_join::lookup_pack::NarrowDomain;
use crate::operators::hash_join::lookup_pack::build_domain_fields;
use crate::operators::hash_join::lookup_pack::compute_domain_bounds;
use crate::operators::hash_join::lookup_pack::hash_wide;
use crate::operators::hash_join::lookup_pack::hashed;
use crate::operators::hash_join::lookup_pack::pack_domain_build;
use crate::operators::hash_join::lookup_pack::pack_single_u64;
use crate::operators::hash_join::lookup_pack::width;
use crate::operators::hash_join::lookup_pack::with_int_slice;
use crate::pool::MorselThreadPool;

pub fn fill_chunks<T: Copy + Default + Send>(
    rows: usize,
    workers: usize,
    fill: impl Fn(usize, &mut [T]) + Sync,
) -> Vec<T> {
    let _phase = goose_ir::timeline::phase("fill lookup arrays");
    if workers <= 1 || rows < PARALLEL_INIT_MIN_ELEMS {
        let mut out = vec![T::default(); rows];
        fill(0, &mut out);
        return out;
    }
    let mut out = Vec::<T>::with_capacity(rows);
    let size = rows.div_ceil(workers);
    let parts: Vec<_> = out.spare_capacity_mut()[..rows]
        .chunks_mut(size)
        .map(Mutex::new)
        .collect();
    MorselThreadPool::global().scope(parts.len(), &|i| {
        let mut raw = parts[i].lock();
        raw.fill(MaybeUninit::new(T::default()));
        // SAFETY: Every element of `raw` was initialized to `T::default()` above.
        let slice =
            unsafe { std::slice::from_raw_parts_mut(raw.as_mut_ptr().cast::<T>(), raw.len()) };
        fill(i * size, slice);
    });
    // SAFETY: Every element in `0..rows` belongs to one disjoint chunk in `parts`
    // and was initialized before `scope` returned.
    unsafe {
        out.set_len(rows);
    }
    out
}

/// A direct slot identifies the full key. Unique builds need only a row id per slot;
/// duplicate builds additionally link matching row ids in insertion order.
pub fn build_direct<T: Copy + Sync + Into<i64>>(
    values: &[T],
    valid: Option<&Bitmap>,
    min: i64,
    slots: usize,
    workers: usize,
    valid_rows: usize,
) -> (Vec<u32>, Vec<u32>, usize) {
    // Scatter an injective domain in parallel. Uniqueness is established from
    // actual inserts. Rebuild collision chains in row order if a key repeats.
    let mut heads = if workers > 1 && slots >= valid_rows && values.len() >= 65536 {
        let _phase = goose_ir::timeline::phase("scatter direct keys");
        let mut buckets = alloc_empty_buckets(slots, workers);
        let inserted = {
            let heads = AtomicU32::from_mut_slice(&mut buckets);
            let chunk = values.len().div_ceil(workers);
            MorselThreadPool::global().map(workers, workers, |worker| {
                let start = worker * chunk;
                let mut count = 0;
                for (row, &value) in values.iter().enumerate().skip(start).take(chunk) {
                    if valid.is_none_or(|v| v.is_set(row)) {
                        let slot = value.into().wrapping_sub(min) as usize;
                        count += usize::from(
                            heads[slot].swap(row as u32, Ordering::Relaxed) == EMPTY_BUCKET,
                        );
                    }
                }
                count
            })
        };
        if inserted.iter().sum::<usize>() == valid_rows {
            return (buckets, Vec::new(), valid_rows);
        }
        let chunk = slots.div_ceil(workers);
        let pieces: Vec<_> = buckets.chunks_mut(chunk).map(Mutex::new).collect();
        MorselThreadPool::global().scope(pieces.len(), &|i| {
            pieces[i].lock().fill(EMPTY_BUCKET);
        });
        buckets
    } else {
        alloc_empty_buckets(slots, workers)
    };
    let mut links = Vec::new();
    let mut distinct = 0;
    for (row, &value) in values.iter().enumerate() {
        if valid.is_some_and(|v| !v.is_set(row)) {
            continue;
        }
        let slot = value.into().wrapping_sub(min) as usize;
        let previous = std::mem::replace(&mut heads[slot], row as u32);
        if previous == EMPTY_BUCKET {
            distinct += 1;
        } else {
            if links.is_empty() {
                links.resize(values.len(), EMPTY_BUCKET);
            }
            links[row] = previous;
        }
    }
    (heads, links, distinct)
}

/// Upper bound on build threads for a sharded bucket table. Each worker keeps
/// one count and offset per shard, so the workspace grows with their product.
const MAX_SHARD_WORKERS: usize = 64;
/// Salted 64-bit directory slots per shard: 32,768 * 8B = 256 KiB (stays inside L2 cache).
const TARGET_SALTED_SHARD_SLOTS: usize = 32_768;
/// Cap salted build shards at 64 so per-worker scatter streams avoid L1 dTLB thrashing.
const MAX_SALTED_BUILD_SHARDS: usize = 64;

fn salted_build_shards(slots: usize, workers: usize) -> usize {
    let desired = slots
        .div_ceil(TARGET_SALTED_SHARD_SLOTS)
        .next_power_of_two();
    desired
        .min(MAX_SALTED_BUILD_SHARDS)
        .max(workers.next_power_of_two().min(MAX_SALTED_BUILD_SHARDS))
        .min(slots)
}

/// Fixed stack chunk size used by both serial and sharded salted directory builders to
/// avoid row-proportional temporary key/hash heap allocations (`0 B/row` transient heap
/// in the serial path).
const SALTED_CHUNK_ROWS: usize = 1024;

/// Fixed per-page item count for sharded partition buckets, bounding per-shard tail slack
/// without `Vec` capacity-doubling overshoots.
const SHARD_PAGE_LEN: usize = 64;

/// Builds a chainless 64-bit salted-tag directory and contiguous bucket-ordered entries
/// on a single thread using only a fixed stack chunk buffer (zero row-proportional
/// temporary heap allocations, so peak heap equals `directory + entries + overflow_lens`).
fn build_salted_serial<K: Copy + Default, T: Copy + Default>(
    rows: usize,
    slots: usize,
    valid: Option<&Bitmap>,
    fill_chunk: impl Fn(usize, &mut [K]),
    hash_key: impl Fn(K) -> u64,
    make_entry: impl Fn(usize, K) -> T,
) -> SaltedTable<T> {
    debug_assert!(slots.is_power_of_two());
    let mask = slots - 1;
    let mut directory = vec![0u64; slots];
    let mut chunk_buf = [K::default(); SALTED_CHUNK_ROWS];

    // Pass 1: count rows per slot and OR-accumulate 16-bit salted tags.
    let mut start = 0usize;
    while start < rows {
        let len = (rows - start).min(SALTED_CHUNK_ROWS);
        fill_chunk(start, &mut chunk_buf[..len]);
        for (i, &key) in chunk_buf[..len].iter().enumerate() {
            let row = start + i;
            if valid.is_some_and(|v| !v.is_set(row)) {
                continue;
            }
            let sh = mix_directory_hash(hash_key(key));
            let slot = sh as usize & mask;
            let tag = salted_tag(sh);
            directory[slot] = (directory[slot] | (u64::from(tag) << 48)) + 1;
        }
        start += len;
    }

    // Pass 2: exclusive prefix sum into directory words (+ overflow table for >= u16::MAX).
    let mut offset = 0u32;
    let mut overflow_lens = Vec::new();
    for (slot, word) in directory.iter_mut().enumerate() {
        let w = *word;
        let cnt = (w & 0xFFFF_FFFF_FFFF) as u32;
        if cnt == 0 {
            *word = 0;
            continue;
        }
        let tag_bits = w & (0xFFFF_u64 << 48);
        let len16 = if cnt >= u16::MAX as u32 {
            overflow_lens.push((slot as u32, cnt));
            u16::MAX as u64
        } else {
            u64::from(cnt)
        };
        let end = offset + cnt;
        *word = tag_bits | (u64::from(end) << 16) | len16;
        offset = end;
    }

    // Pass 3: scatter in reverse chunk/row order so each bucket holds ascending row IDs.
    let mut entries = vec![T::default(); offset as usize];
    let mut end = rows;
    while end > 0 {
        let chunk_start = end.saturating_sub(SALTED_CHUNK_ROWS);
        let len = end - chunk_start;
        fill_chunk(chunk_start, &mut chunk_buf[..len]);
        for i in (0..len).rev() {
            let row = chunk_start + i;
            if valid.is_some_and(|v| !v.is_set(row)) {
                continue;
            }
            let key = chunk_buf[i];
            let sh = mix_directory_hash(hash_key(key));
            let slot = sh as usize & mask;
            directory[slot] -= 1u64 << 16;
            let pos = ((directory[slot] >> 16) & 0xFFFF_FFFF) as usize;
            entries[pos] = make_entry(row, key);
        }
        end = chunk_start;
    }
    SaltedTable {
        directory,
        overflow_lens,
        entries,
    }
}

/// Naturally aligned per-shard scatter item (avoids cross-cache-line unaligned stores
/// during the parallel partition scatter phase).
#[repr(C)]
#[derive(Clone, Copy, Default)]
struct ShardItem<T: Copy> {
    entry: T,
    local_slot: u32,
    tag: u16,
}

type ShardPages<T> = Vec<Vec<ShardItem<T>>>;

/// Parallel cache-sharded builder for the chainless 64-bit salted-tag directory.
/// Streams keys in stack-resident chunks, hashes each build row once into fixed-size
/// per-shard pages (zero row-ordered key/hash copies), and scatters each shard's
/// 256 KiB `u64` directory slice L2-resident (capped at 64 shards).
fn build_salted_sharded<K: Copy + Default, T: Copy + Default + Send + Sync>(
    rows: usize,
    slots: usize,
    valid: Option<&Bitmap>,
    workers: usize,
    fill_chunk: impl Fn(usize, &mut [K]) + Sync,
    hash_key: impl Fn(K) -> u64 + Sync,
    make_entry: impl Fn(usize, K) -> T + Sync,
) -> SaltedTable<T> {
    debug_assert!(slots.is_power_of_two() && u32::try_from(slots - 1).is_ok());
    let pool = MorselThreadPool::global();
    let chunk = rows.div_ceil(workers);
    let shards = salted_build_shards(slots, workers);
    let width = slots / shards;
    let shard_shift = width.trailing_zeros();
    let local_mask = width - 1;
    let mask = slots - 1;

    let partition_phase = goose_ir::timeline::phase("partition salted directory");
    let partitioned: Vec<(Vec<usize>, Vec<ShardPages<T>>)> =
        pool.map(rows.div_ceil(chunk), workers, |task| {
            let start = task * chunk;
            let end = (start + chunk).min(rows);
            let mut counts = vec![0usize; shards];
            let mut shard_pages: Vec<ShardPages<T>> = (0..shards).map(|_| Vec::new()).collect();
            let mut chunk_buf = [K::default(); SALTED_CHUNK_ROWS];
            let mut cur = start;
            while cur < end {
                let len = (end - cur).min(SALTED_CHUNK_ROWS);
                fill_chunk(cur, &mut chunk_buf[..len]);
                for (i, &key) in chunk_buf[..len].iter().enumerate() {
                    let row = cur + i;
                    if valid.is_some_and(|bm| !bm.is_set(row)) {
                        continue;
                    }
                    let sh = mix_directory_hash(hash_key(key));
                    let bucket = sh as usize & mask;
                    let shard = bucket >> shard_shift;
                    let pages = &mut shard_pages[shard];
                    if pages.last().is_none_or(|p| p.len() == SHARD_PAGE_LEN) {
                        pages.push(Vec::with_capacity(SHARD_PAGE_LEN));
                    }
                    pages.last_mut().unwrap().push(ShardItem {
                        entry: make_entry(row, key),
                        local_slot: (bucket & local_mask) as u32,
                        tag: salted_tag(sh),
                    });
                    counts[shard] += 1;
                }
                cur += len;
            }
            (counts, shard_pages)
        });
    drop(partition_phase);

    let mut shard_totals = vec![0usize; shards];
    for (counts, _) in &partitioned {
        for s in 0..shards {
            shard_totals[s] += counts[s];
        }
    }
    let mut shard_base = Vec::with_capacity(shards + 1);
    shard_base.push(0usize);
    for &tot in &shard_totals {
        shard_base.push(shard_base[shard_base.len() - 1] + tot);
    }
    let total_valid = shard_base[shards];

    let _phase = goose_ir::timeline::phase("scatter salted directory");
    let mut directory = Vec::<u64>::with_capacity(slots);
    let mut entries = Vec::<T>::with_capacity(total_valid);
    let shard_overflows = {
        let dir_pieces: Vec<_> = directory.spare_capacity_mut()[..slots]
            .chunks_mut(width)
            .map(Mutex::new)
            .collect();
        let mut ent_rem: &mut [MaybeUninit<T>] = &mut entries.spare_capacity_mut()[..total_valid];
        let mut ent_pieces: Vec<Mutex<&mut [MaybeUninit<T>]>> = Vec::with_capacity(shards);
        for &tot in &shard_totals {
            let (head, tail) = ent_rem.split_at_mut(tot);
            ent_pieces.push(Mutex::new(head));
            ent_rem = tail;
        }
        debug_assert!(ent_rem.is_empty());

        pool.map(shards, workers, |shard| {
            let mut raw_dir = dir_pieces[shard].lock();
            raw_dir.fill(MaybeUninit::new(0u64));
            // SAFETY: Every element in this shard's `width`-slot slice was zero-initialized above.
            let dir = unsafe {
                std::slice::from_raw_parts_mut(raw_dir.as_mut_ptr().cast::<u64>(), raw_dir.len())
            };
            for (_, shard_pages) in &partitioned {
                for page in &shard_pages[shard] {
                    for item in page {
                        let s = item.local_slot as usize;
                        dir[s] = (dir[s] | (u64::from(item.tag) << 48)) + 1;
                    }
                }
            }
            let base = shard_base[shard];
            let mut offset = base as u32;
            let mut local_overflow = Vec::new();
            for (local_slot, word) in dir.iter_mut().enumerate() {
                let w = *word;
                let cnt = (w & 0xFFFF_FFFF_FFFF) as u32;
                if cnt == 0 {
                    *word = 0;
                    continue;
                }
                let tag_bits = w & (0xFFFF_u64 << 48);
                let len16 = if cnt >= u16::MAX as u32 {
                    local_overflow.push(((shard * width + local_slot) as u32, cnt));
                    u16::MAX as u64
                } else {
                    u64::from(cnt)
                };
                let end = offset + cnt;
                *word = tag_bits | (u64::from(end) << 16) | len16;
                offset = end;
            }
            debug_assert_eq!(offset as usize, base + shard_totals[shard]);

            let mut ent_dst = ent_pieces[shard].lock();
            for (_, shard_pages) in partitioned.iter().rev() {
                for page in shard_pages[shard].iter().rev() {
                    for item in page.iter().rev() {
                        let s = item.local_slot as usize;
                        dir[s] -= 1u64 << 16;
                        let global_pos = ((dir[s] >> 16) & 0xFFFF_FFFF) as usize;
                        ent_dst[global_pos - base].write(item.entry);
                    }
                }
            }
            local_overflow
        })
    };
    // SAFETY: Every shard initialized its exact disjoint slices of `directory` and `entries`.
    unsafe {
        directory.set_len(slots);
        entries.set_len(total_valid);
    }
    let mut overflow_lens = Vec::new();
    for part in shard_overflows {
        overflow_lens.extend(part);
    }
    SaltedTable {
        directory,
        overflow_lens,
        entries,
    }
}

pub fn validity(keys: &[FlatVector], null_equals_null: &[bool]) -> Option<Bitmap> {
    keys.iter()
        .enumerate()
        .filter_map(|(idx, key)| {
            if null_equals_null.get(idx) == Some(&true) {
                None
            } else {
                key.nulls()
            }
        })
        .cloned()
        .reduce(|a, b| a.bitwise_and(&b))
}

/// Cap the bitmap by both the lookup budget and the cost of retaining raw keys.
/// Compare in words before converting the inclusive domain to a byte count.
pub(crate) fn existence_bitset_bytes(span: u64, valid: usize, budget: usize) -> Option<usize> {
    let cap = budget
        .min(1024 * 1024 * 1024)
        .min(valid.saturating_mul(8).max(4096));
    (span / 64 < (cap / 8) as u64).then(|| (span / 64 + 1) as usize * 8)
}

/// Divides the direct budget into the bytes a direct layout may retain beyond the salted
/// table it replaces. A built table stays pinned while later operators run, so a pool
/// too small to absorb the excess keeps the compact layout.
const DIRECT_EXCESS_DIVISOR: usize = 32;

/// Most free memory a spillable build must leave beside a direct layout. It covers scan
/// windows and batches of the pipeline that probes the table.
const DIRECT_SPILL_HEADROOM_BYTES: usize = 16 * 1024 * 1024;

/// Memory terms for admitting a direct layout.
#[derive(Clone, Copy)]
struct DirectBudget {
    max_bytes: usize,
    /// The caller spills its input when the lookup does not fit.
    spillable: bool,
}

/// Reserves an optional structure. A memory limit declines it; other errors propagate.
fn fits_budget(reserved: exn::Result<(), ExecError>) -> exn::Result<bool, ExecError> {
    match reserved {
        Ok(()) => Ok(true),
        Err(e) if e.code == goose_ir::ErrorCode::MemoryLimitExceeded => Ok(false),
        Err(e) => Err(e),
    }
}

/// Salted directory layout for keys that no direct-mapped structure serves.
enum SaltedPlan {
    DomainU64(NarrowDomain),
    DomainU128(Vec<DomainField>),
    Generic,
}

impl SaltedPlan {
    fn entry_width(&self) -> usize {
        match self {
            Self::DomainU64(_) => size_of::<EntryU64>(),
            Self::DomainU128(_) => size_of::<EntryU128>(),
            Self::Generic => size_of::<EntryGeneric>(),
        }
    }

    fn shard_item_bytes(&self) -> usize {
        match self {
            Self::DomainU64(_) => size_of::<ShardItem<EntryU64>>(),
            Self::DomainU128(_) => size_of::<ShardItem<EntryU128>>(),
            Self::Generic => size_of::<ShardItem<EntryGeneric>>(),
        }
    }
}

/// Lookup structure chosen for a non-empty key list.
enum Layout {
    /// No build row can match.
    Empty,
    /// Membership bits replace the rows of an `EXISTS` probe.
    ExistenceBitset {
        min: i64,
        max: i64,
        words: Vec<u64>,
    },
    Direct(Storage),
    Salted(SaltedPlan),
}

/// Facts about one build side that decide and size its lookup layout.
struct BuildShape<'a> {
    keys: &'a [FlatVector],
    valid: Option<&'a Bitmap>,
    rows: usize,
    matchable_rows: usize,
    workers: usize,
    /// Bytes held by the key columns, validity bits and null-safe flags.
    key_bytes: usize,
    hashed_slots: usize,
    exists_only: bool,
    direct: DirectBudget,
    fast_paths: &'a FastPathSwitches,
    reserve: &'a mut dyn FnMut(usize) -> exn::Result<(), ExecError>,
}

impl BuildShape<'_> {
    fn select_layout(&mut self, all_int: bool) -> exn::Result<Layout, ExecError> {
        if !all_int {
            return Ok(Layout::Salted(SaltedPlan::Generic));
        }
        // These bounds also drive packing, so sparse domains scan the keys only once.
        let Some(bounds) = compute_domain_bounds(self.keys, self.valid, self.rows, self.workers)
        else {
            return Ok(Layout::Empty);
        };
        if let [(min, max)] = bounds[..] {
            if self.exists_only
                && self.fast_paths.enabled(FastPath::JoinExistenceBitset)
                && let Some(words) = self.existence_words(min, max)
            {
                self.fast_paths.record(FastPath::JoinExistenceBitset);
                return Ok(Layout::ExistenceBitset { min, max, words });
            }
            let single = || Layout::Salted(SaltedPlan::DomainU64(NarrowDomain::SingleInt));
            return Ok(self
                .try_direct(min, max)?
                .map_or_else(single, Layout::Direct));
        }
        if !self.fast_paths.enabled(FastPath::JoinPackedKeys) {
            return Ok(Layout::Salted(SaltedPlan::Generic));
        }
        Ok(Layout::Salted(match build_domain_fields(&bounds) {
            Some((fields, 0..=64)) => SaltedPlan::DomainU64(NarrowDomain::Integer(fields)),
            Some((fields, _)) => SaltedPlan::DomainU128(fields),
            _ => SaltedPlan::Generic,
        }))
    }

    fn existence_words(&mut self, min: i64, max: i64) -> Option<Vec<u64>> {
        let span = min.abs_diff(max);
        let bytes = existence_bitset_bytes(span, self.matchable_rows, self.direct.max_bytes)?;
        (self.reserve)(self.key_bytes.saturating_add(bytes)).ok()?;
        let chunk = self.rows.div_ceil(self.workers);
        let chunks: Vec<_> = (0..self.rows)
            .step_by(chunk)
            .map(|start| {
                let range = start..start.saturating_add(chunk).min(self.rows);
                IntKeyChunk::new(IntKeySource::Flat(&self.keys[0]), None, range)
            })
            .collect();
        fill_exact_bitset_chunks(&chunks, (min, max), false, false, self.workers > 1, None)
    }

    /// A direct row-id array when it is worth its footprint: always up to L1 size
    /// (16 KiB), up to 8x the hashed footprint when L2-sized (<= 1 MiB), and up to
    /// 2x above that. Its excess over the salted table must also be small against the
    /// budget.
    ///
    /// A direct array is often the smaller layout, so it can fit where the salted table
    /// would make the caller spill. Filling the pool with it starves the probe pipeline,
    /// which cannot spill the table back. A spillable build therefore also needs room for
    /// the salted footprint, up to a fixed headroom.
    fn try_direct(&mut self, min: i64, max: i64) -> exn::Result<Option<Storage>, ExecError> {
        if !self.fast_paths.enabled(FastPath::JoinDirectLookup) {
            return Ok(None);
        }
        let valid_rows = self.matchable_rows;
        let span = (i128::from(max) - i128::from(min)) as u128;
        let direct_bytes = (span + 1).saturating_mul(size_of::<u32>() as u128);
        if direct_bytes > self.direct.max_bytes as u128 {
            return Ok(None);
        }
        let hash_bytes = (salted_bucket_count(valid_rows)? as u128)
            .saturating_mul(size_of::<u64>() as u128)
            .saturating_add((valid_rows as u128).saturating_mul(size_of::<EntryU64>() as u128));
        let use_direct = direct_bytes <= 16_384
            || (direct_bytes <= 1_048_576 && direct_bytes <= hash_bytes.saturating_mul(8))
            || direct_bytes <= hash_bytes.saturating_mul(2);
        if !use_direct {
            return Ok(None);
        }
        let slots = (span + 1) as usize;
        // Budget the duplicate links before attempting this layout. Return the unused
        // portion once uniqueness has been established from the input itself.
        let unique_bytes = self.key_bytes.saturating_add(slots.saturating_mul(4));
        let linked_bytes = unique_bytes.saturating_add(self.rows.saturating_mul(4));
        let salted_bytes = self.salted_bytes(&SaltedPlan::DomainU64(NarrowDomain::SingleInt));
        if linked_bytes.saturating_sub(salted_bytes) > self.direct.max_bytes / DIRECT_EXCESS_DIVISOR
        {
            return Ok(None);
        }
        let admitted_bytes = if self.direct.spillable {
            salted_bytes.clamp(
                linked_bytes,
                linked_bytes.saturating_add(DIRECT_SPILL_HEADROOM_BYTES),
            )
        } else {
            linked_bytes
        };
        if !fits_budget((self.reserve)(admitted_bytes))? {
            return Ok(None);
        }
        self.fast_paths.record(FastPath::JoinDirectLookup);
        let (buckets, next, distinct) = with_int_slice!(&self.keys[0], |s| {
            build_direct(s, self.valid, min, slots, self.workers, valid_rows)
        });
        let retained_bytes = if next.is_empty() {
            unique_bytes
        } else {
            linked_bytes
        };
        (self.reserve)(retained_bytes)?;
        Ok(Some(Storage::Direct {
            min,
            max,
            distinct,
            buckets,
            next,
        }))
    }

    /// Bytes a salted table retains, excluding its overflow lengths.
    fn salted_bytes(&self, plan: &SaltedPlan) -> usize {
        self.key_bytes
            .saturating_add(self.hashed_slots.saturating_mul(size_of::<u64>()))
            .saturating_add(self.matchable_rows.saturating_mul(plan.entry_width()))
    }

    /// Admits the parallel sharded builder when its scatter workspace fits beside the
    /// `retained` table, returning its worker count.
    fn try_admit_sharded_build(
        &mut self,
        plan: &SaltedPlan,
        retained: usize,
    ) -> exn::Result<Option<usize>, ExecError> {
        let workers = self.workers.min(MAX_SHARD_WORKERS);
        let slots = self.hashed_slots;
        let eligible = self.fast_paths.enabled(FastPath::JoinShardedBuild)
            && self.rows > 131_072
            && workers > 1
            && slots >= workers
            && u32::try_from(slots - 1).is_ok();
        if !eligible {
            return Ok(None);
        }
        let shards = salted_build_shards(slots, workers);
        let item_bytes = plan.shard_item_bytes();
        let page_slack = workers
            .saturating_mul(shards)
            .saturating_mul(SHARD_PAGE_LEN)
            .saturating_mul(item_bytes);
        let offsets = workers
            .saturating_mul(shards + 1)
            .saturating_mul(4 * size_of::<usize>());
        let workspace = self
            .rows
            .saturating_mul(item_bytes)
            .saturating_add(page_slack)
            .saturating_add(offsets);
        if !fits_budget((self.reserve)(retained.saturating_add(workspace)))? {
            return Ok(None);
        }
        self.fast_paths.record(FastPath::JoinShardedBuild);
        Ok(Some(workers))
    }

    /// Returns the table and the capacity of its overflow lengths.
    fn build_salted_table<K: Copy + Default + Send, T: Copy + Default + Send + Sync>(
        &self,
        shard_workers: Option<usize>,
        fill_chunk: impl Fn(usize, &mut [K]) + Sync,
        hash_key: impl Fn(K) -> u64 + Sync,
        make_entry: impl Fn(usize, K) -> T + Sync,
    ) -> (SaltedTable<T>, usize) {
        let (rows, slots, valid) = (self.rows, self.hashed_slots, self.valid);
        let table = if let Some(workers) = shard_workers {
            build_salted_sharded(
                rows, slots, valid, workers, fill_chunk, hash_key, make_entry,
            )
        } else {
            build_salted_serial(rows, slots, valid, fill_chunk, hash_key, make_entry)
        };
        let overflow_cap = table.overflow_lens.capacity();
        (table, overflow_cap)
    }

    fn build_salted(&self, plan: SaltedPlan, shard_workers: Option<usize>) -> (Storage, usize) {
        let keys = self.keys;
        match plan {
            SaltedPlan::DomainU64(layout) => {
                let make = |r, v| EntryU64::new(v, r as u32);
                let (table, cap) = match &layout {
                    NarrowDomain::SingleInt => self.build_salted_table(
                        shard_workers,
                        |start, out| pack_single_u64(&keys[0], start, out),
                        hash_u64,
                        make,
                    ),
                    NarrowDomain::Integer(fields) => self.build_salted_table(
                        shard_workers,
                        |start, out| pack_domain_build(keys, fields, start, out),
                        hash_u64,
                        make,
                    ),
                };
                (Storage::DomainU64 { layout, table }, cap)
            }
            SaltedPlan::DomainU128(fields) => {
                let (table, cap) = self.build_salted_table(
                    shard_workers,
                    |start, out| pack_domain_build(keys, &fields, start, out),
                    hash_wide,
                    |r, v| EntryU128::new(v, r as u32),
                );
                (Storage::DomainU128 { fields, table }, cap)
            }
            SaltedPlan::Generic => {
                let (table, cap) = self.build_salted_table(
                    shard_workers,
                    |start, out| hashed(keys, start, out),
                    |h| h,
                    |r, h| EntryGeneric::new(h, r as u32),
                );
                (Storage::Generic { table }, cap)
            }
        }
    }
}

impl Lookup {
    #[cfg(feature = "test-utils")]
    pub fn build(
        keys: Vec<FlatVector>,
        rows: usize,
        drivers: usize,
    ) -> exn::Result<Self, ExecError> {
        Self::build_with_budget(keys, rows, drivers, DEFAULT_MAX_DIRECT_BYTES)
    }

    #[cfg(feature = "test-utils")]
    pub fn build_with_budget(
        keys: Vec<FlatVector>,
        rows: usize,
        drivers: usize,
        max_direct_bytes: usize,
    ) -> exn::Result<Self, ExecError> {
        Self::build_reserved(
            keys,
            rows,
            drivers,
            max_direct_bytes,
            &[],
            |_| Ok(()),
            &FastPathSwitches::default(),
        )
    }

    pub fn build_reserved(
        keys: Vec<FlatVector>,
        rows: usize,
        drivers: usize,
        max_direct_bytes: usize,
        null_equals_null: &[bool],
        reserve: impl FnMut(usize) -> exn::Result<(), ExecError>,
        fast_paths: &FastPathSwitches,
    ) -> exn::Result<Self, ExecError> {
        Self::build_for(
            keys,
            rows,
            drivers,
            max_direct_bytes,
            LookupUse::Rows(null_equals_null),
            fast_paths,
            reserve,
        )
    }

    /// Builds for a caller that spills its input when `reserve` refuses the lookup.
    pub(crate) fn build_spillable(
        keys: Vec<FlatVector>,
        rows: usize,
        drivers: usize,
        max_direct_bytes: usize,
        null_equals_null: &[bool],
        reserve: impl FnMut(usize) -> exn::Result<(), ExecError>,
        fast_paths: &FastPathSwitches,
    ) -> exn::Result<Self, ExecError> {
        Self::build_within(
            keys,
            rows,
            drivers,
            DirectBudget {
                max_bytes: max_direct_bytes,
                spillable: true,
            },
            LookupUse::Rows(null_equals_null),
            fast_paths,
            reserve,
        )
    }

    pub(crate) fn build_for(
        keys: Vec<FlatVector>,
        rows: usize,
        drivers: usize,
        max_direct_bytes: usize,
        usage: LookupUse<'_>,
        fast_paths: &FastPathSwitches,
        reserve: impl FnMut(usize) -> exn::Result<(), ExecError>,
    ) -> exn::Result<Self, ExecError> {
        Self::build_within(
            keys,
            rows,
            drivers,
            DirectBudget {
                max_bytes: max_direct_bytes,
                spillable: false,
            },
            usage,
            fast_paths,
            reserve,
        )
    }

    fn build_within(
        keys: Vec<FlatVector>,
        rows: usize,
        drivers: usize,
        direct: DirectBudget,
        usage: LookupUse<'_>,
        fast_paths: &FastPathSwitches,
        mut reserve: impl FnMut(usize) -> exn::Result<(), ExecError>,
    ) -> exn::Result<Self, ExecError> {
        let null_equals_null = match usage {
            LookupUse::Rows(flags) => flags,
            LookupUse::Exists => &[],
        };
        if rows > EMPTY_BUCKET as usize {
            return Err(exn::Exn::new(ExecError::overflow(
                "Join build exceeds vector row limit",
            )));
        }
        if !null_equals_null.is_empty() && null_equals_null.len() != keys.len() {
            exn::bail!(ExecError::internal(
                "Null-safe join key flags do not match the key count"
            ));
        }
        let key_types: Vec<DataType> = keys.iter().map(FlatVector::data_type).collect();
        if keys.is_empty() {
            return Ok(Self {
                keys,
                key_types,
                null_equals_null: Vec::new(),
                storage: Storage::All,
                rows,
                matchable_rows: rows,
                unique_single_int: OnceLock::new(),
            });
        }
        let workers = MorselThreadPool::effective_workers(rows, 8, drivers);
        // When a build key column contains zero NULLs, `IS NOT DISTINCT FROM` can never
        // match a NULL probe key and has identical join semantics to `=`, unlocking integer
        // bitset, direct, and packed lookup fast paths.
        let effective_null_eq: Vec<bool> = if null_equals_null.iter().any(|&flag| flag) {
            null_equals_null
                .iter()
                .enumerate()
                .map(|(i, &flag)| {
                    flag && keys[i].nulls().is_some_and(|bits| bits.count_ones() < rows)
                })
                .collect()
        } else {
            Vec::new()
        };
        let null_equals_null = if effective_null_eq.iter().any(|&flag| flag) {
            effective_null_eq.as_slice()
        } else {
            &[]
        };
        let all_int = !null_equals_null.iter().any(|&flag| flag)
            && keys.iter().all(|v| width(&v.data_type()).is_some());
        let valid = validity(&keys, null_equals_null);
        let matchable_rows = valid.as_ref().map_or(rows, |bits| bits.count_ones());
        let mut allocations = goose_ir::hash::TableSet::default();
        let mut key_bytes = null_equals_null.len();
        let mut visit = |id, bytes| {
            if allocations.insert(id) {
                key_bytes = key_bytes.saturating_add(bytes);
            }
        };
        for key in &keys {
            key.visit_allocations(&mut visit);
        }
        if let Some(bits) = &valid {
            bits.visit_allocation(&mut visit);
        }
        let mut shape = BuildShape {
            keys: &keys,
            valid: valid.as_ref(),
            rows,
            matchable_rows,
            workers,
            key_bytes,
            hashed_slots: salted_bucket_count(rows)?,
            exists_only: matches!(usage, LookupUse::Exists),
            direct,
            fast_paths,
            reserve: &mut reserve,
        };
        let storage = match shape.select_layout(all_int)? {
            Layout::Empty => Storage::Empty,
            Layout::Direct(storage) => storage,
            Layout::ExistenceBitset { min, max, words } => {
                let (dt, words) = (keys[0].data_type(), Arc::new(words));
                return Ok(Self::from_int_bitset(min, max, dt, words, rows, false));
            }
            Layout::Salted(plan) => {
                let retained = shape.salted_bytes(&plan);
                (shape.reserve)(retained)?;
                if matches!(
                    plan,
                    SaltedPlan::DomainU128(_) | SaltedPlan::DomainU64(NarrowDomain::Integer(_))
                ) {
                    fast_paths.record(FastPath::JoinPackedKeys);
                }
                let shard_workers = shape.try_admit_sharded_build(&plan, retained)?;
                let (storage, overflow_cap) = shape.build_salted(plan, shard_workers);
                if shard_workers.is_some() || overflow_cap > 0 {
                    let overflow = overflow_cap.saturating_mul(size_of::<(u32, u32)>());
                    (shape.reserve)(retained.saturating_add(overflow))?;
                }
                storage
            }
        };
        Ok(Self {
            keys,
            key_types,
            null_equals_null: null_equals_null.to_vec(),
            storage,
            rows,
            matchable_rows,
            unique_single_int: OnceLock::new(),
        })
    }
}
