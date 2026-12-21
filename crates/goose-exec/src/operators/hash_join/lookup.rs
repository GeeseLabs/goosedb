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

//! Shared equijoin and correlated-domain lookup. Chains retain original build
//! row IDs so residual predicates and payload gathers see the same row.
use std::mem::MaybeUninit;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::AtomicU32;
use std::sync::atomic::Ordering;

use goose_ir::DataType;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use parking_lot::Mutex;

use super::EMPTY_BUCKET;
use super::PARALLEL_INIT_MIN_ELEMS;
use super::alloc_empty_buckets;
use super::filter::IntKeyChunk;
use super::filter::IntKeySource;
use super::filter::fill_exact_bitset_chunks;
use super::hash_u64;
use super::lookup_pack::*;
use crate::config::FastPath;
use crate::config::FastPathSwitches;
use crate::error::ExecError;
use crate::pool::MorselThreadPool;

/// Default upper cap on direct-mapped integer bucket table bytes when query memory is unbounded.
pub const DEFAULT_MAX_DIRECT_BYTES: usize = 256 * 1024 * 1024;

/// Decorrelates a 64-bit hash before indexing the local salted directory so keys
/// pre-partitioned by distributed `Exchange(Hash)` on low bits (`h & (W - 1)`) spread
/// uniformly across all local buckets and preserve the 16-bit salted Bloom tag selectivity.
#[inline(always)]
pub fn mix_directory_hash(h: u64) -> u64 {
    ((h ^ (h >> 32)).wrapping_mul(0x9e37_79b9_7f4a_7c15)).rotate_right(32)
}

/// Computes a non-zero 2-distinct-bit 16-bit salted Bloom tag from the high-entropy
/// upper 16 bits of a mixed directory hash `sh`.
///
/// Multiple colliding keys in the same bucket OR their tags into the 16-bit tag slot of
/// the 64-bit directory word, allowing unmatched probes to reject empty buckets and >96%
/// of false collisions via `(dir_tag & probe_tag) != probe_tag` in a single word load.
#[inline(always)]
pub fn salted_tag(sh: u64) -> u16 {
    let hi = (sh >> 48) as u32;
    let b1 = hi & 15;
    let b2 = (b1 + 1 + ((((hi >> 4) & 255) * 15) >> 8)) & 15;
    (1u16 << b1) | (1u16 << b2)
}

/// Resolves the contiguous entry slice `[start, end)` encoded in a non-zero 64-bit directory
/// word (`bits 48..64 = tag`, `bits 16..48 = start`, `bits 0..16 = len` or `u16::MAX` escape).
#[inline(always)]
pub(crate) fn resolve_bucket_range(
    word: u64,
    slot: usize,
    overflow_lens: &[(u32, u32)],
) -> (usize, usize) {
    let start = ((word >> 16) & 0xFFFF_FFFF) as usize;
    let raw_len = (word & 0xFFFF) as u32;
    let len = if raw_len < u16::MAX as u32 {
        raw_len as usize
    } else {
        let idx = overflow_lens
            .binary_search_by_key(&(slot as u32), |&(s, _)| s)
            .expect("overflow bucket length recorded during salted directory build");
        overflow_lens[idx].1 as usize
    };
    (start, start + len)
}

/// Compact zero-padding flat entry for `DomainU64` hashed joins (12 bytes).
#[repr(C, packed(4))]
#[derive(Clone, Copy, Default, Debug)]
pub struct EntryU64 {
    pub key: u64,
    pub row_id: u32,
}

impl EntryU64 {
    #[inline(always)]
    pub(crate) const fn new(key: u64, row_id: u32) -> Self {
        Self { key, row_id }
    }
}

/// Compact zero-padding flat entry for `DomainU128` hashed joins (20 bytes).
#[repr(C, packed(4))]
#[derive(Clone, Copy, Default, Debug)]
pub struct EntryU128 {
    pub key: u128,
    pub row_id: u32,
}

impl EntryU128 {
    #[inline(always)]
    pub(crate) const fn new(key: u128, row_id: u32) -> Self {
        Self { key, row_id }
    }
}

/// Compact zero-padding flat entry for `Generic` hashed joins (12 bytes).
#[repr(C, packed(4))]
#[derive(Clone, Copy, Default, Debug)]
pub struct EntryGeneric {
    pub hash: u64,
    pub row_id: u32,
}

impl EntryGeneric {
    #[inline(always)]
    pub(crate) const fn new(hash: u64, row_id: u32) -> Self {
        Self { hash, row_id }
    }
}

/// Compact power-of-two directory slot count for the 64-bit salted-tag directory.
/// With a 16-bit Bloom tag and contiguous flat bucket entries, 1x next-power-of-two
/// keeps the 64-bit directory at the same L3 footprint as an untagged 2x u32 array
/// while still rejecting >96% of false bucket collisions on a single directory load.
pub(crate) fn salted_bucket_count(rows: usize) -> exn::Result<usize, ExecError> {
    rows.max(16)
        .checked_next_power_of_two()
        .ok_or_else(|| exn::Exn::new(ExecError::overflow("Hash join directory count overflow")))
}

pub(crate) type SaltedU64Info<'a> = (&'a [EntryU64], &'a [u64], &'a [(u32, u32)]);
pub(crate) type SaltedU128Info<'a> = (&'a [EntryU128], &'a [u64], &'a [(u32, u32)]);
pub(crate) type SaltedGenericInfo<'a> = (
    &'a [EntryGeneric],
    &'a [u64],
    &'a [(u32, u32)],
    &'a [FlatVector],
    &'a [bool],
);

/// Bucket-ordered contiguous entry payload backing the chainless salted directory.
pub(crate) enum SaltedEntries {
    Empty,
    U64(Vec<EntryU64>),
    U128(Vec<EntryU128>),
    Generic(Vec<EntryGeneric>),
}

impl SaltedEntries {
    fn approx_memory_bytes(&self) -> usize {
        match self {
            Self::Empty => 0,
            Self::U64(v) => v.capacity().saturating_mul(std::mem::size_of::<EntryU64>()),
            Self::U128(v) => v
                .capacity()
                .saturating_mul(std::mem::size_of::<EntryU128>()),
            Self::Generic(v) => v
                .capacity()
                .saturating_mul(std::mem::size_of::<EntryGeneric>()),
        }
    }
}

pub(crate) struct IntBitsetView<'a> {
    pub(crate) min: i64,
    pub(crate) span: u64,
    pub(crate) words: &'a Arc<Vec<u64>>,
    pub(crate) null_matches: bool,
}

pub enum Storage {
    All,
    Empty,
    NullOnly,
    Direct {
        min: i64,
        max: i64,
        distinct: usize,
    },
    IntBitset {
        min: i64,
        max: i64,
        dt: DataType,
        words: Arc<Vec<u64>>,
        null_matches: bool,
    },
    DomainU64 {
        values: Vec<u64>,
        layout: NarrowDomain,
    },
    DomainU128 {
        values: Vec<u128>,
        fields: Vec<DomainField>,
    },
    Generic(Vec<u64>),
}

#[cfg(feature = "test-utils")]
impl Storage {
    pub fn bucket(&self, row: usize, slots: usize) -> usize {
        match self {
            Self::DomainU64 { values, .. } => hash_u64(values[row]) as usize & (slots - 1),
            Self::DomainU128 { values, .. } => hash_wide(values[row]) as usize & (slots - 1),
            Self::Generic(hashes) => hashes[row] as usize & (slots - 1),
            Self::All
            | Self::Empty
            | Self::NullOnly
            | Self::Direct { .. }
            | Self::IntBitset { .. } => {
                unreachable!()
            }
        }
    }
}

pub struct Lookup {
    pub keys: Vec<FlatVector>,
    key_types: Vec<DataType>,
    null_equals_null: Vec<bool>,
    pub storage: Storage,
    /// Direct-mapped integer bucket array (empty for chainless salted hashed layouts).
    buckets: Vec<u32>,
    /// Duplicate chain links for non-unique `Storage::Direct` only (empty for hashed layouts).
    pub next: Vec<u32>,
    /// Chainless 64-bit salted-tag directory for hashed layouts
    /// (`DomainU64`/`DomainU128`/`Generic`).
    pub(crate) directory: Vec<u64>,
    /// Sorted `(slot, exact_len)` overflow table for skewed buckets with >= 65,535 entries.
    pub(crate) overflow_lens: Vec<(u32, u32)>,
    /// Contiguous bucket-ordered flat entries referenced by `directory`.
    pub(crate) entries: SaltedEntries,
    rows: usize,
    matchable_rows: usize,
    unique_single_int: OnceLock<bool>,
    #[cfg(feature = "test-utils")]
    legacy_u64_view: OnceLock<(Vec<u64>, Vec<u32>, Vec<u32>)>,
}

#[derive(Default)]
pub struct KeyScratch {
    narrow: Vec<u64>,
    wide: Vec<u128>,
}

impl KeyScratch {
    pub fn buffers(&mut self) -> (&mut Vec<u64>, &mut Vec<u128>) {
        (&mut self.narrow, &mut self.wide)
    }
}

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
/// Bucket heads owned by one shard: 256 KiB of `u32`, so a shard's slice stays
/// resident in a core's L2 cache while its chains are linked.
#[cfg(feature = "test-utils")]
const TARGET_SHARD_SLOTS: usize = 65_536;
/// Bounds the per-worker counts and offsets and the partition write streams.
#[cfg(feature = "test-utils")]
pub const MAX_BUILD_SHARDS: usize = 512;

/// At least one shard per worker; more for a large table so each shard's heads
/// stay cache-resident. Both inputs to `slots / shards` remain powers of two.
#[cfg(feature = "test-utils")]
pub fn build_shards(slots: usize, workers: usize) -> usize {
    let desired = slots.div_ceil(TARGET_SHARD_SLOTS).next_power_of_two();
    desired
        .min(MAX_BUILD_SHARDS)
        .max(workers.next_power_of_two())
        .min(slots)
}

/// Partition build rows by bucket range. Each range has a single writer, including for skewed
/// duplicate keys. Links are stored by original build row and shared with the normal probe path.
#[cfg(feature = "test-utils")]
pub fn build_sharded(
    storage: &Storage,
    valid: Option<&Bitmap>,
    rows: usize,
    slots: usize,
    workers: usize,
) -> (Vec<u32>, Vec<u32>) {
    debug_assert!(slots.is_power_of_two() && u32::try_from(slots - 1).is_ok());
    let pool = MorselThreadPool::global();
    let chunk = rows.div_ceil(workers);
    let shards = build_shards(slots, workers);
    let width = slots / shards;
    let shard_shift = width.trailing_zeros();
    let local_mask = width - 1;
    let partition_phase = goose_ir::timeline::phase("partition by bucket");
    let partitioned = pool.map(rows.div_ceil(chunk), workers, |task| {
        let start = task * chunk;
        let end = (start + chunk).min(rows);
        let len = end - start;
        let mut counts = vec![0usize; shards];
        let mut task_buckets = vec![0u32; len];
        let visit = |row| valid.is_none_or(|bitmap| bitmap.is_set(row));
        for (offset, dst) in task_buckets.iter_mut().enumerate() {
            let row = start + offset;
            if visit(row) {
                let bucket = storage.bucket(row, slots);
                *dst = bucket as u32;
                counts[bucket >> shard_shift] += 1;
            }
        }
        // One buffer per task, grouped by shard in row order, so each shard
        // reads a contiguous run and links its chains in ascending row order.
        let mut offsets = Vec::with_capacity(shards + 1);
        offsets.push(0);
        for &count in &counts {
            offsets.push(offsets[offsets.len() - 1] + count);
        }
        let mut cursor = offsets[..shards].to_vec();
        let mut entries = vec![(0u32, 0u32); offsets[shards]];
        for (offset, &bucket) in task_buckets.iter().enumerate() {
            let row = start + offset;
            if visit(row) {
                let b = bucket as usize;
                let pos = &mut cursor[b >> shard_shift];
                entries[*pos] = (row as u32, (b & local_mask) as u32);
                *pos += 1;
            }
        }
        (offsets, entries)
    });
    drop(partition_phase);
    let _phase = goose_ir::timeline::phase("link bucket chains");
    let mut buckets = Vec::<u32>::with_capacity(slots);
    let mut next = alloc_empty_buckets(rows, workers);
    {
        let next_atomic = AtomicU32::from_mut_slice(&mut next);
        let pieces: Vec<_> = buckets.spare_capacity_mut()[..slots]
            .chunks_mut(width)
            .map(Mutex::new)
            .collect();
        pool.map(shards, workers, |shard| {
            let mut raw = pieces[shard].lock();
            raw.fill(MaybeUninit::new(EMPTY_BUCKET));
            // SAFETY: Every element in this shard's `width`-slot slice was initialized above.
            let heads = unsafe {
                std::slice::from_raw_parts_mut(raw.as_mut_ptr().cast::<u32>(), raw.len())
            };
            for (offsets, entries) in &partitioned {
                for &(row, local_slot) in &entries[offsets[shard]..offsets[shard + 1]] {
                    let previous = std::mem::replace(&mut heads[local_slot as usize], row);
                    next_atomic[row as usize].store(previous, Ordering::Relaxed);
                }
            }
        });
    }
    // SAFETY: `shards * width == slots`, so every element in `0..slots` was initialized
    // by its owning shard before `scope` returned.
    unsafe {
        buckets.set_len(slots);
    }
    (buckets, next)
}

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
) -> (Vec<u64>, Vec<(u32, u32)>, Vec<T>) {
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
    (directory, overflow_lens, entries)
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
) -> (Vec<u64>, Vec<(u32, u32)>, Vec<T>) {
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
    (directory, overflow_lens, entries)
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
pub(super) fn existence_bitset_bytes(span: u64, valid: usize, budget: usize) -> Option<usize> {
    let cap = budget
        .min(1024 * 1024 * 1024)
        .min(valid.saturating_mul(8).max(4096));
    (span / 64 < (cap / 8) as u64).then(|| (span / 64 + 1) as usize * 8)
}

pub(crate) enum LookupUse<'a> {
    Rows(&'a [bool]),
    /// Only contains() is used. No caller needs a matching row ID.
    Exists,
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

    pub(crate) fn build_for(
        keys: Vec<FlatVector>,
        rows: usize,
        drivers: usize,
        max_direct_bytes: usize,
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
                buckets: vec![],
                next: vec![],
                directory: vec![],
                overflow_lens: vec![],
                entries: SaltedEntries::Empty,
                rows,
                matchable_rows: rows,
                unique_single_int: OnceLock::new(),
                #[cfg(feature = "test-utils")]
                legacy_u64_view: OnceLock::new(),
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
        let hashed_slots = salted_bucket_count(rows)?;
        let direct_cost = |slots: usize| {
            key_bytes
                .saturating_add(rows.saturating_mul(4))
                .saturating_add(slots.saturating_mul(4))
        };
        let salted_cost = |slots: usize, entry_width: usize| {
            key_bytes
                .saturating_add(slots.saturating_mul(size_of::<u64>()))
                .saturating_add(matchable_rows.saturating_mul(entry_width))
        };
        let storage = if keys.len() == 1 && all_int {
            let valid_cnt = matchable_rows;
            let single_stats = compute_domain_bounds(&keys, valid.as_ref(), rows, workers)
                .map(|bounds| (bounds[0].0, bounds[0].1, valid_cnt));
            let Some((min, max, valid_cnt)) = single_stats else {
                return Ok(Self {
                    keys,
                    key_types,
                    null_equals_null: null_equals_null.to_vec(),
                    storage: Storage::Empty,
                    buckets: Vec::new(),
                    next: Vec::new(),
                    directory: Vec::new(),
                    overflow_lens: Vec::new(),
                    entries: SaltedEntries::Empty,
                    rows,
                    matchable_rows: 0,
                    unique_single_int: OnceLock::new(),
                    #[cfg(feature = "test-utils")]
                    legacy_u64_view: OnceLock::new(),
                });
            };
            // Reuse the bounds that drive direct and hashed lookup selection.
            // Sparse domains must not pay for a second pass over the keys.
            if matches!(usage, LookupUse::Exists)
                && fast_paths.enabled(FastPath::JoinExistenceBitset)
                && let Some(bytes) =
                    existence_bitset_bytes(min.abs_diff(max), valid_cnt, max_direct_bytes)
                && reserve(key_bytes.saturating_add(bytes)).is_ok()
            {
                let chunk = rows.div_ceil(workers);
                let chunks = (0..rows)
                    .step_by(chunk)
                    .map(|start| {
                        IntKeyChunk::new(
                            IntKeySource::Flat(&keys[0]),
                            None,
                            start..start.saturating_add(chunk).min(rows),
                        )
                    })
                    .collect::<Vec<_>>();
                if let Some(words) =
                    fill_exact_bitset_chunks(&chunks, (min, max), false, false, workers > 1, None)
                {
                    fast_paths.record(FastPath::JoinExistenceBitset);
                    return Ok(Self::from_int_bitset(
                        min,
                        max,
                        keys[0].data_type(),
                        Arc::new(words),
                        rows,
                        false,
                    ));
                }
            }
            let direct = (|| {
                if !fast_paths.enabled(FastPath::JoinDirectLookup) {
                    return None;
                }
                let span = i128::from(max) - i128::from(min);
                let num_slots = (span as u128).checked_add(1)?;
                let direct_bytes = num_slots.checked_mul(std::mem::size_of::<u32>() as u128)?;
                if direct_bytes > max_direct_bytes as u128 {
                    return None;
                }
                let hash_buckets = salted_bucket_count(valid_cnt).ok()? as u128;
                let hash_bytes = hash_buckets
                    .saturating_mul(std::mem::size_of::<u64>() as u128)
                    .saturating_add(
                        (valid_cnt as u128).saturating_mul(std::mem::size_of::<EntryU64>() as u128),
                    );
                // Prefer direct array unconditionally when L1-sized (<= 16 KiB), up to 8x hash
                // footprint when L2-sized (<= 1 MiB), and up to 2x hash footprint above L2.
                let use_direct = direct_bytes <= 16_384
                    || (direct_bytes <= 1_048_576 && direct_bytes <= hash_bytes.saturating_mul(8))
                    || direct_bytes <= hash_bytes.saturating_mul(2);
                use_direct.then_some(num_slots as usize)
            })();
            if let Some(slots) = direct {
                // Budget the duplicate links before attempting this layout. Return the unused
                // portion once uniqueness has been established from the input itself.
                match reserve(direct_cost(slots)) {
                    Ok(()) => {
                        fast_paths.record(FastPath::JoinDirectLookup);
                        let (buckets, next, distinct) = with_int_slice!(&keys[0], |s| {
                            build_direct(s, valid.as_ref(), min, slots, workers, valid_cnt)
                        });
                        if next.is_empty() {
                            reserve(key_bytes.saturating_add(slots.saturating_mul(4)))?;
                        }
                        return Ok(Self {
                            keys,
                            key_types,
                            null_equals_null: null_equals_null.to_vec(),
                            storage: Storage::Direct { min, max, distinct },
                            buckets,
                            next,
                            directory: Vec::new(),
                            overflow_lens: Vec::new(),
                            entries: SaltedEntries::Empty,
                            rows,
                            matchable_rows: valid_cnt,
                            unique_single_int: OnceLock::new(),
                            #[cfg(feature = "test-utils")]
                            legacy_u64_view: OnceLock::new(),
                        });
                    }
                    Err(e) if e.code == goose_ir::ErrorCode::MemoryLimitExceeded => {}
                    Err(e) => return Err(e),
                }
            }
            reserve(salted_cost(hashed_slots, size_of::<EntryU64>()))?;
            Storage::DomainU64 {
                values: Vec::new(),
                layout: NarrowDomain::SingleInt,
            }
        } else if keys.len() >= 2 && all_int {
            match compute_domain_bounds(&keys, valid.as_ref(), rows, workers) {
                None => {
                    return Ok(Self {
                        keys,
                        key_types,
                        null_equals_null: Vec::new(),
                        storage: Storage::Empty,
                        buckets: vec![],
                        next: vec![],
                        directory: vec![],
                        overflow_lens: vec![],
                        entries: SaltedEntries::Empty,
                        rows,
                        matchable_rows: 0,
                        unique_single_int: OnceLock::new(),
                        #[cfg(feature = "test-utils")]
                        legacy_u64_view: OnceLock::new(),
                    });
                }
                Some(_) if !fast_paths.enabled(FastPath::JoinPackedKeys) => {
                    reserve(salted_cost(hashed_slots, size_of::<EntryGeneric>()))?;
                    Storage::Generic(Vec::new())
                }
                Some(bounds) => {
                    let (fields, total_bits) = build_domain_fields(&bounds);
                    let entry_w = if total_bits > 64 && total_bits <= 128 {
                        size_of::<EntryU128>()
                    } else {
                        size_of::<EntryU64>()
                    };
                    reserve(salted_cost(hashed_slots, entry_w))?;
                    if total_bits <= 128 {
                        fast_paths.record(FastPath::JoinPackedKeys);
                    }
                    if total_bits <= 64 {
                        Storage::DomainU64 {
                            values: Vec::new(),
                            layout: NarrowDomain::Integer(fields),
                        }
                    } else if total_bits <= 128 {
                        Storage::DomainU128 {
                            values: Vec::new(),
                            fields,
                        }
                    } else {
                        Storage::Generic(Vec::new())
                    }
                }
            }
        } else {
            reserve(salted_cost(hashed_slots, size_of::<EntryGeneric>()))?;
            Storage::Generic(Vec::new())
        };
        let slots = hashed_slots;
        let entry_width = match &storage {
            Storage::DomainU64 { .. } => size_of::<EntryU64>(),
            Storage::DomainU128 { .. } => size_of::<EntryU128>(),
            Storage::Generic(_) => size_of::<EntryGeneric>(),
            _ => unreachable!(),
        };
        let retained = salted_cost(slots, entry_width);
        let shard_workers = workers.min(MAX_SHARD_WORKERS);
        let sharded = if fast_paths.enabled(FastPath::JoinShardedBuild)
            && rows > 131_072
            && shard_workers > 1
            && slots >= shard_workers
            && u32::try_from(slots - 1).is_ok()
        {
            let shards = salted_build_shards(slots, shard_workers);
            let item_bytes = match &storage {
                Storage::DomainU64 { .. } => size_of::<ShardItem<EntryU64>>(),
                Storage::DomainU128 { .. } => size_of::<ShardItem<EntryU128>>(),
                Storage::Generic(_) => size_of::<ShardItem<EntryGeneric>>(),
                _ => unreachable!(),
            };
            let page_slack = shard_workers
                .saturating_mul(shards)
                .saturating_mul(SHARD_PAGE_LEN)
                .saturating_mul(item_bytes);
            let workspace = rows
                .saturating_mul(item_bytes)
                .saturating_add(page_slack)
                .saturating_add(
                    shard_workers
                        .saturating_mul(shards + 1)
                        .saturating_mul(4 * size_of::<usize>()),
                );
            match reserve(retained.saturating_add(workspace)) {
                Ok(()) => {
                    fast_paths.record(FastPath::JoinShardedBuild);
                    true
                }
                Err(e) if e.code == goose_ir::ErrorCode::MemoryLimitExceeded => false,
                Err(e) => return Err(e),
            }
        } else {
            false
        };
        let (directory, overflow_lens, entries) = match &storage {
            Storage::DomainU64 {
                layout: NarrowDomain::SingleInt,
                ..
            } => {
                let (dir, ovf, ents) = if sharded {
                    build_salted_sharded(
                        rows,
                        slots,
                        valid.as_ref(),
                        shard_workers,
                        |start, out| pack_single_u64(&keys[0], start, out),
                        hash_u64,
                        |r, v| EntryU64::new(v, r as u32),
                    )
                } else {
                    build_salted_serial(
                        rows,
                        slots,
                        valid.as_ref(),
                        |start, out| pack_single_u64(&keys[0], start, out),
                        hash_u64,
                        |r, v| EntryU64::new(v, r as u32),
                    )
                };
                (dir, ovf, SaltedEntries::U64(ents))
            }
            Storage::DomainU64 {
                layout: NarrowDomain::Integer(fields),
                ..
            } => {
                let (dir, ovf, ents) = if sharded {
                    build_salted_sharded(
                        rows,
                        slots,
                        valid.as_ref(),
                        shard_workers,
                        |start, out| pack_domain_build(&keys, fields, start, out),
                        hash_u64,
                        |r, v| EntryU64::new(v, r as u32),
                    )
                } else {
                    build_salted_serial(
                        rows,
                        slots,
                        valid.as_ref(),
                        |start, out| pack_domain_build(&keys, fields, start, out),
                        hash_u64,
                        |r, v| EntryU64::new(v, r as u32),
                    )
                };
                (dir, ovf, SaltedEntries::U64(ents))
            }
            Storage::DomainU128 { fields, .. } => {
                let (dir, ovf, ents) = if sharded {
                    build_salted_sharded(
                        rows,
                        slots,
                        valid.as_ref(),
                        shard_workers,
                        |start, out| pack_domain_build(&keys, fields, start, out),
                        hash_wide,
                        |r, v| EntryU128::new(v, r as u32),
                    )
                } else {
                    build_salted_serial(
                        rows,
                        slots,
                        valid.as_ref(),
                        |start, out| pack_domain_build(&keys, fields, start, out),
                        hash_wide,
                        |r, v| EntryU128::new(v, r as u32),
                    )
                };
                (dir, ovf, SaltedEntries::U128(ents))
            }
            Storage::Generic(_) => {
                let (dir, ovf, ents) = if sharded {
                    build_salted_sharded(
                        rows,
                        slots,
                        valid.as_ref(),
                        shard_workers,
                        |start, out| hashed(&keys, start, out),
                        |h| h,
                        |r, h| EntryGeneric::new(h, r as u32),
                    )
                } else {
                    build_salted_serial(
                        rows,
                        slots,
                        valid.as_ref(),
                        |start, out| hashed(&keys, start, out),
                        |h| h,
                        |r, h| EntryGeneric::new(h, r as u32),
                    )
                };
                (dir, ovf, SaltedEntries::Generic(ents))
            }
            _ => unreachable!(),
        };
        if sharded || overflow_lens.capacity() > 0 {
            reserve(
                retained.saturating_add(overflow_lens.capacity().saturating_mul(size_of::<(
                    u32,
                    u32,
                )>(
                ))),
            )?;
        }
        Ok(Self {
            keys,
            key_types,
            null_equals_null: null_equals_null.to_vec(),
            storage,
            rows,
            matchable_rows,
            next: Vec::new(),
            buckets: Vec::new(),
            directory,
            overflow_lens,
            entries,
            unique_single_int: OnceLock::new(),
            #[cfg(feature = "test-utils")]
            legacy_u64_view: OnceLock::new(),
        })
    }

    fn probe_types_compatible(&self, len: usize, probe_type: impl Fn(usize) -> DataType) -> bool {
        let exact =
            len == self.key_types.len() && (0..len).all(|i| probe_type(i) == self.key_types[i]);
        exact
            || match &self.storage {
                Storage::IntBitset { dt, .. } => {
                    len == 1 && {
                        let pt = probe_type(0);
                        pt == *dt
                            || matches!(
                                (&pt, dt),
                                (DataType::Int32, DataType::Int64)
                                    | (DataType::Int64, DataType::Int32)
                            )
                    }
                }
                Storage::Direct { .. } | Storage::DomainU64 { .. } | Storage::DomainU128 { .. } => {
                    len == self.key_types.len()
                        && (0..len).all(|i| {
                            let pt = probe_type(i);
                            let bt = &self.key_types[i];
                            pt == *bt
                                || matches!(
                                    (&pt, bt),
                                    (DataType::Int32, DataType::Int64)
                                        | (DataType::Int64, DataType::Int32)
                                )
                        })
                }
                Storage::Generic(_) => {
                    len == self.key_types.len()
                        && (0..len).all(|i| {
                            let pt = probe_type(i);
                            let bt = &self.key_types[i];
                            pt == *bt
                                || matches!(
                                    (&pt, bt),
                                    (DataType::Int32, DataType::Int64)
                                        | (DataType::Int64, DataType::Int32)
                                        | (DataType::Decimal(..), DataType::Decimal(..))
                                )
                        })
                }
                Storage::NullOnly => len == 1,
                Storage::All | Storage::Empty => false,
            }
    }

    /// Drops retained raw build key vectors when probing with `probe_types` never
    /// reads `self.keys` (`Storage::Empty`, or `Direct`/`DomainU64`/`DomainU128`
    /// with compatible probe types). Callers must invoke this only after any
    /// runtime-filter construction on this table has finished.
    pub fn release_redundant_keys(&mut self, probe_types: &[DataType]) -> bool {
        if self.keys.is_empty() {
            return false;
        }
        let safe = match &self.storage {
            Storage::Empty | Storage::NullOnly | Storage::IntBitset { .. } => true,
            Storage::All | Storage::Generic(_) => false,
            Storage::Direct { .. } | Storage::DomainU64 { .. } | Storage::DomainU128 { .. } => {
                self.probe_types_compatible(probe_types.len(), |i| probe_types[i].clone())
            }
        };
        if !safe {
            return false;
        }
        self.keys.clear();
        self.keys.shrink_to_fit();
        true
    }

    pub(crate) fn matchable_rows(&self) -> usize {
        self.matchable_rows
    }

    pub(crate) fn is_null_safe_key(&self, idx: usize) -> bool {
        self.null_equals_null.get(idx) == Some(&true)
    }

    pub(crate) fn rows(&self) -> usize {
        self.rows
    }

    pub(crate) fn from_int_bitset(
        min: i64,
        max: i64,
        dt: DataType,
        words: Arc<Vec<u64>>,
        rows: usize,
        null_matches: bool,
    ) -> Self {
        Self {
            keys: Vec::new(),
            key_types: vec![dt.clone()],
            null_equals_null: if null_matches { vec![true] } else { Vec::new() },
            storage: Storage::IntBitset {
                min,
                max,
                dt,
                words,
                null_matches,
            },
            buckets: Vec::new(),
            next: Vec::new(),
            directory: Vec::new(),
            overflow_lens: Vec::new(),
            entries: SaltedEntries::Empty,
            rows,
            matchable_rows: 0,
            unique_single_int: OnceLock::new(),
            #[cfg(feature = "test-utils")]
            legacy_u64_view: OnceLock::new(),
        }
    }

    pub(crate) fn null_only_existence(dt: DataType, rows: usize) -> Self {
        Self {
            keys: Vec::new(),
            key_types: vec![dt],
            null_equals_null: vec![true],
            storage: Storage::NullOnly,
            buckets: Vec::new(),
            next: Vec::new(),
            directory: Vec::new(),
            overflow_lens: Vec::new(),
            entries: SaltedEntries::Empty,
            rows,
            matchable_rows: rows,
            unique_single_int: OnceLock::new(),
            #[cfg(feature = "test-utils")]
            legacy_u64_view: OnceLock::new(),
        }
    }

    pub(crate) fn empty_existence(rows: usize) -> Self {
        Self {
            keys: Vec::new(),
            key_types: Vec::new(),
            null_equals_null: Vec::new(),
            storage: Storage::Empty,
            buckets: Vec::new(),
            next: Vec::new(),
            directory: Vec::new(),
            overflow_lens: Vec::new(),
            entries: SaltedEntries::Empty,
            rows,
            matchable_rows: 0,
            unique_single_int: OnceLock::new(),
            #[cfg(feature = "test-utils")]
            legacy_u64_view: OnceLock::new(),
        }
    }

    pub fn is_empty_storage(&self) -> bool {
        matches!(self.storage, Storage::Empty)
    }

    pub fn is_null_only(&self) -> bool {
        matches!(self.storage, Storage::NullOnly)
    }

    pub fn int_bitset_info(&self) -> Option<(i64, u64, &[u64], DataType)> {
        match &self.storage {
            Storage::IntBitset {
                min,
                max,
                dt,
                words,
                ..
            } => Some((*min, min.abs_diff(*max), words.as_slice(), dt.clone())),
            _ => None,
        }
    }

    pub(crate) fn int_bitset_null_matches(&self) -> bool {
        matches!(
            self.storage,
            Storage::IntBitset {
                null_matches: true,
                ..
            }
        )
    }

    pub(crate) fn int_bitset_words(&self) -> Option<IntBitsetView<'_>> {
        match &self.storage {
            Storage::IntBitset {
                min,
                max,
                words,
                null_matches,
                ..
            } => Some(IntBitsetView {
                min: *min,
                span: min.abs_diff(*max),
                words,
                null_matches: *null_matches,
            }),
            _ => None,
        }
    }

    pub(crate) fn int_bitset_rf(&self) -> Option<(i64, i64, &DataType, &Arc<Vec<u64>>)> {
        match &self.storage {
            Storage::IntBitset {
                min,
                max,
                dt,
                words,
                null_matches: false,
            } => Some((*min, *max, dt, words)),
            _ => None,
        }
    }

    pub fn unique_direct_info(&self) -> Option<(u64, &[u32], DataType)> {
        match self.storage {
            Storage::Direct { min, .. } if self.next.is_empty() => {
                Some((min as u64, &self.buckets, self.key_types[0].clone()))
            }
            _ => None,
        }
    }

    /// O(1) structural check for single-integer lookup layouts whose key uniqueness can
    /// be verified on demand via [`Self::unique_integer_type`].
    pub fn single_integer_type(&self) -> Option<DataType> {
        match &self.storage {
            Storage::Direct { .. }
            | Storage::DomainU64 {
                layout: NarrowDomain::SingleInt,
                ..
            } => Some(self.key_types[0].clone()),
            _ => None,
        }
    }

    #[cfg(feature = "test-utils")]
    pub fn unique_single_int_checked(&self) -> bool {
        self.unique_single_int.get().is_some()
    }

    /// Prove uniqueness of matching integer keys. Hash collisions do not imply
    /// duplicate keys; abandon this optional proof if comparisons exceed O(rows).
    pub fn unique_integer_type(&self) -> Option<DataType> {
        let dt = self.single_integer_type()?;
        if matches!(self.storage, Storage::Direct { .. }) {
            return self.next.is_empty().then_some(dt);
        }
        let unique = *self.unique_single_int.get_or_init(|| {
            let (
                Storage::DomainU64 {
                    layout: NarrowDomain::SingleInt,
                    ..
                },
                SaltedEntries::U64(entries),
            ) = (&self.storage, &self.entries)
            else {
                return false;
            };
            let check_range = |start_slot: usize, end_slot: usize, mut budget: usize| -> bool {
                for slot in start_slot..end_slot {
                    let word = self.directory[slot];
                    if word == 0 {
                        continue;
                    }
                    let raw_len = (word & 0xFFFF) as u32;
                    if raw_len <= 1 {
                        continue;
                    }
                    let (start, end) = resolve_bucket_range(word, slot, &self.overflow_lens);
                    let bucket = &entries[start..end];
                    for i in 0..bucket.len() {
                        let k = bucket[i].key;
                        for other in &bucket[i + 1..] {
                            let Some(left) = budget.checked_sub(1) else {
                                return false;
                            };
                            budget = left;
                            if other.key == k {
                                return false;
                            }
                        }
                    }
                }
                true
            };
            let slots = self.directory.len();
            if slots < super::PARALLEL_INIT_MIN_ELEMS {
                return check_range(0, slots, self.rows.max(1024));
            }
            let workers = MorselThreadPool::global().num_workers().max(1);
            let chunk = slots.div_ceil(workers).max(1);
            let num_chunks = slots.div_ceil(chunk);
            let non_unique = std::sync::atomic::AtomicBool::new(false);
            MorselThreadPool::global().scope(num_chunks, &|ci| {
                if non_unique.load(std::sync::atomic::Ordering::Relaxed) {
                    return;
                }
                let start = ci * chunk;
                let end = (start + chunk).min(slots);
                let budget = self.rows.div_ceil(num_chunks).max(1024);
                if !check_range(start, end, budget) {
                    non_unique.store(true, std::sync::atomic::Ordering::Relaxed);
                }
            });
            !non_unique.load(std::sync::atomic::Ordering::Relaxed)
        });
        unique.then_some(dt)
    }

    pub(crate) fn salted_u64_info(&self) -> Option<SaltedU64Info<'_>> {
        match (&self.storage, &self.entries) {
            (Storage::DomainU64 { .. }, SaltedEntries::U64(entries)) => Some((
                entries.as_slice(),
                self.directory.as_slice(),
                self.overflow_lens.as_slice(),
            )),
            _ => None,
        }
    }

    /// Legacy chained `u64` view retained only for compatibility with callers outside
    /// `operators/hash_join`. Production builds return `None` so callers use `Probe`
    /// backed by the chainless salted-tag directory.
    #[cfg(not(feature = "test-utils"))]
    pub fn hashed_u64_info(&self) -> Option<(&[u64], &[u32], &[u32])> {
        None
    }

    /// Legacy chained `u64` view materialized lazily only when unit tests explicitly
    /// invoke `hashed_u64_info()`.
    #[cfg(feature = "test-utils")]
    pub fn hashed_u64_info(&self) -> Option<(&[u64], &[u32], &[u32])> {
        let (Storage::DomainU64 { .. }, SaltedEntries::U64(entries)) =
            (&self.storage, &self.entries)
        else {
            return None;
        };
        let (values, buckets, next) = self.legacy_u64_view.get_or_init(|| {
            let slots = self.directory.len();
            let mask = slots - 1;
            let mut values = vec![0u64; self.rows];
            let mut buckets = vec![EMPTY_BUCKET; slots];
            let mut next = vec![EMPTY_BUCKET; self.rows];
            for e in entries {
                let r = e.row_id as usize;
                let k = e.key;
                values[r] = k;
                let slot = hash_u64(k) as usize & mask;
                let prev = std::mem::replace(&mut buckets[slot], e.row_id);
                next[r] = prev;
            }
            (values, buckets, next)
        });
        Some((values.as_slice(), buckets.as_slice(), next.as_slice()))
    }

    pub(crate) fn salted_u128_info(&self) -> Option<SaltedU128Info<'_>> {
        match (&self.storage, &self.entries) {
            (Storage::DomainU128 { .. }, SaltedEntries::U128(entries)) => Some((
                entries.as_slice(),
                self.directory.as_slice(),
                self.overflow_lens.as_slice(),
            )),
            _ => None,
        }
    }

    pub(crate) fn salted_generic_info(&self) -> Option<SaltedGenericInfo<'_>> {
        match (&self.storage, &self.entries) {
            (Storage::Generic(_), SaltedEntries::Generic(entries)) => Some((
                entries.as_slice(),
                self.directory.as_slice(),
                self.overflow_lens.as_slice(),
                self.keys.as_slice(),
                self.null_equals_null.as_slice(),
            )),
            _ => None,
        }
    }

    /// Number of composite-key entries stored in the salted directory (`0` for non-salted
    /// or single-key layouts).
    pub(crate) fn composite_salted_entry_count(&self) -> usize {
        if self.key_types.len() < 2 {
            return 0;
        }
        match &self.entries {
            SaltedEntries::U64(e) => e.len(),
            SaltedEntries::U128(e) => e.len(),
            SaltedEntries::Generic(e) => e.len(),
            SaltedEntries::Empty => 0,
        }
    }

    /// Populates a 64-bit split-block Bloom word slice directly from the contiguous salted
    /// entry array without re-evaluating build key expressions or re-hashing generic keys.
    pub(crate) fn fill_composite_bloom(
        &self,
        words: &mut [u64],
        mask: usize,
        seed: u64,
        drivers: usize,
    ) -> bool {
        use std::sync::atomic::AtomicU64;
        use std::sync::atomic::Ordering;

        use goose_vector::runtime_filter::probe_mask_for_hash;

        use crate::primitives::hash::hash_mix64;

        let n = self.composite_salted_entry_count();
        if n == 0 || words.is_empty() {
            return false;
        }
        let workers = MorselThreadPool::effective_workers(n, 16, drivers);

        macro_rules! fill_entries {
            ($slice:expr, $raw_hash:expr) => {{
                let slice = $slice;
                let raw_hash = $raw_hash;
                if workers <= 1 {
                    for e in slice {
                        let mh = hash_mix64(raw_hash(e), seed);
                        let idx = (mh as usize) & mask;
                        words[idx] |= probe_mask_for_hash(mh.rotate_right(32));
                    }
                } else {
                    let atomics = AtomicU64::from_mut_slice(words);
                    let chunk = slice.len().div_ceil(workers);
                    MorselThreadPool::global().scope(workers, &|w| {
                        let start = (w * chunk).min(slice.len());
                        let end = (start + chunk).min(slice.len());
                        for e in &slice[start..end] {
                            let mh = hash_mix64(raw_hash(e), seed);
                            let idx = (mh as usize) & mask;
                            let bits = probe_mask_for_hash(mh.rotate_right(32));
                            let slot = &atomics[idx];
                            if (slot.load(Ordering::Relaxed) & bits) != bits {
                                slot.fetch_or(bits, Ordering::Relaxed);
                            }
                        }
                    });
                }
            }};
        }

        match &self.entries {
            SaltedEntries::U64(entries) => {
                fill_entries!(entries.as_slice(), |e: &EntryU64| hash_u64(e.key));
                true
            }
            SaltedEntries::U128(entries) => {
                fill_entries!(entries.as_slice(), |e: &EntryU128| hash_wide(e.key));
                true
            }
            SaltedEntries::Generic(entries) => {
                fill_entries!(entries.as_slice(), |e: &EntryGeneric| e.hash);
                true
            }
            SaltedEntries::Empty => false,
        }
    }

    #[cfg(feature = "test-utils")]
    pub fn salted_directory(&self) -> &[u64] {
        &self.directory
    }

    #[cfg(feature = "test-utils")]
    pub fn is_direct_int(&self) -> bool {
        matches!(self.storage, Storage::Direct { .. })
    }

    #[cfg(feature = "test-utils")]
    pub fn is_unique_direct(&self) -> bool {
        self.unique_direct_info().is_some()
    }

    pub(crate) fn is_all_null_single_int(&self) -> bool {
        self.key_types.len() == 1 && matches!(self.storage, Storage::Empty)
    }

    pub fn approx_memory_bytes(&self) -> usize {
        let mut seen = goose_ir::hash::TableSet::default();
        let mut keys_bytes = self.null_equals_null.capacity();
        let mut visit = |id: usize, bytes: usize| {
            if seen.insert(id) {
                keys_bytes = keys_bytes.saturating_add(bytes);
            }
        };
        for key in &self.keys {
            key.visit_allocations(&mut visit);
        }
        let storage_bytes = match &self.storage {
            Storage::All | Storage::Empty | Storage::NullOnly | Storage::Direct { .. } => 0,
            Storage::IntBitset { words, .. } => {
                words.capacity().saturating_mul(std::mem::size_of::<u64>())
            }
            Storage::DomainU64 { values, .. } => {
                values.capacity().saturating_mul(std::mem::size_of::<u64>())
            }
            Storage::DomainU128 { values, .. } => values
                .capacity()
                .saturating_mul(std::mem::size_of::<u128>()),
            Storage::Generic(v) => v.capacity().saturating_mul(std::mem::size_of::<u64>()),
        };
        let buckets_bytes = self
            .buckets
            .capacity()
            .saturating_mul(std::mem::size_of::<u32>());
        let next_bytes = self
            .next
            .capacity()
            .saturating_mul(std::mem::size_of::<u32>());
        let directory_bytes = self
            .directory
            .capacity()
            .saturating_mul(std::mem::size_of::<u64>());
        let overflow_bytes = self
            .overflow_lens
            .capacity()
            .saturating_mul(std::mem::size_of::<(u32, u32)>());
        let entries_bytes = self.entries.approx_memory_bytes();
        keys_bytes
            .saturating_add(storage_bytes)
            .saturating_add(buckets_bytes)
            .saturating_add(next_bytes)
            .saturating_add(directory_bytes)
            .saturating_add(overflow_bytes)
            .saturating_add(entries_bytes)
    }

    pub fn direct_domain(&self) -> Option<(i64, i64, usize)> {
        match self.storage {
            Storage::Direct { min, max, distinct } => Some((min, max, distinct)),
            _ => None,
        }
    }

    pub fn probe<'a>(
        &'a self,
        keys: &'a [FlatVector],
        rows: usize,
        scratch: (&'a mut Vec<u64>, &'a mut Vec<u128>),
    ) -> Probe<'a> {
        let mut compatible = self.probe_types_compatible(keys.len(), |i| keys[i].data_type());
        let mut probe_valid = validity(keys, &self.null_equals_null);
        if let (false, Storage::IntBitset { dt, .. }, [key]) = (compatible, &self.storage, keys) {
            // The bitset keeps no build keys, so map the probe into the build domain.
            scratch.0.resize(rows, 0);
            probe_valid = pack_cross_type_int_probe(key, dt, scratch.0, probe_valid);
            compatible = true;
        } else if compatible {
            match &self.storage {
                Storage::All | Storage::Empty | Storage::NullOnly => {}
                Storage::Direct { .. }
                | Storage::IntBitset { .. }
                | Storage::DomainU64 {
                    layout: NarrowDomain::SingleInt,
                    ..
                } => {
                    scratch.0.resize(rows, 0);
                    pack_single_u64(&keys[0], 0, scratch.0);
                }
                Storage::DomainU64 {
                    layout: NarrowDomain::Integer(fields),
                    ..
                } => {
                    scratch.0.resize(rows, 0);
                    probe_valid = pack_domain_probe(keys, fields, scratch.0, probe_valid);
                }
                Storage::DomainU128 { fields, .. } => {
                    scratch.1.resize(rows, 0);
                    probe_valid = pack_domain_probe(keys, fields, scratch.1, probe_valid);
                }
                Storage::Generic(_) => {
                    scratch.0.resize(rows, 0);
                    hashed(keys, 0, scratch.0);
                }
            }
        }
        Probe {
            index: self,
            keys,
            narrow: scratch.0,
            wide: scratch.1,
            compatible,
            valid: probe_valid,
        }
    }
}

pub struct Probe<'a> {
    index: &'a Lookup,
    keys: &'a [FlatVector],
    narrow: &'a [u64],
    wide: &'a [u128],
    compatible: bool,
    valid: Option<Bitmap>,
}

impl Probe<'_> {
    pub fn hashed_u64_slices(&self) -> Option<(&[u64], Option<&Bitmap>)> {
        if self.compatible && matches!(self.index.storage, Storage::DomainU64 { .. }) {
            Some((self.narrow, self.valid.as_ref()))
        } else {
            None
        }
    }

    pub(crate) fn hashed_u128_slices(&self) -> Option<(&[u128], Option<&Bitmap>)> {
        if self.compatible && matches!(self.index.storage, Storage::DomainU128 { .. }) {
            Some((self.wide, self.valid.as_ref()))
        } else {
            None
        }
    }

    pub(crate) fn hashed_generic_slices(&self) -> Option<(&[u64], &[FlatVector], Option<&Bitmap>)> {
        if self.compatible && matches!(self.index.storage, Storage::Generic(_)) {
            Some((self.narrow, self.keys, self.valid.as_ref()))
        } else {
            None
        }
    }

    pub fn visit(&self, row: usize, mut visit: impl FnMut(u32) -> bool) {
        let index = self.index;
        if matches!(index.storage, Storage::Empty) {
            return;
        }
        if matches!(index.storage, Storage::NullOnly) {
            if self.keys[0].is_null(row) {
                let _ = visit(0);
            }
            return;
        }
        if let Storage::IntBitset {
            min,
            max,
            words,
            null_matches,
            ..
        } = &index.storage
        {
            if self.keys[0].is_null(row) {
                if *null_matches {
                    let _ = visit(0);
                }
                return;
            }
            if self.valid.as_ref().is_some_and(|v| !v.is_set(row)) {
                return;
            }
            let offset = self.narrow[row].wrapping_sub(*min as u64);
            if offset <= min.abs_diff(*max)
                && (words[(offset >> 6) as usize] & (1u64 << (offset & 63))) != 0
            {
                let _ = visit(0);
            }
            return;
        }
        if self.valid.as_ref().is_some_and(|v| !v.is_set(row)) {
            return;
        }
        let equal = |br: usize| {
            debug_assert_eq!(
                self.keys.len(),
                index.keys.len(),
                "Lookup::keys required for Generic/All/incompatible probe fallback"
            );
            self.keys
                .iter()
                .zip(&index.keys)
                .enumerate()
                .all(|(idx, (p, b))| {
                    equal_value_with_nulls(p, row, b, br, index.is_null_safe_key(idx))
                })
        };
        if !self.compatible {
            debug_assert!(
                !matches!(index.storage, Storage::IntBitset { .. }),
                "integer bitset probes are packed into the build domain"
            );
            for br in 0..index.rows {
                if equal(br) && !visit(br as u32) {
                    break;
                }
            }
            return;
        }
        if matches!(index.storage, Storage::All) {
            for br in 0..index.rows {
                if equal(br) && !visit(br as u32) {
                    break;
                }
            }
            return;
        }
        if let Storage::IntBitset { .. } = &index.storage {
            unreachable!("handled before generic lookup")
        }
        match &index.storage {
            Storage::Direct { min, .. } => {
                let offset = self.narrow[row].wrapping_sub(*min as u64);
                if offset < index.buckets.len() as u64 {
                    let head = index.buckets[offset as usize];
                    if head != EMPTY_BUCKET && visit(head) && !index.next.is_empty() {
                        let mut cur = index.next[head as usize];
                        while cur != EMPTY_BUCKET && visit(cur) {
                            cur = index.next[cur as usize];
                        }
                    }
                }
            }
            Storage::DomainU64 { .. } => {
                let SaltedEntries::U64(entries) = &index.entries else {
                    unreachable!("DomainU64 uses U64 salted entries")
                };
                let k = self.narrow[row];
                let sh = mix_directory_hash(hash_u64(k));
                let slot = sh as usize & (index.directory.len() - 1);
                let word = index.directory[slot];
                let tag = salted_tag(sh);
                if ((word >> 48) as u16 & tag) != tag {
                    return;
                }
                let (start, end) = resolve_bucket_range(word, slot, &index.overflow_lens);
                for entry in &entries[start..end] {
                    if entry.key == k && !visit(entry.row_id) {
                        break;
                    }
                }
            }
            Storage::DomainU128 { .. } => {
                let SaltedEntries::U128(entries) = &index.entries else {
                    unreachable!("DomainU128 uses U128 salted entries")
                };
                let k = self.wide[row];
                let sh = mix_directory_hash(hash_wide(k));
                let slot = sh as usize & (index.directory.len() - 1);
                let word = index.directory[slot];
                let tag = salted_tag(sh);
                if ((word >> 48) as u16 & tag) != tag {
                    return;
                }
                let (start, end) = resolve_bucket_range(word, slot, &index.overflow_lens);
                for entry in &entries[start..end] {
                    if entry.key == k && !visit(entry.row_id) {
                        break;
                    }
                }
            }
            Storage::Generic(_) => {
                let SaltedEntries::Generic(entries) = &index.entries else {
                    unreachable!("Generic uses Generic salted entries")
                };
                let h = self.narrow[row];
                let sh = mix_directory_hash(h);
                let slot = sh as usize & (index.directory.len() - 1);
                let word = index.directory[slot];
                let tag = salted_tag(sh);
                if ((word >> 48) as u16 & tag) != tag {
                    return;
                }
                let (start, end) = resolve_bucket_range(word, slot, &index.overflow_lens);
                for entry in &entries[start..end] {
                    if entry.hash == h && equal(entry.row_id as usize) && !visit(entry.row_id) {
                        break;
                    }
                }
            }
            Storage::All | Storage::Empty | Storage::NullOnly | Storage::IntBitset { .. } => {
                unreachable!()
            }
        }
    }
    pub fn contains(&self, row: usize) -> bool {
        let mut found = false;
        self.visit(row, |_| {
            found = true;
            false
        });
        found
    }
}

pub(crate) fn equal_value(p: &FlatVector, i: usize, b: &FlatVector, j: usize) -> bool {
    equal_value_with_nulls(p, i, b, j, false)
}

pub(crate) fn equal_value_with_nulls(
    p: &FlatVector,
    i: usize,
    b: &FlatVector,
    j: usize,
    null_equals_null: bool,
) -> bool {
    use FlatVector::*;
    if p.is_null(i) || b.is_null(j) {
        return null_equals_null && p.is_null(i) && b.is_null(j);
    }
    match (p, b) {
        (Int8 { values: a, .. }, Int8 { values: b, .. }) => a[i] == b[j],
        (Int16 { values: a, .. }, Int16 { values: b, .. }) => a[i] == b[j],
        (UInt8 { values: a, .. }, UInt8 { values: b, .. }) => a[i] == b[j],
        (UInt16 { values: a, .. }, UInt16 { values: b, .. }) => a[i] == b[j],
        (UInt32 { values: a, .. }, UInt32 { values: b, .. }) => a[i] == b[j],
        (UInt64 { values: a, .. }, UInt64 { values: b, .. }) => a[i] == b[j],
        (Int32 { values: a, .. }, Int32 { values: b, .. })
        | (Date32 { values: a, .. }, Date32 { values: b, .. }) => a[i] == b[j],
        (Int64 { values: a, .. }, Int64 { values: b, .. })
        | (TimestampMicros { values: a, .. }, TimestampMicros { values: b, .. }) => a[i] == b[j],
        (
            Decimal128 {
                values: a,
                scale: s,
                ..
            },
            Decimal128 {
                values: b,
                scale: t,
                ..
            },
        ) => {
            if s == t {
                a[i] == b[j]
            } else {
                goose_ir::decimal::compare(a[i], *s, b[j], *t).is_eq()
            }
        }
        (Float64 { values: a, .. }, Float64 { values: b, .. }) => {
            goose_ir::types::OrderedF64(a[i]) == goose_ir::types::OrderedF64(b[j])
        }
        (Float32 { values: a, .. }, Float32 { values: b, .. }) => {
            goose_ir::types::OrderedF32(a[i]) == goose_ir::types::OrderedF32(b[j])
        }
        (Boolean { values: a, .. }, Boolean { values: b, .. }) => a.is_set(i) == b.is_set(j),
        (
            Utf8 {
                views: a,
                buffers: av,
                ..
            },
            Utf8 {
                views: b,
                buffers: bv,
                ..
            },
        ) => a[i].eq_view(&b[j], av, bv),
        (
            Binary {
                views: a,
                buffers: av,
                ..
            },
            Binary {
                views: b,
                buffers: bv,
                ..
            },
        ) => a[i].0.eq_view(&b[j].0, av, bv),
        (
            Variant {
                slices: a,
                arena: arena_a,
                ..
            },
            Variant {
                slices: b,
                arena: arena_b,
                ..
            },
        ) => a[i].as_variant(arena_a.as_slice()) == b[j].as_variant(arena_b.as_slice()),
        _ => p
            .get_scalar(i)
            .sql_partial_cmp(&b.get_scalar(j))
            .is_some_and(|o| o.is_eq()),
    }
}
