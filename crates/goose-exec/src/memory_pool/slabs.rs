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

use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use goose_ir::hash::TableMap;
use parking_lot::RwLock;
use parking_lot::RwLockWriteGuard;

use crate::memory_pool::MemoryPool;
use crate::memory_pool::reservation::ReservationOwner;

pub type SharedSlabs = TableMap<SlabKey, usize>;
pub(crate) type SlabKey = (usize, usize);
pub(crate) type AcquiredAndMissing = (Vec<SlabKey>, Vec<(SlabKey, usize)>);
type ShardEntryMap = TableMap<SlabKey, Slab>;

/// One physical charge, even when the last reader belongs to a different operator.
#[derive(Debug)]
pub(crate) struct Slab {
    pub(super) refs: AtomicUsize,
    pub(super) bytes: usize,
    owner: ReservationOwner,
}

impl Drop for Slab {
    fn drop(&mut self) {
        self.owner.release(self.bytes);
    }
}

pub(crate) const SLAB_SHARDS: usize = 64;

#[inline]
fn try_inc_nonzero(refs: &AtomicUsize) -> bool {
    let mut cur = refs.load(Ordering::Acquire);
    while cur > 0 {
        match refs.compare_exchange_weak(cur, cur + 1, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => return true,
            Err(actual) => cur = actual,
        }
    }
    false
}

#[inline]
fn try_dec_above_one(refs: &AtomicUsize) -> bool {
    let mut cur = refs.load(Ordering::Acquire);
    while cur > 1 {
        match refs.compare_exchange_weak(cur, cur - 1, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => return true,
            Err(actual) => cur = actual,
        }
    }
    false
}

#[derive(Debug, Default)]
#[repr(align(64))]
pub(crate) struct SlabShard {
    pub(crate) entries: RwLock<ShardEntryMap>,
}

#[inline]
pub(crate) fn slab_shard_idx(key: SlabKey) -> usize {
    let mixed = (key.0 as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15)
        ^ (key.1 as u64).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    ((mixed ^ (mixed >> 32)) as usize) & (SLAB_SHARDS - 1)
}

pub(crate) fn new_slab_shards() -> Box<[SlabShard; SLAB_SHARDS]> {
    Box::new(std::array::from_fn(|_| SlabShard::default()))
}

pub(crate) fn group_by_shard<T: Copy>(
    items: impl IntoIterator<Item = (usize, T)>,
    cap: usize,
) -> ([usize; SLAB_SHARDS + 1], Vec<T>) {
    let mut raw = Vec::with_capacity(cap);
    let mut counts = [0usize; SLAB_SHARDS];
    for (s, item) in items {
        counts[s] += 1;
        raw.push((s, item));
    }
    let mut offsets = [0usize; SLAB_SHARDS + 1];
    for s in 0..SLAB_SHARDS {
        offsets[s + 1] = offsets[s] + counts[s];
    }
    let total = offsets[SLAB_SHARDS];
    let mut grouped = Vec::with_capacity(total);
    if total == 0 {
        return (offsets, grouped);
    }
    let mut write_pos = [0usize; SLAB_SHARDS];
    write_pos.copy_from_slice(&offsets[..SLAB_SHARDS]);
    let first = raw[0].1;
    grouped.resize(total, first);
    for (s, item) in raw {
        let idx = write_pos[s];
        grouped[idx] = item;
        write_pos[s] = idx + 1;
    }
    (offsets, grouped)
}

/// Write guards acquired across a deduplicated set of slab shards in strictly ascending shard
/// order, preventing ABBA deadlocks while mutating multi-shard reservation state.
pub(crate) struct ShardWriteGuards<'a> {
    pool: &'a MemoryPool,
    shard_ids: Vec<usize>,
    guards: Vec<RwLockWriteGuard<'a, ShardEntryMap>>,
}

impl<'a> ShardWriteGuards<'a> {
    pub(crate) fn lock(pool: &'a MemoryPool, keys: impl IntoIterator<Item = SlabKey>) -> Self {
        let mut shard_ids: Vec<usize> = keys.into_iter().map(slab_shard_idx).collect();
        shard_ids.sort_unstable();
        shard_ids.dedup();
        let guards = shard_ids
            .iter()
            .map(|&s| pool.account.slabs[s].entries.write())
            .collect();
        Self {
            pool,
            shard_ids,
            guards,
        }
    }

    #[inline]
    fn guard_idx(&self, key: SlabKey) -> usize {
        let s = slab_shard_idx(key);
        self.shard_ids.binary_search(&s).expect("locked shard")
    }

    #[inline]
    pub(crate) fn contains(&self, key: &SlabKey) -> bool {
        self.guards[self.guard_idx(*key)].contains_key(key)
    }

    #[inline]
    pub(crate) fn sole_ref_bytes(&self, key: &SlabKey) -> Option<usize> {
        self.guards[self.guard_idx(*key)]
            .get(key)
            .filter(|slab| slab.refs.load(Ordering::Acquire) == 1)
            .map(|slab| slab.bytes)
    }

    pub(super) fn insert_or_inc(&mut self, key: SlabKey, bytes: usize, owner: &ReservationOwner) {
        let pos = self.guard_idx(key);
        if let Some(Slab { refs, .. }) = self.guards[pos].get(&key) {
            refs.fetch_add(1, Ordering::AcqRel);
        } else {
            owner.acquire(bytes);
            self.guards[pos].insert(
                key,
                Slab {
                    refs: AtomicUsize::new(1),
                    bytes,
                    owner: owner.clone(),
                },
            );
            self.pool
                .account
                .tracked_slabs
                .0
                .fetch_add(1, Ordering::Release);
        }
    }

    pub(crate) fn dec_or_remove(&mut self, key: SlabKey) {
        let pos = self.guard_idx(key);
        let remove = {
            let Slab { refs, .. } = self.guards[pos].get(&key).expect("referenced slab");
            let prev = refs.fetch_sub(1, Ordering::AcqRel);
            debug_assert!(prev >= 1);
            prev == 1
        };
        if remove {
            self.guards[pos].remove(&key);
            self.pool
                .account
                .tracked_slabs
                .0
                .fetch_sub(1, Ordering::AcqRel);
        }
    }
}

/// Slab references taken for a charge that has not committed yet. Dropping the guard
/// gives them back, so neither an error nor an unwind leaves them charged.
pub(crate) struct AcquiredSlabs<'a> {
    pub(crate) pool: &'a MemoryPool,
    pub(crate) keys: Vec<SlabKey>,
}

impl AcquiredSlabs<'_> {
    /// The charge now owns the references.
    pub(crate) fn commit(mut self) {
        self.keys.clear();
    }
}

impl Drop for AcquiredSlabs<'_> {
    fn drop(&mut self) {
        let count = self.keys.len();
        self.pool.release_slab_keys(self.keys.drain(..), count);
    }
}

impl MemoryPool {
    pub(crate) fn try_acquire_existing_slabs(&self, slabs: &SharedSlabs) -> AcquiredAndMissing {
        let mut acquired = Vec::with_capacity(slabs.len());
        let mut missing = Vec::new();
        if slabs.len() <= 8 {
            for (&key, &bytes) in slabs {
                let shard = &self.account.slabs[slab_shard_idx(key)];
                let guard = shard.entries.read();
                if let Some(Slab { refs, .. }) = guard.get(&key)
                    && try_inc_nonzero(refs)
                {
                    acquired.push(key);
                    continue;
                }
                missing.push((key, bytes));
            }
            return (acquired, missing);
        }
        let (offsets, grouped) = group_by_shard(
            slabs
                .iter()
                .map(|(&key, &bytes)| (slab_shard_idx(key), (key, bytes))),
            slabs.len(),
        );
        for s in 0..SLAB_SHARDS {
            let slice = &grouped[offsets[s]..offsets[s + 1]];
            if slice.is_empty() {
                continue;
            }
            let guard = self.account.slabs[s].entries.read();
            for &(key, bytes) in slice {
                if let Some(Slab { refs, .. }) = guard.get(&key)
                    && try_inc_nonzero(refs)
                {
                    acquired.push(key);
                    continue;
                }
                missing.push((key, bytes));
            }
        }
        (acquired, missing)
    }

    pub(crate) fn release_slab_keys(
        &self,
        keys: impl IntoIterator<Item = SlabKey>,
        count_hint: usize,
    ) {
        if count_hint == 0 {
            return;
        }
        if count_hint <= 8 {
            for key in keys {
                let shard = &self.account.slabs[slab_shard_idx(key)];
                let released_fast = {
                    let guard = shard.entries.read();
                    guard
                        .get(&key)
                        .is_some_and(|slab| try_dec_above_one(&slab.refs))
                };
                if !released_fast {
                    let mut guard = shard.entries.write();
                    let remove_bytes = {
                        let Slab { refs, bytes, .. } = guard.get(&key).expect("referenced slab");
                        let prev = refs.fetch_sub(1, Ordering::AcqRel);
                        debug_assert!(prev >= 1);
                        (prev == 1).then_some(*bytes)
                    };
                    if let Some(bytes) = remove_bytes {
                        guard.remove(&key);
                        self.account.tracked_slabs.0.fetch_sub(1, Ordering::AcqRel);
                        self.release(bytes);
                    }
                }
            }
            return;
        }
        let (offsets, grouped) = group_by_shard(
            keys.into_iter().map(|key| (slab_shard_idx(key), key)),
            count_hint,
        );
        let mut last_refs: Vec<(usize, SlabKey)> = Vec::new();
        for s in 0..SLAB_SHARDS {
            let slice = &grouped[offsets[s]..offsets[s + 1]];
            if slice.is_empty() {
                continue;
            }
            let guard = self.account.slabs[s].entries.read();
            for &key in slice {
                let ok = guard
                    .get(&key)
                    .is_some_and(|slab| try_dec_above_one(&slab.refs));
                if !ok {
                    last_refs.push((s, key));
                }
            }
        }
        let mut i = 0usize;
        while i < last_refs.len() {
            let s = last_refs[i].0;
            let mut end = i + 1;
            while end < last_refs.len() && last_refs[end].0 == s {
                end += 1;
            }
            let mut guard = self.account.slabs[s].entries.write();
            let mut freed = 0usize;
            for &(_, key) in &last_refs[i..end] {
                let remove_bytes = {
                    let Slab { refs, bytes, .. } = guard.get(&key).expect("referenced slab");
                    let prev = refs.fetch_sub(1, Ordering::AcqRel);
                    debug_assert!(prev >= 1);
                    (prev == 1).then_some(*bytes)
                };
                if let Some(bytes) = remove_bytes {
                    guard.remove(&key);
                    self.account.tracked_slabs.0.fetch_sub(1, Ordering::AcqRel);
                    freed = freed.saturating_add(bytes);
                }
            }
            self.release(freed);
            i = end;
        }
    }
}
