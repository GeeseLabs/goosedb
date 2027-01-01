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

//! Power-of-two flat linear-probing open-addressing hash tables ([`OpenAddrTable`],
//! aliased as [`OpenAddrTable64`] and [`OpenAddrTable128`]) with zero pointer chains.
//!
//! The generic probe primitive [`open_addr_probe`] is strictly side-effect-free with
//! respect to heap allocation and `MemoryPool` accounting: it operates purely on
//! caller-owned bounded slices and returns `needs_grow = true` when the table reaches
//! its load-factor ceiling so the outer host driver can reserve memory and grow (or
//! spill) cleanly.

use std::ops::Range;
use std::sync::Arc;

use parking_lot::Mutex;

use crate::error::ExecError;
use crate::memory_pool::MemoryReservation;
use crate::operators::hash_agg::AggSpec;
use crate::operators::hash_agg::ColumnarAccs;
use crate::primitives::scatter_agg_acc::fixed_accumulators;
use crate::primitives::span::Wide128;
use crate::spill_arbiter::CheckCancelled;

/// Empty slot sentinel in flat open-addressing slot arrays.
pub const EMPTY_SLOT: u32 = u32::MAX;

/// Minimum power-of-two slot table capacity.
pub const MIN_TABLE_SLOTS: usize = 64;

/// Maximum groups between cancellation checks during a merge.
pub(crate) const MERGE_CHECK_GROUPS: usize = 4096;

/// Mix scalar keys once, before masking. Keep the XXH3 ordering used by distinct merges.
/// Already hashed keys (including seeded dictionary hashes) go straight to `probe_slot`.
#[inline(always)]
pub fn mix_key(key: u64) -> u64 {
    goose_ir::hash::hash_u64(key)
}

#[derive(Clone, Copy)]
pub(crate) enum LoadFactor {
    Half,
    SevenTenths,
    ThreeQuarters,
    SevenEighths,
}

impl LoadFactor {
    /// Floor of the occupancy ceiling, including zero for an unallocated table.
    #[inline(always)]
    pub(crate) const fn limit(self, slots: usize) -> usize {
        match self {
            Self::Half => slots / 2,
            Self::SevenTenths => slots / 10 * 7 + slots % 10 * 7 / 10,
            Self::ThreeQuarters => slots - slots.div_ceil(4),
            Self::SevenEighths => slots - slots.div_ceil(8),
        }
    }

    /// Minimum power-of-two capacity for this many entries.
    pub(crate) fn slots_for(self, entries: usize) -> usize {
        let mut slots = entries
            .checked_next_power_of_two()
            .expect("slot capacity overflow");
        while entries > self.limit(slots) {
            slots = slots.checked_mul(2).expect("slot capacity overflow");
        }
        slots
    }
}

/// Round the initial request up or double an existing table. Check the byte layout too.
pub fn next_capacity<S>(current: usize, minimum: usize) -> Option<usize> {
    let slots = current
        .checked_mul(2)?
        .max(minimum)
        .max(2)
        .checked_next_power_of_two()?;
    std::alloc::Layout::array::<S>(slots).ok()?;
    Some(slots)
}

/// Consume the inspected slot or continue the linear probe. The caller
/// must leave a vacancy, including during rehash.
#[inline(always)]
fn probe_until<S: Copy, T>(
    slots: &[S],
    hash: u64,
    mut inspect: impl FnMut(usize, S) -> Option<T>,
) -> T {
    debug_assert!(slots.len().is_power_of_two());
    let mask = slots.len() - 1;
    let mut pos = hash as usize & mask;
    loop {
        if let Some(result) = inspect(pos, slots[pos]) {
            return result;
        }
        pos = (pos + 1) & mask;
    }
}

#[inline(always)]
pub(crate) fn probe_slot<S: Copy>(
    slots: &[S],
    hash: u64,
    mut stop: impl FnMut(S) -> bool,
) -> usize {
    probe_until(slots, hash, |pos, entry| stop(entry).then_some(pos))
}

/// Both tagged and plain group IDs return the hit or the first vacant slot.
/// In particular, a hit never needs another read or a growth check.
#[inline(always)]
pub(crate) fn probe_group(
    slots: &[u32],
    hash: u64,
    ids: u32,
    tag: u32,
    mut matches: impl FnMut(usize) -> bool,
) -> Result<u32, usize> {
    probe_until(slots, hash, |slot, entry| {
        if entry == EMPTY_SLOT {
            Some(Err(slot))
        } else {
            let gid = entry & ids;
            (entry & !ids == tag && matches(gid as usize)).then_some(Ok(gid))
        }
    })
}

/// A fixed power-of-two array. Its insertion limit changes only when the
/// entire index is replaced. Each slot holds one group ID and an optional tag.
#[derive(Default)]
pub struct GroupIndex {
    entries: Box<[u32]>,
    limit: usize,
}

impl std::ops::Deref for GroupIndex {
    type Target = [u32];
    fn deref(&self) -> &[u32] {
        &self.entries
    }
}

impl GroupIndex {
    pub(crate) fn new(capacity: usize) -> Self {
        debug_assert!(capacity.is_power_of_two());
        Self {
            entries: vec![EMPTY_SLOT; capacity].into_boxed_slice(),
            limit: LoadFactor::SevenTenths.limit(capacity),
        }
    }

    #[inline]
    pub(crate) fn limit(&self) -> usize {
        self.limit
    }

    pub(crate) fn bytes(&self) -> usize {
        size_of_val(&*self.entries)
    }

    #[inline]
    pub(crate) fn insert(&mut self, slot: usize, group: u32, tag: u32) {
        debug_assert_eq!(tag & group, 0);
        debug_assert_eq!(self.entries[slot], EMPTY_SLOT);
        self.entries[slot] = group | tag;
    }
}

/// Keys, cached hashes and accumulator rows share one dense group ID space.
/// Each key store controls its own NULL representation and hash encoding.
pub struct GroupTable<Keys> {
    pub slots: GroupIndex,
    pub(crate) hashes: Vec<u64>,
    pub num_groups: usize,
    pub(crate) rehash_count: u64,
    pub keys: Keys,
    pub accs: ColumnarAccs,
}

impl<Keys> GroupTable<Keys> {
    pub(crate) fn empty(capacity: usize, hashes: Vec<u64>, keys: Keys, accs: ColumnarAccs) -> Self {
        Self {
            slots: GroupIndex::new(capacity),
            hashes,
            num_groups: 0,
            rehash_count: 0,
            keys,
            accs,
        }
    }

    #[inline]
    pub fn num_groups(&self) -> usize {
        self.num_groups
    }

    #[inline]
    pub(crate) fn index_bytes(&self) -> usize {
        self.slots
            .bytes()
            .saturating_add(self.hashes.capacity().saturating_mul(size_of::<u64>()))
    }

    /// Changing the hash function can reuse the same admitted slot array.
    #[cold]
    #[inline(never)]
    pub(crate) fn reset_index(&mut self, capacity: usize) {
        if capacity == self.slots.len() {
            self.slots.entries.fill(EMPTY_SLOT);
        } else {
            self.slots = GroupIndex::new(capacity);
        }
        self.rehash_count = self.rehash_count.saturating_add(1);
    }

    /// Reinsert in group order so rolling back a suffix cannot break an older
    /// probe chain. A dedicated NULL group never occupies a slot.
    #[cold]
    #[inline(never)]
    pub(crate) fn index_groups(
        &mut self,
        groups: Range<usize>,
        null_group: Option<u32>,
        key_and_tag: impl Fn(&Keys, &[u64], usize) -> (u64, u32),
    ) {
        for group in groups {
            if null_group == Some(group as u32) {
                continue;
            }
            let (hash, tag) = key_and_tag(&self.keys, &self.hashes, group);
            let pos = probe_slot(&self.slots, hash, |id| id == EMPTY_SLOT);
            self.slots.insert(pos, group as u32, tag);
        }
    }
}

/// Rebuild a sentinel table. Hosts accounting for the whole accumulator externally pass
/// no reservation. Otherwise charge both arrays until the old one is released.
pub fn grow_slots<S: Copy>(
    slots: &mut Vec<S>,
    minimum: usize,
    empty: S,
    is_empty: impl Fn(S) -> bool,
    hash: impl Fn(S) -> u64,
    mut reservation: Option<&mut MemoryReservation>,
) -> exn::Result<(), ExecError> {
    let cap = next_capacity::<S>(slots.len(), minimum)
        .ok_or_else(|| ExecError::memory_limit("slot capacity overflow"))?;
    if let Some(res) = &mut reservation {
        res.try_grow(cap * size_of::<S>())?;
    }
    let mut next = vec![empty; cap];
    for &slot in slots.iter() {
        if !is_empty(slot) {
            let pos = probe_slot(&next, hash(slot), &is_empty);
            next[pos] = slot;
        }
    }
    let old_bytes = slots.capacity() * size_of::<S>();
    *slots = next;
    if let Some(res) = reservation {
        res.shrink(old_bytes);
    }
    Ok(())
}

/// Compact flat open-addressing hash set for `u64` keys (8 bytes per slot, 7/8 load ceiling).
///
/// Key `0` is tracked out-of-band so `0` can serve as the empty-slot sentinel without an
/// auxiliary occupancy bitmap.
#[derive(Default)]
pub struct OpenAddrSet64 {
    slots: Vec<u64>,
    len: usize,
    has_zero: bool,
}

impl OpenAddrSet64 {
    /// Creates an empty set pre-sized to accept `entries` distinct non-zero keys without rehashing.
    pub fn with_capacity(entries: usize) -> Self {
        let cap = if entries == 0 {
            0
        } else {
            LoadFactor::SevenEighths.slots_for(entries).max(4)
        };
        Self {
            slots: vec![0; cap],
            len: 0,
            has_zero: false,
        }
    }

    #[inline(always)]
    fn insert_inner<E>(
        &mut self,
        key: u64,
        grow: impl FnOnce(&mut Vec<u64>) -> Result<(), E>,
    ) -> Result<bool, E> {
        if key == 0 {
            return Ok(!std::mem::replace(&mut self.has_zero, true));
        }
        let hash = mix_key(key);
        let mut pos = 0;
        if !self.slots.is_empty() {
            pos = probe_slot(&self.slots, hash, |v| v == 0 || v == key);
            if self.slots[pos] == key {
                return Ok(false);
            }
        }
        if self.len >= LoadFactor::SevenEighths.limit(self.slots.len()) {
            grow(&mut self.slots)?;
            pos = probe_slot(&self.slots, hash, |v| v == 0);
        }
        self.slots[pos] = key;
        self.len += 1;
        Ok(true)
    }

    /// Inserts `key` without memory-pool reservation accounting, returning `true` when new.
    #[inline(always)]
    pub fn insert(&mut self, key: u64) -> bool {
        self.insert_inner(key, |slots| {
            grow_slots(slots, 4, 0, |v| v == 0, mix_key, None)
        })
        .expect("unbounded OpenAddrSet64 capacity overflow")
    }

    /// Inserts `key`, returning `true` if `key` was not already present.
    ///
    /// Acquires `reservation` only on the cold rehash path so sharded callers do not
    /// contend on hits or in-place inserts.
    #[inline(always)]
    pub fn insert_shared(
        &mut self,
        key: u64,
        reservation: &Mutex<MemoryReservation>,
    ) -> exn::Result<bool, ExecError> {
        self.insert_inner(key, |slots| {
            grow_slots(
                slots,
                4,
                0,
                |v| v == 0,
                mix_key,
                Some(&mut reservation.lock()),
            )
        })
    }
}

/// Result of one bounded [`open_addr_probe`] call.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ProbeOutcome {
    /// Number of input entries resolved into `out_gids[..processed]`.
    pub processed: usize,
    /// Number of new groups inserted during this call.
    pub inserted: u32,
    /// True if probing stopped early because inserting a new key would exceed `max_groups`.
    pub needs_grow: bool,
}

/// Computes the maximum group count allowed before rehashing at ~70% load factor.
#[inline(always)]
pub const fn max_groups_for_slots(num_slots: usize) -> u32 {
    let limit = LoadFactor::SevenTenths.limit(num_slots);
    if limit > (u32::MAX as usize - 1) {
        u32::MAX - 1
    } else if limit == 0 {
        1
    } else {
        limit as u32
    }
}

/// Mutable table slices passed to [`open_addr_probe`].
pub struct ProbeState<'a, K> {
    pub slots: &'a mut [u32],
    pub keys_store: &'a mut [K],
    pub hashes_store: &'a mut [u64],
    pub num_groups: &'a mut u32,
    pub max_groups: u32,
    pub null_group: &'a mut Option<u32>,
}

/// Bounded input batch passed to [`open_addr_probe`].
#[derive(Clone, Copy)]
pub struct ProbeInput<'a, K> {
    pub keys: &'a [K],
    pub hashes: &'a [u64],
    pub valid_mask: Option<u64>,
}

#[inline]
fn key_slot<K: Eq>(slots: &[u32], keys: &[K], hash: u64, key: &K) -> Result<u32, usize> {
    probe_group(slots, hash, u32::MAX, 0, |gid| &keys[gid] == key)
}

/// Side-effect-free flat linear-probing open-addressing probe for packed fixed-width keys.
///
/// Writes dense group IDs into `out_gids[..processed]`. Never allocates or touches
/// `MemoryPool`. When `input.valid_mask` is `Some(bits)`, bit `i` indicates whether
/// `input.keys[i]` is non-null (null keys map to `state.null_group`).
#[inline]
pub fn open_addr_probe<K: Copy + Eq + Default>(
    state: ProbeState<'_, K>,
    input: ProbeInput<'_, K>,
    out_gids: &mut [u32],
) -> ProbeOutcome {
    let n = input.keys.len();
    assert!(
        state.slots.len() >= 2 && state.slots.len().is_power_of_two(),
        "open_addr_probe requires power-of-two slot capacity >= 2"
    );
    if input.valid_mask.is_some() {
        assert!(
            n <= 64,
            "open_addr_probe with 64-bit validity mask requires keys.len() <= 64"
        );
    }
    debug_assert!(input.hashes.len() >= n && out_gids.len() >= n);
    debug_assert!(state.keys_store.len() >= state.max_groups as usize);
    debug_assert!(state.hashes_store.len() >= state.max_groups as usize);

    let start_groups = *state.num_groups;
    if input.valid_mask.is_none() {
        let mask = state.slots.len() - 1;
        for (i, out) in out_gids[..n].iter_mut().enumerate() {
            let hash = input.hashes[i];
            let key = input.keys[i];
            let first = hash as usize & mask;
            let entry = state.slots[first];
            if entry != EMPTY_SLOT && state.keys_store[entry as usize] == key {
                *out = entry;
                continue;
            }
            match key_slot(state.slots, state.keys_store, hash, &key) {
                Ok(gid) => {
                    *out = gid;
                    continue;
                }
                Err(pos) => {
                    let gid = *state.num_groups;
                    if gid >= state.max_groups {
                        return ProbeOutcome {
                            processed: i,
                            inserted: gid - start_groups,
                            needs_grow: true,
                        };
                    }
                    *state.num_groups = gid + 1;
                    state.slots[pos] = gid;
                    state.keys_store[gid as usize] = key;
                    state.hashes_store[gid as usize] = hash;
                    *out = gid;
                }
            }
        }
        return ProbeOutcome {
            processed: n,
            inserted: *state.num_groups - start_groups,
            needs_grow: false,
        };
    }

    for (i, out) in out_gids[..n].iter_mut().enumerate() {
        let is_null = input.valid_mask.is_some_and(|bits| (bits >> i) & 1 == 0);
        let pos = if is_null {
            if let Some(gid) = *state.null_group {
                *out = gid;
                continue;
            }
            None
        } else {
            match key_slot(
                state.slots,
                state.keys_store,
                input.hashes[i],
                &input.keys[i],
            ) {
                Ok(gid) => {
                    *out = gid;
                    continue;
                }
                Err(pos) => Some(pos),
            }
        };
        let gid = *state.num_groups;
        if gid >= state.max_groups {
            return ProbeOutcome {
                processed: i,
                inserted: gid - start_groups,
                needs_grow: true,
            };
        }
        *state.num_groups = gid + 1;
        if let Some(pos) = pos {
            state.slots[pos] = gid;
            state.keys_store[gid as usize] = input.keys[i];
            state.hashes_store[gid as usize] = input.hashes[i];
        } else {
            *state.null_group = Some(gid);
            state.keys_store[gid as usize] = K::default();
            state.hashes_store[gid as usize] = 0;
        }
        *out = gid;
    }

    ProbeOutcome {
        processed: n,
        inserted: *state.num_groups - start_groups,
        needs_grow: false,
    }
}

/// Packed GROUP BY preallocates every key and hash slot for bounded probes.
pub struct PackedKeys<K> {
    pub values: Vec<K>,
    pub null_group: Option<u32>,
    // Only packed tables grow every fixed-width column to one admitted capacity.
    acc_capacity: usize,
}

pub type OpenAddrTable<K> = GroupTable<PackedKeys<K>>;

/// Flat open-addressing hash table for `u64` packed keys.
pub type OpenAddrTable64 = OpenAddrTable<u64>;

/// Flat open-addressing hash table for [`Wide128`] packed keys.
pub type OpenAddrTable128 = OpenAddrTable<Wide128>;

impl<K: Copy + Eq + Default> OpenAddrTable<K> {
    pub fn with_accumulators(
        initial_slots: usize,
        specs: &Arc<Vec<AggSpec>>,
        group_capacity: usize,
    ) -> Self {
        let mut accs = fixed_accumulators(specs, 0);
        accs.resize_fixed(0, group_capacity);
        let cap = next_capacity::<u32>(0, initial_slots.max(MIN_TABLE_SLOTS))
            .expect("slot capacity overflow");
        let groups = max_groups_for_slots(cap) as usize;
        let keys = PackedKeys {
            values: vec![K::default(); groups],
            null_group: None,
            // A keys-only table never has to grow accumulator storage.
            acc_capacity: if specs.is_empty() {
                usize::MAX
            } else {
                group_capacity
            },
        };
        Self::empty(cap, vec![0; groups], keys, accs)
    }

    #[cfg(feature = "test-utils")]
    pub fn with_slot_capacity(initial_slots: usize) -> Self {
        Self::with_accumulators(initial_slots, &Arc::new(Vec::new()), 0)
    }

    #[inline]
    fn key_storage_bytes(&self) -> usize {
        self.index_bytes()
            .saturating_add(self.keys.values.capacity().saturating_mul(size_of::<K>()))
    }

    #[inline]
    pub fn approx_memory_bytes(&self) -> usize {
        self.key_storage_bytes()
            .saturating_add(self.accs.approx_memory_bytes())
    }

    pub(super) fn acc_capacity_after(&self, groups: usize) -> usize {
        if groups <= self.keys.acc_capacity {
            self.keys.acc_capacity
        } else {
            groups.next_power_of_two()
        }
    }

    /// Retire the lookup index before consuming this table in group order.
    /// The keys and NULL group remain valid for emission. No more probes,
    /// growth or rollbacks are possible once the index has been dropped.
    pub(super) fn discard_index(&mut self) -> usize {
        let released = self.index_bytes();
        self.slots = GroupIndex::default();
        self.hashes = Vec::new();
        released
    }

    pub(super) fn release_index(&mut self, charge: &mut MemoryReservation) {
        charge.shrink(self.discard_index());
        charge.flush_slack();
    }

    /// Storage for an already rounded slot count, including the full key and hash arrays.
    pub(super) fn bytes_for_slots(slots: usize) -> usize {
        let groups = max_groups_for_slots(slots) as usize;
        slots
            .saturating_mul(size_of::<u32>())
            .saturating_add(groups.saturating_mul(size_of::<K>() + size_of::<u64>()))
    }

    /// Estimated additional heap bytes required to double table capacity.
    #[inline]
    pub fn next_grow_delta_bytes(&self) -> usize {
        let Some(next_slots) = next_capacity::<u32>(self.slots.len(), MIN_TABLE_SLOTS) else {
            return usize::MAX;
        };
        Self::bytes_for_slots(next_slots).saturating_sub(self.key_storage_bytes())
    }

    /// Count exact misses only when the upper bound failed admission.
    pub(super) fn missing_groups(
        &self,
        source: &Self,
        check: CheckCancelled<'_>,
    ) -> exn::Result<usize, ExecError> {
        let mut missing = 0;
        for gid in 0..source.num_groups {
            if gid.is_multiple_of(MERGE_CHECK_GROUPS) {
                check()?;
            }
            let absent = if source.keys.null_group == Some(gid as u32) {
                self.keys.null_group.is_none()
            } else {
                key_slot(
                    &self.slots,
                    &self.keys.values,
                    source.hashes[gid],
                    &source.keys.values[gid],
                )
                .is_err()
            };
            missing += usize::from(absent);
        }
        Ok(missing)
    }

    /// Forget uncommitted probes or a spilled suffix. Retain all admitted
    /// capacity, including any growth completed before a subsequent refusal.
    #[cold]
    #[inline(never)]
    pub(super) fn truncate_groups(&mut self, keep: usize) {
        debug_assert!(keep <= self.num_groups);
        while self.num_groups > keep {
            self.num_groups -= 1;
            let gid = self.num_groups as u32;
            if self.keys.null_group == Some(gid) {
                self.keys.null_group = None;
            } else {
                let pos = probe_slot(&self.slots, self.hashes[self.num_groups], |id| id == gid);
                self.slots.entries[pos] = EMPTY_SLOT;
            }
        }
        self.accs.resize_fixed(keep, self.keys.acc_capacity);
    }

    /// In passthrough mode each selected row owns one partial state. No
    /// directory slot is written and existing key storage bounds the batch.
    pub(super) fn reserve_unindexed(&mut self, n: usize) -> bool {
        let end = self.num_groups + n;
        if end > self.keys.values.len().min(self.keys.acc_capacity) {
            return false;
        }
        self.num_groups = end;
        self.accs.resize_fixed(end, self.keys.acc_capacity);
        true
    }

    pub(super) fn reset_unindexed(&mut self) {
        self.num_groups = 0;
        self.accs.resize_fixed(0, self.keys.acc_capacity);
    }

    /// Install the capacity requested by a rolled-back probe after the host
    /// has charged it. The next call can replay the same registers.
    pub(super) fn grant_growth(&mut self, bytes: usize, capacity: usize) {
        if bytes > self.key_storage_bytes() {
            self.grow();
        }
        if capacity > self.keys.acc_capacity {
            self.keys.acc_capacity = capacity;
            self.accs.resize_fixed(self.num_groups, capacity);
        }
        debug_assert_eq!(bytes, self.key_storage_bytes());
    }

    /// Double the table capacity without rehashing the stored keys.
    #[cold]
    #[inline(never)]
    pub fn grow(&mut self) {
        let next_slots = next_capacity::<u32>(self.slots.len(), MIN_TABLE_SLOTS)
            .expect("slot capacity overflow");
        let next_max = max_groups_for_slots(next_slots) as usize;
        self.reset_index(next_slots);
        self.index_groups(
            0..self.num_groups,
            self.keys.null_group,
            |_, hashes, gid| (hashes[gid], 0),
        );
        // At the u32 group ID ceiling, doubling the vector capacity would
        // exceed the number of keys and hashes covered by the reservation.
        self.keys
            .values
            .reserve_exact(next_max - self.keys.values.len());
        self.hashes.reserve_exact(next_max - self.hashes.len());
        self.keys.values.resize(next_max, K::default());
        self.hashes.resize(next_max, 0);
    }

    #[inline]
    fn probe_keys(&mut self, input: ProbeInput<'_, K>, gids: &mut [u32]) -> ProbeOutcome {
        let mut groups = u32::try_from(self.num_groups).expect("packed group count fits u32");
        let outcome = open_addr_probe(
            ProbeState {
                slots: &mut self.slots.entries,
                max_groups: self.keys.values.len() as u32,
                keys_store: &mut self.keys.values,
                hashes_store: &mut self.hashes,
                num_groups: &mut groups,
                null_group: &mut self.keys.null_group,
            },
            input,
            gids,
        );
        self.num_groups = groups as usize;
        outcome
    }

    /// Read-only lookup for an already-populated table, returning the group ID if present.
    #[inline]
    pub(crate) fn lookup_group(&self, key: &K, hash: u64, is_null: bool) -> Option<u32> {
        if is_null {
            self.keys.null_group
        } else {
            key_slot(&self.slots, &self.keys.values, hash, key).ok()
        }
    }

    /// Admit key storage bytes and accumulator capacity separately. Only
    /// distinct new groups need space. Refusal leaves the whole tile replayable.
    #[inline]
    pub(crate) fn probe_groups<E>(
        &mut self,
        input: ProbeInput<'_, K>,
        gids: &mut [u32],
        mut admit: impl FnMut(usize, usize) -> Result<(), E>,
    ) -> Result<(), E> {
        let checkpoint = self.num_groups;
        let mut offset = 0;
        loop {
            let out = self.probe_keys(
                ProbeInput {
                    keys: &input.keys[offset..],
                    hashes: &input.hashes[offset..],
                    valid_mask: input.valid_mask.map(|mask| mask >> offset),
                },
                &mut gids[offset..],
            );
            if !out.needs_grow {
                break;
            }
            offset += out.processed;
            let bytes = self
                .key_storage_bytes()
                .saturating_add(self.next_grow_delta_bytes());
            if let Err(err) = admit(bytes, self.keys.acc_capacity) {
                self.truncate_groups(checkpoint);
                return Err(err);
            }
            self.grow();
        }
        if self.num_groups > checkpoint {
            let capacity = self.acc_capacity_after(self.num_groups);
            if capacity != self.keys.acc_capacity
                && let Err(err) = admit(self.key_storage_bytes(), capacity)
            {
                self.truncate_groups(checkpoint);
                return Err(err);
            }
            self.keys.acc_capacity = capacity;
            self.accs.resize_fixed(self.num_groups, capacity);
        }
        Ok(())
    }

    /// Exercise the bounded probe directly on a keys-only table.
    #[cfg(feature = "test-utils")]
    pub fn probe_bounded(
        &mut self,
        in_keys: &[K],
        in_hashes: &[u64],
        in_valid_mask: Option<u64>,
        out_gids: &mut [u32],
    ) -> ProbeOutcome {
        assert!(self.accs.cols.is_empty());
        self.probe_keys(
            ProbeInput {
                keys: in_keys,
                hashes: in_hashes,
                valid_mask: in_valid_mask,
            },
            out_gids,
        )
    }
}
