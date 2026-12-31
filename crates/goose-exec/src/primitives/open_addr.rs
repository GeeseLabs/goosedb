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

use crate::error::ExecError;
use crate::memory_pool::MemoryReservation;
use crate::primitives::span::Wide128;

/// Empty slot sentinel in flat open-addressing slot arrays.
pub const EMPTY_SLOT: u32 = u32::MAX;

/// Minimum power-of-two slot table capacity.
pub const MIN_TABLE_SLOTS: usize = 64;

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

    /// Group order lets a packed table undo a suffix in reverse. The NULL
    /// group has no slot. Key stores choose their own hash and tag.
    pub(crate) fn rebuild(
        capacity: usize,
        groups: usize,
        null_group: Option<u32>,
        key_and_tag: impl Fn(usize) -> (u64, u32),
    ) -> Self {
        let mut slots = Self::new(capacity);
        for group in 0..groups {
            if null_group == Some(group as u32) {
                continue;
            }
            let (hash, tag) = key_and_tag(group);
            let pos = probe_slot(&slots, hash, |id| id == EMPTY_SLOT);
            slots.insert(pos, group as u32, tag);
        }
        slots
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

/// Host-managed power-of-two flat open-addressing table for packed fixed-width keys.
pub struct OpenAddrTable<K> {
    pub slots: GroupIndex,
    pub keys: Vec<K>,
    pub hashes: Vec<u64>,
    pub num_groups: u32,
    pub null_group: Option<u32>,
}

/// Flat open-addressing hash table for `u64` packed keys.
pub type OpenAddrTable64 = OpenAddrTable<u64>;

/// Flat open-addressing hash table for [`Wide128`] packed keys.
pub type OpenAddrTable128 = OpenAddrTable<Wide128>;

impl<K: Copy + Eq + Default> OpenAddrTable<K> {
    pub fn with_slot_capacity(initial_slots: usize) -> Self {
        let cap = next_capacity::<u32>(0, initial_slots.max(MIN_TABLE_SLOTS))
            .expect("slot capacity overflow");
        let max_groups = max_groups_for_slots(cap);
        Self {
            slots: GroupIndex::new(cap),
            keys: vec![K::default(); max_groups as usize],
            hashes: vec![0u64; max_groups as usize],
            num_groups: 0,
            null_group: None,
        }
    }

    #[inline]
    pub fn num_groups(&self) -> usize {
        self.num_groups as usize
    }

    #[inline]
    pub fn approx_memory_bytes(&self) -> usize {
        self.slots.bytes()
            + self.keys.capacity() * size_of::<K>()
            + self.hashes.capacity() * size_of::<u64>()
    }

    /// Retire the lookup index before consuming this table in group order.
    /// The keys and NULL group remain valid for emission. No more probes,
    /// growth or rollbacks are possible once the index has been dropped.
    pub(super) fn discard_index(&mut self) -> usize {
        let before = self.approx_memory_bytes();
        self.slots = GroupIndex::default();
        self.hashes = Vec::new();
        before - self.approx_memory_bytes()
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
        Self::bytes_for_slots(next_slots).saturating_sub(self.approx_memory_bytes())
    }

    /// Cold path after a merge admission failure. Each source group occurs once.
    pub(super) fn missing_groups(&self, source: &Self) -> usize {
        (0..source.num_groups())
            .filter(|&gid| {
                if source.null_group == Some(gid as u32) {
                    self.null_group.is_none()
                } else {
                    key_slot(
                        &self.slots,
                        &self.keys,
                        source.hashes[gid],
                        &source.keys[gid],
                    )
                    .is_err()
                }
            })
            .count()
    }

    /// Remove a suffix of groups without shrinking the table. Inserts and rehashes populate
    /// slots in gid order, so reverse deletion cannot break an older probe chain.
    pub(super) fn rollback_groups(&mut self, checkpoint: u32) {
        while self.num_groups > checkpoint {
            self.num_groups -= 1;
            let gid = self.num_groups;
            if self.null_group == Some(gid) {
                self.null_group = None;
            } else {
                let pos = probe_slot(&self.slots, self.hashes[gid as usize], |id| id == gid);
                self.slots.entries[pos] = EMPTY_SLOT;
            }
        }
    }

    /// Doubles slot table capacity and re-inserts existing group IDs without rehashing keys.
    pub fn grow(&mut self) {
        let next_slots = next_capacity::<u32>(self.slots.len(), MIN_TABLE_SLOTS)
            .expect("slot capacity overflow");
        let next_max = max_groups_for_slots(next_slots);
        self.slots = GroupIndex::rebuild(next_slots, self.num_groups(), self.null_group, |gid| {
            (self.hashes[gid], 0)
        });
        self.keys.resize(next_max as usize, K::default());
        self.hashes.resize(next_max as usize, 0);
    }

    #[inline]
    pub fn probe_bounded(
        &mut self,
        in_keys: &[K],
        in_hashes: &[u64],
        in_valid_mask: Option<u64>,
        out_gids: &mut [u32],
    ) -> ProbeOutcome {
        open_addr_probe(
            ProbeState {
                slots: &mut self.slots.entries,
                max_groups: self.keys.len() as u32,
                keys_store: &mut self.keys,
                hashes_store: &mut self.hashes,
                num_groups: &mut self.num_groups,
                null_group: &mut self.null_group,
            },
            ProbeInput {
                keys: in_keys,
                hashes: in_hashes,
                valid_mask: in_valid_mask,
            },
            out_gids,
        )
    }
}
