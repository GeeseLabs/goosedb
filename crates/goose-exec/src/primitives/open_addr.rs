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

use crate::primitives::span::Wide128;

/// Empty slot sentinel in flat open-addressing slot arrays.
pub const EMPTY_SLOT: u32 = u32::MAX;

/// Minimum power-of-two slot table capacity.
pub const MIN_TABLE_SLOTS: usize = 64;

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
    let limit = (num_slots * 7) / 10;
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

    let mask = state.slots.len() - 1;
    let start_groups = *state.num_groups;

    if let Some(valid_mask) = input.valid_mask {
        for i in 0..n {
            if ((valid_mask >> i) & 1) == 0 {
                if let Some(gid) = *state.null_group {
                    out_gids[i] = gid;
                    continue;
                }
                if *state.num_groups >= state.max_groups {
                    return ProbeOutcome {
                        processed: i,
                        inserted: *state.num_groups - start_groups,
                        needs_grow: true,
                    };
                }
                let gid = *state.num_groups;
                *state.num_groups = gid + 1;
                state.keys_store[gid as usize] = K::default();
                state.hashes_store[gid as usize] = 0;
                *state.null_group = Some(gid);
                out_gids[i] = gid;
                continue;
            }
            let k = input.keys[i];
            let h = input.hashes[i];
            let mut pos = (h as usize) & mask;
            loop {
                let existing = state.slots[pos];
                if existing == EMPTY_SLOT {
                    if *state.num_groups >= state.max_groups {
                        return ProbeOutcome {
                            processed: i,
                            inserted: *state.num_groups - start_groups,
                            needs_grow: true,
                        };
                    }
                    let gid = *state.num_groups;
                    *state.num_groups = gid + 1;
                    state.slots[pos] = gid;
                    state.keys_store[gid as usize] = k;
                    state.hashes_store[gid as usize] = h;
                    out_gids[i] = gid;
                    break;
                }
                if state.keys_store[existing as usize] == k {
                    out_gids[i] = existing;
                    break;
                }
                pos = (pos + 1) & mask;
            }
        }
    } else {
        for i in 0..n {
            let k = input.keys[i];
            let h = input.hashes[i];
            let mut pos = (h as usize) & mask;
            loop {
                let existing = state.slots[pos];
                if existing == EMPTY_SLOT {
                    if *state.num_groups >= state.max_groups {
                        return ProbeOutcome {
                            processed: i,
                            inserted: *state.num_groups - start_groups,
                            needs_grow: true,
                        };
                    }
                    let gid = *state.num_groups;
                    *state.num_groups = gid + 1;
                    state.slots[pos] = gid;
                    state.keys_store[gid as usize] = k;
                    state.hashes_store[gid as usize] = h;
                    out_gids[i] = gid;
                    break;
                }
                if state.keys_store[existing as usize] == k {
                    out_gids[i] = existing;
                    break;
                }
                pos = (pos + 1) & mask;
            }
        }
    }

    ProbeOutcome {
        processed: n,
        inserted: *state.num_groups - start_groups,
        needs_grow: false,
    }
}

/// Host-managed power-of-two flat open-addressing table for packed fixed-width keys.
pub struct OpenAddrTable<K> {
    pub slots: Vec<u32>,
    pub keys: Vec<K>,
    pub hashes: Vec<u64>,
    pub num_groups: u32,
    pub max_groups: u32,
    pub null_group: Option<u32>,
}

/// Flat open-addressing hash table for `u64` packed keys.
pub type OpenAddrTable64 = OpenAddrTable<u64>;

/// Flat open-addressing hash table for [`Wide128`] packed keys.
pub type OpenAddrTable128 = OpenAddrTable<Wide128>;

impl<K: Copy + Eq + Default> OpenAddrTable<K> {
    pub fn with_slot_capacity(initial_slots: usize) -> Self {
        let cap = initial_slots.max(MIN_TABLE_SLOTS).next_power_of_two();
        let max_groups = max_groups_for_slots(cap);
        Self {
            slots: vec![EMPTY_SLOT; cap],
            keys: vec![K::default(); max_groups as usize],
            hashes: vec![0u64; max_groups as usize],
            num_groups: 0,
            max_groups,
            null_group: None,
        }
    }

    #[inline]
    pub fn num_groups(&self) -> usize {
        self.num_groups as usize
    }

    #[inline]
    pub fn approx_memory_bytes(&self) -> usize {
        self.slots.capacity() * size_of::<u32>()
            + self.keys.capacity() * size_of::<K>()
            + self.hashes.capacity() * size_of::<u64>()
    }

    /// Estimated additional heap bytes required to double table capacity.
    #[inline]
    pub fn next_grow_delta_bytes(&self) -> usize {
        let next_slots = self.slots.len().saturating_mul(2);
        let next_max = max_groups_for_slots(next_slots) as usize;
        let next_total =
            next_slots * size_of::<u32>() + next_max * (size_of::<K>() + size_of::<u64>());
        next_total.saturating_sub(self.approx_memory_bytes())
    }

    /// Doubles slot table capacity and re-inserts existing group IDs without rehashing keys.
    pub fn grow(&mut self) {
        let next_slots = self.slots.len().saturating_mul(2);
        let next_max = max_groups_for_slots(next_slots);
        let mut new_slots = vec![EMPTY_SLOT; next_slots];
        let mask = next_slots - 1;
        let ng = self.num_groups as usize;
        for gid in 0..ng {
            if self.null_group == Some(gid as u32) {
                continue;
            }
            let h = self.hashes[gid];
            let mut pos = (h as usize) & mask;
            while new_slots[pos] != EMPTY_SLOT {
                pos = (pos + 1) & mask;
            }
            new_slots[pos] = gid as u32;
        }
        self.slots = new_slots;
        self.keys.resize(next_max as usize, K::default());
        self.hashes.resize(next_max as usize, 0);
        self.max_groups = next_max;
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
                slots: &mut self.slots,
                keys_store: &mut self.keys,
                hashes_store: &mut self.hashes,
                num_groups: &mut self.num_groups,
                max_groups: self.max_groups,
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
