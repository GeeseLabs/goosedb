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

//! Power-of-two flat linear-probing open-addressing hash tables (`OpenAddrTable64`
//! and `OpenAddrTable128`) with zero pointer chains (`next: Vec<u32>`).
//!
//! The probe primitives [`open_addr_probe_64`] and [`open_addr_probe_128`] are strictly
//! side-effect-free with respect to heap allocation and `MemoryPool` accounting: they
//! operate purely on caller-owned bounded slices and return `needs_grow = true` when
//! the table reaches its load-factor ceiling so the outer host driver can reserve
//! memory and grow (or spill) cleanly.

use crate::primitives::span::Wide128;

/// Empty slot sentinel in flat open-addressing slot arrays.
pub const EMPTY_SLOT: u32 = u32::MAX;

/// Minimum power-of-two slot table capacity.
pub const MIN_TABLE_SLOTS: usize = 64;

/// Result of one bounded [`open_addr_probe_64`] / [`open_addr_probe_128`] call.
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

/// Side-effect-free flat linear-probing open-addressing probe for 64-bit keys.
///
/// Writes dense group IDs into `out_gids[..processed]`. Never allocates or touches
/// `MemoryPool`. If `in_valid` is `Some(words)`, bit `i` of `words` indicates whether
/// `in_keys[i]` is non-null (null keys map to `null_group`).
#[expect(
    clippy::too_many_arguments,
    reason = "Side-effect-free probe primitive takes caller-owned bounded slices directly across the kernel boundary"
)]
#[inline]
pub fn open_addr_probe_64(
    slots: &mut [u32],
    keys_store: &mut [u64],
    hashes_store: &mut [u64],
    num_groups: &mut u32,
    max_groups: u32,
    null_group: &mut Option<u32>,
    in_keys: &[u64],
    in_hashes: &[u64],
    in_valid_mask: Option<u64>,
    out_gids: &mut [u32],
) -> ProbeOutcome {
    let n = in_keys.len();
    assert!(
        slots.len() >= 2 && slots.len().is_power_of_two(),
        "open_addr_probe_64 requires power-of-two slot capacity >= 2"
    );
    if in_valid_mask.is_some() {
        assert!(
            n <= 64,
            "open_addr_probe_64 with 64-bit validity mask requires in_keys.len() <= 64"
        );
    }
    debug_assert!(in_hashes.len() >= n && out_gids.len() >= n);
    debug_assert!(keys_store.len() >= max_groups as usize);
    debug_assert!(hashes_store.len() >= max_groups as usize);

    let mask = slots.len() - 1;
    let start_groups = *num_groups;

    if let Some(valid_mask) = in_valid_mask {
        for i in 0..n {
            if ((valid_mask >> i) & 1) == 0 {
                if let Some(gid) = *null_group {
                    out_gids[i] = gid;
                    continue;
                }
                if *num_groups >= max_groups {
                    return ProbeOutcome {
                        processed: i,
                        inserted: *num_groups - start_groups,
                        needs_grow: true,
                    };
                }
                let gid = *num_groups;
                *num_groups = gid + 1;
                keys_store[gid as usize] = 0;
                hashes_store[gid as usize] = 0;
                *null_group = Some(gid);
                out_gids[i] = gid;
                continue;
            }
            let k = in_keys[i];
            let h = in_hashes[i];
            let mut pos = (h as usize) & mask;
            loop {
                let existing = slots[pos];
                if existing == EMPTY_SLOT {
                    if *num_groups >= max_groups {
                        return ProbeOutcome {
                            processed: i,
                            inserted: *num_groups - start_groups,
                            needs_grow: true,
                        };
                    }
                    let gid = *num_groups;
                    *num_groups = gid + 1;
                    slots[pos] = gid;
                    keys_store[gid as usize] = k;
                    hashes_store[gid as usize] = h;
                    out_gids[i] = gid;
                    break;
                }
                if keys_store[existing as usize] == k {
                    out_gids[i] = existing;
                    break;
                }
                pos = (pos + 1) & mask;
            }
        }
    } else {
        for i in 0..n {
            let k = in_keys[i];
            let h = in_hashes[i];
            let mut pos = (h as usize) & mask;
            loop {
                let existing = slots[pos];
                if existing == EMPTY_SLOT {
                    if *num_groups >= max_groups {
                        return ProbeOutcome {
                            processed: i,
                            inserted: *num_groups - start_groups,
                            needs_grow: true,
                        };
                    }
                    let gid = *num_groups;
                    *num_groups = gid + 1;
                    slots[pos] = gid;
                    keys_store[gid as usize] = k;
                    hashes_store[gid as usize] = h;
                    out_gids[i] = gid;
                    break;
                }
                if keys_store[existing as usize] == k {
                    out_gids[i] = existing;
                    break;
                }
                pos = (pos + 1) & mask;
            }
        }
    }

    ProbeOutcome {
        processed: n,
        inserted: *num_groups - start_groups,
        needs_grow: false,
    }
}

/// Side-effect-free flat linear-probing open-addressing probe for 128-bit [`Wide128`] keys.
#[expect(
    clippy::too_many_arguments,
    reason = "Side-effect-free 128-bit probe primitive takes caller-owned bounded slices directly across the kernel boundary"
)]
#[inline]
pub fn open_addr_probe_128(
    slots: &mut [u32],
    keys_store: &mut [Wide128],
    hashes_store: &mut [u64],
    num_groups: &mut u32,
    max_groups: u32,
    null_group: &mut Option<u32>,
    in_keys: &[Wide128],
    in_hashes: &[u64],
    in_valid_mask: Option<u64>,
    out_gids: &mut [u32],
) -> ProbeOutcome {
    let n = in_keys.len();
    assert!(
        slots.len() >= 2 && slots.len().is_power_of_two(),
        "open_addr_probe_128 requires power-of-two slot capacity >= 2"
    );
    if in_valid_mask.is_some() {
        assert!(
            n <= 64,
            "open_addr_probe_128 with 64-bit validity mask requires in_keys.len() <= 64"
        );
    }
    debug_assert!(in_hashes.len() >= n && out_gids.len() >= n);
    debug_assert!(keys_store.len() >= max_groups as usize);
    debug_assert!(hashes_store.len() >= max_groups as usize);

    let mask = slots.len() - 1;
    let start_groups = *num_groups;

    for i in 0..n {
        if let Some(valid_mask) = in_valid_mask
            && ((valid_mask >> i) & 1) == 0
        {
            if let Some(gid) = *null_group {
                out_gids[i] = gid;
                continue;
            }
            if *num_groups >= max_groups {
                return ProbeOutcome {
                    processed: i,
                    inserted: *num_groups - start_groups,
                    needs_grow: true,
                };
            }
            let gid = *num_groups;
            *num_groups = gid + 1;
            keys_store[gid as usize] = Wide128::ZERO;
            hashes_store[gid as usize] = 0;
            *null_group = Some(gid);
            out_gids[i] = gid;
            continue;
        }
        let k = in_keys[i];
        let h = in_hashes[i];
        let mut pos = (h as usize) & mask;
        loop {
            let existing = slots[pos];
            if existing == EMPTY_SLOT {
                if *num_groups >= max_groups {
                    return ProbeOutcome {
                        processed: i,
                        inserted: *num_groups - start_groups,
                        needs_grow: true,
                    };
                }
                let gid = *num_groups;
                *num_groups = gid + 1;
                slots[pos] = gid;
                keys_store[gid as usize] = k;
                hashes_store[gid as usize] = h;
                out_gids[i] = gid;
                break;
            }
            if keys_store[existing as usize] == k {
                out_gids[i] = existing;
                break;
            }
            pos = (pos + 1) & mask;
        }
    }

    ProbeOutcome {
        processed: n,
        inserted: *num_groups - start_groups,
        needs_grow: false,
    }
}

/// Host-managed power-of-two flat open-addressing table for `u64` packed keys.
pub struct OpenAddrTable64 {
    pub slots: Vec<u32>,
    pub keys: Vec<u64>,
    pub hashes: Vec<u64>,
    pub num_groups: u32,
    pub max_groups: u32,
    pub null_group: Option<u32>,
}

impl OpenAddrTable64 {
    pub fn with_slot_capacity(initial_slots: usize) -> Self {
        let cap = initial_slots.max(MIN_TABLE_SLOTS).next_power_of_two();
        let max_groups = max_groups_for_slots(cap);
        Self {
            slots: vec![EMPTY_SLOT; cap],
            keys: vec![0u64; max_groups as usize],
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
    pub fn active_keys(&self) -> &[u64] {
        &self.keys[..self.num_groups as usize]
    }

    #[inline]
    pub fn approx_memory_bytes(&self) -> usize {
        self.slots.capacity() * size_of::<u32>()
            + self.keys.capacity() * size_of::<u64>()
            + self.hashes.capacity() * size_of::<u64>()
    }

    /// Estimated additional heap bytes required to double table capacity.
    #[inline]
    pub fn next_grow_delta_bytes(&self) -> usize {
        let next_slots = self.slots.len().saturating_mul(2);
        let next_max = max_groups_for_slots(next_slots) as usize;
        let next_total = next_slots * size_of::<u32>() + next_max * (size_of::<u64>() * 2);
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
        self.keys.resize(next_max as usize, 0);
        self.hashes.resize(next_max as usize, 0);
        self.max_groups = next_max;
    }

    #[inline]
    pub fn probe_bounded(
        &mut self,
        in_keys: &[u64],
        in_hashes: &[u64],
        in_valid_mask: Option<u64>,
        out_gids: &mut [u32],
    ) -> ProbeOutcome {
        open_addr_probe_64(
            &mut self.slots,
            &mut self.keys,
            &mut self.hashes,
            &mut self.num_groups,
            self.max_groups,
            &mut self.null_group,
            in_keys,
            in_hashes,
            in_valid_mask,
            out_gids,
        )
    }

    /// Inserts or looks up a single key, growing automatically (used during table merges).
    #[inline]
    pub fn insert_one(&mut self, key: u64, hash: u64, is_null: bool) -> u32 {
        loop {
            let mut gid = [0u32; 1];
            let vmask = is_null.then_some(0u64);
            let out = self.probe_bounded(&[key], &[hash], vmask, &mut gid);
            if !out.needs_grow {
                return gid[0];
            }
            self.grow();
        }
    }
}

/// Host-managed power-of-two flat open-addressing table for `Wide128` packed keys.
pub struct OpenAddrTable128 {
    pub slots: Vec<u32>,
    pub keys: Vec<Wide128>,
    pub hashes: Vec<u64>,
    pub num_groups: u32,
    pub max_groups: u32,
    pub null_group: Option<u32>,
}

impl OpenAddrTable128 {
    pub fn with_slot_capacity(initial_slots: usize) -> Self {
        let cap = initial_slots.max(MIN_TABLE_SLOTS).next_power_of_two();
        let max_groups = max_groups_for_slots(cap);
        Self {
            slots: vec![EMPTY_SLOT; cap],
            keys: vec![Wide128::ZERO; max_groups as usize],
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
    pub fn active_keys(&self) -> &[Wide128] {
        &self.keys[..self.num_groups as usize]
    }

    #[inline]
    pub fn approx_memory_bytes(&self) -> usize {
        self.slots.capacity() * size_of::<u32>()
            + self.keys.capacity() * size_of::<Wide128>()
            + self.hashes.capacity() * size_of::<u64>()
    }

    #[inline]
    pub fn next_grow_delta_bytes(&self) -> usize {
        let next_slots = self.slots.len().saturating_mul(2);
        let next_max = max_groups_for_slots(next_slots) as usize;
        let next_total =
            next_slots * size_of::<u32>() + next_max * (size_of::<Wide128>() + size_of::<u64>());
        next_total.saturating_sub(self.approx_memory_bytes())
    }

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
        self.keys.resize(next_max as usize, Wide128::ZERO);
        self.hashes.resize(next_max as usize, 0);
        self.max_groups = next_max;
    }

    #[inline]
    pub fn probe_bounded(
        &mut self,
        in_keys: &[Wide128],
        in_hashes: &[u64],
        in_valid_mask: Option<u64>,
        out_gids: &mut [u32],
    ) -> ProbeOutcome {
        open_addr_probe_128(
            &mut self.slots,
            &mut self.keys,
            &mut self.hashes,
            &mut self.num_groups,
            self.max_groups,
            &mut self.null_group,
            in_keys,
            in_hashes,
            in_valid_mask,
            out_gids,
        )
    }

    #[inline]
    pub fn insert_one(&mut self, key: Wide128, hash: u64, is_null: bool) -> u32 {
        loop {
            let mut gid = [0u32; 1];
            let vmask = is_null.then_some(0u64);
            let out = self.probe_bounded(&[key], &[hash], vmask, &mut gid);
            if !out.needs_grow {
                return gid[0];
            }
            self.grow();
        }
    }
}
