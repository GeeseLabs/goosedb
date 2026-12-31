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

//! Preflight a complete donor before touching any group. Existing inputs
//! stay charged until the merge finishes. Only replacement growth is new.

use crate::error::ExecError;
use crate::memory_pool::MemoryReservation;
use crate::operators::hash_agg::slot::typed::FixedGroups;
use crate::operators::hash_agg::table::AggHashTable;
use crate::operators::hash_agg::table::GroupKeyStore;
use crate::primitives::open_addr::EMPTY_SLOT;

#[derive(Default)]
struct Growth {
    peak: usize,
    retained: usize,
}

impl Growth {
    // Replacement buffers are allocated one at a time, in visit order.
    // The old allocation is live until the new one is ready.
    fn replace(&mut self, old: usize, new: usize) {
        self.peak = self.peak.max(self.retained.saturating_add(new));
        self.retained = self.retained.saturating_add(new - old);
    }
}

/// Visit fixed-width buffers twice in the same order. Clear the estimate
/// only after admission to switch the visitor from measuring to allocating.
pub struct MergeBuffers {
    groups: usize,
    measure: Option<Growth>,
}

impl MergeBuffers {
    pub(in crate::operators::hash_agg) fn reserve<T>(&mut self, values: &mut Vec<T>) {
        if self.groups <= values.capacity() {
            return;
        }
        if let Some(growth) = &mut self.measure {
            growth.replace(
                values.capacity() * size_of::<T>(),
                self.groups.saturating_mul(size_of::<T>()),
            );
        } else {
            values.reserve_exact(self.groups - values.len());
            debug_assert_eq!(values.capacity(), self.groups);
        }
    }
}

impl<K: GroupKeyStore> AggHashTable<K> {
    fn visit_merge_buffers(&mut self, buffers: &mut MergeBuffers) {
        if K::CACHE_HASH {
            buffers.reserve(&mut self.hashes);
        }
        self.keys.reserve_merge_keys(buffers);
        for col in &mut self.accs.cols {
            col.update_fixed_groups(FixedGroups::Merge(buffers));
        }
    }

    fn merge_growth(&mut self, groups: usize, slots: usize) -> Growth {
        let mut growth = Growth::default();
        if slots > self.slots.len() {
            growth.replace(self.slots.bytes(), slots.saturating_mul(size_of::<u32>()));
        }
        let mut buffers = MergeBuffers {
            groups,
            measure: Some(growth),
        };
        self.visit_merge_buffers(&mut buffers);
        buffers.measure.unwrap()
    }

    fn admit_merge(
        &mut self,
        other: &Self,
        ctx: &K::MergeCtx,
        charge: &mut MemoryReservation,
        hits: &mut [u32],
    ) -> exn::Result<(), ExecError> {
        // Small donors can retain every hit. For larger ones, skip preflight
        // if even a disjoint donor fits the existing slots and buffers.
        let upper = self.num_groups + other.num_groups;
        if other.num_groups > hits.len()
            && !self.needs_slots(other.num_groups)
            && self.merge_growth(upper, self.slots.len()).peak == 0
        {
            return Ok(());
        }
        // Each donor key occurs once. Its dedicated NULL row occupies payload
        // storage but never an index slot.
        let null = other.keys.null_group();
        let mut misses = 0;
        for gid in 0..other.num_groups {
            if null == Some(gid as u32) {
                continue;
            }
            let hash = other.keys.hash_at(&other.hashes, gid);
            let group = self.lookup_key(hash, |group| {
                self.keys.eq_stored(group, &other.keys, gid, ctx)
            });
            if let Some(hit) = hits.get_mut(gid) {
                *hit = group.unwrap_or(EMPTY_SLOT);
            }
            misses += usize::from(group.is_none());
        }
        let add_null = usize::from(null.is_some() && self.keys.null_group().is_none());
        if misses + add_null == 0 {
            return Ok(());
        }
        let slots = self.slot_target(misses);
        let groups = self.num_groups + misses + add_null;
        let growth = self.merge_growth(groups, slots);
        if growth.peak != 0 {
            charge.try_grow(growth.peak)?;
            if slots > self.slots.len() {
                self.rehash_to(slots);
            }
            self.visit_merge_buffers(&mut MergeBuffers {
                groups,
                measure: None,
            });
            charge.shrink(growth.peak - growth.retained);
        }
        Ok(())
    }

    pub fn merge_from(
        &mut self,
        other: &mut Self,
        retained: &mut MemoryReservation,
    ) -> exn::Result<(), ExecError> {
        self.check_group_capacity(other.num_groups)?;
        let mut ctx = self
            .keys
            .prepare_merge(&other.keys, self.num_groups, other.num_groups);
        // Keep one 64-byte cache line of hits. Group IDs survive rehash,
        // but a vacant slot can change on every insertion.
        const INLINE_HITS: usize = 64 / size_of::<u32>();
        let mut hits = [EMPTY_SLOT; INLINE_HITS];
        // Only an untracked merge can preallocate for hypothetical misses.
        // Even one duplicate could otherwise double every full payload column.
        if retained.pool().is_none() {
            let extra = other.num_groups.min(self.num_groups.max(64) / 2);
            self.reserve_for_additional(extra);
        } else {
            self.admit_merge(other, &ctx, retained, &mut hits)?;
        }
        let mut target = |table: &mut Self, gid: usize| {
            if let Some(&hit) = hits.get(gid)
                && hit != EMPTY_SLOT
            {
                return hit;
            }
            let hash = other.keys.hash_at(&other.hashes, gid);
            table.find_or_insert_stored(&mut other.keys, gid, hash, &mut ctx)
        };
        if self.accs.has_flat_distinct() {
            let mut gid_map = Vec::with_capacity(other.num_groups);
            for o_gid in 0..other.num_groups {
                let t_gid = target(self, o_gid);
                gid_map.push(t_gid);
                self.accs
                    .merge_donor_group(t_gid as usize, &mut other.accs, o_gid);
            }
            self.accs.merge_flat_distinct_bulk(&other.accs, &gid_map);
        } else {
            for o_gid in 0..other.num_groups {
                let t_gid = target(self, o_gid);
                self.accs
                    .merge_donor_group(t_gid as usize, &mut other.accs, o_gid);
            }
        }
        Ok(())
    }
}
