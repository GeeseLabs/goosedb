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
use crate::operators::hash_agg::count_distinct::DistinctMerge;
use crate::operators::hash_agg::slot::ColumnarAccs;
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
    pub(super) groups: usize,
    measure: Option<Growth>,
    // Payloads follow the fixed buffers and directories during commit.
    payload: Growth,
}

impl MergeBuffers {
    pub(super) fn admitted(&self) -> bool {
        self.measure.is_none()
    }

    pub(in crate::operators::hash_agg) fn reserve<T>(&mut self, values: &mut Vec<T>) {
        self.reserve_count(values, self.groups);
    }

    pub(in crate::operators::hash_agg) fn reserve_count<T>(
        &mut self,
        values: &mut Vec<T>,
        groups: usize,
    ) {
        if groups > values.capacity() {
            self.replace::<T>(values.capacity(), groups, || {
                values.reserve_exact(groups - values.len());
                debug_assert_eq!(values.capacity(), groups);
            });
        }
    }

    pub(in crate::operators::hash_agg) fn payload(&mut self, old: usize, new: usize) {
        if self.measure.is_some() {
            self.payload.replace(old, new);
        }
    }

    pub(in crate::operators::hash_agg) fn replace<T>(
        &mut self,
        old: usize,
        new: usize,
        allocate: impl FnOnce(),
    ) {
        if self.replace_bytes(old * size_of::<T>(), new.saturating_mul(size_of::<T>())) {
            allocate();
        }
    }

    /// Page and column builders own their growth policies. Only the second
    /// visit can replace a buffer, once the whole merge has been admitted.
    pub(super) fn replace_bytes(&mut self, old: usize, new: usize) -> bool {
        if let Some(growth) = &mut self.measure {
            growth.replace(old, new);
            return false;
        }
        true
    }
}

impl<K: GroupKeyStore> AggHashTable<K> {
    fn visit_merge_buffers(
        &mut self,
        buffers: &mut MergeBuffers,
        source: &mut K,
        ctx: &mut K::MergeCtx,
        distinct: Option<(&ColumnarAccs, &[u32])>,
    ) {
        if K::CACHE_HASH {
            buffers.reserve(&mut self.hashes);
        }
        self.keys.reserve_merge_keys(buffers, source, ctx);
        for col in &mut self.accs.cols {
            col.update_fixed_groups(FixedGroups::Merge(buffers));
        }
        if let Some((source, hits)) = distinct {
            self.accs
                .merge_flat_distinct_bulk(source, DistinctMerge::Admit { hits, buffers });
        }
    }

    fn merge_growth(
        &mut self,
        groups: usize,
        slots: usize,
        source: &mut K,
        ctx: &mut K::MergeCtx,
        distinct: Option<(&ColumnarAccs, &[u32])>,
    ) -> Growth {
        let mut growth = Growth::default();
        if slots > self.slots.len() {
            growth.replace(self.slots.bytes(), slots.saturating_mul(size_of::<u32>()));
        }
        let mut buffers = MergeBuffers {
            groups,
            measure: Some(growth),
            payload: Growth::default(),
        };
        self.visit_merge_buffers(&mut buffers, source, ctx, distinct);
        let mut growth = buffers.measure.unwrap();
        growth.peak = growth
            .peak
            .max(growth.retained.saturating_add(buffers.payload.peak));
        growth.retained = growth.retained.saturating_add(buffers.payload.retained);
        growth
    }

    fn admit_merge(
        &mut self,
        other: &mut Self,
        ctx: &mut K::MergeCtx,
        charge: &mut MemoryReservation,
        scratch: &mut MemoryReservation,
        hits: &mut [u32],
        has_distinct: bool,
    ) -> exn::Result<usize, ExecError> {
        // Small donors can retain every hit. For larger ones, skip preflight
        // if even a disjoint donor fits the existing slots and buffers.
        let upper = self.num_groups + other.num_groups;
        let observe_misses = other.keys.needs_merge_scan();
        if other.num_groups > hits.len()
            && !self.needs_slots(other.num_groups)
            && !observe_misses
            && self
                .merge_growth(upper, self.slots.len(), &mut other.keys, ctx, None)
                .peak
                == 0
        {
            return Ok(0);
        }
        // Each donor key occurs once. Its dedicated NULL row occupies payload
        // storage but never an index slot.
        let null = other.keys.null_group();
        let mut misses = 0;
        for gid in 0..other.num_groups {
            if null == Some(gid as u32) {
                if let Some(hit) = hits.get_mut(gid) {
                    *hit = self.keys.null_group().unwrap_or(EMPTY_SLOT);
                }
                continue;
            }
            let hash = other.keys.hash_at(&other.hashes, gid);
            let group = self.lookup_key(hash, |group| {
                self.keys.eq_stored(group, &other.keys, gid, ctx)
            });
            if let Some(hit) = hits.get_mut(gid) {
                *hit = group.unwrap_or(EMPTY_SLOT);
            }
            if group.is_none() {
                if observe_misses {
                    self.keys
                        .observe_merge_miss(&other.keys, gid, ctx, scratch)?;
                }
                misses += 1;
            }
        }
        let add_null = usize::from(null.is_some() && self.keys.null_group().is_none());
        if misses + add_null == 0 && !has_distinct {
            return Ok(0);
        }
        let slots = self.slot_target(misses);
        let groups = self.num_groups + misses + add_null;
        // A pair can be new even when every grouping key already exists.
        let distinct = has_distinct.then_some((&other.accs, &*hits));
        let growth = self.merge_growth(groups, slots, &mut other.keys, ctx, distinct);
        // A planned page adoption can fit both existing directories.
        if growth.peak != 0 || observe_misses {
            charge.try_grow(growth.peak)?;
            if slots > self.slots.len() {
                self.rehash_to(slots);
            }
            self.visit_merge_buffers(
                &mut MergeBuffers {
                    groups,
                    measure: None,
                    payload: Growth::default(),
                },
                &mut other.keys,
                ctx,
                distinct,
            );
        }
        // A DISTINCT tail can still need its old allocation while copying.
        Ok(growth.peak - growth.retained)
    }

    pub fn merge_from(
        &mut self,
        other: &mut Self,
        retained: &mut MemoryReservation,
    ) -> exn::Result<(), ExecError> {
        self.check_group_capacity(other.num_groups)?;
        // The DISTINCT remap and per-column page bases live only for this merge.
        let mut scratch =
            MemoryReservation::new(retained.pool().cloned(), "Aggregate merge scratch");
        let mut ctx = self
            .keys
            .prepare_merge(&other.keys, self.num_groups, other.num_groups);
        // DISTINCT needs a complete remap for its bulk scan. The same
        // space holds lookup hits while admitting the donor.
        const INLINE_HITS: usize = 64 / size_of::<u32>();
        let has_distinct = self.accs.has_flat_distinct();
        let mut inline = [EMPTY_SLOT; INLINE_HITS];
        let mut full;
        let hits = if has_distinct && other.num_groups > INLINE_HITS {
            scratch.try_grow(other.num_groups * size_of::<u32>())?;
            full = vec![EMPTY_SLOT; other.num_groups];
            full.as_mut_slice()
        } else {
            &mut inline[..other.num_groups.min(INLINE_HITS)]
        };
        // Only an untracked merge can preallocate for hypothetical misses.
        // Even one duplicate could otherwise double every full payload column.
        let temporary = if retained.pool().is_none() {
            let extra = other.num_groups.min(self.num_groups.max(64) / 2);
            self.reserve_for_additional(extra);
            0
        } else {
            self.admit_merge(other, &mut ctx, retained, &mut scratch, hits, has_distinct)?
        };
        for gid in 0..other.num_groups {
            let mut target = hits.get(gid).copied().unwrap_or(EMPTY_SLOT);
            if target == EMPTY_SLOT {
                let hash = other.keys.hash_at(&other.hashes, gid);
                target = self.find_or_insert_stored(&mut other.keys, gid, hash, &mut ctx);
                if has_distinct {
                    hits[gid] = target;
                }
            }
            self.accs
                .merge_donor_group(target as usize, &mut other.accs, gid);
        }
        if has_distinct {
            self.accs
                .merge_flat_distinct_bulk(&other.accs, DistinctMerge::Apply(hits));
        }
        if temporary != 0 {
            retained.shrink(temporary);
        }
        Ok(())
    }
}
