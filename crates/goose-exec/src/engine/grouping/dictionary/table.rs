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

//! Compact contiguous UTF-8 interning table for lock-free dictionary remapping.

use std::hash::BuildHasher;
use std::sync::Arc;

use goose_vector::FlatVector;
use goose_vector::MutableBuffer;
use goose_vector::StringBuffer;
use goose_vector::StringView;
use goose_vector::Vector;

use crate::memory_pool::MemoryReservation;

/// Compact contiguous UTF-8 interning table with power-of-two linear probing.
/// Frozen instances are immutable and `Send + Sync`, allowing lock-free parallel
/// dictionary remapping across rollup drivers.
pub(super) struct ArenaStringTable {
    arena: Vec<u8>,
    offsets: Vec<u32>,
    slots: Vec<u32>,
    hasher: goose_ir::hash::TableHashBuilder,
}

impl ArenaStringTable {
    pub(super) fn empty() -> Self {
        Self {
            arena: Vec::new(),
            offsets: vec![0],
            slots: Vec::new(),
            hasher: goose_ir::hash::TableHashBuilder,
        }
    }

    pub(super) fn new(reservation: &mut MemoryReservation) -> Option<Self> {
        const INITIAL_SLOTS: usize = 64;
        reservation
            .try_grow(INITIAL_SLOTS * size_of::<u32>())
            .ok()?;
        Some(Self {
            arena: Vec::new(),
            offsets: vec![0],
            slots: vec![u32::MAX; INITIAL_SLOTS],
            hasher: goose_ir::hash::TableHashBuilder,
        })
    }

    pub(super) fn len(&self) -> usize {
        self.offsets.len().saturating_sub(1)
    }

    pub(super) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[inline]
    fn bytes_of(&self, id: u32) -> &[u8] {
        let i = id as usize;
        &self.arena[self.offsets[i] as usize..self.offsets[i + 1] as usize]
    }

    #[inline]
    fn hash_bytes(&self, s: &[u8]) -> u64 {
        self.hasher.hash_one(s)
    }

    #[inline]
    pub(super) fn get(&self, s: &[u8]) -> Option<u32> {
        if self.slots.is_empty() {
            return None;
        }
        let mask = self.slots.len() - 1;
        let mut idx = (self.hash_bytes(s) as usize) & mask;
        loop {
            let id = self.slots[idx];
            if id == u32::MAX {
                return None;
            }
            if self.bytes_of(id) == s {
                return Some(id);
            }
            idx = (idx + 1) & mask;
        }
    }

    pub(super) fn intern(
        &mut self,
        s: &[u8],
        max_labels: usize,
        reservation: &mut MemoryReservation,
    ) -> Option<u32> {
        let mask = self.slots.len() - 1;
        let hash = self.hash_bytes(s);
        let mut idx = (hash as usize) & mask;
        loop {
            let id = self.slots[idx];
            if id == u32::MAX {
                break;
            }
            if self.bytes_of(id) == s {
                return Some(id);
            }
            idx = (idx + 1) & mask;
        }
        let next_id = self.len();
        if next_id >= max_labels {
            return None;
        }
        let new_arena_len = self.arena.len().checked_add(s.len())?;
        let new_arena_u32 = u32::try_from(new_arena_len).ok()?;
        let next_id_u32 = u32::try_from(next_id).ok()?;

        if (next_id + 1).saturating_mul(2) > self.slots.len() {
            let old_cap = self.slots.len();
            let new_cap = old_cap.checked_mul(2)?;
            reservation
                .try_grow(new_cap.checked_mul(size_of::<u32>())?)
                .ok()?;
            let mut new_slots = vec![u32::MAX; new_cap];
            let new_mask = new_cap - 1;
            for existing in 0..next_id_u32 {
                let mut pos = (self.hash_bytes(self.bytes_of(existing)) as usize) & new_mask;
                while new_slots[pos] != u32::MAX {
                    pos = (pos + 1) & new_mask;
                }
                new_slots[pos] = existing;
            }
            self.slots = new_slots;
            reservation.shrink(old_cap * size_of::<u32>());
            idx = (hash as usize) & new_mask;
            while self.slots[idx] != u32::MAX {
                idx = (idx + 1) & new_mask;
            }
        }

        reservation
            .try_grow(s.len().checked_add(size_of::<u32>())?)
            .ok()?;
        self.arena.extend_from_slice(s);
        self.offsets.push(new_arena_u32);
        self.slots[idx] = next_id_u32;
        Some(next_id_u32)
    }

    pub(super) fn memory_bytes(&self) -> usize {
        self.arena
            .capacity()
            .saturating_add(self.offsets.capacity().saturating_mul(size_of::<u32>()))
            .saturating_add(self.slots.capacity().saturating_mul(size_of::<u32>()))
    }

    pub(super) fn build_labels_vector(
        &self,
        reservation: &mut MemoryReservation,
    ) -> Option<Vector> {
        let n = self.len();
        let views_bytes = n.checked_mul(size_of::<StringView>())?;
        let mut ool_bytes = 0usize;
        for id in 0..n as u32 {
            let s = self.bytes_of(id);
            if s.len() > StringView::INLINE_MAX {
                ool_bytes = ool_bytes.checked_add(s.len())?;
            }
        }
        u32::try_from(ool_bytes).ok()?;
        reservation
            .try_grow(views_bytes.checked_add(ool_bytes)?)
            .ok()?;

        let mut views = MutableBuffer::<StringView>::with_capacity(n);
        let mut payload = Vec::with_capacity(ool_bytes);
        for id in 0..n as u32 {
            let s = self.bytes_of(id);
            if s.len() <= StringView::INLINE_MAX {
                views.push(StringView::new_inline(s));
            } else {
                let offset = u32::try_from(payload.len()).ok()?;
                let view = StringView::try_new_out_of_line(s, 0, offset).ok()?;
                payload.extend_from_slice(s);
                views.push(view);
            }
        }
        let buffers = if payload.is_empty() {
            Arc::new(Vec::new())
        } else {
            Arc::new(vec![StringBuffer::from(payload)])
        };
        let labels = Vector::Flat(FlatVector::Utf8 {
            views: views.freeze(),
            buffers,
            nulls: None,
            is_ascii: false,
        });
        if reservation.pool().is_some() {
            let mut slabs = crate::memory_pool::SharedSlabs::default();
            labels.visit_allocations(&mut |id, size| {
                slabs.insert((id, size), size);
            });
            reservation.resize_state(self.memory_bytes(), slabs).ok()?;
        }
        Some(labels)
    }
}
