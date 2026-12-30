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
use crate::primitives::open_addr::EMPTY_SLOT;
use crate::primitives::open_addr::LoadFactor;
use crate::primitives::open_addr::MIN_TABLE_SLOTS;
use crate::primitives::open_addr::grow_slots;
use crate::primitives::open_addr::probe_slot;

/// Compact contiguous UTF-8 interning table with power-of-two linear probing.
/// Frozen instances are immutable and `Send + Sync`, allowing lock-free parallel
/// dictionary remapping across rollup drivers.
pub(crate) struct ArenaStringTable {
    arena: Vec<u8>,
    offsets: Vec<u32>,
    slots: Vec<u32>,
    hasher: goose_ir::hash::TableHashBuilder,
}

impl ArenaStringTable {
    pub(crate) fn empty() -> Self {
        Self {
            arena: Vec::new(),
            offsets: vec![0],
            slots: Vec::new(),
            hasher: goose_ir::hash::TableHashBuilder,
        }
    }

    pub(crate) fn new(reservation: &mut MemoryReservation) -> Option<Self> {
        let mut table = Self::empty();
        table.grow(reservation)?;
        Some(table)
    }

    fn grow(&mut self, reservation: &mut MemoryReservation) -> Option<()> {
        grow_slots(
            &mut self.slots,
            MIN_TABLE_SLOTS,
            EMPTY_SLOT,
            |id| id == EMPTY_SLOT,
            |id| self.hasher.hash_one(label(&self.arena, &self.offsets, id)),
            Some(reservation),
        )
        .ok()
    }

    pub(crate) fn len(&self) -> usize {
        self.offsets.len().saturating_sub(1)
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[inline(always)]
    fn probe(&self, s: &[u8], hash: u64) -> usize {
        probe_slot(&self.slots, hash, |id| {
            id == EMPTY_SLOT || label(&self.arena, &self.offsets, id) == s
        })
    }

    #[inline]
    pub(crate) fn get(&self, s: &[u8]) -> Option<u32> {
        if self.slots.is_empty() {
            return None;
        }
        let id = self.slots[self.probe(s, self.hasher.hash_one(s))];
        (id != EMPTY_SLOT).then_some(id)
    }

    pub(crate) fn intern(
        &mut self,
        s: &[u8],
        max_labels: usize,
        reservation: &mut MemoryReservation,
    ) -> Option<u32> {
        let hash = self.hasher.hash_one(s);
        let mut idx = self.probe(s, hash);
        if self.slots[idx] != EMPTY_SLOT {
            return Some(self.slots[idx]);
        }
        let next_id = self.len();
        if next_id >= max_labels || next_id >= EMPTY_SLOT as usize {
            return None;
        }
        let new_arena_len = self.arena.len().checked_add(s.len())?;
        let new_arena_u32 = u32::try_from(new_arena_len).ok()?;
        let next_id_u32 = u32::try_from(next_id).ok()?;

        if next_id >= LoadFactor::Half.limit(self.slots.len()) {
            self.grow(reservation)?;
            idx = probe_slot(&self.slots, hash, |id| id == EMPTY_SLOT);
        }

        reservation
            .try_grow(s.len().checked_add(size_of::<u32>())?)
            .ok()?;
        self.arena.extend_from_slice(s);
        self.offsets.push(new_arena_u32);
        self.slots[idx] = next_id_u32;
        Some(next_id_u32)
    }

    pub(crate) fn memory_bytes(&self) -> usize {
        self.arena
            .capacity()
            .saturating_add(self.offsets.capacity().saturating_mul(size_of::<u32>()))
            .saturating_add(self.slots.capacity().saturating_mul(size_of::<u32>()))
    }

    pub(crate) fn build_labels_vector(
        &self,
        reservation: &mut MemoryReservation,
    ) -> Option<Vector> {
        let n = self.len();
        let views_bytes = n.checked_mul(size_of::<StringView>())?;
        let mut ool_bytes = 0usize;
        for id in 0..n as u32 {
            let s = label(&self.arena, &self.offsets, id);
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
            let s = label(&self.arena, &self.offsets, id);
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

#[inline]
fn label<'a>(arena: &'a [u8], offsets: &[u32], id: u32) -> &'a [u8] {
    let i = id as usize;
    &arena[offsets[i] as usize..offsets[i + 1] as usize]
}
