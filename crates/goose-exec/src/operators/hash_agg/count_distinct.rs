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

//! Shared flat open-addressing `(group_id, distinct_key)` deduplication tables for
//! `COUNT(DISTINCT)` and `SUM(DISTINCT)`.
//!
//! All groups within an aggregation table share a single flat open-addressing table keyed by
//! `(group_id: u32, distinct_key)`, eliminating per-group heap `HashSet`/`Vec` allocations while
//! keeping exact `O(1)` memory accounting for `MemoryPool` enforcement and external spill.

use std::sync::OnceLock;

use goose_ir::variant::VariantRef;

use super::slot::AggSpec;
use super::slot::finish_signed_sum;
use super::*;
use crate::error::ExecError;
use crate::operators::hash_agg::numeric::WideDecimal;

const EMPTY_GID: u32 = u32::MAX;
const INIT_CAP: usize = 16;
const BYTES_PAGE_SIZE: usize = 64 * 1024;
const LAZY_INDEX_THRESHOLD: usize = 2048;

/// Lazy CSR index from `group_id` to occupied slot positions in a flat table, built only if
/// a caller invokes per-group `merge(dst, other, src)` directly on a large table.
#[derive(Default)]
struct GroupSlotIndex {
    offsets: Vec<u32>,
    slots: Vec<u32>,
}

impl GroupSlotIndex {
    fn build(num_groups: usize, slots_len: usize, mut gid_at: impl FnMut(usize) -> u32) -> Self {
        let mut counts = vec![0u32; num_groups + 1];
        for i in 0..slots_len {
            let g = gid_at(i);
            if g != EMPTY_GID && (g as usize) < num_groups {
                counts[g as usize + 1] += 1;
            }
        }
        let mut total = 0u32;
        for c in &mut counts {
            total += *c;
            *c = total;
        }
        let mut cursor = counts.clone();
        let mut out = vec![0u32; total as usize];
        for i in 0..slots_len {
            let g = gid_at(i);
            if g != EMPTY_GID && (g as usize) < num_groups {
                let pos = cursor[g as usize] as usize;
                out[pos] = i as u32;
                cursor[g as usize] += 1;
            }
        }
        Self {
            offsets: counts,
            slots: out,
        }
    }

    #[inline]
    fn group_slots(&self, gid: usize) -> &[u32] {
        if gid + 1 >= self.offsets.len() {
            return &[];
        }
        let start = self.offsets[gid] as usize;
        let end = self.offsets[gid + 1] as usize;
        &self.slots[start..end]
    }
}

#[inline(always)]
fn pair_hash_u32(gid: u32, key: u32) -> u64 {
    goose_ir::hash::hash_u64((u64::from(gid) << 32) | u64::from(key))
}

#[inline(always)]
fn pair_hash_u64(gid: u32, key: u64) -> u64 {
    goose_ir::hash::hash_u64(key ^ u64::from(gid).wrapping_mul(0x9e37_79b9_7f4a_7c15))
}

#[inline(always)]
fn pair_hash_u128(gid: u32, key: i128) -> u64 {
    let lo = key as u64;
    let hi = (key >> 64) as u64;
    goose_ir::hash::hash_u64(
        lo ^ hi.wrapping_mul(0x9e37_79b9_7f4a_7c15)
            ^ u64::from(gid).wrapping_mul(0xbf58_476d_1ce4_e5b9),
    )
}

#[inline(always)]
fn pair_hash_bytes(gid: u32, val_hash: u32) -> u64 {
    goose_ir::hash::hash_u64((u64::from(gid) << 32) | u64::from(val_hash))
}

// ============================================================================
// Flat Open-Addressing Dedup Sets: (group_id: u32, key)
// ============================================================================

#[derive(Clone, Copy)]
#[repr(C)]
struct SlotU32 {
    gid: u32,
    key: u32,
}

impl SlotU32 {
    const EMPTY: Self = Self {
        gid: EMPTY_GID,
        key: 0,
    };
}

/// Shared flat open-addressing `(group_id: u32, key: u32)` deduplication table (8 B/slot).
#[derive(Default)]
pub struct FlatSetU32 {
    slots: Vec<SlotU32>,
    len: usize,
    group_index: OnceLock<GroupSlotIndex>,
}

impl FlatSetU32 {
    #[cfg(feature = "test-utils")]
    #[inline]
    pub fn len(&self) -> usize {
        self.len
    }

    #[cfg(feature = "test-utils")]
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[inline]
    pub fn bytes(&self) -> usize {
        self.slots.capacity().saturating_mul(size_of::<SlotU32>())
    }

    fn grow(&mut self, min_cap: usize) {
        let new_cap = min_cap
            .max(self.slots.len() * 2)
            .max(INIT_CAP)
            .next_power_of_two();
        let mask = new_cap - 1;
        let mut next = vec![SlotU32::EMPTY; new_cap];
        for slot in &self.slots {
            if slot.gid == EMPTY_GID {
                continue;
            }
            let mut idx = pair_hash_u32(slot.gid, slot.key) as usize & mask;
            while next[idx].gid != EMPTY_GID {
                idx = (idx + 1) & mask;
            }
            next[idx] = *slot;
        }
        self.slots = next;
    }

    #[inline(always)]
    pub fn insert(&mut self, gid: u32, key: u32) -> bool {
        debug_assert_ne!(gid, EMPTY_GID);
        let _ = self.group_index.take();
        if self.slots.is_empty() {
            self.grow(INIT_CAP);
        } else if (self.len + 1) * 10 > self.slots.len() * 7 {
            self.grow(self.slots.len() * 2);
        }
        let mask = self.slots.len() - 1;
        let mut idx = pair_hash_u32(gid, key) as usize & mask;
        loop {
            let slot = self.slots[idx];
            if slot.gid == EMPTY_GID {
                self.slots[idx] = SlotU32 { gid, key };
                self.len += 1;
                return true;
            }
            if slot.gid == gid && slot.key == key {
                return false;
            }
            idx = (idx + 1) & mask;
        }
    }

    #[inline]
    fn visit_all(&self, mut f: impl FnMut(u32, u32)) {
        for slot in &self.slots {
            if slot.gid != EMPTY_GID {
                f(slot.gid, slot.key);
            }
        }
    }

    fn visit_group(&self, num_groups: usize, gid: u32, mut f: impl FnMut(u32)) {
        if self.len == 0 {
            return;
        }
        if self.slots.len() <= LAZY_INDEX_THRESHOLD {
            for slot in &self.slots {
                if slot.gid == gid {
                    f(slot.key);
                }
            }
            return;
        }
        let idx = self.group_index.get_or_init(|| {
            GroupSlotIndex::build(num_groups, self.slots.len(), |i| self.slots[i].gid)
        });
        for &pos in idx.group_slots(gid as usize) {
            f(self.slots[pos as usize].key);
        }
    }
}

#[derive(Clone, Copy)]
#[repr(C)]
struct SlotU64 {
    gid: u32,
    lo: u32,
    hi: u32,
}

impl SlotU64 {
    const EMPTY: Self = Self {
        gid: EMPTY_GID,
        lo: 0,
        hi: 0,
    };

    #[inline(always)]
    fn new(gid: u32, key: u64) -> Self {
        Self {
            gid,
            lo: key as u32,
            hi: (key >> 32) as u32,
        }
    }

    #[inline(always)]
    fn key(self) -> u64 {
        u64::from(self.lo) | (u64::from(self.hi) << 32)
    }
}

/// Shared flat open-addressing `(group_id: u32, key: u64)` deduplication table (12 B/slot).
#[derive(Default)]
pub struct FlatSetU64 {
    slots: Vec<SlotU64>,
    len: usize,
    group_index: OnceLock<GroupSlotIndex>,
}

impl FlatSetU64 {
    #[cfg(feature = "test-utils")]
    #[inline]
    pub fn len(&self) -> usize {
        self.len
    }

    #[cfg(feature = "test-utils")]
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[inline]
    pub fn bytes(&self) -> usize {
        self.slots.capacity().saturating_mul(size_of::<SlotU64>())
    }

    fn grow(&mut self, min_cap: usize) {
        let new_cap = min_cap
            .max(self.slots.len() * 2)
            .max(INIT_CAP)
            .next_power_of_two();
        let mask = new_cap - 1;
        let mut next = vec![SlotU64::EMPTY; new_cap];
        for slot in &self.slots {
            if slot.gid == EMPTY_GID {
                continue;
            }
            let mut idx = pair_hash_u64(slot.gid, slot.key()) as usize & mask;
            while next[idx].gid != EMPTY_GID {
                idx = (idx + 1) & mask;
            }
            next[idx] = *slot;
        }
        self.slots = next;
    }

    #[inline(always)]
    pub fn insert(&mut self, gid: u32, key: u64) -> bool {
        debug_assert_ne!(gid, EMPTY_GID);
        let _ = self.group_index.take();
        if self.slots.is_empty() {
            self.grow(INIT_CAP);
        } else if (self.len + 1) * 10 > self.slots.len() * 7 {
            self.grow(self.slots.len() * 2);
        }
        let mask = self.slots.len() - 1;
        let mut idx = pair_hash_u64(gid, key) as usize & mask;
        loop {
            let slot = self.slots[idx];
            if slot.gid == EMPTY_GID {
                self.slots[idx] = SlotU64::new(gid, key);
                self.len += 1;
                return true;
            }
            if slot.gid == gid && slot.key() == key {
                return false;
            }
            idx = (idx + 1) & mask;
        }
    }

    #[inline]
    fn visit_all(&self, mut f: impl FnMut(u32, u64)) {
        for slot in &self.slots {
            if slot.gid != EMPTY_GID {
                f(slot.gid, slot.key());
            }
        }
    }

    fn visit_group(&self, num_groups: usize, gid: u32, mut f: impl FnMut(u64)) {
        if self.len == 0 {
            return;
        }
        if self.slots.len() <= LAZY_INDEX_THRESHOLD {
            for slot in &self.slots {
                if slot.gid == gid {
                    f(slot.key());
                }
            }
            return;
        }
        let idx = self.group_index.get_or_init(|| {
            GroupSlotIndex::build(num_groups, self.slots.len(), |i| self.slots[i].gid)
        });
        for &pos in idx.group_slots(gid as usize) {
            f(self.slots[pos as usize].key());
        }
    }
}

#[derive(Clone, Copy)]
#[repr(C)]
struct SlotU128 {
    gid: u32,
    w: [u32; 4],
}

impl SlotU128 {
    const EMPTY: Self = Self {
        gid: EMPTY_GID,
        w: [0; 4],
    };

    #[inline(always)]
    fn new(gid: u32, key: i128) -> Self {
        let u = key as u128;
        Self {
            gid,
            w: [
                u as u32,
                (u >> 32) as u32,
                (u >> 64) as u32,
                (u >> 96) as u32,
            ],
        }
    }

    #[inline(always)]
    fn key(self) -> i128 {
        let u = u128::from(self.w[0])
            | (u128::from(self.w[1]) << 32)
            | (u128::from(self.w[2]) << 64)
            | (u128::from(self.w[3]) << 96);
        u as i128
    }
}

/// Shared flat open-addressing `(group_id: u32, key: i128)` deduplication table (20 B/slot).
#[derive(Default)]
pub struct FlatSetU128 {
    slots: Vec<SlotU128>,
    len: usize,
    group_index: OnceLock<GroupSlotIndex>,
}

impl FlatSetU128 {
    #[cfg(feature = "test-utils")]
    #[inline]
    pub fn len(&self) -> usize {
        self.len
    }

    #[cfg(feature = "test-utils")]
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[inline]
    pub fn bytes(&self) -> usize {
        self.slots.capacity().saturating_mul(size_of::<SlotU128>())
    }

    fn grow(&mut self, min_cap: usize) {
        let new_cap = min_cap
            .max(self.slots.len() * 2)
            .max(INIT_CAP)
            .next_power_of_two();
        let mask = new_cap - 1;
        let mut next = vec![SlotU128::EMPTY; new_cap];
        for slot in &self.slots {
            if slot.gid == EMPTY_GID {
                continue;
            }
            let mut idx = pair_hash_u128(slot.gid, slot.key()) as usize & mask;
            while next[idx].gid != EMPTY_GID {
                idx = (idx + 1) & mask;
            }
            next[idx] = *slot;
        }
        self.slots = next;
    }

    #[inline(always)]
    pub fn insert(&mut self, gid: u32, key: i128) -> bool {
        debug_assert_ne!(gid, EMPTY_GID);
        let _ = self.group_index.take();
        if self.slots.is_empty() {
            self.grow(INIT_CAP);
        } else if (self.len + 1) * 10 > self.slots.len() * 7 {
            self.grow(self.slots.len() * 2);
        }
        let mask = self.slots.len() - 1;
        let mut idx = pair_hash_u128(gid, key) as usize & mask;
        loop {
            let slot = self.slots[idx];
            if slot.gid == EMPTY_GID {
                self.slots[idx] = SlotU128::new(gid, key);
                self.len += 1;
                return true;
            }
            if slot.gid == gid && slot.key() == key {
                return false;
            }
            idx = (idx + 1) & mask;
        }
    }

    #[inline]
    fn visit_all(&self, mut f: impl FnMut(u32, i128)) {
        for slot in &self.slots {
            if slot.gid != EMPTY_GID {
                f(slot.gid, slot.key());
            }
        }
    }

    fn visit_group(&self, num_groups: usize, gid: u32, mut f: impl FnMut(i128)) {
        if self.len == 0 {
            return;
        }
        if self.slots.len() <= LAZY_INDEX_THRESHOLD {
            for slot in &self.slots {
                if slot.gid == gid {
                    f(slot.key());
                }
            }
            return;
        }
        let idx = self.group_index.get_or_init(|| {
            GroupSlotIndex::build(num_groups, self.slots.len(), |i| self.slots[i].gid)
        });
        for &pos in idx.group_slots(gid as usize) {
            f(self.slots[pos as usize].key());
        }
    }
}

const INLINE_BYTES_MAX: usize = 7;
const LOC_INLINE_BIT: u64 = 1u64 << 63;
const LOC_LARGE_BIT: u64 = 1u64 << 62;
const MAX_INLINE_PAGES: usize = 1 << 15;
const LOC_TAG_MASK: u64 = (1u64 << 31) - 1;

#[inline(always)]
fn pack_inline_bytes(bytes: &[u8]) -> u64 {
    debug_assert!(bytes.len() <= INLINE_BYTES_MAX);
    let mut raw = [0u8; 8];
    raw[..bytes.len()].copy_from_slice(bytes);
    raw[7] = 0x80 | (bytes.len() as u8);
    u64::from_le_bytes(raw)
}

#[inline(always)]
fn paged_tag31(bytes: &[u8]) -> u64 {
    debug_assert!(bytes.len() > INLINE_BYTES_MAX);
    let len_lo = (bytes.len() as u64) & 0x7FFF;
    let p0 = u64::from(bytes[0]);
    let p1 = u64::from(bytes[1]);
    (len_lo << 16) | (p1 << 8) | p0
}

#[derive(Clone, Copy)]
#[repr(C)]
struct SlotBytes {
    gid: u32,
    val_hash: u32,
    loc: u64,
}

const _: () = assert!(size_of::<SlotBytes>() == 16);

impl SlotBytes {
    const EMPTY: Self = Self {
        gid: EMPTY_GID,
        val_hash: 0,
        loc: 0,
    };
}

/// Shared flat open-addressing `(group_id: u32, bytes)` deduplication table (16 B/slot) backed
/// by 64 KiB companion arena pages. Strings `<= 7` bytes live inline inside the 16-byte slot;
/// longer payloads carry a 31-bit length+prefix tag alongside the 32-bit hash for fast rejection.
#[derive(Default)]
pub struct FlatSetBytes {
    slots: Vec<SlotBytes>,
    len: usize,
    pages: Vec<Vec<u8>>,
    tail: Vec<u8>,
    sealed_bytes: usize,
    large: Vec<Box<[u8]>>,
    large_bytes: usize,
    is_variant: bool,
    group_index: OnceLock<GroupSlotIndex>,
}

impl FlatSetBytes {
    pub fn new(is_variant: bool) -> Self {
        Self {
            is_variant,
            ..Self::default()
        }
    }

    #[cfg(feature = "test-utils")]
    #[inline]
    pub fn len(&self) -> usize {
        self.len
    }

    #[cfg(feature = "test-utils")]
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[cfg(feature = "test-utils")]
    #[inline]
    pub fn sealed_page_count(&self) -> usize {
        self.pages.len()
    }

    #[inline]
    pub fn bytes(&self) -> usize {
        self.slots
            .capacity()
            .saturating_mul(size_of::<SlotBytes>())
            .saturating_add(self.pages.capacity().saturating_mul(size_of::<Vec<u8>>()))
            .saturating_add(self.sealed_bytes)
            .saturating_add(self.tail.capacity())
            .saturating_add(self.large.capacity().saturating_mul(size_of::<Box<[u8]>>()))
            .saturating_add(self.large_bytes)
    }

    #[inline]
    fn slot_bytes<'a>(&'a self, loc: u64, inline_buf: &'a mut [u8; 8]) -> &'a [u8] {
        if (loc & LOC_INLINE_BIT) != 0 {
            *inline_buf = loc.to_le_bytes();
            let len = (inline_buf[7] & 0x7F) as usize;
            return &inline_buf[..len];
        }
        if (loc & LOC_LARGE_BIT) != 0 {
            let idx = (loc & ((1u64 << 62) - 1)) as usize;
            return &self.large[idx];
        }
        let page_idx = ((loc >> 47) & 0x7FFF) as usize;
        let off = ((loc >> 31) & 0xFFFF) as usize;
        let page: &[u8] = if page_idx == self.pages.len() {
            &self.tail
        } else {
            &self.pages[page_idx]
        };
        let len = u32::from_le_bytes(page[off..off + 4].try_into().unwrap()) as usize;
        &page[off + 4..off + 4 + len]
    }

    #[inline]
    fn store_bytes(&mut self, bytes: &[u8]) -> u64 {
        if bytes.len() <= INLINE_BYTES_MAX {
            return pack_inline_bytes(bytes);
        }
        let record_bytes = bytes.len() + 4;
        if record_bytes > BYTES_PAGE_SIZE || self.pages.len() >= MAX_INLINE_PAGES - 1 {
            let idx = self.large.len() as u64;
            self.large_bytes = self.large_bytes.saturating_add(bytes.len());
            self.large.push(bytes.into());
            return LOC_LARGE_BIT | idx;
        }
        if !self.tail.is_empty() && self.tail.len().saturating_add(record_bytes) > BYTES_PAGE_SIZE {
            self.sealed_bytes = self.sealed_bytes.saturating_add(self.tail.capacity());
            self.pages.push(std::mem::take(&mut self.tail));
            if self.pages.len() >= MAX_INLINE_PAGES - 1 {
                let idx = self.large.len() as u64;
                self.large_bytes = self.large_bytes.saturating_add(bytes.len());
                self.large.push(bytes.into());
                return LOC_LARGE_BIT | idx;
            }
        }
        if self.tail.is_empty() {
            let cap = if self.pages.is_empty() {
                record_bytes.clamp(4096, BYTES_PAGE_SIZE)
            } else {
                BYTES_PAGE_SIZE
            };
            self.tail.reserve_exact(cap);
        } else if self.tail.len() + record_bytes > self.tail.capacity()
            && self.tail.capacity() >= BYTES_PAGE_SIZE / 2
        {
            self.tail.reserve_exact(BYTES_PAGE_SIZE - self.tail.len());
        }
        let page_idx = self.pages.len() as u64;
        let off = self.tail.len() as u64;
        let len_u32 = bytes.len() as u32;
        self.tail.extend_from_slice(&len_u32.to_le_bytes());
        self.tail.extend_from_slice(bytes);
        (page_idx << 47) | (off << 31) | paged_tag31(bytes)
    }

    fn grow(&mut self, min_cap: usize) {
        let new_cap = min_cap
            .max(self.slots.len() * 2)
            .max(INIT_CAP)
            .next_power_of_two();
        let mask = new_cap - 1;
        let mut next = vec![SlotBytes::EMPTY; new_cap];
        for slot in &self.slots {
            if slot.gid == EMPTY_GID {
                continue;
            }
            let mut idx = pair_hash_bytes(slot.gid, slot.val_hash) as usize & mask;
            while next[idx].gid != EMPTY_GID {
                idx = (idx + 1) & mask;
            }
            next[idx] = *slot;
        }
        self.slots = next;
    }

    #[inline(always)]
    fn insert_non_variant_unchecked_index(&mut self, gid: u32, bytes: &[u8]) -> bool {
        debug_assert!(!self.is_variant);
        let val_hash = goose_ir::hash::hash_bytes(bytes) as u32;
        if self.slots.is_empty() {
            self.grow(INIT_CAP);
        } else if (self.len + 1) * 4 > self.slots.len() * 3 {
            self.grow(self.slots.len() * 2);
        }
        let mask = self.slots.len() - 1;
        let mut idx = pair_hash_bytes(gid, val_hash) as usize & mask;
        let is_inline = bytes.len() <= INLINE_BYTES_MAX;
        let packed_inline = if is_inline {
            pack_inline_bytes(bytes)
        } else {
            0
        };
        let tag31 = if !is_inline { paged_tag31(bytes) } else { 0 };
        let mut inline_buf = [0u8; 8];
        loop {
            let slot = self.slots[idx];
            if slot.gid == EMPTY_GID {
                let loc = self.store_bytes(bytes);
                self.slots[idx] = SlotBytes { gid, val_hash, loc };
                self.len += 1;
                return true;
            }
            if slot.gid == gid && slot.val_hash == val_hash {
                if is_inline {
                    if slot.loc == packed_inline {
                        return false;
                    }
                } else if (slot.loc & LOC_INLINE_BIT) == 0
                    && ((slot.loc & LOC_LARGE_BIT) != 0 || (slot.loc & LOC_TAG_MASK) == tag31)
                    && self.slot_bytes(slot.loc, &mut inline_buf) == bytes
                {
                    return false;
                }
            }
            idx = (idx + 1) & mask;
        }
    }

    #[inline]
    pub fn insert_bytes(&mut self, gid: u32, bytes: &[u8]) -> bool {
        let val_hash = if self.is_variant {
            let v = VariantRef::from_bytes(bytes).expect("valid Variant bytes");
            goose_ir::hash::hash_value(v) as u32
        } else {
            goose_ir::hash::hash_bytes(bytes) as u32
        };
        self.insert_with_hash(gid, bytes, val_hash)
    }

    #[inline]
    pub fn insert_with_hash(&mut self, gid: u32, bytes: &[u8], val_hash: u32) -> bool {
        debug_assert_ne!(gid, EMPTY_GID);
        if self.group_index.get().is_some() {
            let _ = self.group_index.take();
        }
        if self.slots.is_empty() {
            self.grow(INIT_CAP);
        } else if (self.len + 1) * 4 > self.slots.len() * 3 {
            self.grow(self.slots.len() * 2);
        }
        let mask = self.slots.len() - 1;
        let mut idx = pair_hash_bytes(gid, val_hash) as usize & mask;
        let is_inline = bytes.len() <= INLINE_BYTES_MAX;
        let packed_inline = if is_inline {
            pack_inline_bytes(bytes)
        } else {
            0
        };
        let tag31 = if !is_inline && !self.is_variant {
            paged_tag31(bytes)
        } else {
            0
        };
        let mut inline_buf = [0u8; 8];
        loop {
            let slot = self.slots[idx];
            if slot.gid == EMPTY_GID {
                let loc = self.store_bytes(bytes);
                self.slots[idx] = SlotBytes { gid, val_hash, loc };
                self.len += 1;
                return true;
            }
            if slot.gid == gid && slot.val_hash == val_hash {
                if self.is_variant {
                    let stored = VariantRef::from_bytes(self.slot_bytes(slot.loc, &mut inline_buf))
                        .expect("stored Variant bytes");
                    let incoming = VariantRef::from_bytes(bytes).expect("valid Variant bytes");
                    if stored == incoming {
                        return false;
                    }
                } else if is_inline {
                    if slot.loc == packed_inline {
                        return false;
                    }
                } else if (slot.loc & LOC_INLINE_BIT) == 0
                    && ((slot.loc & LOC_LARGE_BIT) != 0 || (slot.loc & LOC_TAG_MASK) == tag31)
                    && self.slot_bytes(slot.loc, &mut inline_buf) == bytes
                {
                    return false;
                }
            }
            idx = (idx + 1) & mask;
        }
    }

    fn visit_all(&self, mut f: impl FnMut(u32, &[u8], u32)) {
        let mut inline_buf = [0u8; 8];
        for slot in &self.slots {
            if slot.gid != EMPTY_GID {
                f(
                    slot.gid,
                    self.slot_bytes(slot.loc, &mut inline_buf),
                    slot.val_hash,
                );
            }
        }
    }

    fn visit_group(&self, num_groups: usize, gid: u32, mut f: impl FnMut(&[u8], u32)) {
        if self.len == 0 {
            return;
        }
        let mut inline_buf = [0u8; 8];
        if self.slots.len() <= LAZY_INDEX_THRESHOLD {
            for slot in &self.slots {
                if slot.gid == gid {
                    f(self.slot_bytes(slot.loc, &mut inline_buf), slot.val_hash);
                }
            }
            return;
        }
        let idx = self.group_index.get_or_init(|| {
            GroupSlotIndex::build(num_groups, self.slots.len(), |i| self.slots[i].gid)
        });
        for &pos in idx.group_slots(gid as usize) {
            let slot = &self.slots[pos as usize];
            f(self.slot_bytes(slot.loc, &mut inline_buf), slot.val_hash);
        }
    }
}

// ============================================================================
// COUNT(DISTINCT) Accumulator Column
// ============================================================================

pub enum DistinctCounts {
    Null,
    Bool(Vec<u8>),
    U32 { counts: Vec<u64>, set: FlatSetU32 },
    U64 { counts: Vec<u64>, set: FlatSetU64 },
    U128 { counts: Vec<u64>, set: FlatSetU128 },
    Bytes { counts: Vec<u64>, set: FlatSetBytes },
}

impl DistinctCounts {
    pub fn new(dt: &DataType) -> Self {
        match dt {
            DataType::Null => Self::Null,
            DataType::Boolean => Self::Bool(Vec::new()),
            DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::Date32
            | DataType::Float32 => Self::U32 {
                counts: Vec::new(),
                set: FlatSetU32::default(),
            },
            DataType::Int64 | DataType::UInt64 | DataType::TimestampMicros | DataType::Float64 => {
                Self::U64 {
                    counts: Vec::new(),
                    set: FlatSetU64::default(),
                }
            }
            DataType::Decimal(..) => Self::U128 {
                counts: Vec::new(),
                set: FlatSetU128::default(),
            },
            DataType::Utf8 | DataType::Binary => Self::Bytes {
                counts: Vec::new(),
                set: FlatSetBytes::new(false),
            },
            DataType::Variant => Self::Bytes {
                counts: Vec::new(),
                set: FlatSetBytes::new(true),
            },
            _ => unreachable!("unsupported DataType: {dt:?}"),
        }
    }

    pub fn push(&mut self) {
        match self {
            Self::Null => {}
            Self::Bool(v) => v.push(0),
            Self::U32 { counts, .. }
            | Self::U64 { counts, .. }
            | Self::U128 { counts, .. }
            | Self::Bytes { counts, .. } => counts.push(0),
        }
    }

    pub(super) fn reserve(&mut self, extra: usize) {
        match self {
            Self::Null => {}
            Self::Bool(v) => v.reserve(extra),
            Self::U32 { counts, .. }
            | Self::U64 { counts, .. }
            | Self::U128 { counts, .. }
            | Self::Bytes { counts, .. } => counts.reserve(extra),
        }
    }

    pub fn merge(&mut self, dst: usize, other: &Self, src: usize) {
        let d = dst as u32;
        let s = src as u32;
        match (self, other) {
            (Self::Null, Self::Null) => {}
            (Self::Bool(a), Self::Bool(b)) => a[dst] |= b[src],
            (
                Self::U32 { counts, set },
                Self::U32 {
                    counts: oc,
                    set: os,
                },
            ) => {
                os.visit_group(oc.len(), s, |k| {
                    if set.insert(d, k) {
                        counts[dst] += 1;
                    }
                });
            }
            (
                Self::U64 { counts, set },
                Self::U64 {
                    counts: oc,
                    set: os,
                },
            ) => {
                os.visit_group(oc.len(), s, |k| {
                    if set.insert(d, k) {
                        counts[dst] += 1;
                    }
                });
            }
            (
                Self::U128 { counts, set },
                Self::U128 {
                    counts: oc,
                    set: os,
                },
            ) => {
                os.visit_group(oc.len(), s, |k| {
                    if set.insert(d, k) {
                        counts[dst] += 1;
                    }
                });
            }
            (
                Self::Bytes { counts, set },
                Self::Bytes {
                    counts: oc,
                    set: os,
                },
            ) => {
                os.visit_group(oc.len(), s, |bytes, vh| {
                    if set.insert_with_hash(d, bytes, vh) {
                        counts[dst] += 1;
                    }
                });
            }
            _ => unreachable!(),
        }
    }

    /// Merges all groups from `other` into `self` in a single `O(other.len())` sequential scan.
    pub(super) fn merge_bulk(&mut self, other: &Self, gid_map: &[u32]) {
        match (self, other) {
            (Self::Null, Self::Null) => {}
            (Self::Bool(a), Self::Bool(b)) => {
                for (o_gid, &t_gid) in gid_map.iter().enumerate() {
                    a[t_gid as usize] |= b[o_gid];
                }
            }
            (Self::U32 { counts, set }, Self::U32 { set: os, .. }) => {
                os.visit_all(|o_gid, k| {
                    let t_gid = gid_map[o_gid as usize];
                    if set.insert(t_gid, k) {
                        counts[t_gid as usize] += 1;
                    }
                });
            }
            (Self::U64 { counts, set }, Self::U64 { set: os, .. }) => {
                os.visit_all(|o_gid, k| {
                    let t_gid = gid_map[o_gid as usize];
                    if set.insert(t_gid, k) {
                        counts[t_gid as usize] += 1;
                    }
                });
            }
            (Self::U128 { counts, set }, Self::U128 { set: os, .. }) => {
                os.visit_all(|o_gid, k| {
                    let t_gid = gid_map[o_gid as usize];
                    if set.insert(t_gid, k) {
                        counts[t_gid as usize] += 1;
                    }
                });
            }
            (Self::Bytes { counts, set }, Self::Bytes { set: os, .. }) => {
                os.visit_all(|o_gid, bytes, vh| {
                    let t_gid = gid_map[o_gid as usize];
                    if set.insert_with_hash(t_gid, bytes, vh) {
                        counts[t_gid as usize] += 1;
                    }
                });
            }
            _ => unreachable!(),
        }
    }

    /// Distributes all distinct entries across target partition columns in one linear scan.
    pub(super) fn split_bulk(&self, targets: &mut [&mut Self], part_map: &[(u32, u32)]) {
        match self {
            Self::Null => {}
            Self::Bool(src) => {
                for (o_gid, &(part, t_gid)) in part_map.iter().enumerate() {
                    let Self::Bool(dst) = &mut *targets[part as usize] else {
                        unreachable!()
                    };
                    dst[t_gid as usize] |= src[o_gid];
                }
            }
            Self::U32 { set, .. } => {
                set.visit_all(|o_gid, k| {
                    let (part, t_gid) = part_map[o_gid as usize];
                    let Self::U32 { counts, set: dst } = &mut *targets[part as usize] else {
                        unreachable!()
                    };
                    if dst.insert(t_gid, k) {
                        counts[t_gid as usize] += 1;
                    }
                });
            }
            Self::U64 { set, .. } => {
                set.visit_all(|o_gid, k| {
                    let (part, t_gid) = part_map[o_gid as usize];
                    let Self::U64 { counts, set: dst } = &mut *targets[part as usize] else {
                        unreachable!()
                    };
                    if dst.insert(t_gid, k) {
                        counts[t_gid as usize] += 1;
                    }
                });
            }
            Self::U128 { set, .. } => {
                set.visit_all(|o_gid, k| {
                    let (part, t_gid) = part_map[o_gid as usize];
                    let Self::U128 { counts, set: dst } = &mut *targets[part as usize] else {
                        unreachable!()
                    };
                    if dst.insert(t_gid, k) {
                        counts[t_gid as usize] += 1;
                    }
                });
            }
            Self::Bytes { set, .. } => {
                set.visit_all(|o_gid, bytes, vh| {
                    let (part, t_gid) = part_map[o_gid as usize];
                    let Self::Bytes { counts, set: dst } = &mut *targets[part as usize] else {
                        unreachable!()
                    };
                    if dst.insert_with_hash(t_gid, bytes, vh) {
                        counts[t_gid as usize] += 1;
                    }
                });
            }
        }
    }

    pub fn add(&mut self, g: usize, v: &ScalarValue) {
        let gid = g as u32;
        match (self, v) {
            (_, ScalarValue::Null(_)) | (Self::Null, _) => {}
            (Self::Bool(a), ScalarValue::Boolean(b)) => a[g] |= 1 << u8::from(*b),
            (Self::U32 { counts, set }, v) => {
                let key = match v {
                    ScalarValue::Int8(x) => i32::from(*x) as u32,
                    ScalarValue::Int16(x) => i32::from(*x) as u32,
                    ScalarValue::Int32(x) | ScalarValue::Date32(x) => *x as u32,
                    ScalarValue::UInt8(x) => u32::from(*x),
                    ScalarValue::UInt16(x) => u32::from(*x),
                    ScalarValue::UInt32(x) => *x,
                    ScalarValue::Float32(x) => canonical_f32_bits(*x),
                    _ => unreachable!("unexpected scalar for 32-bit COUNT(DISTINCT)"),
                };
                if set.insert(gid, key) {
                    counts[g] += 1;
                }
            }
            (Self::U64 { counts, set }, v) => {
                let key = match v {
                    ScalarValue::Int64(x) | ScalarValue::TimestampMicros(x) => *x as u64,
                    ScalarValue::UInt64(x) => *x,
                    ScalarValue::Float64(x) => canonical_f64_bits(*x),
                    _ => unreachable!("unexpected scalar for 64-bit COUNT(DISTINCT)"),
                };
                if set.insert(gid, key) {
                    counts[g] += 1;
                }
            }
            (Self::U128 { counts, set }, ScalarValue::Decimal128(x, ..)) => {
                if set.insert(gid, *x) {
                    counts[g] += 1;
                }
            }
            (Self::Bytes { counts, set }, v) => {
                let bytes = match v {
                    ScalarValue::Utf8(s) => s.as_bytes(),
                    ScalarValue::Binary(b) => b.as_slice(),
                    ScalarValue::Variant(vv) => vv.as_bytes(),
                    _ => unreachable!("unexpected scalar for bytes COUNT(DISTINCT)"),
                };
                if set.insert_bytes(gid, bytes) {
                    counts[g] += 1;
                }
            }
            _ => unreachable!(),
        }
    }

    pub fn update(&mut self, v: &FlatVector, rows: impl Iterator<Item = (usize, usize)>) {
        let valid = v.nulls();
        let rows = rows.filter(|(_, r)| valid.is_none_or(|b| b.is_set(*r)));
        match (self, v) {
            (Self::Null, _) => {}
            (Self::Bool(s), FlatVector::Boolean { values, .. }) => {
                for (g, r) in rows {
                    s[g] |= 1 << u8::from(values.is_set(r));
                }
            }
            (Self::U32 { counts, set }, v) => match v {
                FlatVector::Int32 { values, .. } | FlatVector::Date32 { values, .. } => {
                    let s = values.as_slice();
                    for (g, r) in rows {
                        if set.insert(g as u32, s[r] as u32) {
                            counts[g] += 1;
                        }
                    }
                }
                FlatVector::UInt32 { values, .. } => {
                    let s = values.as_slice();
                    for (g, r) in rows {
                        if set.insert(g as u32, s[r]) {
                            counts[g] += 1;
                        }
                    }
                }
                FlatVector::Int16 { values, .. } => {
                    let s = values.as_slice();
                    for (g, r) in rows {
                        if set.insert(g as u32, i32::from(s[r]) as u32) {
                            counts[g] += 1;
                        }
                    }
                }
                FlatVector::UInt16 { values, .. } => {
                    let s = values.as_slice();
                    for (g, r) in rows {
                        if set.insert(g as u32, u32::from(s[r])) {
                            counts[g] += 1;
                        }
                    }
                }
                FlatVector::Int8 { values, .. } => {
                    let s = values.as_slice();
                    for (g, r) in rows {
                        if set.insert(g as u32, i32::from(s[r]) as u32) {
                            counts[g] += 1;
                        }
                    }
                }
                FlatVector::UInt8 { values, .. } => {
                    let s = values.as_slice();
                    for (g, r) in rows {
                        if set.insert(g as u32, u32::from(s[r])) {
                            counts[g] += 1;
                        }
                    }
                }
                FlatVector::Float32 { values, .. } => {
                    let s = values.as_slice();
                    for (g, r) in rows {
                        if set.insert(g as u32, canonical_f32_bits(s[r])) {
                            counts[g] += 1;
                        }
                    }
                }
                _ => unreachable!(),
            },
            (Self::U64 { counts, set }, v) => match v {
                FlatVector::Int64 { values, .. } | FlatVector::TimestampMicros { values, .. } => {
                    let s = values.as_slice();
                    for (g, r) in rows {
                        if set.insert(g as u32, s[r] as u64) {
                            counts[g] += 1;
                        }
                    }
                }
                FlatVector::UInt64 { values, .. } => {
                    let s = values.as_slice();
                    for (g, r) in rows {
                        if set.insert(g as u32, s[r]) {
                            counts[g] += 1;
                        }
                    }
                }
                FlatVector::Float64 { values, .. } => {
                    let s = values.as_slice();
                    for (g, r) in rows {
                        if set.insert(g as u32, canonical_f64_bits(s[r])) {
                            counts[g] += 1;
                        }
                    }
                }
                _ => unreachable!(),
            },
            (Self::U128 { counts, set }, FlatVector::Decimal128 { values, .. }) => {
                let s = values.as_slice();
                for (g, r) in rows {
                    if set.insert(g as u32, s[r]) {
                        counts[g] += 1;
                    }
                }
            }
            (Self::Bytes { counts, set }, FlatVector::Utf8 { views, buffers, .. }) => {
                let vs = views.as_slice();
                if set.group_index.get().is_some() {
                    let _ = set.group_index.take();
                }
                for (g, r) in rows {
                    if set.insert_non_variant_unchecked_index(g as u32, vs[r].as_bytes(buffers)) {
                        counts[g] += 1;
                    }
                }
            }
            (Self::Bytes { counts, set }, FlatVector::Binary { views, buffers, .. }) => {
                let vs = views.as_slice();
                if set.group_index.get().is_some() {
                    let _ = set.group_index.take();
                }
                for (g, r) in rows {
                    if set.insert_non_variant_unchecked_index(g as u32, vs[r].0.as_bytes(buffers)) {
                        counts[g] += 1;
                    }
                }
            }
            (Self::Bytes { counts, set }, FlatVector::Variant { slices, arena, .. }) => {
                let arena_s = arena.as_slice();
                let sl = slices.as_slice();
                for (g, r) in rows {
                    if set.insert_bytes(g as u32, sl[r].as_bytes(arena_s)) {
                        counts[g] += 1;
                    }
                }
            }
            _ => unreachable!(),
        }
    }

    pub fn emit(&self, start: usize, end: usize) -> Vector {
        let mut v = MutableBuffer::with_capacity(end - start);
        match self {
            Self::Null => {
                for _ in start..end {
                    v.push(0i64);
                }
            }
            Self::Bool(s) => {
                for &bits in &s[start..end] {
                    v.push(i64::from(bits.count_ones()));
                }
            }
            Self::U32 { counts, .. }
            | Self::U64 { counts, .. }
            | Self::U128 { counts, .. }
            | Self::Bytes { counts, .. } => {
                for &c in &counts[start..end] {
                    v.push(c as i64);
                }
            }
        }
        Vector::Flat(FlatVector::Int64 {
            values: v.freeze(),
            nulls: None,
        })
    }

    pub fn approx_memory_bytes(&self) -> usize {
        match self {
            Self::Null => 0,
            Self::Bool(v) => v.capacity(),
            Self::U32 { counts, set } => counts
                .capacity()
                .saturating_mul(size_of::<u64>())
                .saturating_add(set.bytes()),
            Self::U64 { counts, set } => counts
                .capacity()
                .saturating_mul(size_of::<u64>())
                .saturating_add(set.bytes()),
            Self::U128 { counts, set } => counts
                .capacity()
                .saturating_mul(size_of::<u64>())
                .saturating_add(set.bytes()),
            Self::Bytes { counts, set } => counts
                .capacity()
                .saturating_mul(size_of::<u64>())
                .saturating_add(set.bytes()),
        }
    }
}

// ============================================================================
// SUM(DISTINCT) Accumulator Column
// ============================================================================

pub enum DistinctSums {
    SignedI32 {
        sums: Vec<i128>,
        has_val: Vec<u8>,
        set: FlatSetU32,
    },
    SignedI64 {
        sums: Vec<i128>,
        has_val: Vec<u8>,
        set: FlatSetU64,
    },
    UnsignedU32 {
        sums: Vec<u128>,
        has_val: Vec<u8>,
        set: FlatSetU32,
    },
    UnsignedU64 {
        sums: Vec<u128>,
        has_val: Vec<u8>,
        set: FlatSetU64,
    },
    Float32 {
        sums: Vec<f64>,
        has_val: Vec<u8>,
        set: FlatSetU32,
    },
    Float64 {
        sums: Vec<f64>,
        has_val: Vec<u8>,
        set: FlatSetU64,
    },
    Decimal {
        sums: Vec<WideDecimal>,
        has_val: Vec<u8>,
        set: FlatSetU128,
    },
}

impl DistinctSums {
    pub fn try_new(spec: &AggSpec) -> Option<Self> {
        if !spec.distinct
            || spec.func != AggFunc::Sum
            || !spec.order_by.is_empty()
            || spec.extra_arg.is_some()
        {
            return None;
        }
        match (&spec.input_type, &spec.output_type) {
            (
                DataType::Int8 | DataType::Int16 | DataType::Int32,
                DataType::Int32 | DataType::Int64,
            ) => Some(Self::SignedI32 {
                sums: Vec::new(),
                has_val: Vec::new(),
                set: FlatSetU32::default(),
            }),
            (DataType::Int64, DataType::Int32 | DataType::Int64) => Some(Self::SignedI64 {
                sums: Vec::new(),
                has_val: Vec::new(),
                set: FlatSetU64::default(),
            }),
            (DataType::UInt8 | DataType::UInt16 | DataType::UInt32, DataType::UInt64) => {
                Some(Self::UnsignedU32 {
                    sums: Vec::new(),
                    has_val: Vec::new(),
                    set: FlatSetU32::default(),
                })
            }
            (DataType::UInt64, DataType::UInt64) => Some(Self::UnsignedU64 {
                sums: Vec::new(),
                has_val: Vec::new(),
                set: FlatSetU64::default(),
            }),
            (DataType::Float32, DataType::Float64) => Some(Self::Float32 {
                sums: Vec::new(),
                has_val: Vec::new(),
                set: FlatSetU32::default(),
            }),
            (DataType::Float64, DataType::Float64) => Some(Self::Float64 {
                sums: Vec::new(),
                has_val: Vec::new(),
                set: FlatSetU64::default(),
            }),
            (DataType::Decimal(..), DataType::Decimal(..)) => Some(Self::Decimal {
                sums: Vec::new(),
                has_val: Vec::new(),
                set: FlatSetU128::default(),
            }),
            _ => None,
        }
    }

    pub fn push(&mut self) {
        match self {
            Self::SignedI32 { sums, has_val, .. } | Self::SignedI64 { sums, has_val, .. } => {
                sums.push(0);
                has_val.push(0);
            }
            Self::UnsignedU32 { sums, has_val, .. } | Self::UnsignedU64 { sums, has_val, .. } => {
                sums.push(0);
                has_val.push(0);
            }
            Self::Float32 { sums, has_val, .. } | Self::Float64 { sums, has_val, .. } => {
                sums.push(0.0);
                has_val.push(0);
            }
            Self::Decimal { sums, has_val, .. } => {
                sums.push(WideDecimal::default());
                has_val.push(0);
            }
        }
    }

    pub(super) fn reserve(&mut self, extra: usize) {
        match self {
            Self::SignedI32 { sums, has_val, .. } | Self::SignedI64 { sums, has_val, .. } => {
                sums.reserve(extra);
                has_val.reserve(extra);
            }
            Self::UnsignedU32 { sums, has_val, .. } | Self::UnsignedU64 { sums, has_val, .. } => {
                sums.reserve(extra);
                has_val.reserve(extra);
            }
            Self::Float32 { sums, has_val, .. } | Self::Float64 { sums, has_val, .. } => {
                sums.reserve(extra);
                has_val.reserve(extra);
            }
            Self::Decimal { sums, has_val, .. } => {
                sums.reserve(extra);
                has_val.reserve(extra);
            }
        }
    }

    pub fn merge(&mut self, dst: usize, other: &Self, src: usize) {
        let d = dst as u32;
        let s = src as u32;
        match (self, other) {
            (
                Self::SignedI32 { sums, has_val, set },
                Self::SignedI32 {
                    sums: osums,
                    set: os,
                    ..
                },
            ) => {
                os.visit_group(osums.len(), s, |k| {
                    if set.insert(d, k) {
                        sums[dst] = sums[dst].saturating_add(i128::from(k as i32));
                        has_val[dst] = 1;
                    }
                });
            }
            (
                Self::SignedI64 { sums, has_val, set },
                Self::SignedI64 {
                    sums: osums,
                    set: os,
                    ..
                },
            ) => {
                os.visit_group(osums.len(), s, |k| {
                    if set.insert(d, k) {
                        sums[dst] = sums[dst].saturating_add(i128::from(k as i64));
                        has_val[dst] = 1;
                    }
                });
            }
            (
                Self::UnsignedU32 { sums, has_val, set },
                Self::UnsignedU32 {
                    sums: osums,
                    set: os,
                    ..
                },
            ) => {
                os.visit_group(osums.len(), s, |k| {
                    if set.insert(d, k) {
                        sums[dst] = sums[dst].saturating_add(u128::from(k));
                        has_val[dst] = 1;
                    }
                });
            }
            (
                Self::UnsignedU64 { sums, has_val, set },
                Self::UnsignedU64 {
                    sums: osums,
                    set: os,
                    ..
                },
            ) => {
                os.visit_group(osums.len(), s, |k| {
                    if set.insert(d, k) {
                        sums[dst] = sums[dst].saturating_add(u128::from(k));
                        has_val[dst] = 1;
                    }
                });
            }
            (
                Self::Float32 { sums, has_val, set },
                Self::Float32 {
                    sums: osums,
                    set: os,
                    ..
                },
            ) => {
                os.visit_group(osums.len(), s, |k| {
                    if set.insert(d, k) {
                        sums[dst] += f64::from(f32::from_bits(k));
                        has_val[dst] = 1;
                    }
                });
            }
            (
                Self::Float64 { sums, has_val, set },
                Self::Float64 {
                    sums: osums,
                    set: os,
                    ..
                },
            ) => {
                os.visit_group(osums.len(), s, |k| {
                    if set.insert(d, k) {
                        sums[dst] += f64::from_bits(k);
                        has_val[dst] = 1;
                    }
                });
            }
            (
                Self::Decimal { sums, has_val, set },
                Self::Decimal {
                    sums: osums,
                    set: os,
                    ..
                },
            ) => {
                os.visit_group(osums.len(), s, |k| {
                    if set.insert(d, k) {
                        sums[dst].add(k);
                        has_val[dst] = 1;
                    }
                });
            }
            _ => unreachable!(),
        }
    }

    pub(super) fn merge_bulk(&mut self, other: &Self, gid_map: &[u32]) {
        match (self, other) {
            (Self::SignedI32 { sums, has_val, set }, Self::SignedI32 { set: os, .. }) => {
                os.visit_all(|o_gid, k| {
                    let t_gid = gid_map[o_gid as usize];
                    if set.insert(t_gid, k) {
                        let g = t_gid as usize;
                        sums[g] = sums[g].saturating_add(i128::from(k as i32));
                        has_val[g] = 1;
                    }
                });
            }
            (Self::SignedI64 { sums, has_val, set }, Self::SignedI64 { set: os, .. }) => {
                os.visit_all(|o_gid, k| {
                    let t_gid = gid_map[o_gid as usize];
                    if set.insert(t_gid, k) {
                        let g = t_gid as usize;
                        sums[g] = sums[g].saturating_add(i128::from(k as i64));
                        has_val[g] = 1;
                    }
                });
            }
            (Self::UnsignedU32 { sums, has_val, set }, Self::UnsignedU32 { set: os, .. }) => {
                os.visit_all(|o_gid, k| {
                    let t_gid = gid_map[o_gid as usize];
                    if set.insert(t_gid, k) {
                        let g = t_gid as usize;
                        sums[g] = sums[g].saturating_add(u128::from(k));
                        has_val[g] = 1;
                    }
                });
            }
            (Self::UnsignedU64 { sums, has_val, set }, Self::UnsignedU64 { set: os, .. }) => {
                os.visit_all(|o_gid, k| {
                    let t_gid = gid_map[o_gid as usize];
                    if set.insert(t_gid, k) {
                        let g = t_gid as usize;
                        sums[g] = sums[g].saturating_add(u128::from(k));
                        has_val[g] = 1;
                    }
                });
            }
            (Self::Float32 { sums, has_val, set }, Self::Float32 { set: os, .. }) => {
                os.visit_all(|o_gid, k| {
                    let t_gid = gid_map[o_gid as usize];
                    if set.insert(t_gid, k) {
                        let g = t_gid as usize;
                        sums[g] += f64::from(f32::from_bits(k));
                        has_val[g] = 1;
                    }
                });
            }
            (Self::Float64 { sums, has_val, set }, Self::Float64 { set: os, .. }) => {
                os.visit_all(|o_gid, k| {
                    let t_gid = gid_map[o_gid as usize];
                    if set.insert(t_gid, k) {
                        let g = t_gid as usize;
                        sums[g] += f64::from_bits(k);
                        has_val[g] = 1;
                    }
                });
            }
            (Self::Decimal { sums, has_val, set }, Self::Decimal { set: os, .. }) => {
                os.visit_all(|o_gid, k| {
                    let t_gid = gid_map[o_gid as usize];
                    if set.insert(t_gid, k) {
                        let g = t_gid as usize;
                        sums[g].add(k);
                        has_val[g] = 1;
                    }
                });
            }
            _ => unreachable!(),
        }
    }

    pub(super) fn split_bulk(&self, targets: &mut [&mut Self], part_map: &[(u32, u32)]) {
        match self {
            Self::SignedI32 { set, .. } => {
                set.visit_all(|o_gid, k| {
                    let (part, t_gid) = part_map[o_gid as usize];
                    let Self::SignedI32 {
                        sums,
                        has_val,
                        set: dst,
                    } = &mut *targets[part as usize]
                    else {
                        unreachable!()
                    };
                    if dst.insert(t_gid, k) {
                        let g = t_gid as usize;
                        sums[g] = sums[g].saturating_add(i128::from(k as i32));
                        has_val[g] = 1;
                    }
                });
            }
            Self::SignedI64 { set, .. } => {
                set.visit_all(|o_gid, k| {
                    let (part, t_gid) = part_map[o_gid as usize];
                    let Self::SignedI64 {
                        sums,
                        has_val,
                        set: dst,
                    } = &mut *targets[part as usize]
                    else {
                        unreachable!()
                    };
                    if dst.insert(t_gid, k) {
                        let g = t_gid as usize;
                        sums[g] = sums[g].saturating_add(i128::from(k as i64));
                        has_val[g] = 1;
                    }
                });
            }
            Self::UnsignedU32 { set, .. } => {
                set.visit_all(|o_gid, k| {
                    let (part, t_gid) = part_map[o_gid as usize];
                    let Self::UnsignedU32 {
                        sums,
                        has_val,
                        set: dst,
                    } = &mut *targets[part as usize]
                    else {
                        unreachable!()
                    };
                    if dst.insert(t_gid, k) {
                        let g = t_gid as usize;
                        sums[g] = sums[g].saturating_add(u128::from(k));
                        has_val[g] = 1;
                    }
                });
            }
            Self::UnsignedU64 { set, .. } => {
                set.visit_all(|o_gid, k| {
                    let (part, t_gid) = part_map[o_gid as usize];
                    let Self::UnsignedU64 {
                        sums,
                        has_val,
                        set: dst,
                    } = &mut *targets[part as usize]
                    else {
                        unreachable!()
                    };
                    if dst.insert(t_gid, k) {
                        let g = t_gid as usize;
                        sums[g] = sums[g].saturating_add(u128::from(k));
                        has_val[g] = 1;
                    }
                });
            }
            Self::Float32 { set, .. } => {
                set.visit_all(|o_gid, k| {
                    let (part, t_gid) = part_map[o_gid as usize];
                    let Self::Float32 {
                        sums,
                        has_val,
                        set: dst,
                    } = &mut *targets[part as usize]
                    else {
                        unreachable!()
                    };
                    if dst.insert(t_gid, k) {
                        let g = t_gid as usize;
                        sums[g] += f64::from(f32::from_bits(k));
                        has_val[g] = 1;
                    }
                });
            }
            Self::Float64 { set, .. } => {
                set.visit_all(|o_gid, k| {
                    let (part, t_gid) = part_map[o_gid as usize];
                    let Self::Float64 {
                        sums,
                        has_val,
                        set: dst,
                    } = &mut *targets[part as usize]
                    else {
                        unreachable!()
                    };
                    if dst.insert(t_gid, k) {
                        let g = t_gid as usize;
                        sums[g] += f64::from_bits(k);
                        has_val[g] = 1;
                    }
                });
            }
            Self::Decimal { set, .. } => {
                set.visit_all(|o_gid, k| {
                    let (part, t_gid) = part_map[o_gid as usize];
                    let Self::Decimal {
                        sums,
                        has_val,
                        set: dst,
                    } = &mut *targets[part as usize]
                    else {
                        unreachable!()
                    };
                    if dst.insert(t_gid, k) {
                        let g = t_gid as usize;
                        sums[g].add(k);
                        has_val[g] = 1;
                    }
                });
            }
        }
    }

    pub fn add(&mut self, g: usize, sv: &ScalarValue) {
        if sv.is_null() {
            return;
        }
        let gid = g as u32;
        match (self, sv) {
            (Self::SignedI32 { sums, has_val, set }, sv) => {
                let Some(v) = sv.as_integer().and_then(|n| i32::try_from(n).ok()) else {
                    return;
                };
                if set.insert(gid, v as u32) {
                    sums[g] = sums[g].saturating_add(i128::from(v));
                    has_val[g] = 1;
                }
            }
            (Self::SignedI64 { sums, has_val, set }, sv) => {
                let Some(v) = sv.as_integer().and_then(|n| i64::try_from(n).ok()) else {
                    return;
                };
                if set.insert(gid, v as u64) {
                    sums[g] = sums[g].saturating_add(i128::from(v));
                    has_val[g] = 1;
                }
            }
            (Self::UnsignedU32 { sums, has_val, set }, sv) => {
                let Some(v) = sv.as_integer().and_then(|n| u32::try_from(n).ok()) else {
                    return;
                };
                if set.insert(gid, v) {
                    sums[g] = sums[g].saturating_add(u128::from(v));
                    has_val[g] = 1;
                }
            }
            (Self::UnsignedU64 { sums, has_val, set }, sv) => {
                let Some(v) = sv.as_integer().and_then(|n| u64::try_from(n).ok()) else {
                    return;
                };
                if set.insert(gid, v) {
                    sums[g] = sums[g].saturating_add(u128::from(v));
                    has_val[g] = 1;
                }
            }
            (Self::Float32 { sums, has_val, set }, ScalarValue::Float32(v)) => {
                let bits = canonical_f32_bits(*v);
                if set.insert(gid, bits) {
                    sums[g] += f64::from(f32::from_bits(bits));
                    has_val[g] = 1;
                }
            }
            (Self::Float64 { sums, has_val, set }, ScalarValue::Float64(v)) => {
                let bits = canonical_f64_bits(*v);
                if set.insert(gid, bits) {
                    sums[g] += f64::from_bits(bits);
                    has_val[g] = 1;
                }
            }
            (Self::Decimal { sums, has_val, set }, ScalarValue::Decimal128(v, ..)) => {
                if set.insert(gid, *v) {
                    sums[g].add(*v);
                    has_val[g] = 1;
                }
            }
            _ => unreachable!(),
        }
    }

    pub fn update(&mut self, v: &FlatVector, rows: impl Iterator<Item = (usize, usize)>) {
        let valid = v.nulls();
        let rows = rows.filter(|(_, r)| valid.is_none_or(|b| b.is_set(*r)));
        match (self, v) {
            (Self::SignedI32 { sums, has_val, set }, v) => match v {
                FlatVector::Int32 { values, .. } => {
                    let s = values.as_slice();
                    for (g, r) in rows {
                        let x = s[r];
                        if set.insert(g as u32, x as u32) {
                            sums[g] = sums[g].saturating_add(i128::from(x));
                            has_val[g] = 1;
                        }
                    }
                }
                FlatVector::Int16 { values, .. } => {
                    let s = values.as_slice();
                    for (g, r) in rows {
                        let x = i32::from(s[r]);
                        if set.insert(g as u32, x as u32) {
                            sums[g] = sums[g].saturating_add(i128::from(x));
                            has_val[g] = 1;
                        }
                    }
                }
                FlatVector::Int8 { values, .. } => {
                    let s = values.as_slice();
                    for (g, r) in rows {
                        let x = i32::from(s[r]);
                        if set.insert(g as u32, x as u32) {
                            sums[g] = sums[g].saturating_add(i128::from(x));
                            has_val[g] = 1;
                        }
                    }
                }
                _ => unreachable!(),
            },
            (Self::SignedI64 { sums, has_val, set }, FlatVector::Int64 { values, .. }) => {
                let s = values.as_slice();
                for (g, r) in rows {
                    let x = s[r];
                    if set.insert(g as u32, x as u64) {
                        sums[g] = sums[g].saturating_add(i128::from(x));
                        has_val[g] = 1;
                    }
                }
            }
            (Self::UnsignedU32 { sums, has_val, set }, v) => match v {
                FlatVector::UInt32 { values, .. } => {
                    let s = values.as_slice();
                    for (g, r) in rows {
                        let x = s[r];
                        if set.insert(g as u32, x) {
                            sums[g] = sums[g].saturating_add(u128::from(x));
                            has_val[g] = 1;
                        }
                    }
                }
                FlatVector::UInt16 { values, .. } => {
                    let s = values.as_slice();
                    for (g, r) in rows {
                        let x = u32::from(s[r]);
                        if set.insert(g as u32, x) {
                            sums[g] = sums[g].saturating_add(u128::from(x));
                            has_val[g] = 1;
                        }
                    }
                }
                FlatVector::UInt8 { values, .. } => {
                    let s = values.as_slice();
                    for (g, r) in rows {
                        let x = u32::from(s[r]);
                        if set.insert(g as u32, x) {
                            sums[g] = sums[g].saturating_add(u128::from(x));
                            has_val[g] = 1;
                        }
                    }
                }
                _ => unreachable!(),
            },
            (Self::UnsignedU64 { sums, has_val, set }, FlatVector::UInt64 { values, .. }) => {
                let s = values.as_slice();
                for (g, r) in rows {
                    let x = s[r];
                    if set.insert(g as u32, x) {
                        sums[g] = sums[g].saturating_add(u128::from(x));
                        has_val[g] = 1;
                    }
                }
            }
            (Self::Float32 { sums, has_val, set }, FlatVector::Float32 { values, .. }) => {
                let s = values.as_slice();
                for (g, r) in rows {
                    let bits = canonical_f32_bits(s[r]);
                    if set.insert(g as u32, bits) {
                        sums[g] += f64::from(f32::from_bits(bits));
                        has_val[g] = 1;
                    }
                }
            }
            (Self::Float64 { sums, has_val, set }, FlatVector::Float64 { values, .. }) => {
                let s = values.as_slice();
                for (g, r) in rows {
                    let bits = canonical_f64_bits(s[r]);
                    if set.insert(g as u32, bits) {
                        sums[g] += f64::from_bits(bits);
                        has_val[g] = 1;
                    }
                }
            }
            (Self::Decimal { sums, has_val, set }, FlatVector::Decimal128 { values, .. }) => {
                let s = values.as_slice();
                for (g, r) in rows {
                    let x = s[r];
                    if set.insert(g as u32, x) {
                        sums[g].add(x);
                        has_val[g] = 1;
                    }
                }
            }
            _ => unreachable!(),
        }
    }

    pub fn emit(&self, start: usize, end: usize, spec: &AggSpec) -> exn::Result<Vector, ExecError> {
        let len = end - start;
        match self {
            Self::SignedI32 { sums, has_val, .. } | Self::SignedI64 { sums, has_val, .. } => {
                let sums = &sums[start..end];
                let flags = &has_val[start..end];
                let nulls = super::slot::build_validity_from_flags(flags);
                if spec.output_type == DataType::Int32 {
                    let mut values = MutableBuffer::<i32>::with_capacity(len);
                    for (&sum, &flag) in sums.iter().zip(flags) {
                        values.push(if flag != 0 {
                            i32::try_from(sum)
                                .map_err(|_| ExecError::overflow("Integer SUM overflow"))?
                        } else {
                            0
                        });
                    }
                    Ok(Vector::Flat(FlatVector::Int32 {
                        values: values.freeze(),
                        nulls,
                    }))
                } else {
                    let mut values = MutableBuffer::<i64>::with_capacity(len);
                    for (&sum, &flag) in sums.iter().zip(flags) {
                        values.push(if flag != 0 {
                            finish_signed_sum(sum)?
                        } else {
                            0
                        });
                    }
                    Ok(Vector::Flat(FlatVector::Int64 {
                        values: values.freeze(),
                        nulls,
                    }))
                }
            }
            Self::UnsignedU32 { sums, has_val, .. } | Self::UnsignedU64 { sums, has_val, .. } => {
                let sums = &sums[start..end];
                let flags = &has_val[start..end];
                let nulls = super::slot::build_validity_from_flags(flags);
                let mut values = MutableBuffer::<u64>::with_capacity(len);
                for (&sum, &flag) in sums.iter().zip(flags) {
                    values.push(if flag != 0 {
                        u64::try_from(sum)
                            .map_err(|_| ExecError::overflow("Unsigned SUM overflow"))?
                    } else {
                        0
                    });
                }
                Ok(Vector::Flat(FlatVector::UInt64 {
                    values: values.freeze(),
                    nulls,
                }))
            }
            Self::Float32 { sums, has_val, .. } | Self::Float64 { sums, has_val, .. } => {
                let nulls = super::slot::build_validity_from_flags(&has_val[start..end]);
                Ok(Vector::Flat(FlatVector::Float64 {
                    values: goose_vector::AlignedBuffer::from_slice(&sums[start..end]),
                    nulls,
                }))
            }
            Self::Decimal { sums, has_val, .. } => {
                let DataType::Decimal(p, s) = spec.output_type else {
                    exn::bail!(ExecError::type_mismatch("Decimal SUM type mismatch"));
                };
                let sums = &sums[start..end];
                let flags = &has_val[start..end];
                let nulls = super::slot::build_validity_from_flags(flags);
                let mut values = MutableBuffer::<i128>::with_capacity(len);
                for (sum, &flag) in sums.iter().zip(flags) {
                    if flag != 0 {
                        let raw = sum.sum()?;
                        let checked = goose_ir::decimal::checked(raw, p, s)
                            .map_err(|e| exn::Exn::new(ExecError::from(e)))?;
                        let ScalarValue::Decimal128(v, ..) = checked else {
                            unreachable!()
                        };
                        values.push(v);
                    } else {
                        values.push(0);
                    }
                }
                Ok(Vector::Flat(FlatVector::Decimal128 {
                    values: values.freeze(),
                    precision: p,
                    scale: s,
                    nulls,
                }))
            }
        }
    }

    pub fn approx_memory_bytes(&self) -> usize {
        match self {
            Self::SignedI32 { sums, has_val, set } => sums
                .capacity()
                .saturating_mul(size_of::<i128>())
                .saturating_add(has_val.capacity())
                .saturating_add(set.bytes()),
            Self::SignedI64 { sums, has_val, set } => sums
                .capacity()
                .saturating_mul(size_of::<i128>())
                .saturating_add(has_val.capacity())
                .saturating_add(set.bytes()),
            Self::UnsignedU32 { sums, has_val, set } => sums
                .capacity()
                .saturating_mul(size_of::<u128>())
                .saturating_add(has_val.capacity())
                .saturating_add(set.bytes()),
            Self::UnsignedU64 { sums, has_val, set } => sums
                .capacity()
                .saturating_mul(size_of::<u128>())
                .saturating_add(has_val.capacity())
                .saturating_add(set.bytes()),
            Self::Float32 { sums, has_val, set } => sums
                .capacity()
                .saturating_mul(size_of::<f64>())
                .saturating_add(has_val.capacity())
                .saturating_add(set.bytes()),
            Self::Float64 { sums, has_val, set } => sums
                .capacity()
                .saturating_mul(size_of::<f64>())
                .saturating_add(has_val.capacity())
                .saturating_add(set.bytes()),
            Self::Decimal { sums, has_val, set } => sums
                .capacity()
                .saturating_mul(size_of::<WideDecimal>())
                .saturating_add(has_val.capacity())
                .saturating_add(set.bytes()),
        }
    }
}
