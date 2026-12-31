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

//! Flat open-addressed distinct value sets for fixed-width and byte-slice keys.

use std::sync::OnceLock;

use goose_ir::variant::VariantRef;

use crate::operators::hash_agg::count_distinct::DistinctMerge;
use crate::primitives::open_addr::EMPTY_SLOT as EMPTY_GID;
use crate::primitives::open_addr::LoadFactor;
use crate::primitives::open_addr::grow_slots;
use crate::primitives::open_addr::mix_key;
use crate::primitives::open_addr::probe_slot;

const INIT_CAP: usize = 16;
const BYTES_PAGE_SIZE: usize = 64 * 1024;
const LAZY_INDEX_THRESHOLD: usize = 2048;

/// Lazy CSR index from `group_id` to occupied slot positions in a flat table, built only if
/// a caller invokes per-group `merge(dst, other, src)` directly on a large table.
#[derive(Default)]
pub(crate) struct GroupSlotIndex {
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
    mix_key((u64::from(gid) << 32) | u64::from(key))
}

#[inline(always)]
fn pair_hash_u64(gid: u32, key: u64) -> u64 {
    mix_key(key ^ u64::from(gid).wrapping_mul(0x9e37_79b9_7f4a_7c15))
}

#[inline(always)]
fn pair_hash_u128(gid: u32, key: i128) -> u64 {
    let lo = key as u64;
    let hi = (key >> 64) as u64;
    mix_key(
        lo ^ hi.wrapping_mul(0x9e37_79b9_7f4a_7c15)
            ^ u64::from(gid).wrapping_mul(0xbf58_476d_1ce4_e5b9),
    )
}

// ============================================================================
// Flat Open-Addressing Dedup Sets: (group_id: u32, key)
// ============================================================================

pub trait FlatSlot: Copy {
    type Key: Copy + Eq;
    const EMPTY: Self;
    fn new(gid: u32, key: Self::Key) -> Self;
    fn gid(self) -> u32;
    fn key(self) -> Self::Key;
    fn hash(gid: u32, key: Self::Key) -> u64;
}

/// Shared flat open-addressing `(group_id: u32, key)` deduplication table.
pub struct FlatSet<S: FlatSlot> {
    slots: Vec<S>,
    len: usize,
    pub(crate) group_index: OnceLock<GroupSlotIndex>,
}

impl<S: FlatSlot> Default for FlatSet<S> {
    fn default() -> Self {
        Self {
            slots: Vec::new(),
            len: 0,
            group_index: OnceLock::new(),
        }
    }
}

impl<S: FlatSlot> FlatSet<S> {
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
        self.slots.capacity().saturating_mul(size_of::<S>())
    }

    const LOAD: LoadFactor = LoadFactor::SevenTenths;

    #[inline(always)]
    fn vacant(&self, gid: u32, key: S::Key) -> Option<usize> {
        if self.slots.is_empty() {
            return Some(0);
        }
        let idx = probe_slot(&self.slots, S::hash(gid, key), |slot| {
            slot.gid() == EMPTY_GID || (slot.gid() == gid && slot.key() == key)
        });
        (self.slots[idx].gid() == EMPTY_GID).then_some(idx)
    }

    fn grow(&mut self, minimum: usize) {
        grow_slots(
            &mut self.slots,
            minimum,
            S::EMPTY,
            |slot| slot.gid() == EMPTY_GID,
            |slot| S::hash(slot.gid(), slot.key()),
            None,
        )
        .expect("distinct slot capacity overflow");
    }

    pub(crate) fn merge_bulk(
        &mut self,
        other: &Self,
        action: &mut DistinctMerge<'_>,
        mut add: impl FnMut(usize, S::Key),
    ) {
        match action {
            DistinctMerge::Admit { hits, buffers } => {
                let limit = Self::LOAD.limit(self.slots.len());
                if self.len + other.len <= limit {
                    return;
                }
                let mut entries = self.len;
                other.visit_all(|gid, key| {
                    let dst = hits[gid as usize];
                    if dst == EMPTY_GID || self.vacant(dst, key).is_some() {
                        entries += 1;
                    }
                });
                if entries > limit {
                    let capacity = Self::LOAD.slots_for(entries).max(INIT_CAP);
                    buffers.replace::<S>(self.slots.capacity(), capacity, || self.grow(capacity));
                }
            }
            DistinctMerge::Apply(ids) => other.visit_all(|gid, key| {
                let dst = ids[gid as usize];
                if self.insert(dst, key) {
                    add(dst as usize, key);
                }
            }),
        }
    }

    #[inline(always)]
    pub fn insert(&mut self, gid: u32, key: S::Key) -> bool {
        debug_assert_ne!(gid, EMPTY_GID);
        let Some(mut idx) = self.vacant(gid, key) else {
            return false;
        };
        if self.len >= Self::LOAD.limit(self.slots.len()) {
            self.grow(INIT_CAP);
            idx = probe_slot(&self.slots, S::hash(gid, key), |slot| {
                slot.gid() == EMPTY_GID
            });
        }
        let _ = self.group_index.take();
        self.slots[idx] = S::new(gid, key);
        self.len += 1;
        true
    }

    #[inline]
    pub(crate) fn visit_all(&self, mut f: impl FnMut(u32, S::Key)) {
        for slot in &self.slots {
            if slot.gid() != EMPTY_GID {
                f(slot.gid(), slot.key());
            }
        }
    }

    pub(crate) fn visit_group(&self, num_groups: usize, gid: u32, mut f: impl FnMut(S::Key)) {
        if self.len == 0 {
            return;
        }
        if self.slots.len() <= LAZY_INDEX_THRESHOLD {
            for slot in &self.slots {
                if slot.gid() == gid {
                    f(slot.key());
                }
            }
            return;
        }
        let idx = self.group_index.get_or_init(|| {
            GroupSlotIndex::build(num_groups, self.slots.len(), |i| self.slots[i].gid())
        });
        for &pos in idx.group_slots(gid as usize) {
            f(self.slots[pos as usize].key());
        }
    }
}

#[derive(Clone, Copy)]
#[repr(C)]
pub struct SlotU32 {
    gid: u32,
    key: u32,
}

impl FlatSlot for SlotU32 {
    type Key = u32;
    const EMPTY: Self = Self {
        gid: EMPTY_GID,
        key: 0,
    };
    #[inline(always)]
    fn new(gid: u32, key: u32) -> Self {
        Self { gid, key }
    }
    #[inline(always)]
    fn gid(self) -> u32 {
        self.gid
    }
    #[inline(always)]
    fn key(self) -> u32 {
        self.key
    }
    #[inline(always)]
    fn hash(gid: u32, key: u32) -> u64 {
        pair_hash_u32(gid, key)
    }
}

#[derive(Clone, Copy)]
#[repr(C)]
pub struct SlotU64 {
    gid: u32,
    lo: u32,
    hi: u32,
}

impl FlatSlot for SlotU64 {
    type Key = u64;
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
    fn gid(self) -> u32 {
        self.gid
    }
    #[inline(always)]
    fn key(self) -> u64 {
        u64::from(self.lo) | (u64::from(self.hi) << 32)
    }
    #[inline(always)]
    fn hash(gid: u32, key: u64) -> u64 {
        pair_hash_u64(gid, key)
    }
}

#[derive(Clone, Copy)]
#[repr(C)]
pub struct SlotU128 {
    gid: u32,
    w: [u32; 4],
}

impl FlatSlot for SlotU128 {
    type Key = i128;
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
    fn gid(self) -> u32 {
        self.gid
    }
    #[inline(always)]
    fn key(self) -> i128 {
        let u = u128::from(self.w[0])
            | (u128::from(self.w[1]) << 32)
            | (u128::from(self.w[2]) << 64)
            | (u128::from(self.w[3]) << 96);
        u as i128
    }
    #[inline(always)]
    fn hash(gid: u32, key: i128) -> u64 {
        pair_hash_u128(gid, key)
    }
}

/// Shared flat open-addressing `(group_id: u32, key: u32)` deduplication table (8 B/slot).
pub type FlatSetU32 = FlatSet<SlotU32>;
/// Shared flat open-addressing `(group_id: u32, key: u64)` deduplication table (12 B/slot).
pub type FlatSetU64 = FlatSet<SlotU64>;
/// Shared flat open-addressing `(group_id: u32, key: i128)` deduplication table (20 B/slot).
pub type FlatSetU128 = FlatSet<SlotU128>;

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

/// Allocation cursor for non-inline values. Admission advances a copy in
/// donor slot order. The writer uses the same placement and capacity rules.
struct BytePages {
    sealed: usize,
    used: usize,
    capacity: usize,
}

impl BytePages {
    fn from_set(set: &FlatSetBytes) -> Self {
        Self {
            sealed: set.pages.len(),
            used: set.tail.len(),
            capacity: set.tail.capacity(),
        }
    }

    /// Return the old capacity of the page receiving this value. A new
    /// page starts at zero. Oversize values own a separate allocation.
    #[inline]
    fn append(&mut self, len: usize) -> Option<usize> {
        let record = len + size_of::<u32>();
        if record > BYTES_PAGE_SIZE {
            return None;
        }
        if self.used + record > BYTES_PAGE_SIZE {
            if self.sealed + 1 >= MAX_INLINE_PAGES - 1 {
                return None;
            }
            self.sealed += 1;
            self.used = 0;
            self.capacity = 0;
        }
        let old = self.capacity;
        self.used += record;
        if self.used > old {
            self.capacity = if self.sealed == 0 {
                self.used.max(old * 2).clamp(4096, BYTES_PAGE_SIZE)
            } else {
                BYTES_PAGE_SIZE
            };
        }
        Some(old)
    }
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
    pub(crate) group_index: OnceLock<GroupSlotIndex>,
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
        let mut pages = BytePages::from_set(self);
        let Some(old) = pages.append(bytes.len()) else {
            let idx = self.large.len() as u64;
            self.large_bytes = self.large_bytes.saturating_add(bytes.len());
            self.large.push(bytes.into());
            return LOC_LARGE_BIT | idx;
        };
        if pages.sealed != self.pages.len() {
            self.sealed_bytes = self.sealed_bytes.saturating_add(self.tail.capacity());
            self.pages.push(std::mem::take(&mut self.tail));
        }
        if pages.capacity != old {
            self.tail.reserve_exact(pages.capacity - self.tail.len());
        }
        let page_idx = self.pages.len() as u64;
        let off = self.tail.len() as u64;
        let len_u32 = bytes.len() as u32;
        self.tail.extend_from_slice(&len_u32.to_le_bytes());
        self.tail.extend_from_slice(bytes);
        (page_idx << 47) | (off << 31) | paged_tag31(bytes)
    }

    #[inline(always)]
    pub(crate) fn insert_non_variant_unchecked_index(&mut self, gid: u32, bytes: &[u8]) -> bool {
        debug_assert!(!self.is_variant);
        let val_hash = goose_ir::hash::hash_bytes(bytes) as u32;
        self.insert_hashed(gid, bytes, val_hash, false)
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
        let inserted = self.insert_hashed(gid, bytes, val_hash, self.is_variant);
        if inserted && self.group_index.get().is_some() {
            let _ = self.group_index.take();
        }
        inserted
    }

    const LOAD: LoadFactor = LoadFactor::ThreeQuarters;

    #[inline(always)]
    fn vacant(&self, gid: u32, bytes: &[u8], val_hash: u32, is_variant: bool) -> Option<usize> {
        if self.slots.is_empty() {
            return Some(0);
        }
        let is_inline = bytes.len() <= INLINE_BYTES_MAX;
        let packed_inline = if is_inline {
            pack_inline_bytes(bytes)
        } else {
            0
        };
        let tag31 = if !is_inline && !is_variant {
            paged_tag31(bytes)
        } else {
            0
        };
        let mut inline_buf = [0u8; 8];
        let matches_or_empty = |slot: SlotBytes| {
            if slot.gid == EMPTY_GID {
                return true;
            }
            if slot.gid != gid || slot.val_hash != val_hash {
                return false;
            }
            if is_variant {
                let stored = VariantRef::from_bytes(self.slot_bytes(slot.loc, &mut inline_buf))
                    .expect("stored Variant bytes");
                return stored == VariantRef::from_bytes(bytes).expect("valid Variant bytes");
            }
            if is_inline {
                return slot.loc == packed_inline;
            }
            (slot.loc & LOC_INLINE_BIT) == 0
                && ((slot.loc & LOC_LARGE_BIT) != 0 || (slot.loc & LOC_TAG_MASK) == tag31)
                && self.slot_bytes(slot.loc, &mut inline_buf) == bytes
        };
        let idx = probe_slot(&self.slots, pair_hash_u32(gid, val_hash), matches_or_empty);
        (self.slots[idx].gid == EMPTY_GID).then_some(idx)
    }

    fn grow(&mut self, minimum: usize) {
        grow_slots(
            &mut self.slots,
            minimum,
            SlotBytes::EMPTY,
            |slot| slot.gid == EMPTY_GID,
            |slot| pair_hash_u32(slot.gid, slot.val_hash),
            None,
        )
        .expect("distinct slot capacity overflow");
    }

    pub(crate) fn merge_bulk(
        &mut self,
        other: &Self,
        action: &mut DistinctMerge<'_>,
        mut add: impl FnMut(usize, &[u8]),
    ) {
        match action {
            DistinctMerge::Admit { hits, buffers } => {
                let limit = Self::LOAD.limit(self.slots.len());
                if self.len + other.len <= limit && other.tail.is_empty() && other.large.is_empty()
                {
                    return;
                }
                let mut entries = self.len;
                let mut pages = BytePages::from_set(self);
                let mut large = self.large.len();
                other.visit_all(|gid, bytes, hash| {
                    let dst = hits[gid as usize];
                    if dst != EMPTY_GID && self.vacant(dst, bytes, hash, self.is_variant).is_none()
                    {
                        return;
                    }
                    entries += 1;
                    if bytes.len() > INLINE_BYTES_MAX {
                        match pages.append(bytes.len()) {
                            Some(old) if old != pages.capacity => {
                                buffers.payload(old, pages.capacity)
                            }
                            Some(_) => {}
                            None => {
                                large += 1;
                                buffers.payload(0, bytes.len());
                            }
                        }
                    }
                });
                buffers.reserve_count(&mut self.pages, pages.sealed);
                buffers.reserve_count(&mut self.large, large);
                if entries > limit {
                    let capacity = Self::LOAD.slots_for(entries).max(INIT_CAP);
                    buffers.replace::<SlotBytes>(self.slots.capacity(), capacity, || {
                        self.grow(capacity)
                    });
                }
            }
            DistinctMerge::Apply(ids) => other.visit_all(|gid, bytes, hash| {
                let dst = ids[gid as usize];
                if self.insert_with_hash(dst, bytes, hash) {
                    add(dst as usize, bytes);
                }
            }),
        }
    }

    #[inline(always)]
    fn insert_hashed(&mut self, gid: u32, bytes: &[u8], val_hash: u32, is_variant: bool) -> bool {
        let Some(mut idx) = self.vacant(gid, bytes, val_hash, is_variant) else {
            return false;
        };
        if self.len >= Self::LOAD.limit(self.slots.len()) {
            self.grow(INIT_CAP);
            idx = probe_slot(&self.slots, pair_hash_u32(gid, val_hash), |slot| {
                slot.gid == EMPTY_GID
            });
        }
        let loc = self.store_bytes(bytes);
        self.slots[idx] = SlotBytes { gid, val_hash, loc };
        self.len += 1;
        true
    }

    pub(crate) fn visit_all(&self, mut f: impl FnMut(u32, &[u8], u32)) {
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

    pub(crate) fn visit_group(&self, num_groups: usize, gid: u32, mut f: impl FnMut(&[u8], u32)) {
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
