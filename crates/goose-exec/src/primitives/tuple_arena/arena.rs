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

//! Append-only paged variable-length byte arena, slab accounting, view rebasing, and
//! fast byte/view equality helpers shared by hash aggregation and hash join stores.

use std::sync::Arc;

use goose_vector::MutableBuffer;
use goose_vector::StringBuffer;
use goose_vector::StringView;

use crate::ExecError;
use crate::MemoryPool;
use crate::MemoryReservation;
use crate::memory_pool::SharedSlabs;

pub const MIN_UTF8_PAGE_BYTES: usize = 64 * 1024;
pub const MAX_UTF8_PAGE_BYTES: usize = 1024 * 1024;

/// Sealed byte-page backing for [`TupleArena`], pairing an appendable tail with O(1) zero-copy
/// sealing.
pub trait ArenaPage: Sized {
    type Tail: Default;

    fn tail_len(tail: &Self::Tail) -> usize;
    fn tail_capacity(tail: &Self::Tail) -> usize;
    fn tail_allocated_bytes(tail: &Self::Tail) -> usize;
    fn allocation_bytes_for_capacity(cap: usize) -> usize;
    fn tail_reserve_exact(tail: &mut Self::Tail, additional: usize);
    fn tail_extend_from_slice(tail: &mut Self::Tail, bytes: &[u8]);
    fn seal_tail(tail: Self::Tail) -> Self;
}

impl ArenaPage for Vec<u8> {
    type Tail = Vec<u8>;

    #[inline]
    fn tail_len(tail: &Self::Tail) -> usize {
        tail.len()
    }

    #[inline]
    fn tail_capacity(tail: &Self::Tail) -> usize {
        tail.capacity()
    }

    #[inline]
    fn tail_allocated_bytes(tail: &Self::Tail) -> usize {
        tail.capacity()
    }

    #[inline]
    fn allocation_bytes_for_capacity(cap: usize) -> usize {
        cap
    }

    #[inline]
    fn tail_reserve_exact(tail: &mut Self::Tail, additional: usize) {
        tail.reserve_exact(additional);
    }

    #[inline]
    fn tail_extend_from_slice(tail: &mut Self::Tail, bytes: &[u8]) {
        tail.extend_from_slice(bytes);
    }

    #[inline]
    fn seal_tail(tail: Self::Tail) -> Self {
        tail
    }
}

impl ArenaPage for StringBuffer {
    type Tail = MutableBuffer<u8>;

    #[inline]
    fn tail_len(tail: &Self::Tail) -> usize {
        tail.len()
    }

    #[inline]
    fn tail_capacity(tail: &Self::Tail) -> usize {
        tail.capacity()
    }

    #[inline]
    fn tail_allocated_bytes(tail: &Self::Tail) -> usize {
        tail.allocated_bytes()
    }

    #[inline]
    fn allocation_bytes_for_capacity(cap: usize) -> usize {
        MutableBuffer::<u8>::allocation_bytes_for_capacity(cap)
    }

    #[inline]
    fn tail_reserve_exact(tail: &mut Self::Tail, additional: usize) {
        tail.try_reserve_exact(additional)
            .expect("TupleArena reserve_exact overflow");
    }

    #[inline]
    fn tail_extend_from_slice(tail: &mut Self::Tail, bytes: &[u8]) {
        tail.extend_from_slice(bytes);
    }

    #[inline]
    fn seal_tail(tail: Self::Tail) -> Self {
        tail.freeze()
    }
}

/// Sealed pages are either shareable 64-byte-aligned string buffers or owned Variant bytes.
/// The open tail has index `buffers.len()`. Only copied pages drive growth.
pub struct TupleArena<B: ArenaPage> {
    pub buffers: Vec<B>,
    pub tail: B::Tail,
    owned_pages: u32,
    charge: Option<Box<MemoryReservation>>,
}

impl<B: ArenaPage> Default for TupleArena<B> {
    fn default() -> Self {
        Self::new()
    }
}

impl<B: ArenaPage> TupleArena<B> {
    pub fn new() -> Self {
        Self::with_pool(None)
    }

    pub fn with_pool(pool: Option<Arc<MemoryPool>>) -> Self {
        Self {
            buffers: Vec::new(),
            tail: B::Tail::default(),
            owned_pages: 0,
            charge: pool.map(|p| Box::new(MemoryReservation::new(Some(p), "TupleArena"))),
        }
    }

    /// Headroom budget for adaptive page sizing and zero-copy input slab adoption.
    #[inline]
    pub(crate) fn headroom(pool: Option<&MemoryPool>) -> usize {
        pool.filter(|p| p.is_bounded())
            .map_or(usize::MAX, |p| p.available_bytes() / 4)
    }

    pub fn owned_pages(&self) -> u32 {
        self.owned_pages
    }

    #[inline]
    pub fn target_page_bytes(&self, headroom: usize, active_partitions: usize) -> usize {
        let growth = MIN_UTF8_PAGE_BYTES << self.owned_pages().min(4);
        if headroom == usize::MAX {
            return growth;
        }
        let cap =
            (headroom / active_partitions.max(1)).clamp(MIN_UTF8_PAGE_BYTES, MAX_UTF8_PAGE_BYTES);
        growth.min(1usize << (usize::BITS - 1 - cap.leading_zeros()))
    }

    pub fn clear(&mut self) {
        self.buffers = Vec::new();
        self.tail = B::Tail::default();
        self.owned_pages = 0;
        if let Some(charge) = &mut self.charge {
            charge.clear();
        }
    }

    pub fn seal(&mut self) {
        if B::tail_capacity(&self.tail) != 0 {
            self.buffers
                .push(B::seal_tail(std::mem::take(&mut self.tail)));
            self.owned_pages = self.owned_pages.saturating_add(1);
        }
    }

    /// Transfer the pages to the caller's accounting domain.
    pub fn finish(&mut self) -> Vec<B> {
        self.seal();
        let buffers = std::mem::take(&mut self.buffers);
        self.clear();
        buffers
    }

    /// Return a stable (page, offset, length) until finish or clear. A single
    /// oversized value gets its own page. Validate and admit before sealing.
    #[inline]
    pub fn push_bytes(
        &mut self,
        bytes: &[u8],
        page_bytes: usize,
    ) -> exn::Result<(u32, u32, u32), ExecError> {
        let len = u32::try_from(bytes.len())
            .map_err(|_| ExecError::overflow("Tuple value exceeds 32-bit length"))?;
        let limit = page_bytes.min(MAX_UTF8_PAGE_BYTES);
        let tail_len = B::tail_len(&self.tail);
        let rollover = tail_len != 0 && bytes.len() > limit.saturating_sub(tail_len);
        let index = self.buffers.len() + usize::from(rollover);
        let page =
            u32::try_from(index).map_err(|_| ExecError::overflow("Too many tuple arena pages"))?;
        let offset = if rollover { 0 } else { tail_len };
        // An empty raw value still needs a page that will survive sealing.
        let needed = (offset + bytes.len()).max(1);
        if rollover || needed > B::tail_capacity(&self.tail) {
            self.grow(rollover, needed, limit)?;
        }
        B::tail_extend_from_slice(&mut self.tail, bytes);
        Ok((page, offset as u32, len))
    }

    fn grow(&mut self, rollover: bool, needed: usize, limit: usize) -> exn::Result<(), ExecError> {
        // Start small for sparse partitions, then grow in 16 KiB steps.
        // Established arenas allocate a full page on the first append.
        let old = if rollover {
            0
        } else {
            B::tail_capacity(&self.tail)
        };
        let old_alloc = if rollover {
            0
        } else {
            B::tail_allocated_bytes(&self.tail)
        };
        let sealed = self.owned_pages.saturating_add(u32::from(rollover));
        let target = if old == 0 && sealed >= 2 {
            limit
        } else if old >= 16 * 1024 {
            needed.next_multiple_of(16 * 1024).min(limit)
        } else {
            (old * 2).min(limit)
        };
        let capacity = target.max(needed);
        let new_alloc = B::allocation_bytes_for_capacity(capacity);
        if let Some(charge) = &mut self.charge {
            // Include the pending tail's directory entry so seal is infallible.
            let entries = self.buffers.len() + usize::from(rollover) + 1;
            let current = self.buffers.capacity();
            let next = if entries > current {
                entries.max(current * 2)
            } else {
                current
            };
            charge.try_grow(
                new_alloc.saturating_sub(old_alloc) + (next - current) * size_of::<B>(),
            )?;
            self.buffers.reserve_exact(next - self.buffers.len());
        }
        if rollover {
            self.seal();
        }
        let tail_len = B::tail_len(&self.tail);
        B::tail_reserve_exact(&mut self.tail, capacity - tail_len);
        Ok(())
    }
}

impl TupleArena<StringBuffer> {
    #[inline]
    pub fn push_view(
        &mut self,
        bytes: &[u8],
        page_bytes: usize,
    ) -> exn::Result<StringView, ExecError> {
        if bytes.len() <= StringView::INLINE_MAX {
            return Ok(StringView::new_inline(bytes));
        }
        let (page, offset, _) = self.push_bytes(bytes, page_bytes)?;
        StringView::try_new_out_of_line(bytes, page, offset).map_err(ExecError::from_vector)
    }

    /// Appends `bytes` as a `StringView` and ORs `tag_mask` into out-of-line buffer indices.
    #[inline]
    pub(crate) fn push_tagged_view(
        &mut self,
        bytes: &[u8],
        page_bytes: usize,
        tag_mask: u32,
    ) -> exn::Result<StringView, ExecError> {
        let mut view = self.push_view(bytes, page_bytes)?;
        if tag_mask != 0 && !view.is_inline() {
            let (id, _) = view.out_of_line_loc();
            view.set_buf_idx(id | tag_mask);
        }
        Ok(view)
    }

    #[inline]
    pub fn view_bytes<'a>(&'a self, view: &'a StringView) -> &'a [u8] {
        if !view.is_inline() {
            let (page, off) = view.out_of_line_loc();
            if page as usize == self.buffers.len() {
                return &self.tail[off as usize..off as usize + view.len as usize];
            }
        }
        view.as_bytes(&self.buffers)
    }

    #[inline]
    pub(crate) fn view_variant<'a>(
        &'a self,
        view: &'a StringView,
    ) -> goose_ir::variant::VariantRef<'a> {
        goose_ir::variant::VariantRef::from_bytes(self.view_bytes(view))
            .expect("stored tuple arena view contains valid Variant bytes")
    }

    pub fn allocated_bytes(&self, slabs: &mut SharedSlabs) -> usize {
        self.tail.allocated_bytes()
            + self.buffers.capacity() * size_of::<StringBuffer>()
            + buffer_bytes(&self.buffers, slabs)
    }
}

/// Exact heap footprint of a vector of owned byte pages plus its outer directory.
#[inline]
pub(crate) fn paged_bytes_allocated(pages: &[Vec<u8>], dir_capacity: usize) -> usize {
    dir_capacity
        .saturating_mul(size_of::<Vec<u8>>())
        .saturating_add(pages.iter().map(Vec::capacity).sum::<usize>())
}

/// Deduplicated heap allocation bytes across a slice of `StringBuffer`s.
pub(crate) fn buffer_bytes(buffers: &[StringBuffer], slabs: &mut SharedSlabs) -> usize {
    let mut bytes = 0;
    for buffer in buffers {
        buffer.visit_allocation(&mut |id, size| {
            if slabs.insert((id, size), size).is_none() {
                bytes += size;
            }
        });
    }
    bytes
}

/// Total raw allocation bytes across `buffers` without cross-table deduplication.
#[inline]
pub(crate) fn string_buffers_total_bytes(buffers: &[StringBuffer]) -> usize {
    let mut bytes = 0usize;
    for buffer in buffers {
        buffer.visit_allocation(&mut |_, n| bytes = bytes.saturating_add(n));
    }
    bytes
}

/// Deduplicated heap bytes of a shared `Arc<Vec<StringBuffer>>` header/backing array.
#[inline]
pub(crate) fn shared_arc_buffers_bytes(
    arc: &Arc<Vec<StringBuffer>>,
    slabs: &mut SharedSlabs,
) -> usize {
    let size = size_of::<Vec<StringBuffer>>() + arc.capacity() * size_of::<StringBuffer>();
    if slabs
        .insert((Arc::as_ptr(arc) as usize, size), size)
        .is_none()
    {
        size
    } else {
        0
    }
}

#[inline]
pub(crate) fn rebase_string_view(mut view: StringView, base: u32) -> StringView {
    if !view.is_inline() {
        let index = view
            .out_of_line_loc()
            .0
            .checked_add(base)
            .expect("too many string buffers");
        view.set_buf_idx(index);
    }
    view
}

#[inline(always)]
pub(crate) fn eq_bytes_fast(a: &[u8], b: &[u8]) -> bool {
    let len = a.len();
    debug_assert_eq!(len, b.len());
    debug_assert!(len >= 8);
    if a.as_ptr() == b.as_ptr() {
        return true;
    }
    if len <= 16 {
        let a0 = u64::from_ne_bytes(a[..8].try_into().unwrap());
        let b0 = u64::from_ne_bytes(b[..8].try_into().unwrap());
        let a1 = u64::from_ne_bytes(a[len - 8..].try_into().unwrap());
        let b1 = u64::from_ne_bytes(b[len - 8..].try_into().unwrap());
        return ((a0 ^ b0) | (a1 ^ b1)) == 0;
    }
    if len <= 32 {
        let a0 = u128::from_ne_bytes(a[..16].try_into().unwrap());
        let b0 = u128::from_ne_bytes(b[..16].try_into().unwrap());
        let a1 = u128::from_ne_bytes(a[len - 16..].try_into().unwrap());
        let b1 = u128::from_ne_bytes(b[len - 16..].try_into().unwrap());
        return ((a0 ^ b0) | (a1 ^ b1)) == 0;
    }
    a == b
}

#[inline(always)]
pub(crate) fn eq_view_against_buffers(
    stored: StringView,
    arena: &TupleArena<StringBuffer>,
    input: StringView,
    buffers: &[StringBuffer],
) -> bool {
    if stored.len != input.len {
        return false;
    }
    if stored.is_inline() {
        stored.eq_inline(&input)
    } else if stored.prefix_bytes() != input.prefix_bytes() {
        false
    } else {
        eq_bytes_fast(arena.view_bytes(&stored), input.as_bytes(buffers))
    }
}

#[inline(always)]
pub(crate) fn eq_arena_views(
    a: StringView,
    arena_a: &TupleArena<StringBuffer>,
    b: StringView,
    arena_b: &TupleArena<StringBuffer>,
) -> bool {
    if a.len != b.len || a.prefix_bytes() != b.prefix_bytes() {
        return false;
    }
    if a.is_inline() {
        a.eq_inline(&b)
    } else {
        eq_bytes_fast(arena_a.view_bytes(&a), arena_b.view_bytes(&b))
    }
}

/// Writes a 12-byte `(page, offset, len)` Variant descriptor into a row slot.
#[inline(always)]
pub(crate) fn write_variant_ref(slot: &mut [u8], off: usize, (page, offset, len): (u32, u32, u32)) {
    slot[off..off + 4].copy_from_slice(&page.to_le_bytes());
    slot[off + 4..off + 8].copy_from_slice(&offset.to_le_bytes());
    slot[off + 8..off + 12].copy_from_slice(&len.to_le_bytes());
}

/// Rebases the page index of a 12-byte Variant descriptor stored in a row slot.
#[inline(always)]
pub(crate) fn rebase_variant_ref(slot: &mut [u8], off: usize, page_base: u32) {
    let page = u32::from_le_bytes(slot[off..off + 4].try_into().unwrap());
    slot[off..off + 4].copy_from_slice(&(page + page_base).to_le_bytes());
}

#[inline]
pub(crate) fn variant_bytes<'a>(row: &[u8], off: usize, pages: &'a [Vec<u8>]) -> &'a [u8] {
    let word = |i: usize| u32::from_le_bytes(row[i..i + 4].try_into().unwrap()) as usize;
    let start = word(off + 4);
    &pages[word(off)][start..start + word(off + 8)]
}
