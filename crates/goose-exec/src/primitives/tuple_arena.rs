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

//! Shared paged row-block storage, append-only variable-length byte arenas,
//! memory-quota accounting, and row-to-columnar gather kernels for hash
//! aggregation and hash join operators.
//!
//! The table reservation covers operator-owned arenas and row blocks, including
//! adopted slabs. Standalone arenas or row blocks can instead own their own
//! `MemoryReservation` charge and admit capacity atomically before growth.

use std::sync::Arc;

use goose_ir::DataType;
use goose_vector::BinaryView;
use goose_vector::BinaryViewBuilder;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::StringBuffer;
use goose_vector::StringView;
use goose_vector::StringViewBuilder;
use goose_vector::VariantVectorBuilder;
use goose_vector::Vector;

use crate::ExecError;
use crate::MemoryPool;
use crate::MemoryReservation;
use crate::memory_pool::SharedSlabs;
use crate::operators::row_layout::PagedRowGeometry;
use crate::operators::row_layout::RowColKind;
pub(crate) use crate::operators::row_layout::read_bit;
use crate::operators::row_layout::read_string_view_at;
pub(crate) use crate::operators::row_layout::set_bit;

pub const MIN_UTF8_PAGE_BYTES: usize = 64 * 1024;
pub const MAX_UTF8_PAGE_BYTES: usize = 1024 * 1024;

#[inline]
pub(crate) const fn bitmap_bytes(columns: usize) -> usize {
    columns.div_ceil(8)
}

#[inline]
pub(crate) fn bit_location(col: usize) -> (usize, u8) {
    (col >> 3, 1 << (col & 7))
}

#[inline]
pub(crate) fn write_bit(row: &mut [u8], col: usize, value: bool) {
    if value {
        set_bit(row, col);
    } else {
        clear_bit(row, col);
    }
}

#[inline]
fn clear_bit(row: &mut [u8], col: usize) {
    let (byte, mask) = bit_location(col);
    row[byte] &= !mask;
}

#[inline(always)]
fn slot_is_valid<const VALID_BIT_IS_ONE: bool>(row: &[u8], slot: usize) -> bool {
    read_bit(row, slot) == VALID_BIT_IS_ONE
}

/// Sealed pages are either shareable string buffers or owned Variant bytes.
/// The open tail has index `buffers.len()`. Only copied pages drive growth.
pub struct TupleArena<B> {
    pub buffers: Vec<B>,
    pub tail: Vec<u8>,
    owned_pages: u32,
    charge: Option<Box<MemoryReservation>>,
}

impl<B> Default for TupleArena<B> {
    fn default() -> Self {
        Self::new()
    }
}

impl<B> TupleArena<B> {
    pub fn new() -> Self {
        Self::with_pool(None)
    }

    pub fn with_pool(pool: Option<Arc<MemoryPool>>) -> Self {
        Self {
            buffers: Vec::new(),
            tail: Vec::new(),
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
        self.tail = Vec::new();
        self.owned_pages = 0;
        if let Some(charge) = &mut self.charge {
            charge.clear();
        }
    }
}

impl<B: From<Vec<u8>>> TupleArena<B> {
    pub fn seal(&mut self) {
        if self.tail.capacity() != 0 {
            self.buffers.push(std::mem::take(&mut self.tail).into());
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
        let rollover = !self.tail.is_empty() && bytes.len() > limit.saturating_sub(self.tail.len());
        let index = self.buffers.len() + usize::from(rollover);
        let page =
            u32::try_from(index).map_err(|_| ExecError::overflow("Too many tuple arena pages"))?;
        let offset = if rollover { 0 } else { self.tail.len() };
        // An empty raw value still needs a page that will survive sealing.
        let needed = (offset + bytes.len()).max(1);
        if rollover || needed > self.tail.capacity() {
            self.grow(rollover, needed, limit)?;
        }
        self.tail.extend_from_slice(bytes);
        Ok((page, offset as u32, len))
    }

    fn grow(&mut self, rollover: bool, needed: usize, limit: usize) -> exn::Result<(), ExecError> {
        // Start small for sparse partitions, then grow in 16 KiB steps.
        // Established arenas allocate a full page on the first append.
        let old = if rollover { 0 } else { self.tail.capacity() };
        let sealed = self.owned_pages.saturating_add(u32::from(rollover));
        let target = if old == 0 && sealed >= 2 {
            limit
        } else if old >= 16 * 1024 {
            needed.next_multiple_of(16 * 1024).min(limit)
        } else {
            (old * 2).min(limit)
        };
        let capacity = target.max(needed);
        if let Some(charge) = &mut self.charge {
            // Include the pending tail's directory entry so seal is infallible.
            let entries = self.buffers.len() + usize::from(rollover) + 1;
            let current = self.buffers.capacity();
            let next = if entries > current {
                entries.max(current * 2)
            } else {
                current
            };
            charge.try_grow(capacity - old + (next - current) * size_of::<B>())?;
            self.buffers.reserve_exact(next - self.buffers.len());
        }
        if rollover {
            self.seal();
        }
        self.tail.reserve_exact(capacity - self.tail.len());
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

    pub fn allocated_bytes(&self, slabs: &mut SharedSlabs) -> usize {
        self.tail.capacity()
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

/// Fixed-width row slots stored across power-of-two sized pages (`PagedRowGeometry`).
///
/// Serves both incremental single-row allocation (hash aggregation group keys) and
/// pre-sized batch/parallel page materialization (hash join build payloads), with
/// optional standalone `MemoryReservation` admission for atomic incremental growth.
pub struct PagedRowBlocks {
    pages: Vec<Vec<u8>>,
    len: usize,
    charge: Option<Box<MemoryReservation>>,
    row_width: u32,
    page_shift: u32,
}

impl PagedRowBlocks {
    pub(crate) fn new(geom: PagedRowGeometry) -> Self {
        Self::with_pool(geom, None)
    }

    pub(crate) fn with_pool(geom: PagedRowGeometry, pool: Option<Arc<MemoryPool>>) -> Self {
        debug_assert_eq!(1usize << geom.page_shift, geom.rows_per_page);
        debug_assert_eq!(geom.page_mask, geom.rows_per_page - 1);
        let row_width = u32::try_from(geom.row_width).expect("row width exceeds u32::MAX");
        Self {
            pages: Vec::new(),
            len: 0,
            charge: pool.map(|p| Box::new(MemoryReservation::new(Some(p), "PagedRowBlocks"))),
            row_width,
            page_shift: geom.page_shift,
        }
    }

    /// Constructs a standalone paged row block store from a raw byte width and optional pool.
    #[cfg(feature = "test-utils")]
    pub fn with_row_width_and_pool(
        raw_width: usize,
        round_down: bool,
        pool: Option<Arc<MemoryPool>>,
    ) -> Self {
        Self::with_pool(PagedRowGeometry::compute(raw_width, round_down), pool)
    }

    pub(crate) fn from_pages(geom: PagedRowGeometry, pages: Vec<Vec<u8>>, len: usize) -> Self {
        debug_assert_eq!(1usize << geom.page_shift, geom.rows_per_page);
        debug_assert_eq!(geom.page_mask, geom.rows_per_page - 1);
        let row_width = u32::try_from(geom.row_width).expect("row width exceeds u32::MAX");
        Self {
            pages,
            len,
            charge: None,
            row_width,
            page_shift: geom.page_shift,
        }
    }

    #[inline(always)]
    pub(crate) fn row_width(&self) -> usize {
        self.row_width as usize
    }

    #[inline(always)]
    fn rows_per_page(&self) -> usize {
        1usize << self.page_shift
    }

    #[inline(always)]
    fn page_mask(&self) -> usize {
        self.rows_per_page() - 1
    }

    /// Allocates zeroed fixed-size pages covering page indices `p_start..p_end` of `total_rows`.
    pub(crate) fn alloc_page_range(
        geom: PagedRowGeometry,
        p_start: usize,
        p_end: usize,
        total_rows: usize,
    ) -> Vec<Vec<u8>> {
        let mut local_pages = Vec::with_capacity(p_end - p_start);
        for page_idx in p_start..p_end {
            let p_rows = (total_rows - page_idx * geom.rows_per_page).min(geom.rows_per_page);
            local_pages.push(vec![0u8; p_rows * geom.row_width]);
        }
        local_pages
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.len
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[inline]
    pub(crate) fn pages(&self) -> &[Vec<u8>] {
        &self.pages
    }

    #[inline(always)]
    pub fn row_bytes(&self, row: usize) -> &[u8] {
        let rw = self.row_width();
        let page = row >> self.page_shift;
        let off = (row & self.page_mask()) * rw;
        &self.pages[page][off..off + rw]
    }

    #[inline]
    pub fn allocated_bytes(&self) -> usize {
        paged_bytes_allocated(&self.pages, self.pages.capacity())
    }

    #[cfg(feature = "test-utils")]
    pub fn clear(&mut self) {
        self.pages = Vec::new();
        self.len = 0;
        if let Some(charge) = &mut self.charge {
            charge.clear();
        }
    }

    /// Pre-allocates page capacity for `extra` additional rows (operator-owned reservation path).
    pub fn reserve(&mut self, extra: usize) {
        debug_assert!(self.charge.is_none());
        if extra == 0 {
            return;
        }
        let target_rows = self.len.saturating_add(extra);
        let rpp = self.rows_per_page();
        let rw = self.row_width();
        let needed_pages = target_rows.div_ceil(rpp);
        if self.pages.len() < needed_pages {
            self.pages.reserve(needed_pages - self.pages.len());
        }
        if !self.pages.is_empty() {
            let page_idx = self.pages.len() - 1;
            let last = &mut self.pages[page_idx];
            let page_rows = target_rows.saturating_sub(page_idx * rpp).min(rpp);
            let want_bytes = page_rows * rw;
            if last.capacity() < want_bytes {
                last.reserve_exact(want_bytes - last.len());
            }
        }
        while self.pages.len() < needed_pages {
            let page_idx = self.pages.len();
            let page_rows = target_rows.saturating_sub(page_idx * rpp).min(rpp);
            self.pages.push(Vec::with_capacity(page_rows * rw));
        }
    }

    /// Atomically admits and reserves capacity for `extra` additional rows against `self.charge`.
    #[cfg(feature = "test-utils")]
    pub fn try_reserve(&mut self, extra: usize) -> exn::Result<(), ExecError> {
        if extra == 0 {
            return Ok(());
        }
        let target_rows = self.len.saturating_add(extra);
        let rpp = self.rows_per_page();
        let rw = self.row_width();
        let needed_pages = target_rows.div_ceil(rpp);
        let cur_dir_cap = self.pages.capacity();
        let next_dir_cap = if needed_pages > cur_dir_cap {
            needed_pages.max(cur_dir_cap * 2)
        } else {
            cur_dir_cap
        };
        let mut growth_bytes = (next_dir_cap - cur_dir_cap).saturating_mul(size_of::<Vec<u8>>());
        if !self.pages.is_empty() {
            let page_idx = self.pages.len() - 1;
            let last = &self.pages[page_idx];
            let page_rows = target_rows.saturating_sub(page_idx * rpp).min(rpp);
            let want_bytes = page_rows * rw;
            if last.capacity() < want_bytes {
                growth_bytes = growth_bytes.saturating_add(want_bytes - last.capacity());
            }
        }
        for page_idx in self.pages.len()..needed_pages {
            let page_rows = target_rows.saturating_sub(page_idx * rpp).min(rpp);
            growth_bytes = growth_bytes.saturating_add(page_rows * rw);
        }
        if let Some(charge) = &mut self.charge
            && growth_bytes > 0
        {
            charge.try_grow(growth_bytes)?;
        }
        if next_dir_cap > cur_dir_cap {
            self.pages.reserve_exact(next_dir_cap - self.pages.len());
        }
        if !self.pages.is_empty() {
            let page_idx = self.pages.len() - 1;
            let last = &mut self.pages[page_idx];
            let page_rows = target_rows.saturating_sub(page_idx * rpp).min(rpp);
            let want_bytes = page_rows * rw;
            if last.capacity() < want_bytes {
                last.reserve_exact(want_bytes - last.len());
            }
        }
        while self.pages.len() < needed_pages {
            let page_idx = self.pages.len();
            let page_rows = target_rows.saturating_sub(page_idx * rpp).min(rpp);
            self.pages.push(Vec::with_capacity(page_rows * rw));
        }
        Ok(())
    }

    /// Appends one zero-initialized row slot using smooth initial page growth.
    #[inline]
    pub(crate) fn alloc_row(&mut self) -> &mut [u8] {
        debug_assert!(self.charge.is_none());
        let rpp = self.rows_per_page();
        let rw = self.row_width();
        let page_idx = self.len >> self.page_shift;
        if page_idx == self.pages.len() {
            let cap_rows = if page_idx <= 1 { rpp.min(16) } else { rpp };
            self.pages.push(Vec::with_capacity(cap_rows * rw));
        }
        let page = &mut self.pages[page_idx];
        let off = page.len();
        if off + rw > page.capacity() {
            let max_bytes = rpp * rw;
            let next_cap = (page.capacity() * 2).max(16 * rw).min(max_bytes);
            page.reserve_exact(next_cap - off);
        }
        page.resize(off + rw, 0);
        self.len += 1;
        &mut page[off..off + rw]
    }

    /// Atomically admits capacity against `self.charge` before appending a zeroed row slot.
    #[cfg(feature = "test-utils")]
    pub fn try_alloc_row(&mut self) -> exn::Result<&mut [u8], ExecError> {
        let rpp = self.rows_per_page();
        let rw = self.row_width();
        let page_idx = self.len >> self.page_shift;
        if page_idx == self.pages.len() {
            let cap_rows = if page_idx <= 1 { rpp.min(16) } else { rpp };
            let page_cap = cap_rows * rw;
            let cur_dir_cap = self.pages.capacity();
            let next_dir_cap = if self.pages.len() == cur_dir_cap {
                (cur_dir_cap * 2).max(4)
            } else {
                cur_dir_cap
            };
            let growth =
                page_cap.saturating_add((next_dir_cap - cur_dir_cap) * size_of::<Vec<u8>>());
            if let Some(charge) = &mut self.charge {
                charge.try_grow(growth)?;
            }
            if next_dir_cap > cur_dir_cap {
                self.pages.reserve_exact(next_dir_cap - self.pages.len());
            }
            self.pages.push(Vec::with_capacity(page_cap));
        } else {
            let page = &self.pages[page_idx];
            let off = page.len();
            let old_cap = page.capacity();
            if off + rw > old_cap {
                let max_bytes = rpp * rw;
                let next_cap = (old_cap * 2).max(16 * rw).min(max_bytes).max(off + rw);
                if let Some(charge) = &mut self.charge {
                    charge.try_grow(next_cap - old_cap)?;
                }
                self.pages[page_idx].reserve_exact(next_cap - off);
            }
        }
        let page = &mut self.pages[page_idx];
        let off = page.len();
        page.resize(off + rw, 0);
        self.len += 1;
        Ok(&mut page[off..off + rw])
    }

    /// Visits contiguous byte slices covering row range `start..end` page-by-page.
    #[inline(always)]
    pub(crate) fn for_each_page_slice<E>(
        &self,
        start: usize,
        end: usize,
        mut f: impl FnMut(&[u8]) -> Result<(), E>,
    ) -> Result<(), E> {
        let rpp = self.rows_per_page();
        let rw = self.row_width();
        let shift = self.page_shift;
        let mask = self.page_mask();
        let mut gid = start;
        while gid < end {
            let page_idx = gid >> shift;
            let in_page = gid & mask;
            let take = (end - gid).min(rpp - in_page);
            let bytes = &self.pages[page_idx][in_page * rw..(in_page + take) * rw];
            f(bytes)?;
            gid += take;
        }
        Ok(())
    }

    /// Resolves dense `row_ids` into L1-resident row-slot slices.
    #[inline(always)]
    pub(crate) fn resolve_row_ptrs<'a>(&'a self, row_ids: &[u32], out: &mut [&'a [u8]]) {
        let rw = self.row_width();
        let shift = self.page_shift;
        let mask = self.page_mask();
        for (dst, &r) in out.iter_mut().zip(row_ids) {
            let ru = r as usize;
            let off = (ru & mask) * rw;
            *dst = &self.pages[ru >> shift][off..off + rw];
        }
    }

    /// Resolves nullable `row_ids` (with `null_sentinel` mapped to `None`) into row-slot slices.
    #[inline(always)]
    pub(crate) fn resolve_opt_row_ptrs<'a>(
        &'a self,
        row_ids: &[u32],
        null_sentinel: u32,
        out: &mut [Option<&'a [u8]>],
    ) {
        let rw = self.row_width();
        let shift = self.page_shift;
        let mask = self.page_mask();
        for (dst, &r) in out.iter_mut().zip(row_ids) {
            *dst = if r == null_sentinel {
                None
            } else {
                let ru = r as usize;
                let off = (ru & mask) * rw;
                Some(&self.pages[ru >> shift][off..off + rw])
            };
        }
    }
}

/// Column location and nullability metadata for [`ColumnGatherer`].
#[derive(Clone, Copy)]
pub(crate) struct GatherColSpec {
    pub(crate) slot: usize,
    pub(crate) off: usize,
    pub(crate) nullable: bool,
}

/// Variant payload storage backing for [`ColumnGatherer`].
#[derive(Clone, Copy)]
pub(crate) enum VariantBacking<'a> {
    /// 12-byte `(page, off, len)` descriptors indexing owned byte pages (`TupleContainer`).
    IndexedPages(&'a [Vec<u8>]),
    /// 16-byte `StringView` descriptors indexing shared `StringBuffer` pages (`RowTupleStore`).
    StringViews(&'a [StringBuffer]),
}

/// Columnar builder that gathers typed values out of fixed-width row slots.
///
/// Shared by both `TupleContainer::gather_columns` (dense and outer-join nullable
/// 64-row blocks, with shared or repacked variable-length slabs) and
/// `RowTupleStore::emit_slice` (contiguous page-range emission).
pub(crate) enum ColumnGatherer {
    Null {
        len: usize,
    },
    Boolean {
        values: MutableBitmap,
        nulls: Option<MutableBitmap>,
    },

    Int8 {
        values: MutableBuffer<i8>,
        nulls: Option<MutableBitmap>,
    },
    Int16 {
        values: MutableBuffer<i16>,
        nulls: Option<MutableBitmap>,
    },
    Int32 {
        values: MutableBuffer<i32>,
        nulls: Option<MutableBitmap>,
    },
    Int64 {
        values: MutableBuffer<i64>,
        nulls: Option<MutableBitmap>,
    },

    UInt8 {
        values: MutableBuffer<u8>,
        nulls: Option<MutableBitmap>,
    },
    UInt16 {
        values: MutableBuffer<u16>,
        nulls: Option<MutableBitmap>,
    },
    UInt32 {
        values: MutableBuffer<u32>,
        nulls: Option<MutableBitmap>,
    },
    UInt64 {
        values: MutableBuffer<u64>,
        nulls: Option<MutableBitmap>,
    },

    Float32 {
        values: MutableBuffer<f32>,
        nulls: Option<MutableBitmap>,
    },
    Float64 {
        values: MutableBuffer<f64>,
        nulls: Option<MutableBitmap>,
    },

    Date32 {
        values: MutableBuffer<i32>,
        nulls: Option<MutableBitmap>,
    },
    TimestampMicros {
        values: MutableBuffer<i64>,
        nulls: Option<MutableBitmap>,
    },
    Decimal128 {
        values: MutableBuffer<i128>,
        precision: u8,
        scale: i8,
        nulls: Option<MutableBitmap>,
    },

    Utf8Shared {
        views: MutableBuffer<StringView>,
        nulls: Option<MutableBitmap>,
    },
    Utf8Repack {
        builder: StringViewBuilder,
    },
    BinaryShared {
        views: MutableBuffer<BinaryView>,
        nulls: Option<MutableBitmap>,
    },
    BinaryRepack {
        builder: BinaryViewBuilder,
    },
    Variant {
        builder: VariantVectorBuilder,
    },
}

impl ColumnGatherer {
    pub(crate) fn new(kind: RowColKind, cap: usize, nullable: bool, share_slabs: bool) -> Self {
        let nulls = || nullable.then(|| MutableBitmap::with_capacity(cap));
        match kind {
            RowColKind::Null => Self::Null { len: 0 },
            RowColKind::Boolean => Self::Boolean {
                values: MutableBitmap::with_capacity(cap),
                nulls: nulls(),
            },
            RowColKind::Int8 => Self::Int8 {
                values: MutableBuffer::with_capacity(cap),
                nulls: nulls(),
            },
            RowColKind::Int16 => Self::Int16 {
                values: MutableBuffer::with_capacity(cap),
                nulls: nulls(),
            },
            RowColKind::Int32 => Self::Int32 {
                values: MutableBuffer::with_capacity(cap),
                nulls: nulls(),
            },
            RowColKind::Int64 => Self::Int64 {
                values: MutableBuffer::with_capacity(cap),
                nulls: nulls(),
            },
            RowColKind::UInt8 => Self::UInt8 {
                values: MutableBuffer::with_capacity(cap),
                nulls: nulls(),
            },
            RowColKind::UInt16 => Self::UInt16 {
                values: MutableBuffer::with_capacity(cap),
                nulls: nulls(),
            },
            RowColKind::UInt32 => Self::UInt32 {
                values: MutableBuffer::with_capacity(cap),
                nulls: nulls(),
            },
            RowColKind::UInt64 => Self::UInt64 {
                values: MutableBuffer::with_capacity(cap),
                nulls: nulls(),
            },
            RowColKind::Float32 => Self::Float32 {
                values: MutableBuffer::with_capacity(cap),
                nulls: nulls(),
            },
            RowColKind::Float64 => Self::Float64 {
                values: MutableBuffer::with_capacity(cap),
                nulls: nulls(),
            },
            RowColKind::Date32 => Self::Date32 {
                values: MutableBuffer::with_capacity(cap),
                nulls: nulls(),
            },
            RowColKind::TimestampMicros => Self::TimestampMicros {
                values: MutableBuffer::with_capacity(cap),
                nulls: nulls(),
            },
            RowColKind::Decimal128 { precision, scale } => Self::Decimal128 {
                values: MutableBuffer::with_capacity(cap),
                precision,
                scale,
                nulls: nulls(),
            },
            RowColKind::Utf8 if share_slabs => Self::Utf8Shared {
                views: MutableBuffer::with_capacity(cap),
                nulls: nulls(),
            },
            RowColKind::Utf8 => Self::Utf8Repack {
                builder: StringViewBuilder::with_capacity(cap),
            },
            RowColKind::Binary if share_slabs => Self::BinaryShared {
                views: MutableBuffer::with_capacity(cap),
                nulls: nulls(),
            },
            RowColKind::Binary => Self::BinaryRepack {
                builder: BinaryViewBuilder::with_capacity(cap),
            },
            RowColKind::Variant => Self::Variant {
                builder: VariantVectorBuilder::with_capacity(cap),
            },
        }
    }

    #[inline(always)]
    pub(crate) fn gather_dense_block<const VALID_BIT_IS_ONE: bool>(
        &mut self,
        rows: &[&[u8]],
        col: GatherColSpec,
        var_bufs: &[StringBuffer],
        variant_backing: VariantBacking<'_>,
    ) -> exn::Result<(), goose_vector::VectorError> {
        self.gather_rows_iter::<VALID_BIT_IS_ONE, _>(
            rows.iter().copied(),
            col,
            var_bufs,
            variant_backing,
        )
    }

    #[inline(always)]
    pub(crate) fn gather_contiguous_slice<const VALID_BIT_IS_ONE: bool>(
        &mut self,
        page_bytes: &[u8],
        row_width: usize,
        col: GatherColSpec,
        var_bufs: &[StringBuffer],
        variant_backing: VariantBacking<'_>,
    ) -> exn::Result<(), goose_vector::VectorError> {
        self.gather_rows_iter::<VALID_BIT_IS_ONE, _>(
            page_bytes.chunks_exact(row_width),
            col,
            var_bufs,
            variant_backing,
        )
    }

    #[inline(always)]
    fn gather_rows_iter<'a, const VALID_BIT_IS_ONE: bool, I>(
        &mut self,
        rows: I,
        col: GatherColSpec,
        var_bufs: &[StringBuffer],
        variant_backing: VariantBacking<'_>,
    ) -> exn::Result<(), goose_vector::VectorError>
    where
        I: ExactSizeIterator<Item = &'a [u8]>,
    {
        let GatherColSpec {
            slot,
            off,
            nullable: col_nullable,
        } = col;
        macro_rules! gather_prim {
            ($values:expr, $nulls:expr, $ty:ty, $w:expr) => {{
                if !col_nullable {
                    for row in rows {
                        $values.push(<$ty>::from_le_bytes(row[off..off + $w].try_into().unwrap()));
                    }
                } else {
                    let nb = $nulls.as_mut().expect("nullable output bitmap");
                    for row in rows {
                        let valid = slot_is_valid::<VALID_BIT_IS_ONE>(row, slot);
                        nb.push(valid);
                        $values.push(if valid {
                            <$ty>::from_le_bytes(row[off..off + $w].try_into().unwrap())
                        } else {
                            0 as $ty
                        });
                    }
                }
            }};
        }

        match self {
            Self::Null { len } => *len += rows.len(),
            Self::Boolean { values, nulls } => {
                if !col_nullable {
                    for row in rows {
                        values.push(row[off] != 0);
                    }
                } else {
                    let nb = nulls.as_mut().expect("nullable output bitmap");
                    for row in rows {
                        let valid = slot_is_valid::<VALID_BIT_IS_ONE>(row, slot);
                        nb.push(valid);
                        values.push(valid && row[off] != 0);
                    }
                }
            }
            Self::Int8 { values, nulls } => gather_prim!(values, nulls, i8, 1),
            Self::Int16 { values, nulls } => gather_prim!(values, nulls, i16, 2),
            Self::Int32 { values, nulls } | Self::Date32 { values, nulls } => {
                gather_prim!(values, nulls, i32, 4)
            }
            Self::Int64 { values, nulls } | Self::TimestampMicros { values, nulls } => {
                gather_prim!(values, nulls, i64, 8)
            }
            Self::UInt8 { values, nulls } => gather_prim!(values, nulls, u8, 1),
            Self::UInt16 { values, nulls } => gather_prim!(values, nulls, u16, 2),
            Self::UInt32 { values, nulls } => gather_prim!(values, nulls, u32, 4),
            Self::UInt64 { values, nulls } => gather_prim!(values, nulls, u64, 8),
            Self::Float32 { values, nulls } => gather_prim!(values, nulls, f32, 4),
            Self::Float64 { values, nulls } => gather_prim!(values, nulls, f64, 8),
            Self::Decimal128 { values, nulls, .. } => gather_prim!(values, nulls, i128, 16),
            Self::Utf8Shared { views, nulls } => {
                if !col_nullable {
                    for row in rows {
                        views.push(read_string_view_at(row, off));
                    }
                } else {
                    let nb = nulls.as_mut().expect("nullable output bitmap");
                    for row in rows {
                        let valid = slot_is_valid::<VALID_BIT_IS_ONE>(row, slot);
                        nb.push(valid);
                        views.push(if valid {
                            read_string_view_at(row, off)
                        } else {
                            StringView::default()
                        });
                    }
                }
            }
            Self::Utf8Repack { builder } => {
                for row in rows {
                    if col_nullable && !slot_is_valid::<VALID_BIT_IS_ONE>(row, slot) {
                        builder.append_null();
                    } else {
                        let view = read_string_view_at(row, off);
                        builder.append_str(view.as_str(var_bufs));
                    }
                }
            }
            Self::BinaryShared { views, nulls } => {
                if !col_nullable {
                    for row in rows {
                        views.push(BinaryView(read_string_view_at(row, off)));
                    }
                } else {
                    let nb = nulls.as_mut().expect("nullable output bitmap");
                    for row in rows {
                        let valid = slot_is_valid::<VALID_BIT_IS_ONE>(row, slot);
                        nb.push(valid);
                        views.push(if valid {
                            BinaryView(read_string_view_at(row, off))
                        } else {
                            BinaryView::default()
                        });
                    }
                }
            }
            Self::BinaryRepack { builder } => {
                for row in rows {
                    if col_nullable && !slot_is_valid::<VALID_BIT_IS_ONE>(row, slot) {
                        builder.append_null();
                    } else {
                        let view = read_string_view_at(row, off);
                        builder.try_append(view.as_bytes(var_bufs))?;
                    }
                }
            }
            Self::Variant { builder } => match variant_backing {
                VariantBacking::IndexedPages(pages) => {
                    for row in rows {
                        if col_nullable && !slot_is_valid::<VALID_BIT_IS_ONE>(row, slot) {
                            builder.append_null();
                        } else {
                            builder.try_append_variant_bytes(variant_bytes(row, off, pages))?;
                        }
                    }
                }
                VariantBacking::StringViews(buffers) => {
                    for row in rows {
                        if col_nullable && !slot_is_valid::<VALID_BIT_IS_ONE>(row, slot) {
                            builder.append_null();
                        } else {
                            let view = read_string_view_at(row, off);
                            builder.try_append_variant_bytes(view.as_bytes(buffers))?;
                        }
                    }
                }
            },
        }
        Ok(())
    }

    #[inline(always)]
    pub(crate) fn gather_nullable_block<const VALID_BIT_IS_ONE: bool>(
        &mut self,
        rows: &[Option<&[u8]>],
        slot: usize,
        off: usize,
        var_bufs: &[StringBuffer],
        variant_backing: VariantBacking<'_>,
    ) -> exn::Result<(), goose_vector::VectorError> {
        macro_rules! gather_prim_opt {
            ($values:expr, $nulls:expr, $ty:ty, $w:expr) => {{
                let nb = $nulls.as_mut().expect("nullable output bitmap");
                for &maybe_row in rows {
                    match maybe_row {
                        Some(row) if slot_is_valid::<VALID_BIT_IS_ONE>(row, slot) => {
                            nb.push(true);
                            $values
                                .push(<$ty>::from_le_bytes(row[off..off + $w].try_into().unwrap()));
                        }
                        _ => {
                            nb.push(false);
                            $values.push(0 as $ty);
                        }
                    }
                }
            }};
        }

        match self {
            Self::Null { len } => *len += rows.len(),
            Self::Boolean { values, nulls } => {
                let nb = nulls.as_mut().expect("nullable output bitmap");
                for &maybe_row in rows {
                    match maybe_row {
                        Some(row) if slot_is_valid::<VALID_BIT_IS_ONE>(row, slot) => {
                            nb.push(true);
                            values.push(row[off] != 0);
                        }
                        _ => {
                            nb.push(false);
                            values.push(false);
                        }
                    }
                }
            }
            Self::Int8 { values, nulls } => gather_prim_opt!(values, nulls, i8, 1),
            Self::Int16 { values, nulls } => gather_prim_opt!(values, nulls, i16, 2),
            Self::Int32 { values, nulls } | Self::Date32 { values, nulls } => {
                gather_prim_opt!(values, nulls, i32, 4)
            }
            Self::Int64 { values, nulls } | Self::TimestampMicros { values, nulls } => {
                gather_prim_opt!(values, nulls, i64, 8)
            }
            Self::UInt8 { values, nulls } => gather_prim_opt!(values, nulls, u8, 1),
            Self::UInt16 { values, nulls } => gather_prim_opt!(values, nulls, u16, 2),
            Self::UInt32 { values, nulls } => gather_prim_opt!(values, nulls, u32, 4),
            Self::UInt64 { values, nulls } => gather_prim_opt!(values, nulls, u64, 8),
            Self::Float32 { values, nulls } => gather_prim_opt!(values, nulls, f32, 4),
            Self::Float64 { values, nulls } => gather_prim_opt!(values, nulls, f64, 8),
            Self::Decimal128 { values, nulls, .. } => gather_prim_opt!(values, nulls, i128, 16),
            Self::Utf8Shared { views, nulls } => {
                let nb = nulls.as_mut().expect("nullable output bitmap");
                for &maybe_row in rows {
                    match maybe_row {
                        Some(row) if slot_is_valid::<VALID_BIT_IS_ONE>(row, slot) => {
                            nb.push(true);
                            views.push(read_string_view_at(row, off));
                        }
                        _ => {
                            nb.push(false);
                            views.push(StringView::default());
                        }
                    }
                }
            }
            Self::Utf8Repack { builder } => {
                for &maybe_row in rows {
                    match maybe_row {
                        Some(row) if slot_is_valid::<VALID_BIT_IS_ONE>(row, slot) => {
                            let view = read_string_view_at(row, off);
                            builder.append_str(view.as_str(var_bufs));
                        }
                        _ => builder.append_null(),
                    }
                }
            }
            Self::BinaryShared { views, nulls } => {
                let nb = nulls.as_mut().expect("nullable output bitmap");
                for &maybe_row in rows {
                    match maybe_row {
                        Some(row) if slot_is_valid::<VALID_BIT_IS_ONE>(row, slot) => {
                            nb.push(true);
                            views.push(BinaryView(read_string_view_at(row, off)));
                        }
                        _ => {
                            nb.push(false);
                            views.push(BinaryView::default());
                        }
                    }
                }
            }
            Self::BinaryRepack { builder } => {
                for &maybe_row in rows {
                    match maybe_row {
                        Some(row) if slot_is_valid::<VALID_BIT_IS_ONE>(row, slot) => {
                            let view = read_string_view_at(row, off);
                            builder.try_append(view.as_bytes(var_bufs))?;
                        }
                        _ => builder.append_null(),
                    }
                }
            }
            Self::Variant { builder } => match variant_backing {
                VariantBacking::IndexedPages(pages) => {
                    for &maybe_row in rows {
                        match maybe_row {
                            Some(row) if slot_is_valid::<VALID_BIT_IS_ONE>(row, slot) => {
                                builder.try_append_variant_bytes(variant_bytes(row, off, pages))?;
                            }
                            _ => builder.append_null(),
                        }
                    }
                }
                VariantBacking::StringViews(buffers) => {
                    for &maybe_row in rows {
                        match maybe_row {
                            Some(row) if slot_is_valid::<VALID_BIT_IS_ONE>(row, slot) => {
                                let view = read_string_view_at(row, off);
                                builder.try_append_variant_bytes(view.as_bytes(buffers))?;
                            }
                            _ => builder.append_null(),
                        }
                    }
                }
            },
        }
        Ok(())
    }

    pub(crate) fn finish(
        self,
        shared_var_buffers: &Arc<Vec<StringBuffer>>,
    ) -> exn::Result<Vector, goose_vector::VectorError> {
        let freeze_nulls = |nulls: Option<MutableBitmap>| -> Option<Bitmap> {
            nulls.and_then(|mb| {
                let bm = mb.freeze();
                (bm.count_ones() < bm.len()).then_some(bm)
            })
        };
        Ok(match self {
            Self::Null { len } => Vector::new_null(DataType::Null, len),
            Self::Boolean { values, nulls } => Vector::Flat(FlatVector::Boolean {
                values: values.freeze(),
                nulls: freeze_nulls(nulls),
            }),
            Self::Int8 { values, nulls } => Vector::Flat(FlatVector::Int8 {
                values: values.freeze(),
                nulls: freeze_nulls(nulls),
            }),
            Self::Int16 { values, nulls } => Vector::Flat(FlatVector::Int16 {
                values: values.freeze(),
                nulls: freeze_nulls(nulls),
            }),
            Self::Int32 { values, nulls } => Vector::Flat(FlatVector::Int32 {
                values: values.freeze(),
                nulls: freeze_nulls(nulls),
            }),
            Self::Int64 { values, nulls } => Vector::Flat(FlatVector::Int64 {
                values: values.freeze(),
                nulls: freeze_nulls(nulls),
            }),
            Self::UInt8 { values, nulls } => Vector::Flat(FlatVector::UInt8 {
                values: values.freeze(),
                nulls: freeze_nulls(nulls),
            }),
            Self::UInt16 { values, nulls } => Vector::Flat(FlatVector::UInt16 {
                values: values.freeze(),
                nulls: freeze_nulls(nulls),
            }),
            Self::UInt32 { values, nulls } => Vector::Flat(FlatVector::UInt32 {
                values: values.freeze(),
                nulls: freeze_nulls(nulls),
            }),
            Self::UInt64 { values, nulls } => Vector::Flat(FlatVector::UInt64 {
                values: values.freeze(),
                nulls: freeze_nulls(nulls),
            }),
            Self::Float32 { values, nulls } => Vector::Flat(FlatVector::Float32 {
                values: values.freeze(),
                nulls: freeze_nulls(nulls),
            }),
            Self::Float64 { values, nulls } => Vector::Flat(FlatVector::Float64 {
                values: values.freeze(),
                nulls: freeze_nulls(nulls),
            }),
            Self::Date32 { values, nulls } => Vector::Flat(FlatVector::Date32 {
                values: values.freeze(),
                nulls: freeze_nulls(nulls),
            }),
            Self::TimestampMicros { values, nulls } => Vector::Flat(FlatVector::TimestampMicros {
                values: values.freeze(),
                nulls: freeze_nulls(nulls),
            }),
            Self::Decimal128 {
                values,
                precision,
                scale,
                nulls,
            } => Vector::Flat(FlatVector::Decimal128 {
                values: values.freeze(),
                precision,
                scale,
                nulls: freeze_nulls(nulls),
            }),
            Self::Utf8Shared { views, nulls } => Vector::Flat(FlatVector::Utf8 {
                views: views.freeze(),
                buffers: Arc::clone(shared_var_buffers),
                nulls: freeze_nulls(nulls),
                is_ascii: false,
            }),
            Self::Utf8Repack { builder } => Vector::Flat(builder.finish()),
            Self::BinaryShared { views, nulls } => Vector::Flat(FlatVector::Binary {
                views: views.freeze(),
                buffers: Arc::clone(shared_var_buffers),
                nulls: freeze_nulls(nulls),
            }),
            Self::BinaryRepack { builder } => Vector::Flat(builder.finish()),
            Self::Variant { builder } => Vector::Flat(builder.try_finish()?),
        })
    }
}
