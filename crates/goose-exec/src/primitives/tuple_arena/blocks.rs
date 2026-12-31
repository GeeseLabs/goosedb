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

//! Power-of-two paged fixed-width row blocks shared by hash aggregation and hash join stores.

use std::sync::Arc;

#[cfg(feature = "test-utils")]
use crate::ExecError;
use crate::MemoryPool;
use crate::MemoryReservation;
use crate::primitives::tuple_arena::arena::paged_bytes_allocated;
use crate::primitives::tuple_arena::layout::PagedRowGeometry;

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
