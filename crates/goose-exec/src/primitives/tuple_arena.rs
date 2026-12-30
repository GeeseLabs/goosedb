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

//! Append-only byte pages for aggregate keys and join payloads.
//!
//! The table reservation covers operator-owned arenas, including adopted slabs.
//! A standalone arena can instead own its charge and admit capacity before growth.

use std::sync::Arc;

use goose_vector::StringBuffer;
use goose_vector::StringView;

use crate::ExecError;
use crate::MemoryPool;
use crate::MemoryReservation;
use crate::memory_pool::SharedSlabs;
pub(crate) use crate::operators::row_layout::read_bit;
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

#[inline]
pub(crate) fn variant_bytes<'a>(row: &[u8], off: usize, pages: &'a [Vec<u8>]) -> &'a [u8] {
    let word = |i: usize| u32::from_ne_bytes(row[i..i + 4].try_into().unwrap()) as usize;
    let start = word(off + 4);
    &pages[word(off)][start..start + word(off + 8)]
}
