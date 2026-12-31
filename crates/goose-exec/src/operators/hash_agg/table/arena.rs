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

//! Zero-copy input slab adoption and adaptive tail-page string/variant arena for hash aggregation.

use crate::operators::hash_agg::Arc;
use crate::operators::hash_agg::table::MAX_ADOPTED_INPUT_GROUPS;
use crate::operators::hash_agg::table::MAX_ADOPTED_INPUT_SLAB_BYTES;
use crate::operators::hash_agg::table::SharedSlabs;
use crate::operators::hash_agg::table::StringBuffer;
use crate::operators::hash_agg::table::StringView;
use crate::operators::hash_agg::table::Weak;
pub use crate::primitives::tuple_arena::MAX_UTF8_PAGE_BYTES;
pub use crate::primitives::tuple_arena::MIN_UTF8_PAGE_BYTES;
#[cfg(feature = "test-utils")]
pub use crate::primitives::tuple_arena::PagedRowBlocks;
use crate::primitives::tuple_arena::StringSlabIndex;
pub use crate::primitives::tuple_arena::TupleArena;
use crate::primitives::tuple_arena::rebase_string_view;
use crate::primitives::tuple_arena::shared_arc_buffers_bytes;
use crate::primitives::tuple_arena::string_buffers_total_bytes;

#[derive(Default)]
pub struct StringArena {
    pages: TupleArena<StringBuffer>,
    /// Shared input `Arc<Vec<StringBuffer>>` groups adopted zero-copy from
    /// repeated upstream batches. Holding the `Arc` pins its identity against
    /// allocator ABA reuse while the inner `StringBuffer`s are already retained
    /// in `self.buffers`.
    pub adopted_inputs: Vec<(Arc<Vec<StringBuffer>>, u32)>,
    /// Weak handles to recently seen input `Arc<Vec<StringBuffer>>`s with their slice pointer
    /// and copied-byte counters, so multi-column string tables track each column's recurring
    /// slab independently without clobbering each other and without per-row atomic `Weak::upgrade`
    /// contention on the hot insert path.
    recent_inputs: Vec<(Weak<Vec<StringBuffer>>, usize, usize)>,
    // Once distinct inserts justify retaining this batch, the rest of its
    // out-of-line keys can point directly into the original buffers.
    adopt_after: Option<usize>,
    retained_input_bytes: usize,
    slab_index: StringSlabIndex,
    active_batch: Option<(Arc<Vec<StringBuffer>>, u32)>,
    has_external_slabs: bool,
}

impl std::ops::Deref for StringArena {
    type Target = TupleArena<StringBuffer>;

    fn deref(&self) -> &Self::Target {
        &self.pages
    }
}

impl std::ops::DerefMut for StringArena {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.pages
    }
}

impl StringArena {
    pub fn allocated_bytes(&self, slabs: &mut SharedSlabs) -> usize {
        let mut bytes = self.slab_index.map_allocated_bytes()
            + self.pages.allocated_bytes(slabs)
            + self.recent_inputs.capacity() * size_of::<(Weak<Vec<StringBuffer>>, usize, usize)>()
            + self.adopted_inputs.capacity() * size_of::<(Arc<Vec<StringBuffer>>, u32)>();
        for input in self
            .adopted_inputs
            .iter()
            .chain(self.active_batch.iter())
            .map(|(arc, _)| arc)
        {
            bytes += shared_arc_buffers_bytes(input, slabs);
        }
        bytes
    }

    /// Adopts `source.buffers` and returns `(base_buf_idx, prev_len_for_rollback)`.
    /// If `source.buffers` already appears contiguously in `self.buffers`, reuses
    /// that existing slice without duplicating handles or sealing `self.tail`.
    pub(crate) fn adopt(&mut self, source: &Self) -> (u32, usize) {
        debug_assert!(source.tail.is_empty());
        let prev_len = self.buffers.len();
        if source.buffers.is_empty() {
            return (0, prev_len);
        }
        if let Some(pos) = self
            .slab_index
            .find_contiguous(&self.pages.buffers, &source.buffers)
        {
            return (pos, prev_len);
        }
        self.seal();
        let prev_len = self.buffers.len();
        let base = u32::try_from(prev_len).expect("too many string buffers");
        self.buffers.extend_from_slice(&source.buffers);
        self.has_external_slabs |= source.has_external_slabs;
        (base, prev_len)
    }

    pub(crate) fn rollback_adoption(&mut self, len: usize) {
        self.buffers.truncate(len);
        self.slab_index.truncate(len);
    }

    pub(crate) fn adopt_for_split(&mut self, source: &Self) -> u32 {
        let (base, _) = self.adopt(source);
        for (arc, src_base) in &source.adopted_inputs {
            if self.adopted_inputs.len() < MAX_ADOPTED_INPUT_GROUPS {
                let rebased = src_base.checked_add(base).expect("too many string buffers");
                self.adopted_inputs.push((Arc::clone(arc), rebased));
            }
        }
        base
    }

    /// Headroom budget for adaptive page sizing and zero-copy input slab adoption.
    pub(crate) fn headroom(pool: Option<&crate::MemoryPool>) -> usize {
        TupleArena::<StringBuffer>::headroom(pool)
    }

    pub fn adopt_from_other_column(&mut self, other: &mut Self) {
        other.seal();
        if other.buffers.is_empty() {
            return;
        }
        let (base, _) = self.adopt(other);
        for (arc, src_base) in other.adopted_inputs.drain(..) {
            if self.adopted_inputs.len() < MAX_ADOPTED_INPUT_GROUPS
                && !self
                    .adopted_inputs
                    .iter()
                    .any(|(existing, _)| Arc::ptr_eq(existing, &arc))
            {
                let rebased = src_base.checked_add(base).expect("too many string buffers");
                self.adopted_inputs.push((arc, rebased));
            }
        }
        other.pages.clear();
        other.slab_index.clear();
        other.retained_input_bytes = 0;
        other.active_batch = None;
        other.recent_inputs.clear();
    }

    /// Prepares zero-copy adoption for a batch's backing `Arc<Vec<StringBuffer>>`.
    /// Called once per batch (not per row). Returns `Some(base)` when out-of-line
    /// views from `input_buffers` can be stored via `rebase_string_view(view, base)`
    /// with zero byte copies.
    pub fn prepare_shared_input(
        &mut self,
        input_buffers: &Arc<Vec<StringBuffer>>,
        large_slab_headroom: usize,
    ) -> Option<u32> {
        self.adopt_after = None;
        if input_buffers.is_empty() {
            self.active_batch = None;
            return None;
        }
        if let Some((active, base)) = &self.active_batch
            && Arc::ptr_eq(active, input_buffers)
        {
            return Some(*base);
        }
        self.active_batch = None;
        let cached_base = self
            .adopted_inputs
            .iter()
            .find_map(|(arc, base)| Arc::ptr_eq(arc, input_buffers).then_some(*base));
        if let Some(base) = cached_base.or_else(|| {
            self.has_external_slabs
                .then(|| {
                    self.slab_index
                        .find_contiguous(&self.pages.buffers, input_buffers)
                })
                .flatten()
        }) {
            self.active_batch = Some((input_buffers.clone(), base));
            return Some(base);
        }
        let target_ptr = Arc::as_ptr(input_buffers);
        let slice_ptr = input_buffers.as_slice().as_ptr() as usize;
        let existing_pos = self
            .recent_inputs
            .iter()
            .position(|(w, _, _)| std::ptr::eq(w.as_ptr(), target_ptr) && w.strong_count() > 0);
        let (repeated, copied_bytes) = match existing_pos {
            Some(pos) => {
                let mut entry = self.recent_inputs.remove(pos);
                entry.1 = slice_ptr;
                let copied = entry.2;
                self.recent_inputs.push(entry);
                (true, copied)
            }
            None => {
                if self.recent_inputs.len() >= MAX_ADOPTED_INPUT_GROUPS {
                    if let Some(dead) = self
                        .recent_inputs
                        .iter()
                        .position(|(w, _, _)| w.strong_count() == 0)
                    {
                        self.recent_inputs.remove(dead);
                    } else {
                        self.recent_inputs.remove(0);
                    }
                }
                self.recent_inputs
                    .push((Arc::downgrade(input_buffers), slice_ptr, 0));
                (false, 0)
            }
        };
        if large_slab_headroom == 0 {
            return None;
        }
        let bytes = string_buffers_total_bytes(input_buffers);
        if bytes > large_slab_headroom
            || self.retained_input_bytes.saturating_add(bytes)
                > large_slab_headroom.saturating_mul(2)
        {
            return None;
        }
        if large_slab_headroom == usize::MAX
            && bytes <= MAX_ADOPTED_INPUT_SLAB_BYTES
            && self.adopted_inputs.len() < MAX_ADOPTED_INPUT_GROUPS
        {
            return repeated.then(|| self.adopt_batch(input_buffers, bytes));
        }
        let density = if large_slab_headroom == usize::MAX {
            4
        } else {
            2
        };
        let threshold = bytes.div_ceil(density);
        if copied_bytes >= threshold {
            return Some(self.adopt_batch(input_buffers, bytes));
        }
        self.adopt_after = Some(threshold);
        None
    }

    fn adopt_batch(&mut self, input: &Arc<Vec<StringBuffer>>, bytes: usize) -> u32 {
        self.seal();
        let base = u32::try_from(self.buffers.len()).expect("too many string buffers");
        self.buffers.extend_from_slice(input);
        if self.adopted_inputs.len() < MAX_ADOPTED_INPUT_GROUPS {
            self.adopted_inputs.push((input.clone(), base));
        }
        self.retained_input_bytes = self.retained_input_bytes.saturating_add(bytes);
        self.active_batch = Some((input.clone(), base));
        self.adopt_after = None;
        self.has_external_slabs = true;
        base
    }

    #[inline]
    pub fn store_bytes(&mut self, bytes: &[u8]) -> StringView {
        self.store_bytes_paged(bytes, MAX_UTF8_PAGE_BYTES)
    }

    #[inline]
    pub fn store_bytes_paged(&mut self, bytes: &[u8], page_bytes: usize) -> StringView {
        self.pages
            .push_view(bytes, page_bytes)
            .expect("validated group key fits a string view")
    }

    #[inline]
    pub fn store_view(
        &mut self,
        input: StringView,
        buffers: &[StringBuffer],
        adopted_base: Option<u32>,
    ) -> StringView {
        self.store_view_paged(input, buffers, adopted_base, MAX_UTF8_PAGE_BYTES)
    }

    #[inline]
    pub fn store_view_paged(
        &mut self,
        input: StringView,
        buffers: &[StringBuffer],
        adopted_base: Option<u32>,
        page_bytes: usize,
    ) -> StringView {
        if input.is_inline() {
            input
        } else if let Some(base) = adopted_base {
            let (src_idx, _) = input.out_of_line_loc();
            let dst_idx = src_idx.checked_add(base).expect("too many string buffers") as usize;
            if self
                .buffers
                .get(dst_idx)
                .is_some_and(|dst| dst.identity_key() == buffers[src_idx as usize].identity_key())
            {
                rebase_string_view(input, base)
            } else {
                self.store_bytes_paged(input.as_bytes(buffers), page_bytes)
            }
        } else {
            if let Some((active, base)) = &self.active_batch
                && std::ptr::eq(active.as_slice(), buffers)
            {
                return rebase_string_view(input, *base);
            }
            if let Some((weak, slice_ptr, copied)) = self.recent_inputs.last_mut()
                && *slice_ptr == buffers.as_ptr() as usize
            {
                if let Some(min) = self.adopt_after
                    && *copied >= min
                    && let Some(active) = weak.upgrade()
                    && std::ptr::eq(active.as_slice(), buffers)
                {
                    let bytes = string_buffers_total_bytes(&active);
                    return rebase_string_view(input, self.adopt_batch(&active, bytes));
                }
                *copied = copied.saturating_add(input.len as usize);
            }
            self.store_bytes_paged(input.as_bytes(buffers), page_bytes)
        }
    }

    pub fn finish(&mut self) -> Arc<Vec<StringBuffer>> {
        if self.tail.capacity() - self.tail.len() > MIN_UTF8_PAGE_BYTES {
            self.tail.shrink_to_fit();
        }
        let buffers = self.pages.finish();
        self.adopted_inputs.clear();
        self.retained_input_bytes = 0;
        self.adopt_after = None;
        self.slab_index.reset();
        self.recent_inputs.clear();
        self.active_batch = None;
        self.has_external_slabs = false;
        Arc::new(buffers)
    }
}
