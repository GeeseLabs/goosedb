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
use crate::operators::hash_agg::table::MergeBuffers;
use crate::operators::hash_agg::table::SharedSlabs;
use crate::operators::hash_agg::table::StoredKeyCol;
use crate::operators::hash_agg::table::StringBuffer;
use crate::operators::hash_agg::table::StringView;
use crate::operators::hash_agg::table::VariantRef;
use crate::operators::hash_agg::table::Weak;
pub use crate::primitives::tuple_arena::MAX_UTF8_PAGE_BYTES;
pub use crate::primitives::tuple_arena::MIN_UTF8_PAGE_BYTES;
#[cfg(feature = "test-utils")]
pub use crate::primitives::tuple_arena::PagedRowBlocks;
pub use crate::primitives::tuple_arena::TupleArena;
use crate::primitives::tuple_arena::eq_view_against_buffers;
pub(crate) use crate::primitives::tuple_arena::rebase_string_view as rebase;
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
    slab_index: goose_ir::hash::TableMap<(usize, usize), u32>,
    indexed: usize,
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
        let buckets = if self.slab_index.capacity() == 0 {
            0
        } else {
            self.slab_index.capacity().next_power_of_two()
                * (size_of::<((usize, usize), u32)>() + 1)
                + 16
        };
        let mut bytes = buckets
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

    /// Keep the source tail writable until a new group needs its first external view.
    pub(super) fn adopt_view(
        &mut self,
        source: &mut Self,
        view: StringView,
        base: &mut Option<u32>,
    ) -> StringView {
        if view.is_inline() {
            return view;
        }
        rebase(
            view,
            *base.get_or_insert_with(|| {
                source.seal();
                self.adopt(source)
            }),
        )
    }

    /// Reuse a contiguous slice of pages when both tables already share the same input.
    pub(crate) fn adopt(&mut self, source: &Self) -> u32 {
        debug_assert!(source.tail.is_empty());
        if source.buffers.is_empty() {
            return 0;
        }
        if let Some(pos) = self.find_contiguous_slice(&source.buffers) {
            return pos;
        }
        self.append_pages(source)
    }

    fn append_pages(&mut self, source: &Self) -> u32 {
        self.seal();
        let base = u32::try_from(self.buffers.len()).expect("too many string buffers");
        self.buffers.extend_from_slice(&source.buffers);
        self.has_external_slabs |= source.has_external_slabs;
        base
    }

    /// The open tail is private and cannot be part of a shared slice.
    /// Look up sealed pages without building an index during admission.
    pub(super) fn merge_base(&self, source: &Self) -> u32 {
        if !source.has_tail()
            && let Some(base) = self.lookup_slice(&source.buffers)
        {
            return base;
        }
        u32::try_from(self.sealed_len()).expect("too many string buffers")
    }

    /// Sealing moves the existing allocation into a shared page. Only
    /// the handle directory grows. Visit this once per distinct source.
    pub(super) fn reserve_seal(&mut self, buffers: &mut MergeBuffers) {
        let len = self.sealed_len();
        buffers.reserve_count(&mut self.buffers, len);
        if buffers.admitted() {
            self.seal();
        }
    }

    pub(super) fn reserve_append(&mut self, source: &Self, base: u32, buffers: &mut MergeBuffers) {
        if (base as usize) < self.buffers.len() {
            return;
        }
        buffers.reserve_count(&mut self.buffers, base as usize + source.sealed_len());
        if buffers.admitted() {
            let appended = self.append_pages(source);
            debug_assert_eq!(appended, base);
        }
    }

    pub(super) fn reserve_merge(
        &mut self,
        source: &mut Self,
        base: Option<u32>,
        buffers: &mut MergeBuffers,
    ) {
        if let Some(base) = base {
            source.reserve_seal(buffers);
            self.reserve_append(source, base, buffers);
        }
    }

    /// Several columns can point into the same pages after a row table was
    /// split. Plan their bases in column order and grow the row directory once.
    pub(super) fn reserve_columns(
        &mut self,
        source: &mut [StoredKeyCol],
        bases: &mut [Option<u32>],
        buffers: &mut MergeBuffers,
    ) {
        let mut end = self.sealed_len();
        for i in 0..bases.len() {
            let Some(base) = bases[i] else { continue };
            if (base as usize) < self.buffers.len() {
                continue;
            }
            let (previous, rest) = source.split_at_mut(i);
            let StoredKeyCol::Bytes { arena, .. } = &mut rest[0] else {
                unreachable!()
            };
            if !buffers.admitted() {
                if !arena.has_tail()
                    && let Some(shared) =
                        previous.iter().zip(&bases[..i]).find_map(|(col, &start)| {
                            let StoredKeyCol::Bytes { arena: prev, .. } = col else {
                                return None;
                            };
                            start?.checked_add(prev.lookup_slice(&arena.buffers)?)
                        })
                {
                    bases[i] = Some(shared);
                    continue;
                }
                bases[i] = Some(u32::try_from(end).expect("too many string buffers"));
            } else if (base as usize) < end {
                continue;
            }
            arena.reserve_seal(buffers);
            end += arena.sealed_len();
        }
        if end > self.sealed_len() {
            buffers.reserve_count(&mut self.buffers, end);
            if buffers.admitted() {
                for (col, &base) in source.iter().zip(bases.iter()) {
                    if let StoredKeyCol::Bytes { arena, .. } = col
                        && base.is_some_and(|offset| offset as usize == self.sealed_len())
                    {
                        self.append_pages(arena);
                    }
                }
                debug_assert_eq!(self.buffers.len(), end);
            }
        }
    }

    fn find_contiguous_slice(&mut self, slice: &[StringBuffer]) -> Option<u32> {
        if slice.len() > self.buffers.len() {
            return None;
        }
        if self.buffers.len() >= 16 && !slice.is_empty() {
            for (idx, buffer) in self.pages.buffers.iter().enumerate().skip(self.indexed) {
                self.slab_index
                    .entry(buffer.identity_key())
                    .or_insert(idx as u32);
            }
            self.indexed = self.buffers.len();
        }
        self.lookup_slice(slice)
    }

    fn lookup_slice(&self, slice: &[StringBuffer]) -> Option<u32> {
        let head = slice.first()?;
        if self.indexed == self.buffers.len() {
            let first = *self.slab_index.get(&head.identity_key())?;
            if self.buffers[first as usize..]
                .iter()
                .take(slice.len())
                .map(StringBuffer::identity_key)
                .eq(slice.iter().map(StringBuffer::identity_key))
            {
                return Some(first);
            }
        }
        self.buffers
            .windows(slice.len())
            .position(|w| {
                w.iter()
                    .zip(slice)
                    .all(|(a, b)| a.identity_key() == b.identity_key())
            })
            .map(|pos| u32::try_from(pos).expect("too many string buffers"))
    }

    pub(crate) fn adopt_for_split(&mut self, source: &Self) -> u32 {
        let base = self.adopt(source);
        for (arc, src_base) in &source.adopted_inputs {
            if self.adopted_inputs.len() < MAX_ADOPTED_INPUT_GROUPS {
                let rebased = src_base.checked_add(base).expect("too many string buffers");
                self.adopted_inputs.push((Arc::clone(arc), rebased));
            }
        }
        base
    }

    /// Prepares zero-copy adoption for a batch's backing `Arc<Vec<StringBuffer>>`.
    /// Called once per batch (not per row). Returns `Some(base)` when out-of-line
    /// views from `input_buffers` can be stored via `rebase(view, base)` with zero
    /// byte copies.
    pub(crate) fn headroom(pool: Option<&crate::MemoryPool>) -> usize {
        TupleArena::<StringBuffer>::headroom(pool)
    }

    pub fn adopt_from_other_column(&mut self, other: &mut Self) {
        other.seal();
        if other.buffers.is_empty() {
            return;
        }
        let base = self.adopt(other);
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
        other.indexed = 0;
        other.retained_input_bytes = 0;
        other.active_batch = None;
        other.recent_inputs.clear();
    }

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
                .then(|| self.find_contiguous_slice(input_buffers))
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

    pub fn finish(&mut self) -> Arc<Vec<StringBuffer>> {
        if self.tail.capacity() - self.tail.len() > MIN_UTF8_PAGE_BYTES {
            self.tail.shrink_to_fit();
        }
        let buffers = self.pages.finish();
        self.adopted_inputs.clear();
        self.retained_input_bytes = 0;
        self.adopt_after = None;
        self.slab_index = Default::default();
        self.indexed = 0;
        self.recent_inputs.clear();
        self.active_batch = None;
        self.has_external_slabs = false;
        Arc::new(buffers)
    }
}

#[inline(always)]
pub(crate) fn eq_stored_str_view(
    stored: StringView,
    arena: &StringArena,
    input: StringView,
    buffers: &[StringBuffer],
) -> bool {
    eq_view_against_buffers(stored, arena, input, buffers)
}

#[inline]
pub(crate) fn stored_variant<'a>(view: &'a StringView, arena: &'a StringArena) -> VariantRef<'a> {
    VariantRef::from_bytes(stored_view_bytes(view, arena))
        .expect("stored group key contains valid Variant bytes")
}

#[inline]
pub fn stored_view_bytes<'a>(view: &'a StringView, arena: &'a StringArena) -> &'a [u8] {
    arena.view_bytes(view)
}

#[inline]
pub fn store_str_view_with_base(
    input: StringView,
    buffers: &[StringBuffer],
    adopted_base: Option<u32>,
    arena: &mut StringArena,
) -> StringView {
    store_str_view_with_base_paged(input, buffers, adopted_base, arena, MAX_UTF8_PAGE_BYTES)
}

#[inline]
pub fn store_str_view_with_base_paged(
    input: StringView,
    buffers: &[StringBuffer],
    adopted_base: Option<u32>,
    arena: &mut StringArena,
    page_bytes: usize,
) -> StringView {
    if input.is_inline() {
        input
    } else if let Some(base) = adopted_base {
        let (src_idx, _) = input.out_of_line_loc();
        let dst_idx = src_idx.checked_add(base).expect("too many string buffers") as usize;
        if arena
            .buffers
            .get(dst_idx)
            .is_some_and(|dst| dst.identity_key() == buffers[src_idx as usize].identity_key())
        {
            rebase(input, base)
        } else {
            store_str_bytes_paged(input.as_bytes(buffers), arena, page_bytes)
        }
    } else {
        if let Some((active, base)) = &arena.active_batch
            && std::ptr::eq(active.as_slice(), buffers)
        {
            return rebase(input, *base);
        }
        if let Some((weak, slice_ptr, copied)) = arena.recent_inputs.last_mut()
            && *slice_ptr == buffers.as_ptr() as usize
        {
            if let Some(min) = arena.adopt_after
                && *copied >= min
                && let Some(active) = weak.upgrade()
                && std::ptr::eq(active.as_slice(), buffers)
            {
                let bytes = string_buffers_total_bytes(&active);
                return rebase(input, arena.adopt_batch(&active, bytes));
            }
            *copied = copied.saturating_add(input.len as usize);
        }
        store_str_bytes_paged(input.as_bytes(buffers), arena, page_bytes)
    }
}

#[inline]
pub fn store_str_bytes(bytes: &[u8], arena: &mut StringArena) -> StringView {
    store_str_bytes_paged(bytes, arena, MAX_UTF8_PAGE_BYTES)
}

#[inline]
pub fn store_str_bytes_paged(
    bytes: &[u8],
    arena: &mut StringArena,
    page_bytes: usize,
) -> StringView {
    arena
        .push_view(bytes, page_bytes)
        .expect("validated group key fits a string view")
}
