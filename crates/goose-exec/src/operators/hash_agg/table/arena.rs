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

//! Zero-copy input slab adoption and 1 MiB tail-page string/variant arena for hash aggregation.

use super::*;

#[derive(Default)]
pub struct StringArena {
    pub buffers: Vec<StringBuffer>,
    pub tail: Vec<u8>,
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
    /// Bytes this arena has copied into its own tail pages. Adopted input or
    /// source pages do not count: they do not benefit from a larger tail page
    /// and would make a small finalize partition look hot.
    own_bytes: usize,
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
            + self.tail.capacity()
            + self.buffers.capacity() * size_of::<StringBuffer>()
            + self.adopted_inputs.capacity() * size_of::<(Arc<Vec<StringBuffer>>, u32)>();
        for input in self
            .adopted_inputs
            .iter()
            .chain(self.active_batch.iter())
            .map(|(arc, _)| arc)
        {
            let size =
                size_of::<Vec<StringBuffer>>() + input.capacity() * size_of::<StringBuffer>();
            if slabs
                .insert((Arc::as_ptr(input) as usize, size), size)
                .is_none()
            {
                bytes += size;
            }
        }
        for buffer in &self.buffers {
            buffer.visit_allocation(&mut |id, size| {
                if slabs.insert((id, size), size).is_none() {
                    bytes += size;
                }
            });
        }
        bytes
    }

    pub fn seal(&mut self) {
        if !self.tail.is_empty() {
            self.buffers
                .push(StringBuffer::Owned(Arc::new(std::mem::take(
                    &mut self.tail,
                ))));
        }
    }

    /// Adopts `source.buffers` and returns `(base_buf_idx, prev_len_for_rollback)`.
    /// If `source.buffers` already appears contiguously in `self.buffers`, reuses
    /// that existing slice without duplicating handles or sealing `self.tail`.
    pub(super) fn adopt(&mut self, source: &Self) -> (u32, usize) {
        debug_assert!(source.tail.is_empty());
        let prev_len = self.buffers.len();
        if source.buffers.is_empty() {
            return (0, prev_len);
        }
        if let Some(pos) = self.find_contiguous_slice(&source.buffers) {
            return (pos, prev_len);
        }
        self.seal();
        let prev_len = self.buffers.len();
        let base = u32::try_from(prev_len).expect("too many string buffers");
        self.buffers.extend_from_slice(&source.buffers);
        self.has_external_slabs |= source.has_external_slabs;
        (base, prev_len)
    }

    fn find_contiguous_slice(&mut self, slice: &[StringBuffer]) -> Option<u32> {
        if slice.len() > self.buffers.len() {
            return None;
        }
        if self.buffers.len() >= 16 && !slice.is_empty() {
            for (idx, buffer) in self.buffers.iter().enumerate().skip(self.indexed) {
                self.slab_index
                    .entry(buffer.identity_key())
                    .or_insert(idx as u32);
            }
            self.indexed = self.buffers.len();
            let first = *self.slab_index.get(&slice[0].identity_key())?;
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

    pub(super) fn rollback_adoption(&mut self, len: usize) {
        self.buffers.truncate(len);
        if self.indexed > len {
            self.slab_index.retain(|_, index| (*index as usize) < len);
            self.indexed = len;
        }
    }

    pub(super) fn adopt_for_split(&mut self, source: &Self) -> u32 {
        let (base, _) = self.adopt(source);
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
    pub(in crate::operators) fn headroom(pool: Option<&crate::MemoryPool>) -> usize {
        pool.filter(|p| p.is_bounded())
            .map_or(usize::MAX, |p| p.available_bytes() / 4)
    }

    /// Size for the next string-arena page.
    ///
    /// Unbounded pools always use the maximum. Bounded pools split on their
    /// total budget: a generous pool starts at 256 KiB (and grows hot arenas
    /// to 512 KiB / 1 MiB), while a tight pool starts at 64 KiB so tens of
    /// thousands of partitions cannot reserve gigabytes of page slack. Under
    /// memory pressure a generous pool drops back to the tight-pool path.
    #[inline]
    pub(in crate::operators) fn page_bytes(&self, pool: Option<&crate::MemoryPool>) -> usize {
        let Some(pool) = pool.filter(|p| p.is_bounded()) else {
            return MAX_STRING_PAGE_BYTES;
        };
        page_bytes_for(self.own_bytes, pool.limit_bytes(), pool.available_bytes())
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
        other.buffers.clear();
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
        let mut bytes = 0usize;
        for buffer in input_buffers.iter() {
            buffer.visit_allocation(&mut |_, n| bytes = bytes.saturating_add(n));
        }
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
        self.seal();
        self.adopted_inputs.clear();
        self.retained_input_bytes = 0;
        self.adopt_after = None;
        self.slab_index = Default::default();
        self.indexed = 0;
        self.recent_inputs.clear();
        self.active_batch = None;
        self.has_external_slabs = false;
        Arc::new(std::mem::take(&mut self.buffers))
    }
}

#[inline]
pub(in super::super) fn rebase(mut view: StringView, base: u32) -> StringView {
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
pub(super) fn eq_bytes_fast(a: &[u8], b: &[u8]) -> bool {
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
pub(in super::super) fn eq_stored_str_view(
    stored: StringView,
    arena: &StringArena,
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
        let a = stored_view_bytes(&stored, arena);
        let b = input.as_bytes(buffers);
        eq_bytes_fast(a, b)
    }
}

#[inline]
pub(in super::super) fn stored_variant<'a>(
    view: &'a StringView,
    arena: &'a StringArena,
) -> VariantRef<'a> {
    VariantRef::from_bytes(stored_view_bytes(view, arena))
        .expect("stored group key contains valid Variant bytes")
}

#[inline]
pub fn stored_view_bytes<'a>(view: &'a StringView, arena: &'a StringArena) -> &'a [u8] {
    if view.is_inline() {
        return view.as_bytes(&[]);
    }
    let (idx, off) = view.out_of_line_loc();
    let bytes: &[u8] = if idx as usize == arena.buffers.len() {
        &arena.tail
    } else {
        arena.buffers[idx as usize].as_slice()
    };
    &bytes[off as usize..off as usize + view.len as usize]
}

#[inline]
pub fn store_str_view_with_base(
    input: StringView,
    buffers: &[StringBuffer],
    adopted_base: Option<u32>,
    arena: &mut StringArena,
) -> StringView {
    store_str_view_with_base_paged(input, buffers, adopted_base, arena, 1024 * 1024)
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
                let mut bytes = 0usize;
                for slab in active.iter() {
                    slab.visit_allocation(&mut |_, n| bytes = bytes.saturating_add(n));
                }
                return rebase(input, arena.adopt_batch(&active, bytes));
            }
            *copied = copied.saturating_add(input.len as usize);
        }
        store_str_bytes_paged(input.as_bytes(buffers), arena, page_bytes)
    }
}

#[inline]
pub fn store_str_bytes(bytes: &[u8], arena: &mut StringArena) -> StringView {
    store_str_bytes_paged(bytes, arena, 1024 * 1024)
}

#[inline]
pub fn store_str_bytes_paged(
    bytes: &[u8],
    arena: &mut StringArena,
    page_bytes: usize,
) -> StringView {
    if bytes.len() <= StringView::INLINE_MAX {
        return StringView::new_inline(bytes);
    }
    if !arena.tail.is_empty() && arena.tail.len().saturating_add(bytes.len()) > page_bytes {
        arena.seal();
    }
    if arena.tail.is_empty() && arena.buffers.len() >= 2 {
        arena.tail.reserve_exact(page_bytes.max(bytes.len()));
    } else if arena.tail.len().saturating_add(bytes.len()) > arena.tail.capacity()
        && arena.tail.capacity() >= 16 * 1024
        && bytes.len() <= page_bytes
    {
        let needed = arena.tail.len().saturating_add(bytes.len());
        let target = needed.next_multiple_of(16 * 1024).min(page_bytes);
        arena.tail.reserve_exact(target - arena.tail.len());
    }
    let view = StringView::new_out_of_line(
        bytes,
        u32::try_from(arena.buffers.len()).unwrap(),
        arena.tail.len() as u32,
    );
    arena.tail.extend_from_slice(bytes);
    arena.own_bytes = arena.own_bytes.saturating_add(bytes.len());
    view
}

/// Maximum page size for a string arena.
const MAX_STRING_PAGE_BYTES: usize = 1024 * 1024;
/// Page size for a hot arena in a generous bounded pool.
const HOT_STRING_PAGE_BYTES: usize = 512 * 1024;
/// Default page size for a generous bounded pool.
const MID_STRING_PAGE_BYTES: usize = 256 * 1024;
/// Page size for a string arena under a tight memory budget.
const MIN_STRING_PAGE_BYTES: usize = 64 * 1024;
/// Bounded pools at least this large can afford 256 KiB page slack.
const GENEROUS_POOL_BYTES: usize = 24 * 1024 * 1024 * 1024;
/// Copied bytes after which a generous-pool arena may grow to 512 KiB.
const OWN_BYTES_FOR_HOT_PAGE: usize = 256 * 1024;
/// Copied bytes after which a generous-pool arena may grow to 1 MiB.
const OWN_BYTES_FOR_MAX_PAGE: usize = 4 * 1024 * 1024;

/// Chooses a string-arena page size from this arena's copied bytes, the pool's
/// total budget, and its remaining memory.
///
/// A tiny pool, or a generous pool already under pressure, starts at 64 KiB
/// and only a table that has copied several MiB grows past one page. A
/// generous pool with at least a quarter of its budget free starts at 256 KiB
/// immediately: this is what finalize partitions need, because each writes
/// only tens of KiB but reading 24k tiny pages is measurably slower than
/// reading 24k larger contiguous pages.
#[inline]
fn page_bytes_for(own_bytes: usize, limit_bytes: usize, available_bytes: usize) -> usize {
    if limit_bytes == usize::MAX {
        return MAX_STRING_PAGE_BYTES;
    }
    let headroom = available_bytes / 4;
    let generous = limit_bytes >= GENEROUS_POOL_BYTES && available_bytes >= limit_bytes / 4;
    if generous {
        if own_bytes >= OWN_BYTES_FOR_MAX_PAGE && headroom >= MAX_STRING_PAGE_BYTES {
            MAX_STRING_PAGE_BYTES
        } else if own_bytes >= OWN_BYTES_FOR_HOT_PAGE && headroom >= HOT_STRING_PAGE_BYTES {
            HOT_STRING_PAGE_BYTES
        } else {
            MID_STRING_PAGE_BYTES
        }
    } else if own_bytes >= OWN_BYTES_FOR_MAX_PAGE && headroom >= MID_STRING_PAGE_BYTES {
        MID_STRING_PAGE_BYTES
    } else {
        MIN_STRING_PAGE_BYTES
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn page_bytes_scales_with_pool_budget_and_pressure() {
        let gib = 1024 * 1024 * 1024;
        assert_eq!(page_bytes_for(0, usize::MAX, 0), MAX_STRING_PAGE_BYTES);
        // Tight pool: small pages, and only a several-MiB arena grows.
        assert_eq!(page_bytes_for(0, 16 * gib, 12 * gib), MIN_STRING_PAGE_BYTES);
        assert_eq!(
            page_bytes_for(OWN_BYTES_FOR_MAX_PAGE, 16 * gib, 12 * gib),
            MID_STRING_PAGE_BYTES
        );
        // Generous pool with room: 256 KiB immediately, then hot tiers.
        assert_eq!(page_bytes_for(0, 64 * gib, 50 * gib), MID_STRING_PAGE_BYTES);
        assert_eq!(
            page_bytes_for(OWN_BYTES_FOR_HOT_PAGE, 64 * gib, 50 * gib),
            HOT_STRING_PAGE_BYTES
        );
        assert_eq!(
            page_bytes_for(OWN_BYTES_FOR_MAX_PAGE, 64 * gib, 50 * gib),
            MAX_STRING_PAGE_BYTES
        );
        // Generous pool under pressure falls back to the tight path.
        assert_eq!(page_bytes_for(0, 64 * gib, 8 * gib), MIN_STRING_PAGE_BYTES);
        assert_eq!(
            page_bytes_for(OWN_BYTES_FOR_MAX_PAGE, 64 * gib, 8 * gib),
            MID_STRING_PAGE_BYTES
        );
    }
}
