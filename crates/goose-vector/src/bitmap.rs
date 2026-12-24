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

use std::sync::Arc;
use std::sync::OnceLock;

use crate::buffer::AlignedBuffer;
use crate::buffer::MutableBuffer;

/// Bitpacked u64 bitmap where bit `1` indicates valid / true / selected,
/// and bit `0` indicates null / false / filtered out.
#[derive(Clone, Debug)]
pub struct Bitmap {
    words: AlignedBuffer<u64>,
    bit_offset: usize,
    len: usize,
}

impl PartialEq for Bitmap {
    fn eq(&self, other: &Self) -> bool {
        if self.len != other.len {
            return false;
        }
        (0..self.num_words()).all(|i| self.get_word(i) == other.get_word(i))
    }
}

impl Eq for Bitmap {}

/// Intersect two validity masks. A missing mask means every lane is valid.
pub fn combine_nulls(a: Option<&Bitmap>, b: Option<&Bitmap>) -> Option<Bitmap> {
    match (a, b) {
        (None, None) => None,
        (Some(x), None) => Some(x.clone()),
        (None, Some(y)) => Some(y.clone()),
        (Some(x), Some(y)) => Some(x.bitwise_and(y)),
    }
}

impl Bitmap {
    pub fn empty() -> Self {
        Self {
            words: AlignedBuffer::empty(),
            bit_offset: 0,
            len: 0,
        }
    }

    pub fn new_all_set(len: usize) -> Self {
        if len == 0 {
            return Self::empty();
        }
        let num_words = len.div_ceil(64);
        let mut mb = MutableBuffer::filled(u64::MAX, num_words);
        let rem = len % 64;
        if rem != 0 {
            mb.as_mut_slice()[num_words - 1] = (1u64 << rem) - 1;
        }
        Self {
            words: mb.freeze(),
            bit_offset: 0,
            len,
        }
    }

    pub fn new_all_unset(len: usize) -> Self {
        if len == 0 {
            return Self::empty();
        }
        let num_words = len.div_ceil(64);
        let mb = MutableBuffer::zeroed(num_words);
        Self {
            words: mb.freeze(),
            bit_offset: 0,
            len,
        }
    }

    pub fn from_bools(bools: &[bool]) -> Self {
        let mut mb = MutableBitmap::with_capacity(bools.len());
        for &b in bools {
            mb.push(b);
        }
        mb.freeze()
    }

    pub fn visit_allocation(&self, visit: &mut impl FnMut(usize, usize)) {
        self.visit_backing::<false>(visit);
    }

    pub(crate) fn visit_backing<const EXCLUSIVE: bool>(
        &self,
        visit: &mut impl FnMut(usize, usize),
    ) {
        self.words.visit_backing::<EXCLUSIVE>(visit);
    }

    pub(crate) fn visit_backing_classified(
        &self,
        parent_exclusive: bool,
        visit: &mut impl FnMut(usize, usize, bool),
    ) {
        self.words.visit_backing_classified(parent_exclusive, visit);
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[inline]
    pub fn is_set(&self, idx: usize) -> bool {
        debug_assert!(idx < self.len);
        let abs = self.bit_offset + idx;
        let word = self.words[abs >> 6];
        ((word >> (abs & 63)) & 1) != 0
    }

    /// Returns the `word_idx`-th 64-bit word starting at `bit_offset`,
    /// with unused bits above `self.len` masked to zero.
    #[inline]
    pub fn get_word(&self, word_idx: usize) -> u64 {
        let num_words = self.len.div_ceil(64);
        debug_assert!(word_idx < num_words);
        let start_bit = self.bit_offset + word_idx * 64;
        let base_word_idx = start_bit >> 6;
        let shift = start_bit & 63;

        let mut word = if shift == 0 {
            self.words[base_word_idx]
        } else {
            let low = self.words[base_word_idx] >> shift;
            let high = if base_word_idx + 1 < self.words.len() {
                self.words[base_word_idx + 1] << (64 - shift)
            } else {
                0
            };
            low | high
        };

        if word_idx + 1 == num_words {
            let rem = self.len % 64;
            if rem != 0 {
                word &= (1u64 << rem) - 1;
            }
        }
        word
    }

    pub fn num_words(&self) -> usize {
        self.len.div_ceil(64)
    }

    pub fn count_ones(&self) -> usize {
        let nw = self.num_words();
        let mut total = 0usize;
        for i in 0..nw {
            total += self.get_word(i).count_ones() as usize;
        }
        total
    }

    pub fn all_set(&self) -> bool {
        let nw = self.num_words();
        if nw == 0 {
            return true;
        }
        for i in 0..nw - 1 {
            if self.get_word(i) != u64::MAX {
                return false;
            }
        }
        let rem = self.len % 64;
        let expected = if rem == 0 {
            u64::MAX
        } else {
            (1u64 << rem) - 1
        };
        self.get_word(nw - 1) == expected
    }

    pub fn any_set(&self) -> bool {
        for i in 0..self.num_words() {
            if self.get_word(i) != 0 {
                return true;
            }
        }
        false
    }

    pub fn slice(&self, offset: usize, len: usize) -> Self {
        assert!(
            offset.saturating_add(len) <= self.len,
            "Bitmap::slice({offset}, {len}) out of bounds for len {}",
            self.len
        );
        if len == 0 {
            return Self::empty();
        }
        Self {
            words: self.words.clone(),
            bit_offset: self.bit_offset + offset,
            len,
        }
    }

    fn combine_words(&self, other: &Self, op: impl Fn(u64, u64) -> u64) -> Self {
        assert_eq!(self.len, other.len);
        let mut out = MutableBuffer::with_capacity(self.num_words());
        for i in 0..self.num_words() {
            out.push(op(self.get_word(i), other.get_word(i)));
        }
        Self::from_raw_words(out.freeze(), self.len)
    }

    pub fn bitwise_and(&self, other: &Self) -> Self {
        self.combine_words(other, |a, b| a & b)
    }

    pub fn bitwise_or(&self, other: &Self) -> Self {
        self.combine_words(other, |a, b| a | b)
    }

    pub fn bitwise_not(&self) -> Self {
        let nw = self.num_words();
        let mut out = MutableBuffer::with_capacity(nw);
        for i in 0..nw {
            let mut w = !self.get_word(i);
            if i + 1 == nw {
                let rem = self.len % 64;
                if rem != 0 {
                    w &= (1u64 << rem) - 1;
                }
            }
            out.push(w);
        }
        Self {
            words: out.freeze(),
            bit_offset: 0,
            len: self.len,
        }
    }

    pub fn take(&self, indices: &[u32]) -> Self {
        let mut words = MutableBuffer::with_capacity(indices.len().div_ceil(64));
        for chunk in indices.chunks(64) {
            let mut bits = 0u64;
            for (i, &idx) in chunk.iter().enumerate() {
                bits |= u64::from(self.is_set(idx as usize)) << i;
            }
            words.push(bits);
        }
        Self::from_raw_words(words.freeze(), indices.len())
    }

    pub fn iter_set_bits(&self) -> SetBitIter<'_> {
        let nw = self.num_words();
        let current_word = if nw > 0 { self.get_word(0) } else { 0 };
        SetBitIter {
            bitmap: self,
            word_idx: 0,
            num_words: nw,
            current_word,
        }
    }

    pub fn to_aligned_words(&self) -> AlignedBuffer<u64> {
        if self.bit_offset.is_multiple_of(64) && self.len > 0 {
            let word_start = self.bit_offset >> 6;
            let nw = self.num_words();
            let rem = self.len % 64;
            if rem == 0 {
                return self.words.slice(word_start, nw);
            }
        }
        let nw = self.num_words();
        let mut mb = MutableBuffer::with_capacity(nw);
        for i in 0..nw {
            mb.push(self.get_word(i));
        }
        mb.freeze()
    }

    /// Copies into a tightly-sized bitmap when the backing word buffer exceeds `min_bytes` and
    /// holds more than 4x the active word bytes, releasing the oversized backing `Arc`.
    pub(crate) fn shrink_if_sparse(&self, min_bytes: usize) -> Option<Self> {
        let backing = self.words.backing_bytes();
        let live = self.num_words() * std::mem::size_of::<u64>();
        if backing <= min_bytes || live.saturating_mul(4) >= backing {
            return None;
        }
        let nw = self.num_words();
        let mut mb = MutableBuffer::with_capacity(nw);
        for i in 0..nw {
            mb.push(self.get_word(i));
        }
        Some(Self::from_raw_words(mb.freeze(), self.len))
    }

    pub(crate) fn storage_parts(&self) -> (usize, usize) {
        (self.words.as_ptr() as usize, self.bit_offset)
    }

    pub fn from_raw_words(words: AlignedBuffer<u64>, len: usize) -> Self {
        Self {
            words,
            bit_offset: 0,
            len,
        }
    }
}

pub struct SetBitIter<'a> {
    bitmap: &'a Bitmap,
    word_idx: usize,
    num_words: usize,
    current_word: u64,
}

impl<'a> Iterator for SetBitIter<'a> {
    type Item = usize;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        while self.current_word == 0 {
            self.word_idx += 1;
            if self.word_idx >= self.num_words {
                return None;
            }
            self.current_word = self.bitmap.get_word(self.word_idx);
        }
        let tz = self.current_word.trailing_zeros() as usize;
        self.current_word &= self.current_word - 1;
        Some((self.word_idx << 6) + tz)
    }
}

pub struct MutableBitmap {
    words: MutableBuffer<u64>,
    len: usize,
}

impl MutableBitmap {
    pub(crate) fn push_growth_bytes(&self) -> usize {
        if self.len.is_multiple_of(64) {
            self.words.push_growth_bytes()
        } else {
            0
        }
    }

    pub fn allocated_bytes(&self) -> usize {
        self.words.capacity() * std::mem::size_of::<u64>()
    }

    pub fn new() -> Self {
        Self {
            words: MutableBuffer::new(),
            len: 0,
        }
    }

    pub fn with_capacity(num_bits: usize) -> Self {
        Self {
            words: MutableBuffer::with_capacity(num_bits.div_ceil(64)),
            len: 0,
        }
    }

    pub fn new_all_set(len: usize) -> Self {
        if len == 0 {
            return Self::new();
        }
        let nw = len.div_ceil(64);
        let mut words = MutableBuffer::filled(u64::MAX, nw);
        let rem = len % 64;
        if rem != 0 {
            words.as_mut_slice()[nw - 1] = (1u64 << rem) - 1;
        }
        Self { words, len }
    }

    pub fn new_all_unset(len: usize) -> Self {
        if len == 0 {
            return Self::new();
        }
        let nw = len.div_ceil(64);
        Self {
            words: MutableBuffer::zeroed(nw),
            len,
        }
    }

    #[inline]
    pub fn is_set(&self, row: usize) -> bool {
        assert!(row < self.len);
        self.words.as_slice()[row / 64] & (1u64 << (row % 64)) != 0
    }

    pub fn truncate(&mut self, len: usize) {
        if len >= self.len {
            return;
        }
        self.words.resize(len.div_ceil(64), 0);
        if !len.is_multiple_of(64) {
            self.words.as_mut_slice()[len / 64] &= (1u64 << (len % 64)) - 1;
        }
        self.len = len;
    }

    #[inline]
    pub fn reserve(&mut self, additional_bits: usize) {
        let needed_words = self
            .len
            .checked_add(additional_bits)
            .expect("bitmap capacity overflow")
            .div_ceil(64);
        let extra = needed_words.saturating_sub(self.words.len());
        if extra > 0 {
            self.words.reserve(extra);
        }
    }

    #[inline]
    pub fn push(&mut self, val: bool) {
        let bit_pos = self.len & 63;
        if bit_pos == 0 {
            self.words.push(0);
        }
        if val {
            let last = self.words.len() - 1;
            self.words.as_mut_slice()[last] |= 1u64 << bit_pos;
        }
        self.len += 1;
    }

    /// Append the lowest `count` bits (`1..=64`) of `bits` (upper bits must be zero).
    #[inline]
    pub fn append_bits(&mut self, bits: u64, count: usize) {
        debug_assert!(count <= 64);
        if count == 0 {
            return;
        }
        let bits = if count == 64 {
            bits
        } else {
            bits & ((1u64 << count) - 1)
        };
        let offset = self.len & 63;
        if offset == 0 {
            self.words.push(bits);
        } else {
            let last = self.words.len() - 1;
            self.words.as_mut_slice()[last] |= bits << offset;
            if count > 64 - offset {
                self.words.push(bits >> (64 - offset));
            }
        }
        self.len += count;
    }

    /// Append an arbitrary bitmap slice, or an all-valid range.
    pub fn append_range(&mut self, source: Option<&Bitmap>, len: usize) {
        debug_assert!(source.is_none_or(|b| b.len() == len));
        for i in 0..len.div_ceil(64) {
            let count = (len - i * 64).min(64);
            let bits = source.map_or_else(|| u64::MAX >> (64 - count), |b| b.get_word(i));
            self.append_bits(bits, count);
        }
    }

    #[inline]
    pub fn set(&mut self, idx: usize) {
        debug_assert!(idx < self.len);
        self.words.as_mut_slice()[idx >> 6] |= 1u64 << (idx & 63);
    }

    #[inline]
    pub fn unset(&mut self, idx: usize) {
        debug_assert!(idx < self.len);
        self.words.as_mut_slice()[idx >> 6] &= !(1u64 << (idx & 63));
    }

    #[inline]
    pub fn set_val(&mut self, idx: usize, val: bool) {
        if val {
            self.set(idx);
        } else {
            self.unset(idx);
        }
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn freeze(self) -> Bitmap {
        Bitmap {
            words: self.words.freeze(),
            bit_offset: 0,
            len: self.len,
        }
    }
}

impl Default for MutableBitmap {
    fn default() -> Self {
        Self::new()
    }
}

/// Maximum logical batch length representable by compact `u16` active row indices (`0..=65535`).
pub const MAX_U16_SELECTION_LEN: usize = u16::MAX as usize + 1;

/// Alias emphasizing compact batch-level row selection passed zero-copy through pipelines.
pub type SelectionVector = SelectivityVector;

#[derive(Debug)]
enum PartialSelection {
    /// Zero active rows (`len > 0`, lazily allocates an unset `Bitmap` only if `.bitmap()` is
    /// called).
    Empty(OnceLock<Bitmap>),
    /// Compact, strictly ascending `u16` active row indices (`len <= MAX_U16_SELECTION_LEN`,
    /// `0 < indices.len() < len`). Lazily materializes a `Bitmap` only if `.bitmap()` is needed.
    Indices {
        indices: AlignedBuffer<u16>,
        bitmap: OnceLock<Bitmap>,
    },
    /// Bitpacked mask (used for dense masks or `len > MAX_U16_SELECTION_LEN`).
    /// Lazily caches compact `u16` indices when `len <= MAX_U16_SELECTION_LEN`.
    Bitmap {
        bitmap: Bitmap,
        indices: OnceLock<AlignedBuffer<u16>>,
    },
}

fn bitmap_to_u16_indices(bitmap: &Bitmap, active_count: usize) -> AlignedBuffer<u16> {
    debug_assert!(bitmap.len() <= MAX_U16_SELECTION_LEN);
    let mut buf = MutableBuffer::<u16>::with_capacity(active_count);
    for row in bitmap.iter_set_bits() {
        buf.push(row as u16);
    }
    buf.freeze()
}

fn u16_indices_to_bitmap(len: usize, indices: &[u16]) -> Bitmap {
    let mut mb = MutableBitmap::new_all_unset(len);
    for &idx in indices {
        mb.set(usize::from(idx));
    }
    mb.freeze()
}

/// Selectivity vector tracking active row positions without physical data compaction.
///
/// Tracks `active_count` in O(1) and supports zero-copy compact `u16` active-row indices
/// (`len <= 65_536`) alongside bitpacked masks without redundant conversions.
/// `partial == None` means all `len` rows are active (24-byte inline footprint, O(1) `Arc` clone).
#[derive(Clone, Debug)]
pub struct SelectivityVector {
    len: usize,
    active_count: usize,
    partial: Option<Arc<PartialSelection>>,
}

impl PartialEq for SelectivityVector {
    fn eq(&self, other: &Self) -> bool {
        if self.len != other.len || self.active_count != other.active_count {
            return false;
        }
        if self.active_count == 0 || self.active_count == self.len {
            return true;
        }
        match (
            self.partial.as_deref().expect("partial selection"),
            other.partial.as_deref().expect("partial selection"),
        ) {
            (
                PartialSelection::Indices { indices: a, .. },
                PartialSelection::Indices { indices: b, .. },
            ) => a.as_slice() == b.as_slice(),
            (
                PartialSelection::Bitmap { bitmap: a, .. },
                PartialSelection::Bitmap { bitmap: b, .. },
            ) => a == b,
            (
                PartialSelection::Indices { indices, .. },
                PartialSelection::Bitmap { bitmap, .. },
            )
            | (
                PartialSelection::Bitmap { bitmap, .. },
                PartialSelection::Indices { indices, .. },
            ) => indices
                .as_slice()
                .iter()
                .all(|&i| bitmap.is_set(usize::from(i))),
            _ => unreachable!("active_count equality already handled All and Empty"),
        }
    }
}

impl Eq for SelectivityVector {}

impl SelectivityVector {
    pub fn all(len: usize) -> Self {
        Self {
            len,
            active_count: len,
            partial: None,
        }
    }

    pub fn empty(len: usize) -> Self {
        if len == 0 {
            Self::all(0)
        } else {
            Self {
                len,
                active_count: 0,
                partial: Some(Arc::new(PartialSelection::Empty(OnceLock::new()))),
            }
        }
    }

    pub fn from_bitmap(bitmap: Bitmap) -> Self {
        let len = bitmap.len();
        if len == 0 {
            return Self::all(0);
        }
        let active_count = bitmap.count_ones();
        if active_count == len {
            Self::all(len)
        } else if active_count == 0 {
            Self::empty(len)
        } else {
            Self {
                len,
                active_count,
                partial: Some(Arc::new(PartialSelection::Bitmap {
                    bitmap,
                    indices: OnceLock::new(),
                })),
            }
        }
    }

    /// Constructs a compact selection directly from strictly ascending `u16` active row indices
    /// with zero bitmap allocation.
    pub fn from_u16_indices(len: usize, indices: AlignedBuffer<u16>) -> Self {
        assert!(
            len <= MAX_U16_SELECTION_LEN,
            "u16 selection length {len} exceeds {MAX_U16_SELECTION_LEN}"
        );
        let slice = indices.as_slice();
        debug_assert!(slice.windows(2).all(|w| w[0] < w[1]));
        debug_assert!(slice.last().is_none_or(|&last| usize::from(last) < len));
        let active_count = slice.len();
        if active_count == len {
            Self::all(len)
        } else if active_count == 0 {
            Self::empty(len)
        } else {
            Self {
                len,
                active_count,
                partial: Some(Arc::new(PartialSelection::Indices {
                    indices,
                    bitmap: OnceLock::new(),
                })),
            }
        }
    }

    /// Constructs a selection from strictly ascending `u32` row indices.
    /// Uses compact `u16` storage when `len <= 65_536` (zero bitmap allocation) and falls back
    /// to a bitpacked mask for larger batches.
    pub fn from_sorted_u32_indices(len: usize, indices: &[u32]) -> Self {
        debug_assert!(indices.windows(2).all(|w| w[0] < w[1]));
        debug_assert!(indices.last().is_none_or(|&last| (last as usize) < len));
        let active_count = indices.len();
        if active_count == len {
            return Self::all(len);
        }
        if active_count == 0 {
            return Self::empty(len);
        }
        if len <= MAX_U16_SELECTION_LEN {
            let mut buf = MutableBuffer::<u16>::with_capacity(active_count);
            for &row in indices {
                buf.push(row as u16);
            }
            return Self {
                len,
                active_count,
                partial: Some(Arc::new(PartialSelection::Indices {
                    indices: buf.freeze(),
                    bitmap: OnceLock::new(),
                })),
            };
        }
        let mut keep = MutableBitmap::new_all_unset(len);
        for &row in indices {
            keep.set(row as usize);
        }
        Self {
            len,
            active_count,
            partial: Some(Arc::new(PartialSelection::Bitmap {
                bitmap: keep.freeze(),
                indices: OnceLock::new(),
            })),
        }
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
    pub fn is_all_selected(&self) -> bool {
        self.partial.is_none()
    }

    #[inline]
    pub fn is_empty_selection(&self) -> bool {
        self.active_count == 0
    }

    #[inline]
    pub fn active_count(&self) -> usize {
        self.active_count
    }

    /// Returns a zero-copy slice of strictly ascending `u16` active row indices when the selection
    /// is partial/empty and fits in `u16` (`len <= 65_536`). Returns `None` when all rows are
    /// selected (`0..len`) or when `len > 65_536`.
    pub fn as_u16_indices(&self) -> Option<&[u16]> {
        match self.partial.as_deref()? {
            PartialSelection::Empty(_) => Some(&[]),
            PartialSelection::Indices { indices, .. } => Some(indices.as_slice()),
            PartialSelection::Bitmap { bitmap, indices } => {
                if self.len > MAX_U16_SELECTION_LEN {
                    return None;
                }
                Some(
                    indices
                        .get_or_init(|| bitmap_to_u16_indices(bitmap, self.active_count))
                        .as_slice(),
                )
            }
        }
    }

    #[inline]
    pub fn is_selected(&self, row: usize) -> bool {
        debug_assert!(row < self.len);
        match self.partial.as_deref() {
            None => true,
            Some(PartialSelection::Empty(_)) => false,
            Some(PartialSelection::Bitmap { bitmap, .. }) => bitmap.is_set(row),
            Some(PartialSelection::Indices { indices, bitmap }) => {
                if let Some(bm) = bitmap.get() {
                    return bm.is_set(row);
                }
                let slice = indices.as_slice();
                let target = row as u16;
                if slice.len() <= 16 {
                    slice.contains(&target)
                } else {
                    slice.binary_search(&target).is_ok()
                }
            }
        }
    }

    /// Returns the bitpacked mask for non-`All` selections, lazily materializing it for
    /// `Empty`/`Indices` representations. `None` always means all `len` rows are active.
    pub fn bitmap(&self) -> Option<&Bitmap> {
        match self.partial.as_deref()? {
            PartialSelection::Empty(bm) => Some(bm.get_or_init(|| Bitmap::new_all_unset(self.len))),
            PartialSelection::Indices { indices, bitmap } => {
                Some(bitmap.get_or_init(|| u16_indices_to_bitmap(self.len, indices.as_slice())))
            }
            PartialSelection::Bitmap { bitmap, .. } => Some(bitmap),
        }
    }

    pub fn as_bitmap(&self) -> Option<&Bitmap> {
        self.bitmap()
    }

    pub fn into_bitmap(self) -> Bitmap {
        match self.partial {
            None => Bitmap::new_all_set(self.len),
            Some(p) => match Arc::try_unwrap(p) {
                Ok(PartialSelection::Empty(bm)) => bm
                    .into_inner()
                    .unwrap_or_else(|| Bitmap::new_all_unset(self.len)),
                Ok(PartialSelection::Indices { indices, bitmap }) => bitmap
                    .into_inner()
                    .unwrap_or_else(|| u16_indices_to_bitmap(self.len, indices.as_slice())),
                Ok(PartialSelection::Bitmap { bitmap, .. }) => bitmap,
                Err(p) => match p.as_ref() {
                    PartialSelection::Empty(bm) => bm
                        .get()
                        .cloned()
                        .unwrap_or_else(|| Bitmap::new_all_unset(self.len)),
                    PartialSelection::Indices { indices, bitmap } => bitmap
                        .get()
                        .cloned()
                        .unwrap_or_else(|| u16_indices_to_bitmap(self.len, indices.as_slice())),
                    PartialSelection::Bitmap { bitmap, .. } => bitmap.clone(),
                },
            },
        }
    }

    /// Visits live backing allocations without triggering lazy conversions.
    pub fn visit_allocations(&self, mut visit: impl FnMut(usize, usize)) {
        self.visit_allocations_classified(|id, bytes, _| visit(id, bytes));
    }

    /// Visits live backing allocations, reporting whether each allocation is exclusively owned.
    pub fn visit_allocations_classified(&self, mut visit: impl FnMut(usize, usize, bool)) {
        let Some(partial) = self.partial.as_ref() else {
            return;
        };
        let parent_exclusive = Arc::strong_count(partial) == 1;
        match partial.as_ref() {
            PartialSelection::Empty(bm) => {
                if let Some(b) = bm.get() {
                    b.visit_backing_classified(parent_exclusive, &mut visit);
                }
            }
            PartialSelection::Indices { indices, bitmap } => {
                indices.visit_backing_classified(parent_exclusive, &mut visit);
                if let Some(b) = bitmap.get() {
                    b.visit_backing_classified(parent_exclusive, &mut visit);
                }
            }
            PartialSelection::Bitmap { bitmap, indices } => {
                bitmap.visit_backing_classified(parent_exclusive, &mut visit);
                if let Some(i) = indices.get() {
                    i.visit_backing_classified(parent_exclusive, &mut visit);
                }
            }
        }
    }

    pub fn intersect(&self, other: &Self) -> Self {
        assert_eq!(self.len, other.len);
        match (self.partial.as_deref(), other.partial.as_deref()) {
            (None, _) => other.clone(),
            (_, None) => self.clone(),
            (Some(PartialSelection::Empty(_)), _) | (_, Some(PartialSelection::Empty(_))) => {
                Self::empty(self.len)
            }
            (
                Some(PartialSelection::Indices { indices: a, .. }),
                Some(PartialSelection::Indices { indices: b, .. }),
            ) => {
                let (a, b) = (a.as_slice(), b.as_slice());
                let mut out = MutableBuffer::<u16>::with_capacity(a.len().min(b.len()));
                let (mut i, mut j) = (0, 0);
                while i < a.len() && j < b.len() {
                    match a[i].cmp(&b[j]) {
                        std::cmp::Ordering::Less => i += 1,
                        std::cmp::Ordering::Greater => j += 1,
                        std::cmp::Ordering::Equal => {
                            out.push(a[i]);
                            i += 1;
                            j += 1;
                        }
                    }
                }
                Self::from_u16_indices(self.len, out.freeze())
            }
            (
                Some(PartialSelection::Indices { indices, .. }),
                Some(PartialSelection::Bitmap { bitmap, .. }),
            )
            | (
                Some(PartialSelection::Bitmap { bitmap, .. }),
                Some(PartialSelection::Indices { indices, .. }),
            ) => {
                let slice = indices.as_slice();
                let mut out = MutableBuffer::<u16>::with_capacity(slice.len());
                for &idx in slice {
                    if bitmap.is_set(usize::from(idx)) {
                        out.push(idx);
                    }
                }
                Self::from_u16_indices(self.len, out.freeze())
            }
            (
                Some(PartialSelection::Bitmap { bitmap: a, .. }),
                Some(PartialSelection::Bitmap { bitmap: b, .. }),
            ) => Self::from_bitmap(a.bitwise_and(b)),
        }
    }

    /// Physical positions selected by `self` that have not been selected by `other`.
    pub fn difference(&self, other: &Self) -> Self {
        assert_eq!(self.len, other.len);
        match (self.partial.as_deref(), other.partial.as_deref()) {
            (_, None) | (Some(PartialSelection::Empty(_)), _) => Self::empty(self.len),
            (_, Some(PartialSelection::Empty(_))) => self.clone(),
            (
                Some(PartialSelection::Indices { indices: a, .. }),
                Some(PartialSelection::Indices { indices: b, .. }),
            ) => {
                let (a, b) = (a.as_slice(), b.as_slice());
                let mut out = MutableBuffer::<u16>::with_capacity(a.len());
                let (mut i, mut j) = (0, 0);
                while i < a.len() && j < b.len() {
                    match a[i].cmp(&b[j]) {
                        std::cmp::Ordering::Less => {
                            out.push(a[i]);
                            i += 1;
                        }
                        std::cmp::Ordering::Greater => j += 1,
                        std::cmp::Ordering::Equal => {
                            i += 1;
                            j += 1;
                        }
                    }
                }
                for &idx in &a[i..] {
                    out.push(idx);
                }
                Self::from_u16_indices(self.len, out.freeze())
            }
            (
                Some(PartialSelection::Indices { indices, .. }),
                Some(PartialSelection::Bitmap { bitmap, .. }),
            ) => {
                let slice = indices.as_slice();
                let mut out = MutableBuffer::<u16>::with_capacity(slice.len());
                for &idx in slice {
                    if !bitmap.is_set(usize::from(idx)) {
                        out.push(idx);
                    }
                }
                Self::from_u16_indices(self.len, out.freeze())
            }
            (None, Some(_)) => Self::from_bitmap(other.bitmap().expect("non-All").bitwise_not()),
            (Some(PartialSelection::Bitmap { bitmap: a, .. }), Some(_)) => {
                let b = other.bitmap().expect("non-All");
                Self::from_bitmap(a.combine_words(b, |x, y| x & !y))
            }
        }
    }

    pub fn union(&self, other: &Self) -> Self {
        assert_eq!(self.len, other.len);
        match (self.partial.as_deref(), other.partial.as_deref()) {
            (None, _) | (_, None) => Self::all(self.len),
            (Some(PartialSelection::Empty(_)), _) => other.clone(),
            (_, Some(PartialSelection::Empty(_))) => self.clone(),
            (
                Some(PartialSelection::Indices { indices: a, .. }),
                Some(PartialSelection::Indices { indices: b, .. }),
            ) => {
                let (a, b) = (a.as_slice(), b.as_slice());
                let mut out =
                    MutableBuffer::<u16>::with_capacity((a.len() + b.len()).min(self.len));
                let (mut i, mut j) = (0, 0);
                while i < a.len() && j < b.len() {
                    match a[i].cmp(&b[j]) {
                        std::cmp::Ordering::Less => {
                            out.push(a[i]);
                            i += 1;
                        }
                        std::cmp::Ordering::Greater => {
                            out.push(b[j]);
                            j += 1;
                        }
                        std::cmp::Ordering::Equal => {
                            out.push(a[i]);
                            i += 1;
                            j += 1;
                        }
                    }
                }
                for &idx in &a[i..] {
                    out.push(idx);
                }
                for &idx in &b[j..] {
                    out.push(idx);
                }
                Self::from_u16_indices(self.len, out.freeze())
            }
            _ => Self::from_bitmap(
                self.bitmap()
                    .expect("non-All")
                    .bitwise_or(other.bitmap().expect("non-All")),
            ),
        }
    }

    pub fn slice(&self, offset: usize, len: usize) -> Self {
        assert!(offset.saturating_add(len) <= self.len);
        match self.partial.as_deref() {
            None => Self::all(len),
            Some(PartialSelection::Empty(_)) => Self::empty(len),
            Some(PartialSelection::Indices { indices, .. }) => {
                let slice = indices.as_slice();
                let start = slice.partition_point(|&i| usize::from(i) < offset);
                let end =
                    slice[start..].partition_point(|&i| usize::from(i) < offset + len) + start;
                if end == start {
                    return Self::empty(len);
                }
                if end - start == len {
                    return Self::all(len);
                }
                let mut out = MutableBuffer::<u16>::with_capacity(end - start);
                for &idx in &slice[start..end] {
                    out.push(idx - offset as u16);
                }
                Self::from_u16_indices(len, out.freeze())
            }
            Some(PartialSelection::Bitmap { bitmap, .. }) => {
                Self::from_bitmap(bitmap.slice(offset, len))
            }
        }
    }

    /// Clears `out` and writes all active physical row indices into it, reusing its heap
    /// allocation across batches.
    pub fn write_indices_into(&self, out: &mut Vec<u32>) {
        out.clear();
        match self.partial.as_deref() {
            None => {
                out.reserve(self.len);
                out.extend(0..self.len as u32);
            }
            Some(PartialSelection::Empty(_)) => {}
            Some(PartialSelection::Indices { indices, .. }) => {
                let slice = indices.as_slice();
                out.reserve(slice.len());
                out.extend(slice.iter().map(|&i| u32::from(i)));
            }
            Some(PartialSelection::Bitmap { bitmap, indices }) => {
                if let Some(cached) = indices.get() {
                    let slice = cached.as_slice();
                    out.reserve(slice.len());
                    out.extend(slice.iter().map(|&i| u32::from(i)));
                } else {
                    out.reserve(self.active_count);
                    out.extend(bitmap.iter_set_bits().map(|i| i as u32));
                }
            }
        }
    }

    pub fn to_indices(&self) -> Vec<u32> {
        let mut out = Vec::new();
        self.write_indices_into(&mut out);
        out
    }

    pub fn iter_selected(&self) -> SelectedIter<'_> {
        match self.partial.as_deref() {
            None => SelectedIter::Range(0..self.len),
            Some(PartialSelection::Empty(_)) => SelectedIter::Range(0..0),
            Some(PartialSelection::Indices { indices, .. }) => {
                SelectedIter::Indices(indices.as_slice().iter())
            }
            Some(PartialSelection::Bitmap { bitmap, indices }) => {
                if let Some(cached) = indices.get() {
                    SelectedIter::Indices(cached.as_slice().iter())
                } else {
                    SelectedIter::Bits(bitmap.iter_set_bits())
                }
            }
        }
    }
}

pub enum SelectedIter<'a> {
    Range(std::ops::Range<usize>),
    Indices(std::slice::Iter<'a, u16>),
    Bits(SetBitIter<'a>),
}

impl<'a> Iterator for SelectedIter<'a> {
    type Item = usize;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        match self {
            SelectedIter::Range(r) => r.next(),
            SelectedIter::Indices(it) => it.next().map(|&i| usize::from(i)),
            SelectedIter::Bits(b) => b.next(),
        }
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        match self {
            SelectedIter::Range(r) => r.size_hint(),
            SelectedIter::Indices(it) => it.size_hint(),
            SelectedIter::Bits(b) => b.size_hint(),
        }
    }
}
