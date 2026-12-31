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

use std::alloc::Layout;
use std::alloc::alloc;
use std::alloc::alloc_zeroed;
use std::alloc::dealloc;
use std::alloc::handle_alloc_error;
use std::cell::RefCell;
use std::ops::Deref;
use std::ops::DerefMut;
use std::ptr::NonNull;
use std::sync::Arc;

pub const CACHE_LINE_ALIGN: usize = 64;

/// Minimum slab size class cached in the per-thread 64-byte-aligned free list (512 B).
const MIN_SLAB_CLASS_BYTES: usize = 512;
/// Maximum slab size class cached in the per-thread 64-byte-aligned free list (128 KiB).
const MAX_SLAB_CLASS_BYTES: usize = 128 * 1024;
/// Number of power-of-two size classes covering `512 B ..= 128 KiB`.
const NUM_SLAB_CLASSES: usize = 9;
/// Per-thread total cached slab memory ceiling (2 MiB).
const MAX_TLS_SLAB_BYTES: usize = 2 * 1024 * 1024;
/// Soft per-bucket byte ceiling so no single size class monopolizes the thread budget (512 KiB).
const MAX_SLAB_CLASS_BUDGET_BYTES: usize = 512 * 1024;
/// Hard per-bucket entry cap for tiny size classes.
const MAX_SLABS_PER_BUCKET: usize = 64;

struct TlsSlabPool {
    buckets: [Vec<NonNull<u8>>; NUM_SLAB_CLASSES],
    total_bytes: usize,
}

impl TlsSlabPool {
    const fn new() -> Self {
        Self {
            buckets: [const { Vec::new() }; NUM_SLAB_CLASSES],
            total_bytes: 0,
        }
    }

    #[inline]
    fn pop(&mut self, class_idx: usize, class_bytes: usize) -> Option<NonNull<u8>> {
        let ptr = self.buckets[class_idx].pop()?;
        self.total_bytes = self.total_bytes.saturating_sub(class_bytes);
        Some(ptr)
    }

    #[inline]
    fn push(&mut self, class_idx: usize, class_bytes: usize, ptr: NonNull<u8>) -> bool {
        let max_entries = (MAX_SLAB_CLASS_BUDGET_BYTES / class_bytes).min(MAX_SLABS_PER_BUCKET);
        if self.buckets[class_idx].len() >= max_entries {
            return false;
        }
        while self.total_bytes.saturating_add(class_bytes) > MAX_TLS_SLAB_BYTES {
            let mut evict_idx = None;
            let mut evict_total = 0usize;
            for (idx, bucket) in self.buckets.iter().enumerate() {
                if idx == class_idx || bucket.is_empty() {
                    continue;
                }
                let bucket_bytes = bucket.len() * (MIN_SLAB_CLASS_BYTES << idx);
                if bucket_bytes > evict_total {
                    evict_total = bucket_bytes;
                    evict_idx = Some(idx);
                }
            }
            let Some(idx) = evict_idx else {
                return false;
            };
            let evict_class_bytes = MIN_SLAB_CLASS_BYTES << idx;
            let Some(evict_ptr) = self.buckets[idx].pop() else {
                return false;
            };
            self.total_bytes = self.total_bytes.saturating_sub(evict_class_bytes);
            let layout = Layout::from_size_align(evict_class_bytes, CACHE_LINE_ALIGN)
                .expect("valid slab class layout");
            // SAFETY: `evict_ptr` was allocated with `layout` and exclusively owned by this pool.
            unsafe {
                dealloc(evict_ptr.as_ptr(), layout);
            }
        }
        self.buckets[class_idx].push(ptr);
        self.total_bytes += class_bytes;
        true
    }
}

impl Drop for TlsSlabPool {
    fn drop(&mut self) {
        for (idx, bucket) in self.buckets.iter_mut().enumerate() {
            let class_bytes = MIN_SLAB_CLASS_BYTES << idx;
            let layout = Layout::from_size_align(class_bytes, CACHE_LINE_ALIGN)
                .expect("valid slab class layout");
            for ptr in bucket.drain(..) {
                // SAFETY: Every pointer in `bucket` was allocated with `layout` and exclusively
                // owned by this pool after `RawAligned::drop`.
                unsafe {
                    dealloc(ptr.as_ptr(), layout);
                }
            }
        }
        self.total_bytes = 0;
    }
}

thread_local! {
    static TLS_SLAB_POOL: RefCell<TlsSlabPool> = const { RefCell::new(TlsSlabPool::new()) };
}

#[inline]
fn pool_class<T>(bytes: usize) -> Option<(usize, usize)> {
    if std::mem::size_of::<T>() == 0
        || std::mem::align_of::<T>() > CACHE_LINE_ALIGN
        || bytes == 0
        || bytes > MAX_SLAB_CLASS_BYTES
    {
        return None;
    }
    let class_bytes = bytes.max(MIN_SLAB_CLASS_BYTES).next_power_of_two();
    let idx = (class_bytes.trailing_zeros() - MIN_SLAB_CLASS_BYTES.trailing_zeros()) as usize;
    debug_assert!(idx < NUM_SLAB_CLASSES);
    debug_assert_eq!(MIN_SLAB_CLASS_BYTES << idx, class_bytes);
    Some((idx, class_bytes))
}

#[inline]
fn tls_slab_pop(class_idx: usize, class_bytes: usize) -> Option<NonNull<u8>> {
    TLS_SLAB_POOL
        .try_with(|cell| {
            cell.try_borrow_mut()
                .ok()
                .and_then(|mut pool| pool.pop(class_idx, class_bytes))
        })
        .ok()
        .flatten()
}

#[inline]
fn tls_slab_push(class_idx: usize, class_bytes: usize, ptr: NonNull<u8>) -> bool {
    TLS_SLAB_POOL
        .try_with(|cell| {
            cell.try_borrow_mut()
                .is_ok_and(|mut pool| pool.push(class_idx, class_bytes, ptr))
        })
        .unwrap_or(false)
}

struct RawAligned<T: Copy> {
    ptr: NonNull<T>,
    cap: usize,
    layout: Layout,
}

// SAFETY: `RawAligned<T>` owns its heap allocation exclusively (shared only via `Arc` once frozen)
// and transfers/shares `T` values subject to `T: Send`/`T: Sync`.
unsafe impl<T: Copy + Send> Send for RawAligned<T> {}
unsafe impl<T: Copy + Sync> Sync for RawAligned<T> {}

impl<T: Copy> RawAligned<T> {
    fn layout_for(cap: usize) -> Option<Layout> {
        let elem_size = std::mem::size_of::<T>();
        if cap == 0 || elem_size == 0 {
            return None;
        }
        let size = cap
            .checked_mul(elem_size)
            .expect("AlignedBuffer size overflow");
        let align = CACHE_LINE_ALIGN.max(std::mem::align_of::<T>());
        Some(Layout::from_size_align(size, align).expect("Invalid AlignedBuffer layout"))
    }

    fn alloc(cap: usize) -> Self {
        let elem_size = std::mem::size_of::<T>();
        if cap == 0 || elem_size == 0 {
            return Self {
                ptr: NonNull::dangling(),
                cap,
                layout: Layout::new::<u8>(),
            };
        }
        let bytes = cap
            .checked_mul(elem_size)
            .expect("AlignedBuffer size overflow");
        if let Some((class_idx, class_bytes)) = pool_class::<T>(bytes) {
            let layout = Layout::from_size_align(class_bytes, CACHE_LINE_ALIGN)
                .expect("Invalid AlignedBuffer slab layout");
            let ptr = if let Some(cached) = tls_slab_pop(class_idx, class_bytes) {
                cached.cast::<T>()
            } else {
                // SAFETY: `layout` has non-zero size (`class_bytes >= 512`) and valid 64B
                // alignment.
                let raw = unsafe { alloc(layout) };
                NonNull::new(raw as *mut T).unwrap_or_else(|| handle_alloc_error(layout))
            };
            return Self { ptr, cap, layout };
        }
        let layout = Self::layout_for(cap).expect("non-zero layout");
        // SAFETY: `layout` has non-zero size (`cap > 0` and `size_of::<T>() > 0`) and
        // valid power-of-two alignment from `Layout::from_size_align`.
        let raw = unsafe { alloc(layout) };
        let ptr = NonNull::new(raw as *mut T).unwrap_or_else(|| handle_alloc_error(layout));
        Self { ptr, cap, layout }
    }

    fn alloc_zeroed(cap: usize) -> Self {
        let elem_size = std::mem::size_of::<T>();
        if cap == 0 || elem_size == 0 {
            return Self {
                ptr: NonNull::dangling(),
                cap,
                layout: Layout::new::<u8>(),
            };
        }
        let bytes = cap
            .checked_mul(elem_size)
            .expect("AlignedBuffer size overflow");
        if let Some((class_idx, class_bytes)) = pool_class::<T>(bytes) {
            let layout = Layout::from_size_align(class_bytes, CACHE_LINE_ALIGN)
                .expect("Invalid AlignedBuffer slab layout");
            let ptr = if let Some(cached) = tls_slab_pop(class_idx, class_bytes) {
                // SAFETY: `cached` owns `class_bytes >= bytes` writable bytes allocated with
                // `layout`. Zeroing `bytes` covers all `cap` elements before returning.
                unsafe {
                    std::ptr::write_bytes(cached.as_ptr(), 0, bytes);
                }
                cached.cast::<T>()
            } else {
                // SAFETY: `layout` has non-zero size (`class_bytes >= 512`) and valid 64B
                // alignment.
                let raw = unsafe { alloc_zeroed(layout) };
                NonNull::new(raw as *mut T).unwrap_or_else(|| handle_alloc_error(layout))
            };
            return Self { ptr, cap, layout };
        }
        let layout = Self::layout_for(cap).expect("non-zero layout");
        // SAFETY: `layout` has non-zero size and valid power-of-two alignment.
        let raw = unsafe { alloc_zeroed(layout) };
        let ptr = NonNull::new(raw as *mut T).unwrap_or_else(|| handle_alloc_error(layout));
        Self { ptr, cap, layout }
    }
}

impl<T: Copy> Drop for RawAligned<T> {
    fn drop(&mut self) {
        if self.cap > 0 && std::mem::size_of::<T>() > 0 {
            if let Some((class_idx, class_bytes)) = pool_class::<T>(self.layout.size()) {
                debug_assert_eq!(self.layout.size(), class_bytes);
                debug_assert_eq!(self.layout.align(), CACHE_LINE_ALIGN);
                if tls_slab_push(class_idx, class_bytes, self.ptr.cast::<u8>()) {
                    return;
                }
            }
            // SAFETY: `self.ptr` was allocated by `std::alloc::alloc(self.layout)` with the exact
            // same layout, and `T: Copy` requires no per-element destructors.
            unsafe {
                dealloc(self.ptr.as_ptr() as *mut u8, self.layout);
            }
        }
    }
}

/// Mutable 64-byte-aligned byte slab that can be populated directly (e.g., via `lz4_flex`
/// decompression or frame encoding) and frozen into an immutable [`AlignedSlab`] with zero copy.
pub struct MutableAlignedSlab {
    raw: RawAligned<u8>,
    len: usize,
}

impl From<MutableBuffer<u8>> for MutableAlignedSlab {
    fn from(bytes: MutableBuffer<u8>) -> Self {
        Self {
            raw: bytes.raw,
            len: bytes.len,
        }
    }
}

impl MutableAlignedSlab {
    pub fn zeroed(len: usize) -> Self {
        Self {
            raw: RawAligned::alloc_zeroed(len),
            len,
        }
    }

    pub fn from_slice(src: &[u8]) -> Self {
        if src.is_empty() {
            return Self::zeroed(0);
        }
        let raw = RawAligned::<u8>::alloc(src.len());
        // SAFETY: `raw` owns `src.len()` uninitialized bytes disjoint from `src`.
        unsafe {
            std::ptr::copy_nonoverlapping(src.as_ptr(), raw.ptr.as_ptr(), src.len());
        }
        Self {
            raw,
            len: src.len(),
        }
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn as_slice(&self) -> &[u8] {
        if self.len == 0 {
            return &[];
        }
        // SAFETY: `self.len <= self.raw.cap` and bytes `[0..self.len]` are initialized.
        unsafe { std::slice::from_raw_parts(self.raw.ptr.as_ptr(), self.len) }
    }

    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        if self.len == 0 {
            return &mut [];
        }
        // SAFETY: `&mut self` guarantees exclusive access and bytes `[0..self.len]` are
        // initialized.
        unsafe { std::slice::from_raw_parts_mut(self.raw.ptr.as_ptr(), self.len) }
    }

    pub fn freeze(self) -> AlignedSlab {
        AlignedSlab {
            raw: Arc::new(self.raw),
            len: self.len,
        }
    }
}

/// Immutable, reference-counted 64-byte-aligned byte slab supporting zero-copy mounting of
/// multiple typed [`AlignedBuffer<T>`] columns from a single `GooseFrame`.
#[derive(Clone)]
pub struct AlignedSlab {
    raw: Arc<RawAligned<u8>>,
    len: usize,
}

impl AlignedSlab {
    pub fn empty() -> Self {
        Self {
            raw: Arc::new(RawAligned::alloc(0)),
            len: 0,
        }
    }

    pub fn from_slice(src: &[u8]) -> Self {
        MutableAlignedSlab::from_slice(src).freeze()
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn as_ptr(&self) -> *const u8 {
        if self.len == 0 {
            NonNull::<u8>::dangling().as_ptr()
        } else {
            self.raw.ptr.as_ptr()
        }
    }

    pub fn as_slice(&self) -> &[u8] {
        if self.len == 0 {
            return &[];
        }
        // SAFETY: `self.len <= self.raw.cap` and bytes `[0..self.len]` are initialized.
        unsafe { std::slice::from_raw_parts(self.raw.ptr.as_ptr(), self.len) }
    }

    pub fn visit_allocation(&self, visit: &mut impl FnMut(usize, usize)) {
        if self.raw.cap != 0 {
            visit(self.raw.ptr.as_ptr() as usize, self.raw.layout.size());
        }
    }
}

impl Deref for AlignedSlab {
    type Target = [u8];

    fn deref(&self) -> &Self::Target {
        self.as_slice()
    }
}

impl std::fmt::Debug for AlignedSlab {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AlignedSlab")
            .field("ptr", &self.as_ptr())
            .field("len", &self.len)
            .finish()
    }
}

enum BufferBacking<T: Copy> {
    Owned(Arc<RawAligned<T>>),
    SharedSlab(Arc<RawAligned<u8>>),
}

impl<T: Copy> Clone for BufferBacking<T> {
    fn clone(&self) -> Self {
        match self {
            Self::Owned(raw) => Self::Owned(Arc::clone(raw)),
            Self::SharedSlab(slab) => Self::SharedSlab(Arc::clone(slab)),
        }
    }
}

/// 64-byte aligned, reference-counted immutable buffer supporting O(1) zero-copy slicing and
/// zero-copy mounting from a shared [`AlignedSlab`].
#[derive(Clone)]
pub struct AlignedBuffer<T: Copy + Default + Send + Sync + 'static> {
    backing: BufferBacking<T>,
    ptr: NonNull<T>,
    len: usize,
}

// SAFETY: `AlignedBuffer<T>` is immutable once created and holds an `Arc` to either
// `RawAligned<T>` or `RawAligned<u8>` covering `ptr..ptr + len`; `T: Send + Sync`.
unsafe impl<T: Copy + Default + Send + Sync + 'static> Send for AlignedBuffer<T> {}
unsafe impl<T: Copy + Default + Send + Sync + 'static> Sync for AlignedBuffer<T> {}

impl<T: Copy + Default + Send + Sync + 'static> AlignedBuffer<T> {
    pub fn empty() -> Self {
        Self {
            backing: BufferBacking::Owned(Arc::new(RawAligned::alloc(0))),
            ptr: NonNull::dangling(),
            len: 0,
        }
    }

    /// Mounts a typed slice directly from a shared 64-byte-aligned [`AlignedSlab`] with zero
    /// payload copy.
    ///
    /// An empty or zero-sized result does not retain `slab`.
    ///
    /// # Panics
    /// Panics when `align_of::<T>()` exceeds [`CACHE_LINE_ALIGN`], `byte_offset` is not
    /// 64-byte aligned, or the byte range lies outside `slab`.
    ///
    /// # Safety
    /// Every bit pattern in `slab[byte_offset..byte_offset + len * size_of::<T>()]` must be a
    /// valid `T` value.
    pub(crate) unsafe fn from_shared_slab_internal(
        slab: &AlignedSlab,
        byte_offset: usize,
        len: usize,
    ) -> Self {
        let align = std::mem::align_of::<T>();
        // The slab base only guarantees cache-line alignment.
        assert!(
            align <= CACHE_LINE_ALIGN,
            "AlignedBuffer::from_shared_slab element alignment {align} exceeds {CACHE_LINE_ALIGN}"
        );
        if len == 0 {
            return Self::empty();
        }
        let elem_size = std::mem::size_of::<T>();
        if elem_size == 0 {
            // Zero-sized values occupy no slab bytes, so a dangling pointer suffices.
            return Self {
                backing: BufferBacking::Owned(Arc::new(RawAligned::alloc(0))),
                ptr: NonNull::dangling(),
                len,
            };
        }
        assert_eq!(
            byte_offset % CACHE_LINE_ALIGN,
            0,
            "AlignedBuffer::from_shared_slab byte_offset {byte_offset} is not {CACHE_LINE_ALIGN}-byte aligned"
        );
        let byte_len = len
            .checked_mul(elem_size)
            .expect("AlignedBuffer::from_shared_slab byte length overflow");
        let end = byte_offset
            .checked_add(byte_len)
            .expect("AlignedBuffer::from_shared_slab end overflow");
        assert!(
            end <= slab.len,
            "AlignedBuffer::from_shared_slab [{byte_offset}..{end}) out of bounds for slab len {}",
            slab.len
        );
        // SAFETY: `end <= slab.len` and `byte_len > 0`, so `byte_offset` lies inside the live
        // non-empty slab allocation.
        let base = unsafe { slab.raw.ptr.as_ptr().add(byte_offset) };
        assert_eq!(
            base as usize % align,
            0,
            "AlignedBuffer::from_shared_slab pointer is not {align}-byte aligned"
        );
        // SAFETY: `base` is derived from the non-null slab pointer and is aligned for `T`.
        let ptr = unsafe { NonNull::new_unchecked(base.cast::<T>()) };
        Self {
            backing: BufferBacking::SharedSlab(Arc::clone(&slab.raw)),
            ptr,
            len,
        }
    }

    /// Test-only public wrapper around `Self::from_shared_slab_internal`.
    ///
    /// # Safety
    /// Every bit pattern in `slab[byte_offset..byte_offset + len * size_of::<T>()]` must be a
    /// valid `T` value.
    #[cfg(feature = "test-utils")]
    pub unsafe fn from_shared_slab(slab: &AlignedSlab, byte_offset: usize, len: usize) -> Self {
        // SAFETY: caller upholds the identical slab validity contract.
        unsafe { Self::from_shared_slab_internal(slab, byte_offset, len) }
    }

    pub fn from_slice(src: &[T]) -> Self {
        if src.is_empty() {
            return Self::empty();
        }
        let mut mb = MutableBuffer::with_capacity(src.len());
        mb.extend_from_slice(src);
        mb.freeze()
    }

    /// Gathers elements from `src` at `indices` into a freshly allocated 64-byte aligned buffer
    /// without per-element capacity checks or zero-initialization.
    ///
    /// Panics if an index is outside the source slice.
    #[inline]
    pub fn from_take(src: &[T], indices: &[u32]) -> Self {
        // For compact dictionaries (<= 64 entries), validate the maximum index once
        // (vectorizable max reduction) and gather from a power-of-two stack LUT so
        // the inner loop has zero per-element bounds checks and stays L1-resident.
        if indices.len() >= 32 && !src.is_empty() && src.len() <= 64 {
            let max = indices.iter().copied().max().unwrap_or(0) as usize;
            assert!(
                max < src.len(),
                "index out of bounds: the len is {} but the index is {}",
                src.len(),
                max
            );
            if src.len() <= 16 {
                let mut lut = [T::default(); 16];
                lut[..src.len()].copy_from_slice(src);
                return Self::from_fn(indices.len(), |i| lut[(indices[i] as usize) & 15]);
            }
            let mut lut = [T::default(); 64];
            lut[..src.len()].copy_from_slice(src);
            return Self::from_fn(indices.len(), |i| lut[(indices[i] as usize) & 63]);
        }
        Self::from_fn(indices.len(), |i| src[indices[i] as usize])
    }

    /// Initializes each position in the aligned allocation exactly once.
    #[inline]
    pub fn from_fn(len: usize, mut value_at: impl FnMut(usize) -> T) -> Self {
        Self::try_from_fn(len, |i| Some(value_at(i))).expect("infallible buffer initializer")
    }

    /// Initializes exactly once per position, dropping the allocation if initialization stops.
    #[inline]
    pub fn try_from_fn(len: usize, mut value_at: impl FnMut(usize) -> Option<T>) -> Option<Self> {
        if len == 0 {
            return Some(Self::empty());
        }
        let raw = RawAligned::<T>::alloc(len);
        let dst = raw.ptr.as_ptr();
        for i in 0..len {
            let val = value_at(i)?;
            // SAFETY: each i is within capacity. For zero-sized T the aligned
            // dangling pointer is valid for zero-sized writes.
            unsafe { dst.add(i).write(val) };
        }
        let ptr = raw.ptr;
        Some(Self {
            backing: BufferBacking::Owned(Arc::new(raw)),
            ptr,
            len,
        })
    }

    pub fn new_filled(val: T, len: usize) -> Self {
        if len == 0 {
            return Self::empty();
        }
        let mut mb = MutableBuffer::with_capacity(len);
        mb.resize(len, val);
        mb.freeze()
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn as_slice(&self) -> &[T] {
        if self.len == 0 {
            return &[];
        }
        // SAFETY: `self.ptr..self.ptr + self.len` lies within the live immutable backing and
        // every element is initialized.
        unsafe { std::slice::from_raw_parts(self.ptr.as_ptr(), self.len) }
    }

    /// Zero-copy slice in O(1).
    ///
    /// The underlying base allocation remains 64-byte cache-line aligned, while the sliced view
    /// starts at element `offset` (aligned to `align_of::<T>()`, not necessarily 64 bytes).
    pub fn slice(&self, offset: usize, len: usize) -> Self {
        assert!(
            offset.saturating_add(len) <= self.len,
            "AlignedBuffer::slice({offset}, {len}) out of bounds for len {}",
            self.len
        );
        if len == 0 {
            // An empty view must not keep the parent allocation alive.
            return Self::empty();
        }
        // SAFETY: `offset + len <= self.len` and `len > 0`, so `self.ptr.add(offset)` is valid and
        // non-null within the same allocation.
        let ptr = unsafe { NonNull::new_unchecked(self.ptr.as_ptr().add(offset)) };
        Self {
            backing: self.backing.clone(),
            ptr,
            len,
        }
    }

    pub(crate) fn backing_bytes(&self) -> usize {
        match &self.backing {
            BufferBacking::Owned(raw) => raw.cap * std::mem::size_of::<T>(),
            BufferBacking::SharedSlab(slab) => slab.cap,
        }
    }

    pub(crate) fn allocated_bytes(&self) -> usize {
        match &self.backing {
            BufferBacking::Owned(raw) => {
                if raw.cap == 0 || std::mem::size_of::<T>() == 0 {
                    0
                } else {
                    raw.layout.size()
                }
            }
            BufferBacking::SharedSlab(slab) => {
                if slab.cap == 0 {
                    0
                } else {
                    slab.layout.size()
                }
            }
        }
    }

    /// Copies into a fresh buffer sized to `self.len` when the current backing allocation
    /// (such as a multi-column `GooseFrame` slab or oversized parent buffer) exceeds a fresh
    /// allocation's exact size.
    pub(crate) fn detach_if_oversized(&self) -> Option<Self> {
        (self.allocated_bytes() > MutableBuffer::<T>::allocation_bytes_for_capacity(self.len))
            .then(|| Self::from_slice(self.as_slice()))
    }

    /// Copies into a tightly-sized buffer when the backing allocation exceeds `min_bytes` and
    /// holds more than 4x the active slice bytes, releasing the oversized backing `Arc`.
    pub(crate) fn shrink_if_sparse(&self, min_bytes: usize) -> Option<Self> {
        let backing = self.backing_bytes();
        let live = self.len * std::mem::size_of::<T>();
        (backing > min_bytes && live.saturating_mul(4) < backing)
            .then(|| Self::from_slice(self.as_slice()))
    }

    pub fn visit_allocation(&self, visit: &mut impl FnMut(usize, usize)) {
        self.visit_backing_classified(false, &mut |id, bytes, _| visit(id, bytes));
    }

    pub(crate) fn visit_backing_classified(
        &self,
        parent_exclusive: bool,
        visit: &mut impl FnMut(usize, usize, bool),
    ) {
        match &self.backing {
            BufferBacking::Owned(raw) => {
                let elem_size = std::mem::size_of::<T>();
                if raw.cap != 0 && elem_size != 0 {
                    visit(
                        raw.ptr.as_ptr() as usize,
                        raw.layout.size(),
                        parent_exclusive && Arc::strong_count(raw) == 1,
                    );
                }
            }
            BufferBacking::SharedSlab(slab) => {
                if slab.cap != 0 {
                    visit(
                        slab.ptr.as_ptr() as usize,
                        slab.layout.size(),
                        parent_exclusive && Arc::strong_count(slab) == 1,
                    );
                }
            }
        }
    }

    pub fn as_ptr(&self) -> *const T {
        if self.len == 0 {
            NonNull::<T>::dangling().as_ptr()
        } else {
            self.ptr.as_ptr()
        }
    }
}

impl AlignedBuffer<u8> {
    /// Safe zero-copy byte-slice mount from a shared 64-byte-aligned [`AlignedSlab`].
    pub(crate) fn from_shared_slab_bytes_internal(
        slab: &AlignedSlab,
        byte_offset: usize,
        len: usize,
    ) -> Self {
        // SAFETY: every byte pattern is a valid `u8`.
        unsafe { Self::from_shared_slab_internal(slab, byte_offset, len) }
    }

    /// Test-only public wrapper around `Self::from_shared_slab_bytes_internal`.
    #[cfg(feature = "test-utils")]
    pub fn from_shared_slab_bytes(slab: &AlignedSlab, byte_offset: usize, len: usize) -> Self {
        Self::from_shared_slab_bytes_internal(slab, byte_offset, len)
    }
}

impl<T: Copy + Default + Send + Sync + 'static> Deref for AlignedBuffer<T> {
    type Target = [T];

    fn deref(&self) -> &Self::Target {
        self.as_slice()
    }
}

impl<T: Copy + Default + Send + Sync + PartialEq + 'static> PartialEq for AlignedBuffer<T> {
    fn eq(&self, other: &Self) -> bool {
        self.as_slice() == other.as_slice()
    }
}

impl<T: Copy + Default + Send + Sync + std::fmt::Debug + 'static> std::fmt::Debug
    for AlignedBuffer<T>
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_list().entries(self.as_slice().iter()).finish()
    }
}

impl<T: Copy + Default + Send + Sync + 'static> From<Vec<T>> for AlignedBuffer<T> {
    fn from(v: Vec<T>) -> Self {
        Self::from_slice(&v)
    }
}

/// 64-byte aligned mutable buffer builder that freezes into an `AlignedBuffer<T>`.
pub struct MutableBuffer<T: Copy + Default + Send + Sync + 'static> {
    raw: RawAligned<T>,
    len: usize,
}

impl<T: Copy + Default + Send + Sync + 'static> MutableBuffer<T> {
    /// Backing bytes for a fresh buffer of this capacity, including slab rounding.
    /// Saturates on overflow so callers can check a budget before allocation.
    #[inline]
    pub fn allocation_bytes_for_capacity(cap: usize) -> usize {
        let bytes = cap.saturating_mul(std::mem::size_of::<T>());
        pool_class::<T>(bytes).map_or(bytes, |(_, class_bytes)| class_bytes)
    }

    pub fn new() -> Self {
        Self {
            raw: RawAligned::alloc(0),
            len: 0,
        }
    }

    pub fn with_capacity(cap: usize) -> Self {
        Self {
            raw: RawAligned::alloc(cap),
            len: 0,
        }
    }

    /// Initializes each slot to the type's default value. For numeric types,
    /// this is zero. Arbitrary types need a valid value in every slot.
    pub fn zeroed(len: usize) -> Self {
        Self::filled(T::default(), len)
    }

    pub fn filled(val: T, len: usize) -> Self {
        let mut buf = Self::with_capacity(len);
        buf.resize(len, val);
        buf
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn capacity(&self) -> usize {
        self.raw.cap
    }

    #[inline]
    pub fn reserve(&mut self, additional: usize) {
        let needed = self.len.checked_add(additional).expect("capacity overflow");
        if needed <= self.raw.cap {
            return;
        }
        self.reserve_slow(needed);
    }

    fn growth_capacity(&self) -> usize {
        self.raw.cap.max(8).saturating_mul(2)
    }

    pub(crate) fn push_growth_bytes(&self) -> usize {
        if self.len == self.raw.cap {
            (self.growth_capacity() - self.raw.cap).saturating_mul(size_of::<T>())
        } else {
            0
        }
    }

    #[cold]
    #[inline(never)]
    fn reserve_slow(&mut self, needed: usize) {
        self.reserve_to(self.growth_capacity().max(needed), &mut |_, _| true);
    }

    pub(crate) fn reserve_to(
        &mut self,
        new_cap: usize,
        replace: &mut impl FnMut(usize, usize) -> bool,
    ) -> bool {
        if new_cap <= self.raw.cap
            || !replace(
                self.raw.cap * size_of::<T>(),
                new_cap.saturating_mul(size_of::<T>()),
            )
        {
            return false;
        }
        let new_raw = RawAligned::alloc(new_cap);
        if self.len > 0 && std::mem::size_of::<T>() > 0 {
            // SAFETY: `self.len <= self.raw.cap` and `self.len <= new_cap`, and the old and new
            // allocations are disjoint.
            unsafe {
                std::ptr::copy_nonoverlapping(
                    self.raw.ptr.as_ptr(),
                    new_raw.ptr.as_ptr(),
                    self.len,
                );
            }
        }
        self.raw = new_raw;
        true
    }

    #[inline]
    pub fn push(&mut self, value: T) {
        if self.len == self.raw.cap {
            self.reserve_slow(self.len.checked_add(1).expect("capacity overflow"));
        }
        if std::mem::size_of::<T>() > 0 {
            // SAFETY: `self.len < self.raw.cap` after `reserve_slow`.
            unsafe {
                self.raw.ptr.as_ptr().add(self.len).write(value);
            }
        }
        self.len += 1;
    }

    #[inline]
    pub fn extend_from_slice(&mut self, slice: &[T]) {
        if slice.is_empty() {
            return;
        }
        self.reserve(slice.len());
        if std::mem::size_of::<T>() > 0 {
            // SAFETY: `reserve` ensures `self.len + slice.len() <= self.raw.cap`, and `slice`
            // cannot alias `&mut self`'s heap allocation.
            unsafe {
                std::ptr::copy_nonoverlapping(
                    slice.as_ptr(),
                    self.raw.ptr.as_ptr().add(self.len),
                    slice.len(),
                );
            }
        }
        self.len += slice.len();
    }

    /// Writes every item from an exact-size iterator directly into uninitialized
    /// spare capacity without a prior zero-fill pass.
    #[inline]
    pub fn extend_exact<I>(&mut self, iter: I)
    where
        I: ExactSizeIterator<Item = T>,
    {
        let count = iter.len();
        self.reserve(count);
        let spare = &mut self.spare_capacity_mut()[..count];
        let mut written = 0;
        for (slot, value) in spare.iter_mut().zip(iter) {
            slot.write(value);
            written += 1;
        }
        debug_assert_eq!(written, count);
        // SAFETY: `written` elements starting at `self.len` were initialized above.
        unsafe { self.set_len(self.len + written) };
    }

    pub fn resize(&mut self, new_len: usize, val: T) {
        if new_len > self.len {
            let add = new_len - self.len;
            self.reserve(add);
            let dst = self.raw.ptr.as_ptr();
            for i in self.len..new_len {
                // SAFETY: reserve made room for each slot. Write into the
                // uninitialized allocation before exposing an initialized slice.
                unsafe { dst.add(i).write(val) };
            }
        }
        self.len = new_len;
    }

    pub fn as_slice(&self) -> &[T] {
        if self.len == 0 {
            return &[];
        }
        // SAFETY: `self.len <= self.raw.cap` and elements `[0..self.len]` are initialized.
        unsafe { std::slice::from_raw_parts(self.raw.ptr.as_ptr(), self.len) }
    }

    pub fn as_mut_slice(&mut self) -> &mut [T] {
        if self.len == 0 {
            return &mut [];
        }
        // SAFETY: `&mut self` guarantees exclusive access and elements `[0..self.len]` are
        // initialized.
        unsafe { std::slice::from_raw_parts_mut(self.raw.ptr.as_ptr(), self.len) }
    }

    /// Returns the remaining uninitialized capacity as a slice of `MaybeUninit<T>` so callers
    /// (including parallel builders) can write directly into disjoint chunks without a prior
    /// single-threaded zero-fill pass.
    pub fn spare_capacity_mut(&mut self) -> &mut [std::mem::MaybeUninit<T>] {
        let spare = self.raw.cap - self.len;
        if spare == 0 {
            return &mut [];
        }
        // SAFETY: `self.len <= self.raw.cap`, `&mut self` guarantees exclusive access, and the
        // region `[self.len..self.raw.cap]` lies within `self.raw`'s aligned allocation (or is
        // validly aligned for a ZST).
        unsafe {
            std::slice::from_raw_parts_mut(
                self.raw
                    .ptr
                    .as_ptr()
                    .add(self.len)
                    .cast::<std::mem::MaybeUninit<T>>(),
                spare,
            )
        }
    }

    /// Sets the buffer length after initializing elements through [`Self::spare_capacity_mut`].
    ///
    /// # Safety
    /// `new_len` must be `<= self.capacity()`, and every element in `0..new_len` must be
    /// initialized.
    pub unsafe fn set_len(&mut self, new_len: usize) {
        debug_assert!(new_len <= self.raw.cap);
        self.len = new_len;
    }

    pub fn freeze(self) -> AlignedBuffer<T> {
        let ptr = if self.len == 0 {
            NonNull::dangling()
        } else {
            self.raw.ptr
        };
        AlignedBuffer {
            backing: BufferBacking::Owned(Arc::new(self.raw)),
            ptr,
            len: self.len,
        }
    }
}

// Only integer and IEEE floating-point types accept arbitrary input bit patterns.
macro_rules! extend_le_bytes {
    ($ty:ty, $width:literal) => {
        impl MutableBuffer<$ty> {
            /// Appends little-endian values from a potentially unaligned byte stream.
            pub fn extend_from_le_bytes(&mut self, bytes: &[u8]) {
                let (values, tail) = bytes.as_chunks::<$width>();
                assert!(tail.is_empty(), "partial numeric value");
                self.reserve(values.len());
                #[cfg(target_endian = "little")]
                {
                    // SAFETY: reserve guarantees writable space for every copied byte. The
                    // byte slice cannot overlap our exclusive allocation, and all bit patterns
                    // are valid for this numeric type in native little-endian order.
                    unsafe {
                        std::ptr::copy_nonoverlapping(
                            bytes.as_ptr(),
                            self.raw.ptr.as_ptr().add(self.len).cast::<u8>(),
                            bytes.len(),
                        );
                    }
                    self.len += values.len();
                }
                #[cfg(target_endian = "big")]
                for value in values {
                    self.push(<$ty>::from_le_bytes(*value));
                }
            }
        }
    };
}
extend_le_bytes!(i32, 4);
extend_le_bytes!(i64, 8);
extend_le_bytes!(f32, 4);
extend_le_bytes!(f64, 8);

impl<T: Copy + Default + Send + Sync + 'static> Default for MutableBuffer<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: Copy + Default + Send + Sync + 'static> Deref for MutableBuffer<T> {
    type Target = [T];

    fn deref(&self) -> &Self::Target {
        self.as_slice()
    }
}

impl<T: Copy + Default + Send + Sync + 'static> DerefMut for MutableBuffer<T> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.as_mut_slice()
    }
}

/// Strong reference count of `slab`'s underlying allocation (test-only).
#[cfg(feature = "test-utils")]
pub fn slab_ref_count(slab: &AlignedSlab) -> usize {
    Arc::strong_count(&slab.raw)
}
