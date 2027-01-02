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

//! Cache-line-aligned slab allocation, per-thread slab pooling, and immutable byte slabs.

use std::alloc::Layout;
use std::alloc::alloc;
use std::alloc::alloc_zeroed;
use std::alloc::dealloc;
use std::alloc::handle_alloc_error;
use std::cell::RefCell;
use std::fmt;
use std::ops::Deref;
use std::ptr::NonNull;
use std::sync::Arc;

use crate::AlignedBuffer;
use crate::BufferBacking;
use crate::ByteBuffer;
use crate::MutableBuffer;

/// Cache-line alignment (64 bytes) guaranteed for every allocated slab and buffer base pointer.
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

/// Fallible buffer allocation, slicing, or typed-mount error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BufferAllocError {
    /// Requested element count or byte length overflowed `usize` or `Layout` limits.
    Overflow,
    /// Global allocator returned null for `requested_bytes`.
    OutOfMemory { requested_bytes: usize },
    /// Offset or pointer alignment did not satisfy the required `align` bytes.
    Misaligned { align: usize, offset: usize },
    /// Requested `[offset..offset + len)` exceeded `available` elements or bytes.
    OutOfBounds {
        offset: usize,
        len: usize,
        available: usize,
    },
}

impl fmt::Display for BufferAllocError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {
            Self::Overflow => write!(f, "aligned buffer size or layout overflow"),
            Self::OutOfMemory { requested_bytes } => {
                write!(f, "failed to allocate {requested_bytes} aligned bytes")
            }
            Self::Misaligned { align, offset } => {
                write!(
                    f,
                    "buffer offset/address {offset} is not {align}-byte aligned"
                )
            }
            Self::OutOfBounds {
                offset,
                len,
                available,
            } => write!(
                f,
                "buffer slice [{offset}..+{len}) out of bounds for length {available}"
            ),
        }
    }
}

impl std::error::Error for BufferAllocError {}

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
pub(crate) fn pool_class<T>(bytes: usize) -> Option<(usize, usize)> {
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

pub(crate) struct RawAligned<T: Copy> {
    pub(crate) ptr: NonNull<T>,
    pub(crate) cap: usize,
    pub(crate) layout: Layout,
}

// SAFETY: `RawAligned<T>` owns its heap allocation exclusively (shared only via `Arc` once frozen)
// and transfers/shares `T` values subject to `T: Send`/`T: Sync`.
unsafe impl<T: Copy + Send> Send for RawAligned<T> {}
unsafe impl<T: Copy + Sync> Sync for RawAligned<T> {}

impl<T: Copy> RawAligned<T> {
    fn try_layout_for(cap: usize) -> Result<Option<Layout>, BufferAllocError> {
        let elem_size = std::mem::size_of::<T>();
        if cap == 0 || elem_size == 0 {
            return Ok(None);
        }
        let size = cap
            .checked_mul(elem_size)
            .ok_or(BufferAllocError::Overflow)?;
        let align = CACHE_LINE_ALIGN.max(std::mem::align_of::<T>());
        Layout::from_size_align(size, align)
            .map(Some)
            .map_err(|_| BufferAllocError::Overflow)
    }

    pub(crate) fn try_alloc(cap: usize) -> Result<Self, BufferAllocError> {
        let elem_size = std::mem::size_of::<T>();
        if cap == 0 || elem_size == 0 {
            return Ok(Self {
                ptr: NonNull::dangling(),
                cap,
                layout: Layout::new::<u8>(),
            });
        }
        let bytes = cap
            .checked_mul(elem_size)
            .ok_or(BufferAllocError::Overflow)?;
        if let Some((class_idx, class_bytes)) = pool_class::<T>(bytes) {
            let layout = Layout::from_size_align(class_bytes, CACHE_LINE_ALIGN)
                .map_err(|_| BufferAllocError::Overflow)?;
            let ptr = if let Some(cached) = tls_slab_pop(class_idx, class_bytes) {
                cached.cast::<T>()
            } else {
                // SAFETY: `layout` has non-zero size (`class_bytes >= 512`) and valid 64B
                // alignment.
                let raw = unsafe { alloc(layout) };
                NonNull::new(raw.cast::<T>()).ok_or(BufferAllocError::OutOfMemory {
                    requested_bytes: layout.size(),
                })?
            };
            return Ok(Self { ptr, cap, layout });
        }
        let layout = Self::try_layout_for(cap)?.ok_or(BufferAllocError::Overflow)?;
        // SAFETY: `layout` has non-zero size (`cap > 0` and `size_of::<T>() > 0`) and
        // valid power-of-two alignment from `Layout::from_size_align`.
        let raw = unsafe { alloc(layout) };
        let ptr = NonNull::new(raw.cast::<T>()).ok_or(BufferAllocError::OutOfMemory {
            requested_bytes: layout.size(),
        })?;
        Ok(Self { ptr, cap, layout })
    }

    pub(crate) fn try_alloc_zeroed(cap: usize) -> Result<Self, BufferAllocError> {
        let elem_size = std::mem::size_of::<T>();
        if cap == 0 || elem_size == 0 {
            return Ok(Self {
                ptr: NonNull::dangling(),
                cap,
                layout: Layout::new::<u8>(),
            });
        }
        let bytes = cap
            .checked_mul(elem_size)
            .ok_or(BufferAllocError::Overflow)?;
        if let Some((class_idx, class_bytes)) = pool_class::<T>(bytes) {
            let layout = Layout::from_size_align(class_bytes, CACHE_LINE_ALIGN)
                .map_err(|_| BufferAllocError::Overflow)?;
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
                NonNull::new(raw.cast::<T>()).ok_or(BufferAllocError::OutOfMemory {
                    requested_bytes: layout.size(),
                })?
            };
            return Ok(Self { ptr, cap, layout });
        }
        let layout = Self::try_layout_for(cap)?.ok_or(BufferAllocError::Overflow)?;
        // SAFETY: `layout` has non-zero size and valid power-of-two alignment.
        let raw = unsafe { alloc_zeroed(layout) };
        let ptr = NonNull::new(raw.cast::<T>()).ok_or(BufferAllocError::OutOfMemory {
            requested_bytes: layout.size(),
        })?;
        Ok(Self { ptr, cap, layout })
    }

    pub(crate) fn alloc(cap: usize) -> Self {
        match Self::try_alloc(cap) {
            Ok(raw) => raw,
            Err(BufferAllocError::Overflow) => panic!("AlignedBuffer size overflow"),
            Err(BufferAllocError::OutOfMemory { requested_bytes }) => {
                let align = CACHE_LINE_ALIGN.max(std::mem::align_of::<T>());
                let layout =
                    Layout::from_size_align(requested_bytes, align).unwrap_or(Layout::new::<u8>());
                handle_alloc_error(layout)
            }
            Err(err) => panic!("AlignedBuffer allocation error: {err}"),
        }
    }

    pub(crate) fn alloc_zeroed(cap: usize) -> Self {
        match Self::try_alloc_zeroed(cap) {
            Ok(raw) => raw,
            Err(BufferAllocError::Overflow) => panic!("AlignedBuffer size overflow"),
            Err(BufferAllocError::OutOfMemory { requested_bytes }) => {
                let align = CACHE_LINE_ALIGN.max(std::mem::align_of::<T>());
                let layout =
                    Layout::from_size_align(requested_bytes, align).unwrap_or(Layout::new::<u8>());
                handle_alloc_error(layout)
            }
            Err(err) => panic!("AlignedBuffer allocation error: {err}"),
        }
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
                dealloc(self.ptr.as_ptr().cast::<u8>(), self.layout);
            }
        }
    }
}

/// Mutable 64-byte-aligned byte slab that can be populated directly (e.g., via decompression or
/// frame encoding) and frozen into an immutable [`AlignedSlab`] or [`ByteBuffer`] with zero copy.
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
    /// Fallibly allocates a zero-initialized 64-byte-aligned slab of `len` bytes.
    pub fn try_zeroed(len: usize) -> Result<Self, BufferAllocError> {
        Ok(Self {
            raw: RawAligned::try_alloc_zeroed(len)?,
            len,
        })
    }

    pub fn zeroed(len: usize) -> Self {
        Self {
            raw: RawAligned::alloc_zeroed(len),
            len,
        }
    }

    /// Fallibly copies `src` into a fresh 64-byte-aligned slab.
    pub fn try_from_slice(src: &[u8]) -> Result<Self, BufferAllocError> {
        if src.is_empty() {
            return Self::try_zeroed(0);
        }
        let raw = RawAligned::<u8>::try_alloc(src.len())?;
        // SAFETY: `raw` owns `src.len()` uninitialized bytes disjoint from `src`.
        unsafe {
            std::ptr::copy_nonoverlapping(src.as_ptr(), raw.ptr.as_ptr(), src.len());
        }
        Ok(Self {
            raw,
            len: src.len(),
        })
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

    /// Freezes directly into an immutable [`ByteBuffer`] with zero copy.
    pub fn into_bytes(self) -> ByteBuffer {
        if self.len == 0 {
            return ByteBuffer::empty();
        }
        let ptr = self.raw.ptr;
        AlignedBuffer {
            backing: BufferBacking::Owned(Arc::new(self.raw)),
            ptr,
            len: self.len,
        }
    }
}

/// Immutable, reference-counted 64-byte-aligned byte slab supporting zero-copy mounting of
/// multiple typed [`AlignedBuffer<T>`] columns and arbitrary [`ByteBuffer`] sub-slices.
#[derive(Clone)]
pub struct AlignedSlab {
    pub(crate) raw: Arc<RawAligned<u8>>,
    pub(crate) len: usize,
}

impl AlignedSlab {
    pub fn try_from_slice(src: &[u8]) -> Result<Self, BufferAllocError> {
        MutableAlignedSlab::try_from_slice(src).map(MutableAlignedSlab::freeze)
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

    /// Converts this slab into a full-range [`ByteBuffer`] in O(1) without copying.
    pub fn into_bytes(self) -> ByteBuffer {
        if self.len == 0 {
            return ByteBuffer::empty();
        }
        let ptr = self.raw.ptr;
        AlignedBuffer {
            backing: BufferBacking::SharedSlab(self.raw),
            ptr,
            len: self.len,
        }
    }

    /// Mounts a full-range [`ByteBuffer`] view over this slab in O(1).
    pub fn as_bytes(&self) -> ByteBuffer {
        self.slice_bytes(0, self.len)
    }

    /// Mounts an arbitrary `[byte_offset..byte_offset + len)` byte sub-slice in O(1).
    pub fn try_slice_bytes(
        &self,
        byte_offset: usize,
        len: usize,
    ) -> Result<ByteBuffer, BufferAllocError> {
        let Some(end) = byte_offset.checked_add(len) else {
            return Err(BufferAllocError::Overflow);
        };
        if end > self.len {
            return Err(BufferAllocError::OutOfBounds {
                offset: byte_offset,
                len,
                available: self.len,
            });
        }
        if len == 0 {
            return Ok(ByteBuffer::empty());
        }
        // SAFETY: `end <= self.len` and `len > 0`, so `byte_offset` lies within the live slab.
        let base = unsafe { self.raw.ptr.as_ptr().add(byte_offset) };
        // SAFETY: `base` is derived from a non-null slab allocation.
        let ptr = unsafe { NonNull::new_unchecked(base) };
        Ok(AlignedBuffer {
            backing: BufferBacking::SharedSlab(Arc::clone(&self.raw)),
            ptr,
            len,
        })
    }

    /// Mounts an arbitrary `[byte_offset..byte_offset + len)` byte sub-slice in O(1).
    ///
    /// # Panics
    /// Panics if the byte range overflows or lies outside `self`.
    pub fn slice_bytes(&self, byte_offset: usize, len: usize) -> ByteBuffer {
        self.try_slice_bytes(byte_offset, len)
            .unwrap_or_else(|err| panic!("AlignedSlab::slice_bytes failed: {err}"))
    }
}

impl Deref for AlignedSlab {
    type Target = [u8];

    fn deref(&self) -> &Self::Target {
        self.as_slice()
    }
}

impl fmt::Debug for AlignedSlab {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AlignedSlab")
            .field("ptr", &self.as_ptr())
            .field("len", &self.len)
            .finish()
    }
}

/// Strong reference count of `slab`'s underlying allocation (test-only).
#[cfg(feature = "test-utils")]
pub fn slab_ref_count(slab: &AlignedSlab) -> usize {
    Arc::strong_count(&slab.raw)
}
