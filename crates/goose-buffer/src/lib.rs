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

//! Zero-dependency 64-byte-aligned kernel byte and typed-slab buffers.
//!
//! Provides:
//! - [`AlignedSlab`] / [`MutableAlignedSlab`] backed by a per-thread 64-byte-aligned slab pool
//! - [`AlignedBuffer<T>`] and [`ByteBuffer`] (`AlignedBuffer<u8>`) with O(1) zero-copy slicing,
//!   typed slab mounting, root-allocation introspection, sparse compaction, and a single safe
//!   [`ByteBuffer::from_owner`] adapter for outer I/O edge integrations
//! - [`MutableBuffer<T>`] with fallible `try_*` sizing entry points for untrusted format and wire
//!   headers

mod pool;

use std::ops::Deref;
use std::ops::DerefMut;
use std::ptr::NonNull;
use std::sync::Arc;

pub use pool::AlignedSlab;
pub use pool::BufferAllocError;
pub use pool::CACHE_LINE_ALIGN;
pub use pool::MutableAlignedSlab;
use pool::RawAligned;
use pool::pool_class;
#[cfg(feature = "test-utils")]
pub use pool::slab_ref_count;

/// Immutable byte buffer backed by a 64-byte-aligned slab or external edge owner.
pub type ByteBuffer = AlignedBuffer<u8>;

trait ExternalByteOwner: Send + Sync + 'static {
    fn as_bytes(&self) -> &[u8];
}

struct OwnerWrapper<O>(O);

impl<O: AsRef<[u8]> + Send + Sync + 'static> ExternalByteOwner for OwnerWrapper<O> {
    #[inline]
    fn as_bytes(&self) -> &[u8] {
        self.0.as_ref()
    }
}

/// Sized thin-pointer indirection so `BufferBacking::External(Arc<ExternalByteBox>)` stays a
/// single 8-byte pointer and `AlignedBuffer<T>` remains 32 bytes with zero size regression.
pub(crate) struct ExternalByteBox {
    owner: Box<dyn ExternalByteOwner>,
}

// `ExternalByteBox` only ever exposes an immutable `&[u8]` view after construction.
impl std::panic::UnwindSafe for ExternalByteBox {}
impl std::panic::RefUnwindSafe for ExternalByteBox {}

impl ExternalByteBox {
    #[inline]
    fn as_bytes(&self) -> &[u8] {
        self.owner.as_bytes()
    }
}

pub(crate) enum BufferBacking<T: Copy> {
    Owned(Arc<RawAligned<T>>),
    SharedSlab(Arc<RawAligned<u8>>),
    External(Arc<ExternalByteBox>),
}

#[cfg(target_pointer_width = "64")]
const _: () = {
    assert!(std::mem::size_of::<AlignedBuffer<u8>>() == 32);
    assert!(std::mem::size_of::<AlignedBuffer<u64>>() == 32);
};

impl<T: Copy> Clone for BufferBacking<T> {
    fn clone(&self) -> Self {
        match self {
            Self::Owned(raw) => Self::Owned(Arc::clone(raw)),
            Self::SharedSlab(slab) => Self::SharedSlab(Arc::clone(slab)),
            Self::External(owner) => Self::External(Arc::clone(owner)),
        }
    }
}

/// 64-byte aligned, reference-counted immutable buffer supporting O(1) zero-copy slicing and
/// zero-copy mounting from a shared [`AlignedSlab`].
#[derive(Clone)]
pub struct AlignedBuffer<T: Copy + Default + Send + Sync + 'static> {
    pub(crate) backing: BufferBacking<T>,
    pub(crate) ptr: NonNull<T>,
    pub(crate) len: usize,
}

// SAFETY: `AlignedBuffer<T>` is immutable once created and holds an `Arc` to `RawAligned<T>`,
// `RawAligned<u8>`, or a `Send + Sync` external byte owner covering `ptr..ptr + len`; `T: Send +
// Sync`.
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
    /// 64-byte aligned (when `align_of::<T>() > 1`), or the byte range lies outside `slab`.
    ///
    /// # Safety
    /// Every bit pattern in `slab[byte_offset..byte_offset + len * size_of::<T>()]` must be a
    /// valid `T` value.
    pub unsafe fn from_shared_slab(slab: &AlignedSlab, byte_offset: usize, len: usize) -> Self {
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
        if align > 1 {
            assert_eq!(
                byte_offset % CACHE_LINE_ALIGN,
                0,
                "AlignedBuffer::from_shared_slab byte_offset {byte_offset} is not {CACHE_LINE_ALIGN}-byte aligned"
            );
        }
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

    /// Fallibly mounts a typed slice `[byte_offset..byte_offset + len * size_of::<T>())` from a
    /// [`ByteBuffer`] with zero payload copy.
    ///
    /// Enforces 64-byte alignment on the resulting pointer whenever `align_of::<T>() > 1`, and
    /// does not retain `bytes` when `len == 0` or `size_of::<T>() == 0`.
    ///
    /// # Safety
    /// Every bit pattern in `bytes[byte_offset..byte_offset + len * size_of::<T>()]` must be a
    /// valid `T` value.
    pub unsafe fn try_from_bytes(
        bytes: &ByteBuffer,
        byte_offset: usize,
        len: usize,
    ) -> Result<Self, BufferAllocError> {
        let align = std::mem::align_of::<T>();
        if align > CACHE_LINE_ALIGN {
            return Err(BufferAllocError::Misaligned {
                align,
                offset: byte_offset,
            });
        }
        if len == 0 {
            return Ok(Self::empty());
        }
        let elem_size = std::mem::size_of::<T>();
        if elem_size == 0 {
            return Ok(Self {
                backing: BufferBacking::Owned(Arc::new(RawAligned::alloc(0))),
                ptr: NonNull::dangling(),
                len,
            });
        }
        let byte_len = len
            .checked_mul(elem_size)
            .ok_or(BufferAllocError::Overflow)?;
        let end = byte_offset
            .checked_add(byte_len)
            .ok_or(BufferAllocError::Overflow)?;
        if end > bytes.len {
            return Err(BufferAllocError::OutOfBounds {
                offset: byte_offset,
                len: byte_len,
                available: bytes.len,
            });
        }
        // SAFETY: `end <= bytes.len` and `byte_len > 0`, so `byte_offset` lies inside `bytes`.
        let base = unsafe { bytes.ptr.as_ptr().add(byte_offset) };
        if align > 1 && !(base as usize).is_multiple_of(CACHE_LINE_ALIGN) {
            return Err(BufferAllocError::Misaligned {
                align: CACHE_LINE_ALIGN,
                offset: base as usize,
            });
        }
        let backing = match &bytes.backing {
            BufferBacking::Owned(raw) | BufferBacking::SharedSlab(raw) => {
                BufferBacking::SharedSlab(Arc::clone(raw))
            }
            BufferBacking::External(owner) => BufferBacking::External(Arc::clone(owner)),
        };
        // SAFETY: `base` is derived from a non-null allocation and satisfies `align`.
        let ptr = unsafe { NonNull::new_unchecked(base.cast::<T>()) };
        Ok(Self { backing, ptr, len })
    }

    pub fn try_from_slice(src: &[T]) -> Result<Self, BufferAllocError> {
        if src.is_empty() {
            return Ok(Self::empty());
        }
        let mut mb = MutableBuffer::try_with_capacity(src.len())?;
        mb.extend_from_slice(src);
        Ok(mb.freeze())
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

    #[inline]
    pub fn len(&self) -> usize {
        self.len
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[inline]
    pub fn as_slice(&self) -> &[T] {
        if self.len == 0 {
            return &[];
        }
        // SAFETY: `self.ptr..self.ptr + self.len` lies within the live immutable backing and
        // every element is initialized.
        unsafe { std::slice::from_raw_parts(self.ptr.as_ptr(), self.len) }
    }

    /// Fallible zero-copy slice in O(1).
    pub fn try_slice(&self, offset: usize, len: usize) -> Result<Self, BufferAllocError> {
        let Some(end) = offset.checked_add(len) else {
            return Err(BufferAllocError::Overflow);
        };
        if end > self.len {
            return Err(BufferAllocError::OutOfBounds {
                offset,
                len,
                available: self.len,
            });
        }
        if len == 0 {
            // An empty view must not keep the parent allocation alive.
            return Ok(Self::empty());
        }
        // SAFETY: `offset + len <= self.len` and `len > 0`, so `self.ptr.add(offset)` is valid and
        // non-null within the same allocation.
        let ptr = unsafe { NonNull::new_unchecked(self.ptr.as_ptr().add(offset)) };
        Ok(Self {
            backing: self.backing.clone(),
            ptr,
            len,
        })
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

    /// Logical capacity in bytes of the underlying root allocation.
    #[inline]
    pub fn backing_bytes(&self) -> usize {
        match &self.backing {
            BufferBacking::Owned(raw) => raw.cap * std::mem::size_of::<T>(),
            BufferBacking::SharedSlab(slab) => slab.cap,
            BufferBacking::External(owner) => owner.as_bytes().len(),
        }
    }

    /// Stable root-allocation identity pointer for deduplicated memory accounting, or `0` when
    /// no heap backing is held.
    #[inline]
    pub fn root_id(&self) -> usize {
        match &self.backing {
            BufferBacking::Owned(raw) => {
                if raw.cap == 0 || std::mem::size_of::<T>() == 0 {
                    0
                } else {
                    raw.ptr.as_ptr() as usize
                }
            }
            BufferBacking::SharedSlab(slab) => {
                if slab.cap == 0 {
                    0
                } else {
                    slab.ptr.as_ptr() as usize
                }
            }
            BufferBacking::External(owner) => {
                let bytes = owner.as_bytes();
                if bytes.is_empty() {
                    0
                } else {
                    bytes.as_ptr() as usize
                }
            }
        }
    }

    /// Physical byte size of the root allocation (including slab size-class rounding), or `0`
    /// when empty or zero-sized.
    #[inline]
    pub fn root_allocated_bytes(&self) -> usize {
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
            BufferBacking::External(owner) => owner.as_bytes().len(),
        }
    }

    /// Returns `true` when this buffer is the sole owner of its root allocation.
    #[inline]
    pub fn is_exclusive(&self) -> bool {
        match &self.backing {
            BufferBacking::Owned(raw) => Arc::strong_count(raw) == 1,
            BufferBacking::SharedSlab(slab) => Arc::strong_count(slab) == 1,
            BufferBacking::External(owner) => Arc::strong_count(owner) == 1,
        }
    }

    /// Alias for [`Self::root_allocated_bytes`].
    #[inline]
    pub fn allocated_bytes(&self) -> usize {
        self.root_allocated_bytes()
    }

    /// Copies into a fresh buffer sized to `self.len` when the current backing allocation
    /// (such as a multi-column slab or oversized parent buffer) exceeds a fresh allocation's
    /// exact size.
    pub fn detach_if_oversized(&self) -> Option<Self> {
        (self.root_allocated_bytes() > MutableBuffer::<T>::allocation_bytes_for_capacity(self.len))
            .then(|| Self::from_slice(self.as_slice()))
    }

    /// Copies into a tightly-sized buffer when the backing allocation exceeds `min_bytes` and
    /// holds more than 4x the active slice bytes, releasing the oversized backing `Arc`.
    pub fn shrink_if_sparse(&self, min_bytes: usize) -> Option<Self> {
        let backing = self.backing_bytes();
        let live = self.len * std::mem::size_of::<T>();
        (backing > min_bytes && live.saturating_mul(4) < backing)
            .then(|| Self::from_slice(self.as_slice()))
    }

    #[inline]
    pub fn visit_allocation(&self, visit: &mut impl FnMut(usize, usize)) {
        self.visit_backing_classified(false, &mut |id, bytes, _| visit(id, bytes));
    }

    #[inline]
    pub fn visit_backing_classified(
        &self,
        parent_exclusive: bool,
        visit: &mut impl FnMut(usize, usize, bool),
    ) {
        let bytes = self.root_allocated_bytes();
        if bytes != 0 {
            visit(
                self.root_id(),
                bytes,
                parent_exclusive && self.is_exclusive(),
            );
        }
    }

    /// Unwraps an un-sliced, exclusively owned buffer back into a [`MutableBuffer<T>`] in O(1)
    /// without copying. Returns `Err(self)` if shared, sliced, slab-backed, or externally owned.
    pub fn try_into_mutable(self) -> Result<MutableBuffer<T>, Self> {
        let len = self.len;
        let ptr = self.ptr;
        match self.backing {
            BufferBacking::Owned(arc) if len == 0 || arc.ptr == ptr => match Arc::try_unwrap(arc) {
                Ok(raw) => Ok(MutableBuffer { raw, len }),
                Err(arc) => Err(Self {
                    backing: BufferBacking::Owned(arc),
                    ptr,
                    len,
                }),
            },
            backing => Err(Self { backing, ptr, len }),
        }
    }

    #[inline]
    pub fn as_ptr(&self) -> *const T {
        if self.len == 0 {
            NonNull::<T>::dangling().as_ptr()
        } else {
            self.ptr.as_ptr()
        }
    }
}

impl ByteBuffer {
    /// Safe zero-copy byte-slice mount from a shared 64-byte-aligned [`AlignedSlab`].
    ///
    /// Supports arbitrary `[byte_offset..byte_offset + len)` byte sub-slices.
    pub fn from_shared_slab_bytes(slab: &AlignedSlab, byte_offset: usize, len: usize) -> Self {
        slab.slice_bytes(byte_offset, len)
    }

    /// Safe zero-copy mount of an external immutable byte owner (e.g. a third-party HTTP or
    /// object-store response buffer) at the outer I/O edge.
    ///
    /// An empty owner is dropped immediately without retention.
    pub fn from_owner<O: AsRef<[u8]> + Send + Sync + 'static>(owner: O) -> Self {
        let len = owner.as_ref().len();
        if len == 0 {
            return Self::empty();
        }
        // Move `owner` into the heap-allocated box before capturing `as_bytes().as_ptr()` so
        // inline-storage owners (such as arrays or small-vector buffers) retain a stable address.
        let arc = Arc::new(ExternalByteBox {
            owner: Box::new(OwnerWrapper(owner)),
        });
        let slice = arc.as_bytes();
        assert_eq!(
            slice.len(),
            len,
            "ByteBuffer::from_owner owner changed length after move"
        );
        // SAFETY: `len > 0` and `arc` keeps the backing slice alive and immutable for the lifetime
        // of this buffer and all its clones/slices.
        let ptr = unsafe { NonNull::new_unchecked(slice.as_ptr().cast_mut()) };
        Self {
            backing: BufferBacking::External(arc),
            ptr,
            len,
        }
    }

    /// Returns `(as_ptr() as usize, len())` as a stable view identity key.
    #[inline]
    pub fn identity_key(&self) -> (usize, usize) {
        let s = self.as_slice();
        (s.as_ptr() as usize, s.len())
    }
}

impl AsRef<[u8]> for ByteBuffer {
    #[inline]
    fn as_ref(&self) -> &[u8] {
        self.as_slice()
    }
}

impl From<&[u8]> for ByteBuffer {
    #[inline]
    fn from(slice: &[u8]) -> Self {
        Self::from_slice(slice)
    }
}

impl<T: Copy + Default + Send + Sync + 'static> Deref for AlignedBuffer<T> {
    type Target = [T];

    #[inline]
    fn deref(&self) -> &Self::Target {
        self.as_slice()
    }
}

impl<T: Copy + Default + Send + Sync + PartialEq + 'static> PartialEq for AlignedBuffer<T> {
    fn eq(&self, other: &Self) -> bool {
        self.as_slice() == other.as_slice()
    }
}

impl<T: Copy + Default + Send + Sync + Eq + 'static> Eq for AlignedBuffer<T> {}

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

/// 64-byte aligned mutable buffer builder that freezes into an [`AlignedBuffer<T>`].
pub struct MutableBuffer<T: Copy + Default + Send + Sync + 'static> {
    pub(crate) raw: RawAligned<T>,
    pub(crate) len: usize,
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

    /// Fallibly allocates a mutable 64-byte-aligned buffer with room for `cap` elements.
    pub fn try_with_capacity(cap: usize) -> Result<Self, BufferAllocError> {
        Ok(Self {
            raw: RawAligned::try_alloc(cap)?,
            len: 0,
        })
    }

    pub fn with_capacity(cap: usize) -> Self {
        Self {
            raw: RawAligned::alloc(cap),
            len: 0,
        }
    }

    /// Fallibly allocates and initializes `len` elements to `T::default()`.
    pub fn try_zeroed(len: usize) -> Result<Self, BufferAllocError> {
        let mut buf = Self::try_with_capacity(len)?;
        buf.resize(len, T::default());
        Ok(buf)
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

    #[inline]
    pub fn len(&self) -> usize {
        self.len
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[inline]
    pub fn capacity(&self) -> usize {
        self.raw.cap
    }

    /// Physical bytes currently allocated (including slab size-class rounding), or `0`.
    #[inline]
    pub fn allocated_bytes(&self) -> usize {
        if self.raw.cap == 0 || std::mem::size_of::<T>() == 0 {
            0
        } else {
            self.raw.layout.size()
        }
    }

    /// Fallibly ensures capacity for at least `additional` more elements, using exponential growth.
    #[inline]
    pub fn try_reserve(&mut self, additional: usize) -> Result<(), BufferAllocError> {
        let needed = self
            .len
            .checked_add(additional)
            .ok_or(BufferAllocError::Overflow)?;
        if needed <= self.raw.cap {
            return Ok(());
        }
        self.try_reserve_to(self.growth_capacity().max(needed))
    }

    /// Fallibly ensures capacity for at least `additional` more elements without over-allocating.
    #[inline]
    pub fn try_reserve_exact(&mut self, additional: usize) -> Result<(), BufferAllocError> {
        let needed = self
            .len
            .checked_add(additional)
            .ok_or(BufferAllocError::Overflow)?;
        if needed <= self.raw.cap {
            return Ok(());
        }
        self.try_reserve_to(needed)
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

    pub fn push_growth_bytes(&self) -> usize {
        if self.len == self.raw.cap {
            (self.growth_capacity() - self.raw.cap).saturating_mul(std::mem::size_of::<T>())
        } else {
            0
        }
    }

    #[cold]
    #[inline(never)]
    fn try_reserve_to(&mut self, new_cap: usize) -> Result<(), BufferAllocError> {
        let new_raw = RawAligned::try_alloc(new_cap)?;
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
        Ok(())
    }

    #[cold]
    #[inline(never)]
    fn reserve_slow(&mut self, needed: usize) {
        let new_cap = self.growth_capacity().max(needed);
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

    #[inline]
    pub fn truncate(&mut self, new_len: usize) {
        if new_len < self.len {
            self.len = new_len;
        }
    }

    #[inline]
    pub fn clear(&mut self) {
        self.len = 0;
    }

    /// Reallocates tightly to `self.len` when the current physical allocation exceeds a fresh
    /// allocation for `self.len`.
    pub fn shrink_to_fit(&mut self) {
        if self.len == 0 {
            self.raw = RawAligned::alloc(0);
            return;
        }
        if self.allocated_bytes() > Self::allocation_bytes_for_capacity(self.len) {
            let new_raw = RawAligned::alloc(self.len);
            if std::mem::size_of::<T>() > 0 {
                // SAFETY: `self.len <= new_raw.cap` and both allocations are disjoint.
                unsafe {
                    std::ptr::copy_nonoverlapping(
                        self.raw.ptr.as_ptr(),
                        new_raw.ptr.as_ptr(),
                        self.len,
                    );
                }
            }
            self.raw = new_raw;
        }
    }

    #[inline]
    pub fn as_slice(&self) -> &[T] {
        if self.len == 0 {
            return &[];
        }
        // SAFETY: `self.len <= self.raw.cap` and elements `[0..self.len]` are initialized.
        unsafe { std::slice::from_raw_parts(self.raw.ptr.as_ptr(), self.len) }
    }

    #[inline]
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
        if self.len == 0 {
            return AlignedBuffer::empty();
        }
        let ptr = self.raw.ptr;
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

    #[inline]
    fn deref(&self) -> &Self::Target {
        self.as_slice()
    }
}

impl<T: Copy + Default + Send + Sync + 'static> DerefMut for MutableBuffer<T> {
    #[inline]
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.as_mut_slice()
    }
}
