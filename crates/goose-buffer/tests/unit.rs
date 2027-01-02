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
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use goose_buffer::AlignedBuffer;
use goose_buffer::AlignedSlab;
use goose_buffer::BufferAllocError;
use goose_buffer::ByteBuffer;
use goose_buffer::CACHE_LINE_ALIGN;
use goose_buffer::MutableAlignedSlab;
use goose_buffer::MutableBuffer;
use goose_buffer::slab_ref_count;

#[test]
fn fallible_allocations_reject_overflow_and_preserve_alignment() {
    assert_eq!(
        MutableBuffer::<u64>::try_with_capacity(usize::MAX).err(),
        Some(BufferAllocError::Overflow)
    );
    assert_eq!(
        MutableAlignedSlab::try_zeroed(isize::MAX as usize + 1).err(),
        Some(BufferAllocError::Overflow)
    );

    let mut mb = MutableBuffer::<u8>::try_with_capacity(128).unwrap();
    assert_eq!(mb.try_reserve(usize::MAX), Err(BufferAllocError::Overflow));
    assert_eq!(
        mb.try_reserve_exact(usize::MAX),
        Err(BufferAllocError::Overflow)
    );
    mb.try_reserve_exact(256).unwrap();
    mb.extend_from_slice(b"hello aligned world");
    let frozen = mb.freeze();
    assert_eq!(frozen.as_ptr() as usize % CACHE_LINE_ALIGN, 0);
    assert_eq!(frozen.as_slice(), b"hello aligned world");
}

#[test]
fn byte_buffer_arbitrary_subslicing_and_typed_alignment_mounts() {
    let mut payload = vec![0u8; 256];
    for (i, byte) in payload.iter_mut().enumerate() {
        *byte = (i & 0xFF) as u8;
    }
    let slab = AlignedSlab::try_from_slice(&payload).unwrap();
    assert_eq!(slab_ref_count(&slab), 1);

    // Arbitrary unaligned byte sub-slice over the shared slab.
    let unaligned = slab.try_slice_bytes(13, 37).unwrap();
    assert_eq!(unaligned.as_slice(), &payload[13..50]);
    assert_eq!(unaligned.root_id(), slab.as_ptr() as usize);
    assert_eq!(unaligned.root_allocated_bytes(), 512);
    assert!(!unaligned.is_exclusive());
    assert_eq!(slab_ref_count(&slab), 2);

    // O(1) sub-slicing of ByteBuffer keeps the same root_id.
    let nested = unaligned.try_slice(5, 10).unwrap();
    assert_eq!(nested.as_slice(), &payload[18..28]);
    assert_eq!(nested.root_id(), slab.as_ptr() as usize);
    assert_eq!(slab_ref_count(&slab), 3);

    // Out-of-bounds and overflow slices fail cleanly.
    assert!(matches!(
        unaligned.try_slice(30, 10),
        Err(BufferAllocError::OutOfBounds { .. })
    ));
    assert_eq!(
        unaligned.try_slice(usize::MAX, 1).err(),
        Some(BufferAllocError::Overflow)
    );

    // Empty slices do not retain the slab.
    let empty = unaligned.try_slice(37, 0).unwrap();
    assert!(empty.is_empty());
    assert_eq!(empty.root_id(), 0);
    assert_eq!(empty.root_allocated_bytes(), 0);
    assert_eq!(slab_ref_count(&slab), 3);

    // Typed mounts enforce 64-byte alignment for align_of::<T>() > 1.
    let full = slab.as_bytes();
    // SAFETY: Every bit pattern is valid for `u64`.
    let aligned_u64 = unsafe { AlignedBuffer::<u64>::try_from_bytes(&full, 64, 8) }.unwrap();
    assert_eq!(aligned_u64.len(), 8);
    assert_eq!(aligned_u64.as_ptr() as usize % CACHE_LINE_ALIGN, 0);
    assert_eq!(aligned_u64.root_id(), slab.as_ptr() as usize);

    // Unaligned offset (8 bytes) is rejected for `u64` (align_of > 1).
    // SAFETY: Bounds are valid; alignment check rejects before dereference.
    let err = unsafe { AlignedBuffer::<u64>::try_from_bytes(&full, 8, 4) }.unwrap_err();
    assert!(matches!(
        err,
        BufferAllocError::Misaligned {
            align: CACHE_LINE_ALIGN,
            ..
        }
    ));

    // Zero-sized types never retain the backing bytes.
    // SAFETY: `()` has one valid inhabitant and zero size.
    let zst = unsafe { AlignedBuffer::<()>::try_from_bytes(&full, 3, 128) }.unwrap();
    assert_eq!(zst.len(), 128);
    assert_eq!(zst.root_id(), 0);
    assert_eq!(zst.root_allocated_bytes(), 0);

    drop(aligned_u64);
    drop(full);
    drop(nested);
    drop(unaligned);
    assert_eq!(slab_ref_count(&slab), 1);
}

#[test]
fn shrink_if_sparse_compacts_and_releases_large_slab() {
    let large = MutableAlignedSlab::try_zeroed(64 * 1024).unwrap().freeze();
    let tiny = large.slice_bytes(17, 64);
    assert_eq!(slab_ref_count(&large), 2);
    assert!(tiny.shrink_if_sparse(128 * 1024).is_none());

    let compacted = tiny
        .shrink_if_sparse(4 * 1024)
        .expect("sparse slice should compact");
    assert_eq!(compacted.as_slice(), tiny.as_slice());
    assert_ne!(compacted.root_id(), large.as_ptr() as usize);
    assert!(compacted.is_exclusive());
    assert_eq!(compacted.root_allocated_bytes(), 512);
    drop(tiny);
    assert_eq!(slab_ref_count(&large), 1);
}

#[test]
fn from_owner_supports_zero_copy_slicing_inline_owners_and_drop_semantics() {
    struct DropSpy {
        inline_bytes: [u8; 32],
        dropped: Arc<AtomicBool>,
    }
    impl AsRef<[u8]> for DropSpy {
        fn as_ref(&self) -> &[u8] {
            &self.inline_bytes
        }
    }
    impl Drop for DropSpy {
        fn drop(&mut self) {
            self.dropped.store(true, Ordering::SeqCst);
        }
    }

    let dropped = Arc::new(AtomicBool::new(false));
    let spy = DropSpy {
        inline_bytes: *b"0123456789abcdef0123456789ABCDEF",
        dropped: Arc::clone(&dropped),
    };
    let buf = ByteBuffer::from_owner(spy);
    assert_eq!(buf.as_slice(), b"0123456789abcdef0123456789ABCDEF");
    assert!(buf.is_exclusive());
    assert_eq!(buf.root_allocated_bytes(), 32);
    assert_eq!(buf.root_id(), buf.as_ptr() as usize);

    let sub = buf.slice(10, 6);
    assert_eq!(sub.as_slice(), b"abcdef");
    assert!(!buf.is_exclusive());
    assert!(!sub.is_exclusive());
    assert_eq!(sub.root_id(), buf.root_id());

    drop(buf);
    assert!(!dropped.load(Ordering::SeqCst));
    assert!(sub.is_exclusive());
    drop(sub);
    assert!(dropped.load(Ordering::SeqCst));

    // Empty external owner is dropped immediately without retention.
    let empty_dropped = Arc::new(AtomicBool::new(false));
    struct EmptySpy(Arc<AtomicBool>);
    impl AsRef<[u8]> for EmptySpy {
        fn as_ref(&self) -> &[u8] {
            &[]
        }
    }
    impl Drop for EmptySpy {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }
    let empty = ByteBuffer::from_owner(EmptySpy(Arc::clone(&empty_dropped)));
    assert!(empty.is_empty());
    assert!(empty_dropped.load(Ordering::SeqCst));
    assert_eq!(empty.root_id(), 0);
}

#[test]
fn try_into_mutable_recovers_exclusive_allocation_without_copy() {
    let mut mb = MutableBuffer::<u8>::with_capacity(1024);
    mb.extend_from_slice(b"mutable roundtrip payload");
    let orig_ptr = mb.as_slice().as_ptr() as usize;
    let frozen = mb.freeze();
    assert!(frozen.is_exclusive());

    // Shared clone cannot unwrap.
    let cloned = frozen.clone();
    let frozen = frozen.try_into_mutable().err().unwrap();
    drop(cloned);

    // Sliced view with non-zero offset cannot unwrap.
    let sliced = frozen.slice(1, 5);
    assert!(sliced.try_into_mutable().is_err());

    // Exclusive un-sliced buffer unwraps in place with identical base pointer.
    let mut recovered = frozen.try_into_mutable().ok().unwrap();
    assert_eq!(recovered.as_slice().as_ptr() as usize, orig_ptr);
    recovered.truncate(7);
    assert_eq!(recovered.as_slice(), b"mutable");
}
