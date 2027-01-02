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

use goose_vector::buffer::slab_ref_count;
use goose_vector::*;

fn allocations<T: Copy + Default + Send + Sync + 'static>(buf: &AlignedBuffer<T>) -> usize {
    let mut count = 0;
    buf.visit_allocation(&mut |_, _| count += 1);
    count
}

#[test]
fn shared_slab_mounts_typed_values_and_releases_empty_views() {
    let words: Vec<u8> = (0u64..24).flat_map(u64::to_le_bytes).collect();
    let slab = AlignedSlab::from_slice(&words);
    // SAFETY: Every bit pattern is a valid `u64`.
    let values = unsafe { AlignedBuffer::<u64>::from_shared_slab(&slab, 64, 16) };
    assert_eq!(values.as_slice(), (8u64..24).collect::<Vec<_>>());
    assert_eq!(values.as_ptr() as usize % CACHE_LINE_ALIGN, 0);
    assert_eq!(slab_ref_count(&slab), 2);

    let empty = values.slice(16, 0);
    let middle = values.slice(3, 2);
    assert_eq!(middle.as_slice(), [11, 12]);
    assert!(empty.is_empty());
    assert_eq!(allocations(&empty), 0);
    drop(values);
    drop(middle);
    assert_eq!(slab_ref_count(&slab), 1);

    let owned = AlignedBuffer::from_slice(&[1u32, 2, 3]);
    let empty = owned.slice(1, 0);
    assert_eq!(allocations(&empty), 0);
    assert_eq!(allocations(&owned), 1);

    let none = AlignedBuffer::<u8>::from_shared_slab_bytes(&slab, 192, 0);
    assert!(none.is_empty());
    assert_eq!(slab_ref_count(&slab), 1);
}

#[test]
fn shared_slab_zero_sized_values_do_not_retain_the_slab() {
    let slab = AlignedSlab::from_slice(&[7; 8]);
    // SAFETY: `()` has a single valid value and occupies no bytes.
    let units = unsafe { AlignedBuffer::<()>::from_shared_slab(&slab, 3, 1000) };
    assert_eq!(units.len(), 1000);
    assert_eq!(units.as_slice().len(), 1000);
    assert_eq!(allocations(&units), 0);
    assert_eq!(slab_ref_count(&slab), 1);
    assert_eq!(units.slice(10, 5).len(), 5);
}

#[test]
fn shared_slab_rejects_over_aligned_and_misplaced_values() {
    #[derive(Clone, Copy)]
    #[repr(C, align(128))]
    struct Wide([u8; 128]);
    impl Default for Wide {
        fn default() -> Self {
            Self([0; 128])
        }
    }
    let slab = AlignedSlab::from_slice(&[0; 512]);
    for len in [0, 1] {
        let wide = std::panic::catch_unwind(|| {
            // SAFETY: Every byte pattern is a valid `Wide`; the call must panic first.
            unsafe { AlignedBuffer::<Wide>::from_shared_slab(&slab, 128, len) }
        });
        assert!(wide.is_err());
    }
    for (offset, len) in [(8, 1), (64, 64), (usize::MAX - 63, 1)] {
        let mount = std::panic::catch_unwind(|| {
            // SAFETY: Every bit pattern is a valid `u64`; the call must panic first.
            unsafe { AlignedBuffer::<u64>::from_shared_slab(&slab, offset, len) }
        });
        assert!(mount.is_err(), "offset={offset} len={len}");
    }
    assert_eq!(slab_ref_count(&slab), 1);
}

#[test]
fn little_endian_value_append_preserves_bits_on_unaligned_input() {
    let bits = [0x8000_0000u32, 0x7fc0_1234, 0x7f80_0000];
    let mut source = vec![0];
    source.extend(bits.iter().flat_map(|v| v.to_le_bytes()));
    let mut floats = MutableBuffer::<f32>::new();
    floats.push(1.0);
    floats.extend_from_le_bytes(&source[1..]);
    assert_eq!(floats[0], 1.0);
    assert_eq!(
        floats[1..].iter().map(|v| v.to_bits()).collect::<Vec<_>>(),
        bits
    );
    let mut integers = MutableBuffer::<i64>::new();
    for v in [i64::MIN, -1, 0, i64::MAX] {
        integers.extend_from_le_bytes(&v.to_le_bytes());
    }
    assert_eq!(integers.as_slice(), &[i64::MIN, -1, 0, i64::MAX]);
}

#[test]
fn gather_preserves_order_duplicates_alignment_and_lifetime() {
    let source = AlignedBuffer::from_slice(&[10i64, 20, 30]);
    let sliced = source.slice(1, 2);
    let gathered = AlignedBuffer::from_take(&sliced, &[1, 0, 1]);
    drop(sliced);
    drop(source);
    assert_eq!(gathered.as_slice(), &[30, 20, 30]);
    assert_eq!(gathered.as_ptr() as usize % CACHE_LINE_ALIGN, 0);
    assert!(AlignedBuffer::<i64>::from_take(&[], &[]).is_empty());
}

#[test]
fn gather_checks_bounds_for_ordinary_and_zero_sized_values() {
    assert!(std::panic::catch_unwind(|| AlignedBuffer::from_take(&[10u32], &[0, 1])).is_err());
    assert!(std::panic::catch_unwind(|| AlignedBuffer::from_take(&[()], &[0, 1])).is_err());
    assert_eq!(AlignedBuffer::from_take(&[(), ()], &[1, 0, 1]).len(), 3);
}

#[test]
fn aligned_initialization_stops_on_the_first_missing_value() {
    let mut seen = Vec::new();
    let out = AlignedBuffer::try_from_fn(5, |i| {
        seen.push(i);
        (i != 2).then_some(i)
    });
    assert!(out.is_none());
    assert_eq!(seen, [0, 1, 2]);
    assert!(
        AlignedBuffer::<u64>::try_from_fn(0, |_| unreachable!())
            .unwrap()
            .is_empty()
    );
}

#[test]
fn mutable_initialization_uses_valid_generic_values() {
    let mut buffer = MutableBuffer::<&str>::zeroed(2);
    assert_eq!(buffer.as_slice(), &["", ""]);
    buffer.resize(5, "new");
    assert_eq!(buffer.freeze().as_slice(), &["", "", "new", "new", "new"]);
}

#[test]
fn spare_capacity_mut_populates_uninitialized_slots_and_preserves_alignment() {
    let mut empty = MutableBuffer::<u64>::with_capacity(0);
    assert!(empty.spare_capacity_mut().is_empty());

    let mut buf = MutableBuffer::<u64>::with_capacity(6);
    buf.push(10);
    buf.push(20);
    let spare = buf.spare_capacity_mut();
    assert_eq!(spare.len(), 4);
    spare[..3].write_copy_of_slice(&[30, 40, 50]);
    // SAFETY: slots 0..2 were pushed and 2..5 were initialized above.
    unsafe {
        buf.set_len(5);
    }
    let frozen = buf.freeze();
    assert_eq!(frozen.as_slice(), &[10, 20, 30, 40, 50]);
    assert_eq!(frozen.as_ptr() as usize % CACHE_LINE_ALIGN, 0);

    let mut zst = MutableBuffer::<()>::with_capacity(4);
    assert_eq!(zst.spare_capacity_mut().len(), 4);
    zst.spare_capacity_mut()
        .fill(std::mem::MaybeUninit::new(()));
    // SAFETY: all 4 ZST elements were initialized above.
    unsafe {
        zst.set_len(4);
    }
    assert_eq!(zst.freeze().len(), 4);
}

#[test]
fn from_take_small_dict_lut_matches_scalar_and_checks_bounds() {
    for dict_len in [1usize, 2, 3, 11, 16, 17, 50, 64, 65] {
        let dict: Vec<i128> = (0..dict_len).map(|i| (i as i128) * 100 - 500).collect();
        let indices: Vec<u32> = (0..129).map(|i| ((i * 7 + 3) % dict_len) as u32).collect();
        let out = AlignedBuffer::from_take(&dict, &indices);
        let expected: Vec<i128> = indices.iter().map(|&idx| dict[idx as usize]).collect();
        assert_eq!(out.as_slice(), expected.as_slice(), "dict_len={dict_len}");

        let mut oob = indices.clone();
        oob[64] = dict_len as u32;
        assert!(
            std::panic::catch_unwind(|| AlignedBuffer::from_take(&dict, &oob)).is_err(),
            "expected OOB panic for dict_len={dict_len}"
        );
    }
}

#[test]
fn extend_exact_handles_empty_prereserved_and_growing_buffers() {
    let mut empty = MutableBuffer::<i64>::with_capacity(0);
    empty.extend_exact(std::iter::empty());
    assert!(empty.is_empty());

    let mut exact = MutableBuffer::<i64>::with_capacity(4);
    exact.extend_exact([10, 20, 30, 40].into_iter());
    assert_eq!(exact.as_slice(), &[10, 20, 30, 40]);

    let mut growing = MutableBuffer::<i64>::with_capacity(2);
    growing.push(1);
    growing.extend_exact((2_i32..11).map(|v| i64::from(v) * 3));
    assert_eq!(
        growing.freeze().as_slice(),
        &[1, 6, 9, 12, 15, 18, 21, 24, 27, 30]
    );
}

#[test]
fn shared_slice_reports_full_slab() {
    let slab = AlignedSlab::from_slice(&[1; 65]);
    let view = AlignedBuffer::from_shared_slab_bytes(&slab, 64, 1);
    let mut seen = Vec::new();
    let mut record = |addr, bytes| seen.push((addr, bytes));
    AlignedBuffer::from_shared_slab_bytes(&slab, 0, 65).visit_allocation(&mut record);
    view.visit_allocation(&mut record);
    assert_eq!(seen, [(slab.as_ptr() as usize, 512); 2]);
}

#[test]
fn allocation_estimate_matches_frozen_backing_at_slab_boundaries() {
    fn check<T: Copy + Default + Send + Sync + 'static>(cap: usize) {
        let buffer = MutableBuffer::<T>::zeroed(cap).freeze();
        let mut actual = 0;
        buffer.visit_allocation(&mut |_, bytes| actual += bytes);
        assert_eq!(
            MutableBuffer::<T>::allocation_bytes_for_capacity(cap),
            actual
        );
    }
    for cap in [0, 1, 63, 64, 65, 511, 512, 513, 16383, 16384, 16385] {
        check::<u8>(cap);
        check::<u64>(cap);
        check::<i128>(cap);
        check::<()>(cap);
    }
    assert_eq!(
        MutableBuffer::<i128>::allocation_bytes_for_capacity(usize::MAX),
        usize::MAX
    );
}

#[test]
fn tls_slab_reuses_same_class_and_reports_physical_bytes() {
    // Run on a fresh thread so the TLS slab pool starts completely empty.
    std::thread::spawn(|| {
        // 500 * 8 = 4_000 bytes -> 4 KiB physical class, logical capacity stays 500.
        let mut mb1 = MutableBuffer::<i64>::with_capacity(500);
        assert_eq!(mb1.capacity(), 500);
        mb1.extend_exact((0..500i32).map(i64::from));
        let buf1 = mb1.freeze();
        let ptr1 = buf1.as_ptr() as usize;
        assert_eq!(ptr1 % CACHE_LINE_ALIGN, 0);

        let mut reported = Vec::new();
        buf1.visit_allocation(&mut |addr, bytes| reported.push((addr, bytes)));
        assert_eq!(reported, vec![(ptr1, 4096)]);
        drop(buf1);

        // Allocate a different type in the same 4 KiB class: 900 * 4 = 3_600 bytes.
        let mut mb2 = MutableBuffer::<u32>::with_capacity(900);
        assert_eq!(mb2.capacity(), 900);
        mb2.extend_exact(0..900u32);
        let buf2 = mb2.freeze();
        let ptr2 = buf2.as_ptr() as usize;
        assert_eq!(
            ptr2, ptr1,
            "same-thread allocation in the same 4 KiB class should reuse cached slab"
        );
        assert_eq!(ptr2 % CACHE_LINE_ALIGN, 0);

        reported.clear();
        buf2.visit_allocation(&mut |addr, bytes| reported.push((addr, bytes)));
        assert_eq!(reported, vec![(ptr2, 4096)]);
    })
    .join()
    .unwrap();
}

#[test]
fn tls_slab_alloc_zeroed_clears_reused_dirty_memory() {
    std::thread::spawn(|| {
        let dirty = vec![0xA5u8; 2_000];
        let slab1 = MutableAlignedSlab::from_slice(&dirty).freeze();
        let ptr1 = slab1.as_ptr() as usize;
        assert_eq!(ptr1 % CACHE_LINE_ALIGN, 0);
        drop(slab1);

        // Request exact same size (2 KiB class) zeroed: must hit the cached dirty slab and zero it.
        let slab2 = MutableAlignedSlab::zeroed(2_000).freeze();
        assert_eq!(slab2.as_slice().as_ptr() as usize, ptr1);
        assert!(slab2.as_slice().iter().all(|&b| b == 0));
        drop(slab2);

        // Dirty again and request a smaller length in the same 2 KiB class (1_500 bytes).
        let slab3 = MutableAlignedSlab::from_slice(&vec![0x5Au8; 2_000]).freeze();
        assert_eq!(slab3.as_slice().as_ptr() as usize, ptr1);
        drop(slab3);

        let slab4 = MutableAlignedSlab::zeroed(1_500).freeze();
        assert_eq!(slab4.as_slice().as_ptr() as usize, ptr1);
        assert_eq!(slab4.len(), 1_500);
        assert!(slab4.as_slice().iter().all(|&b| b == 0));
    })
    .join()
    .unwrap();
}

#[test]
fn tls_slab_handles_bounds_eviction_overaligned_large_and_cross_thread_drop() {
    #[derive(Clone, Copy)]
    #[repr(C, align(128))]
    struct OverAligned([u8; 128]);
    impl Default for OverAligned {
        fn default() -> Self {
            Self([0; 128])
        }
    }

    std::thread::spawn(|| {
        // Fill and overflow the 128 KiB bucket well beyond the 2 MiB thread budget.
        let mut big_slabs = Vec::new();
        for i in 0..24u8 {
            big_slabs.push(AlignedBuffer::from_slice(&vec![i; 100 * 1024]));
        }
        drop(big_slabs);

        // Switching to a smaller 4 KiB class must still cache and reuse without starvation.
        let b1 = AlignedBuffer::from_slice(&vec![7i64; 400]);
        let p1 = b1.as_ptr() as usize;
        drop(b1);
        let b2 = AlignedBuffer::from_slice(&vec![9i64; 400]);
        assert_eq!(b2.as_ptr() as usize, p1);
        assert_eq!(b2.as_slice()[0], 9);

        // > 128 KiB bypasses slab pool safely.
        let huge = AlignedBuffer::from_slice(&vec![42u8; 256 * 1024]);
        assert_eq!(huge.len(), 256 * 1024);
        assert_eq!(huge.as_ptr() as usize % CACHE_LINE_ALIGN, 0);
        drop(huge);

        // Over-aligned (> 64 B) bypasses slab pool safely and retains 128 B alignment.
        let oa = AlignedBuffer::from_slice(&[OverAligned([3; 128]); 4]);
        assert_eq!(oa.as_ptr() as usize % 128, 0);
        assert_eq!(oa.as_slice()[3].0[0], 3);
        drop(oa);

        // Cross-thread ownership transfer and drop must deallocate/recycle safely.
        let sent = AlignedBuffer::from_slice(&vec![123i64; 1_024]);
        let worker = std::thread::spawn(move || {
            assert_eq!(sent.len(), 1_024);
            assert_eq!(sent.as_slice()[0], 123);
            drop(sent);
        });
        worker.join().unwrap();
    })
    .join()
    .unwrap();
}

#[test]
fn selectivity_vector_write_indices_into_reuses_capacity_across_variants() {
    let mut out = Vec::with_capacity(128);
    let initial_ptr = out.as_ptr();
    let initial_cap = out.capacity();

    let all = SelectivityVector::all(64);
    all.write_indices_into(&mut out);
    assert_eq!(out, all.to_indices());
    assert_eq!(out.as_ptr(), initial_ptr);
    assert_eq!(out.capacity(), initial_cap);

    let empty = SelectivityVector::empty(64);
    empty.write_indices_into(&mut out);
    assert!(out.is_empty());
    assert_eq!(out.as_ptr(), initial_ptr);

    let sparse = SelectivityVector::from_sorted_u32_indices(100, &[3, 17, 42, 99]);
    sparse.write_indices_into(&mut out);
    assert_eq!(out, vec![3, 17, 42, 99]);
    assert_eq!(out.as_ptr(), initial_ptr);

    let bm = Bitmap::from_bools(&[true, false, true, true, false, false, true]);
    let from_bm = SelectivityVector::from_bitmap(bm);
    from_bm.write_indices_into(&mut out);
    assert_eq!(out, vec![0, 2, 3, 6]);
    from_bm.write_indices_into(&mut out);
    assert_eq!(out, vec![0, 2, 3, 6]);
    assert_eq!(out.as_ptr(), initial_ptr);
    assert_eq!(out.capacity(), initial_cap);
}
