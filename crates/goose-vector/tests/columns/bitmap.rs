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

use goose_vector::buffer::AlignedBuffer;
use goose_vector::vector::DictionaryVector;
use goose_vector::vector::FlatVector;
use goose_vector::vector::Vector;
use goose_vector::*;

#[test]
fn mutable_bitmap_append_bits_matches_push_across_word_boundaries() {
    let mut expected = MutableBitmap::new();
    let mut actual = MutableBitmap::new();
    let chunks = [
        (0b10110u64, 5usize),
        (u64::MAX, 64),
        (0u64, 17),
        (0xAAAA_5555_1234_5678u64, 63),
        (0xFFFF_FFFF_FFFF_FFFFu64, 3),
        (0b1u64, 1),
        (0u64, 0),
    ];
    for (bits, count) in chunks {
        for b in 0..count {
            expected.push((bits >> b) & 1 != 0);
        }
        actual.append_bits(bits, count);
    }
    let exp = expected.freeze();
    let act = actual.freeze();
    assert_eq!(act.len(), exp.len());
    for i in 0..exp.len() {
        assert_eq!(act.is_set(i), exp.is_set(i), "bit mismatch at {i}");
    }
}

#[test]
fn nullable_dictionary_try_to_flat_fast_and_oob_null_fallback_agree() {
    let values = Arc::new(FlatVector::Int32 {
        values: AlignedBuffer::from_slice(&[10, 20, 30]),
        nulls: None,
    });
    let nulls = Bitmap::from_bools(&[true, false, true, false]);
    // Fast path: null slots hold in-bounds index 0
    let fast = Vector::Dictionary(DictionaryVector {
        values: values.clone(),
        indices: AlignedBuffer::from_slice(&[2, 0, 1, 0]),
        nulls: Some(nulls.clone()),
    })
    .try_to_flat()
    .unwrap();
    // Fallback path: null slots hold out-of-bounds sentinel u32::MAX
    let fallback = Vector::Dictionary(DictionaryVector {
        values,
        indices: AlignedBuffer::from_slice(&[2, u32::MAX, 1, 999]),
        nulls: Some(nulls),
    })
    .try_to_flat()
    .unwrap();
    let fast_v = Vector::Flat(fast);
    let fallback_v = Vector::Flat(fallback);
    assert_eq!(fast_v.len(), 4);
    for i in 0..4 {
        assert_eq!(fast_v.get_scalar(i), fallback_v.get_scalar(i));
    }
}

#[test]
fn selectivity_vector_u16_indices_and_bitmap_interoperate() {
    assert!(size_of::<SelectivityVector>() <= 24);
    assert!(size_of::<Option<SelectivityVector>>() <= 32);
    let len = 100usize;
    let idx_a =
        SelectivityVector::from_u16_indices(len, AlignedBuffer::from_slice(&[1u16, 4, 10, 42, 99]));
    let mut bm_a = MutableBitmap::new_all_unset(len);
    for row in [1, 4, 10, 42, 99] {
        bm_a.set(row);
    }
    let bm_a = SelectivityVector::from_bitmap(bm_a.freeze());

    assert_eq!(idx_a, bm_a);
    assert_eq!(idx_a.active_count(), 5);
    assert_eq!(bm_a.active_count(), 5);
    assert_eq!(idx_a.to_indices(), vec![1u32, 4, 10, 42, 99]);
    assert_eq!(bm_a.to_indices(), vec![1u32, 4, 10, 42, 99]);
    assert_eq!(
        idx_a.iter_selected().collect::<Vec<_>>(),
        vec![1, 4, 10, 42, 99]
    );
    for row in 0..len {
        assert_eq!(idx_a.is_selected(row), bm_a.is_selected(row));
    }

    // Empty and All collapse with zero heap allocations.
    let empty = SelectivityVector::empty(len);
    let mut allocs = 0usize;
    empty.visit_allocations(|_, _| allocs += 1);
    assert_eq!(allocs, 0);
    assert!(empty.is_empty_selection());
    assert_eq!(empty.active_count(), 0);
    assert!(empty.to_indices().is_empty());

    let all = SelectivityVector::from_sorted_u32_indices(4, &[0, 1, 2, 3]);
    assert!(all.is_all_selected());
    assert_eq!(all.bitmap(), None);

    // Intersect, union, difference, and slice match across u16 and Bitmap.
    let idx_b = SelectivityVector::from_sorted_u32_indices(len, &[4, 10, 50, 99]);
    let mut bm_b = MutableBitmap::new_all_unset(len);
    for row in [4, 10, 50, 99] {
        bm_b.set(row);
    }
    let bm_b = SelectivityVector::from_bitmap(bm_b.freeze());

    assert_eq!(idx_a.intersect(&idx_b), bm_a.intersect(&bm_b));
    assert_eq!(idx_a.intersect(&bm_b), bm_a.intersect(&idx_b));
    assert_eq!(idx_a.intersect(&idx_b).to_indices(), vec![4u32, 10, 99]);
    assert_eq!(idx_a.union(&idx_b), bm_a.union(&bm_b));
    assert_eq!(
        idx_a.union(&idx_b).to_indices(),
        vec![1u32, 4, 10, 42, 50, 99]
    );
    assert_eq!(idx_a.difference(&idx_b), bm_a.difference(&bm_b));
    assert_eq!(idx_a.difference(&bm_b), bm_a.difference(&idx_b));
    assert_eq!(idx_a.difference(&idx_b).to_indices(), vec![1u32, 42]);
    assert_eq!(idx_a.slice(4, 40), bm_a.slice(4, 40));
    assert_eq!(idx_a.slice(4, 40).to_indices(), vec![0u32, 6, 38]);

    // At the u16 boundary and above it, admission matches the actual backing slab.
    for (len, rows) in [
        (MAX_U16_SELECTION_LEN, &[0, 65_535][..]),
        (MAX_U16_SELECTION_LEN + 1, &[0, 65_536]),
        (2, &[0, 1]),
        (2, &[]),
    ] {
        let mut reserved = 0;
        let selection = SelectivityVector::try_from_sorted_u32_indices(len, rows, |bytes| {
            reserved += bytes;
            Ok::<_, ()>(())
        })
        .unwrap();
        let mut allocated = 0;
        selection.visit_allocations(|_, bytes| allocated += bytes);
        assert_eq!(reserved, allocated);
        assert_eq!(selection.to_indices(), rows);
        let denied = SelectivityVector::try_from_sorted_u32_indices(len, rows, Err);
        if allocated == 0 {
            assert_eq!(denied, Ok(selection));
        } else {
            assert_eq!(denied, Err(allocated));
        }
    }

    // Visiting allocations on Indices does not force lazy bitmap creation.
    let idx_only = SelectivityVector::from_u16_indices(len, AlignedBuffer::from_slice(&[2u16, 5]));
    let mut seen = Vec::new();
    idx_only.visit_allocations(|ptr, bytes| seen.push((ptr, bytes)));
    assert_eq!(seen.len(), 1);
    assert!(idx_only.bitmap().unwrap().is_set(2));
    assert!(!idx_only.bitmap().unwrap().is_set(3));
    // Empty bitmap() still returns Some(all-unset) so callers never confuse it with All.
    assert!(!empty.bitmap().unwrap().any_set());
}
