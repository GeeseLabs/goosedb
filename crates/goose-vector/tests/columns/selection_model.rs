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

//! Selection and bitmap representations must agree with a `Vec<bool>`, including
//! the 65,536-row limit of compact indices and unaligned bit offsets.

use goose_vector::*;

/// Every representation of each pattern over `len` rows.
fn selections(len: usize) -> Vec<(SelectivityVector, Vec<bool>)> {
    let patterns: [fn(usize, usize) -> bool; 6] = [
        |_, _| true,
        |_, _| false,
        |i, len| i == 0 || i + 1 == len,
        |i, _| i % 3 == 0,
        |i, _| i % 64 != 63,
        |i, len| i >= len / 2,
    ];
    let mut out = Vec::new();
    for pattern in patterns {
        let model: Vec<bool> = (0..len).map(|i| pattern(i, len)).collect();
        let indices: Vec<u32> = (0..len as u32).filter(|&i| model[i as usize]).collect();
        out.push((
            SelectivityVector::from_bitmap(Bitmap::from_bools(&model)),
            model.clone(),
        ));
        out.push((
            SelectivityVector::from_sorted_u32_indices(len, &indices),
            model.clone(),
        ));
    }
    out.push((SelectivityVector::all(len), vec![true; len]));
    out.push((SelectivityVector::empty(len), vec![false; len]));
    out
}

fn assert_selection(selection: &SelectivityVector, model: &[bool], context: &str) {
    let expected: Vec<u32> = (0..model.len() as u32)
        .filter(|&i| model[i as usize])
        .collect();
    assert_eq!(selection.len(), model.len(), "{context}");
    assert_eq!(selection.is_empty(), model.is_empty(), "{context}");
    assert_eq!(selection.active_count(), expected.len(), "{context}");
    assert_eq!(
        selection.is_empty_selection(),
        expected.is_empty(),
        "{context}"
    );
    assert_eq!(
        selection.is_all_selected(),
        expected.len() == model.len(),
        "{context}"
    );
    assert_eq!(selection.to_indices(), expected, "{context}");
    assert!(
        selection
            .iter_selected()
            .eq(expected.iter().map(|&i| i as usize)),
        "{context}"
    );
    assert!(
        (0..model.len()).all(|i| selection.is_selected(i) == model[i]),
        "{context}"
    );
}

fn combine(a: &[bool], b: &[bool], op: fn(bool, bool) -> bool) -> Vec<bool> {
    a.iter().zip(b).map(|(&a, &b)| op(a, b)).collect()
}

#[test]
fn set_algebra_and_slicing_match_a_boolean_model() {
    for len in [0, 1, 63, 64, 65, 130, 65_536, 65_537] {
        let left = selections(len);
        for (i, (a, am)) in left.iter().enumerate() {
            let context = format!("len {len} left {i}");
            assert_selection(a, am, &context);
            for (offset, count) in [
                (0, len),
                (len, 0),
                (len / 3, len / 2),
                (len / 2, len - len / 2),
            ] {
                assert_selection(
                    &a.slice(offset, count),
                    &am[offset..offset + count],
                    &context,
                );
            }
            for (j, (b, bm)) in left.iter().enumerate() {
                let context = format!("len {len} {i} op {j}");
                assert_eq!(a == b, am == bm, "{context}");
                assert_selection(&a.intersect(b), &combine(am, bm, |a, b| a && b), &context);
                assert_selection(&a.union(b), &combine(am, bm, |a, b| a || b), &context);
                assert_selection(&a.difference(b), &combine(am, bm, |a, b| a && !b), &context);
            }
        }
    }
}

#[test]
fn lazy_bitmaps_are_the_same_before_and_after_materialization() {
    for len in [1, 64, 65, 65_536] {
        for (selection, model) in selections(len) {
            let expected = Bitmap::from_bools(&model);
            // Shared ownership takes the cloning path, unique ownership moves.
            let denied = selection.clone().try_into_bitmap(Err);
            let shared = selection.clone();
            assert_eq!(shared.into_bitmap(), expected);
            let before: usize = {
                let mut bytes = 0;
                selection.visit_allocations(|_, size| bytes += size);
                bytes
            };
            match selection.bitmap() {
                Some(bitmap) => assert_eq!(bitmap, &expected),
                None => assert!(model.iter().all(|&v| v)),
            }
            let mut after = 0;
            selection.visit_allocations(|_, size| after += size);
            assert!(after >= before);
            if after > before || selection.is_all_selected() {
                assert_eq!(
                    denied,
                    Err(MutableBuffer::<u64>::allocation_bytes_for_capacity(
                        len.div_ceil(64)
                    ))
                );
            } else {
                assert_eq!(denied.unwrap(), expected);
            }
            if !selection.is_all_selected() {
                assert_eq!(selection.clone().try_into_bitmap(Err).unwrap(), expected);
            }
            assert_selection(&selection, &model, "materialized");
            assert_eq!(selection.clone().into_bitmap(), expected);
            assert_eq!(selection.into_bitmap(), expected);
        }
    }
}

#[test]
fn offset_bitmaps_match_a_boolean_model() {
    let model: Vec<bool> = (0..400)
        .map(|i| i % 3 == 0 || (128..192).contains(&i))
        .collect();
    let parent = Bitmap::from_bools(&model);
    for offset in [0, 1, 63, 64, 65, 128] {
        for len in [0, 1, 63, 64, 65, 128, 200] {
            let context = format!("offset {offset} len {len}");
            let bitmap = parent.slice(offset, len);
            let model = &model[offset..offset + len];
            let ones = model.iter().filter(|&&v| v).count();
            assert_eq!(bitmap.len(), len, "{context}");
            assert_eq!(bitmap.count_ones(), ones, "{context}");
            assert_eq!(bitmap.all_set(), ones == len, "{context}");
            assert_eq!(bitmap.any_set(), ones != 0, "{context}");
            assert_eq!(bitmap, Bitmap::from_bools(model), "{context}");
            assert!(
                bitmap.iter_set_bits().eq((0..len).filter(|&i| model[i])),
                "{context}"
            );
            let inverted: Vec<bool> = model.iter().map(|v| !v).collect();
            let other = Bitmap::from_bools(&inverted);
            assert_eq!(bitmap.bitwise_not(), other, "{context}");
            assert_eq!(
                bitmap.bitwise_and(&other),
                Bitmap::new_all_unset(len),
                "{context}"
            );
            assert_eq!(
                bitmap.bitwise_or(&other),
                Bitmap::new_all_set(len),
                "{context}"
            );
            let reversed: Vec<u32> = (0..len as u32).rev().collect();
            let expected: Vec<bool> = model.iter().rev().copied().collect();
            assert_eq!(
                bitmap.take(&reversed),
                Bitmap::from_bools(&expected),
                "{context}"
            );
            let words = bitmap.to_aligned_words();
            assert_eq!(
                Bitmap::from_raw_words(words, len),
                Bitmap::from_bools(model),
                "{context}"
            );
            let mut appended = MutableBitmap::new();
            appended.push(true);
            appended.append_range(Some(&bitmap), len);
            appended.append_range(None, len);
            let mut expected = vec![true];
            expected.extend_from_slice(model);
            expected.extend(std::iter::repeat_n(true, len));
            appended.truncate(expected.len() + 1);
            appended.truncate(expected.len() / 2);
            expected.truncate(expected.len() / 2);
            appended.push(false);
            expected.push(false);
            assert_eq!(
                appended.freeze(),
                Bitmap::from_bools(&expected),
                "{context}"
            );
        }
    }
}
