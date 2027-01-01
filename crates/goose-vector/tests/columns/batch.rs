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

use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::bitmap::Bitmap;
use goose_vector::*;

#[test]
fn concat_rejects_a_mismatched_column_count_before_indexing() {
    let narrow = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));
    let wide = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int64, false),
        Field::new("b", DataType::Int64, false),
    ]));
    let column = Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(7)]).unwrap();
    let narrow = RowVector::new(narrow, vec![column.clone()]).unwrap();
    let matching = RowVector::new(wide.clone(), vec![column.clone(), column]).unwrap();
    for batches in [vec![narrow.clone()], vec![matching, narrow]] {
        let failure = RowVector::concat(wide.clone(), &batches).unwrap_err();
        assert_eq!(failure.code, goose_ir::ErrorCode::TypeMismatch);
    }
}

#[test]
fn selected_payload_excludes_inactive_rows_and_shared_slab_capacity() {
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Utf8, false)]));
    let column = Vector::from_scalars(
        &DataType::Utf8,
        &[
            ScalarValue::Utf8("a".repeat(5000)),
            ScalarValue::Utf8("b".repeat(100)),
            ScalarValue::Utf8("c".into()),
        ],
    )
    .unwrap();
    let batch = RowVector::new(schema, vec![column]).unwrap();
    assert_eq!(batch.slice(1, 2).decoded_bytes(), 132);
    let selected = batch.with_selection(SelectivityVector::from_bitmap(Bitmap::from_bools(&[
        false, true, true,
    ])));
    assert_eq!(selected.decoded_bytes(), 132);
    assert_eq!(selected.logical_byte_size(), 133);
}

#[test]
fn hoisted_payload_bytes_matches_per_row_reference_across_nulls_dicts_and_selections() {
    let len = 140usize;
    let scalars: Vec<ScalarValue> = (0..len)
        .map(|i| {
            if i % 11 == 0 {
                ScalarValue::Null(DataType::Utf8)
            } else if i % 3 == 0 {
                ScalarValue::Utf8("short".into())
            } else {
                ScalarValue::Utf8(format!("long-payload-string-{i:04}"))
            }
        })
        .collect();
    let flat_nullable = Vector::from_scalars(&DataType::Utf8, &scalars).unwrap();
    let ref_sum = |v: &Vector, r: std::ops::Range<usize>, sel: Option<&SelectivityVector>| {
        r.filter(|&i| sel.is_none_or(|s| s.is_selected(i)))
            .map(|i| match v.get_scalar(i) {
                ScalarValue::Utf8(s) if s.len() > StringView::INLINE_MAX => s.len(),
                _ => 0,
            })
            .sum::<usize>()
    };
    for range in [0..len, 13..131, 64..128] {
        let expected = range.len() * 16
            + range.len().div_ceil(8)
            + ref_sum(&flat_nullable, range.clone(), None);
        assert_eq!(
            flat_nullable.decoded_bytes_for(range.clone(), None, range.len()),
            expected
        );
    }

    let dict_vals = Arc::new(
        Vector::from_scalars(
            &DataType::Utf8,
            &[
                ScalarValue::Utf8("inline".into()),
                ScalarValue::Utf8("out-of-line-entry-alpha".into()),
                ScalarValue::Utf8("out-of-line-entry-beta-123".into()),
            ],
        )
        .unwrap()
        .to_flat(),
    );
    let indices: Vec<u32> = (0..len).map(|i| (i % 3) as u32).collect();
    let dict_vec = Vector::Dictionary(goose_vector::vector::DictionaryVector {
        values: dict_vals,
        indices: goose_vector::buffer::AlignedBuffer::from_slice(&indices),
        nulls: None,
    });
    let sel = SelectivityVector::from_bitmap(Bitmap::from_bools(
        &(0..len).map(|i| i % 4 != 1).collect::<Vec<_>>(),
    ));
    assert_eq!(
        dict_vec.decoded_bytes_for(0..len, None, len),
        len * 16 + ref_sum(&dict_vec, 0..len, None)
    );
    assert_eq!(
        dict_vec.decoded_bytes_for(0..len, Some(&sel), sel.active_count()),
        sel.active_count() * 16 + ref_sum(&dict_vec, 0..len, Some(&sel))
    );
}

#[test]
fn logical_byte_size_scales_with_rows_for_sparse_shared_dictionary() {
    let dict_vals = Arc::new(
        Vector::from_scalars(
            &DataType::Utf8,
            &(0..4096)
                .map(|i| ScalarValue::Utf8(format!("long_shared_dictionary_payload_{i:06}")))
                .collect::<Vec<_>>(),
        )
        .unwrap()
        .to_flat(),
    );
    let sparse_dict = Vector::Dictionary(goose_vector::vector::DictionaryVector {
        values: dict_vals,
        indices: goose_vector::buffer::AlignedBuffer::from_slice(&[3u32, 17, 4095, 0]),
        nulls: None,
    });
    let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
    let batch = RowVector::new(schema, vec![sparse_dict.clone()]).unwrap();
    assert_eq!(batch.logical_byte_size(), sparse_dict.decoded_bytes());
    assert!(batch.logical_byte_size() < 1024);
}

#[test]
fn selected_dictionary_sizes_preserve_lazy_selection_storage() {
    let len = 65_536;
    let values = Vector::Flat(FlatVector::Int64 {
        values: vec![7, 9].into(),
        nulls: None,
    });
    let dict = Vector::from_dictionary(vec![1; len].into(), values, None).unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let batch = RowVector::new(schema, vec![dict]).unwrap();

    for (indices, data_bytes) in [(vec![], 0), (vec![65535], 8), (vec![1, 3, 5], 3 * 4 + 16)] {
        let selection = SelectivityVector::from_sorted_u32_indices(len, &indices);
        let mut owned = 0;
        selection.visit_allocations(|_, bytes| owned += bytes);
        let mut selected = batch.clone();
        let base = selected.exclusive_bytes();
        selected = selected.with_selection(selection);
        let before = selected.approx_memory_bytes();
        assert_eq!(selected.logical_byte_size(), len / 8 + data_bytes);
        assert_eq!(selected.approx_memory_bytes(), before);
        assert_eq!(selected.exclusive_bytes(), base + owned);
        let shared = selected.selection.clone();
        assert_eq!(selected.exclusive_bytes(), base);
        drop(shared);
    }
}

#[test]
fn reinterpreted_dictionaries_share_value_or_index_buffers() {
    let values = AlignedBuffer::from_slice(&[7_i64, 9]);
    let indices = AlignedBuffer::from_slice(&[0_u32, 1]);
    let timestamps = Vector::from_dictionary(
        indices.clone(),
        Vector::Flat(FlatVector::TimestampMicros {
            values: values.clone(),
            nulls: None,
        }),
        None,
    )
    .unwrap();
    let ints = |codes, values| {
        let flat = Vector::Flat(FlatVector::Int64 {
            values,
            nulls: None,
        });
        Vector::from_dictionary(codes, flat, None).unwrap()
    };
    let other_codes = AlignedBuffer::from_slice(indices.as_slice());
    let other_values = AlignedBuffer::from_slice(values.as_slice());
    assert!(timestamps.shares_storage(&ints(indices.clone(), values.clone())));
    assert!(timestamps.shares_storage(&ints(other_codes.clone(), values)));
    assert!(timestamps.shares_storage(&ints(indices, other_values.clone())));
    assert!(!timestamps.shares_storage(&ints(other_codes, other_values)));
}

#[test]
fn compact_releases_oversized_fixed_width_and_bitmap_slices() {
    let n = 600_000usize;
    let ints = goose_vector::buffer::AlignedBuffer::from((0..n as i64).collect::<Vec<_>>());
    let bools = Bitmap::from_bools(&(0..n).map(|i| i % 3 == 0).collect::<Vec<_>>());
    let nulls = Bitmap::from_bools(&(0..n).map(|i| i % 5 != 0).collect::<Vec<_>>());
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("flag", DataType::Boolean, true),
    ]));
    let full = RowVector::new(
        schema,
        vec![
            Vector::Flat(FlatVector::Int64 {
                values: ints,
                nulls: Some(nulls.clone()),
            }),
            Vector::Flat(FlatVector::Boolean {
                values: bools,
                nulls: Some(nulls),
            }),
        ],
    )
    .unwrap();

    let retained = full.slice(100, 10).compact();
    let mut retained_bytes = 0usize;
    retained.visit_allocations(&mut |_, size| retained_bytes += size);
    // Two value buffers and two validity bitmaps, each in the minimum slab class.
    assert_eq!(retained_bytes, 4 * 512);
    assert!(!retained.column(0).shares_storage(full.column(0)));
    assert!(!retained.column(1).shares_storage(full.column(1)));
    for i in 0..10 {
        let row = 100 + i;
        assert_eq!(retained.get_row(i), full.get_row(row));
    }

    // Dense slices (>= 25% utilization) keep zero-copy Arc sharing.
    let dense = full.slice(0, n / 2).compact();
    assert!(dense.column(0).shares_storage(full.column(0)));
    assert!(dense.column(1).shares_storage(full.column(1)));
}

#[test]
fn compact_materializes_sparse_shared_dictionary_and_releases_dict_slab() {
    let dict_len = 4096usize;
    let dict_vals = Arc::new(
        Vector::from_scalars(
            &DataType::Utf8,
            &(0..dict_len)
                .map(|i| ScalarValue::Utf8(format!("long_shared_dictionary_payload_{i:06}")))
                .collect::<Vec<_>>(),
        )
        .unwrap()
        .to_flat(),
    );
    let indices: Vec<u32> = (0..dict_len as u32).collect();
    let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
    let full = RowVector::new(
        schema,
        vec![Vector::Dictionary(goose_vector::vector::DictionaryVector {
            values: Arc::clone(&dict_vals),
            indices: goose_vector::buffer::AlignedBuffer::from_slice(&indices),
            nulls: None,
        })],
    )
    .unwrap();
    assert_eq!(Arc::strong_count(&dict_vals), 2);

    // Both a small slice and a strongly-filtered selection materialize & release `dict_vals`.
    let sliced = full.slice(20, 8).compact();
    let mut active = vec![false; dict_len];
    for r in [5usize, 101, 2000, 4095] {
        active[r] = true;
    }
    let filtered = full
        .with_selection(SelectivityVector::from_bitmap(Bitmap::from_bools(&active)))
        .compact();

    assert_eq!(Arc::strong_count(&dict_vals), 1);
    assert!(matches!(sliced.column(0), Vector::Flat(_)));
    assert!(matches!(filtered.column(0), Vector::Flat(_)));
    let mut filtered_bytes = 0usize;
    filtered.visit_allocations(&mut |_, size| filtered_bytes += size);
    assert!(
        filtered_bytes < 4096,
        "expected materialized sparse dictionary to release large slab, got {filtered_bytes}"
    );
    for (i, r) in [5usize, 101, 2000, 4095].into_iter().enumerate() {
        assert_eq!(
            filtered.column(0).get_scalar(i),
            ScalarValue::Utf8(format!("long_shared_dictionary_payload_{r:06}"))
        );
    }
    for i in 0..8 {
        assert_eq!(
            sliced.column(0).get_scalar(i),
            ScalarValue::Utf8(format!("long_shared_dictionary_payload_{:06}", 20 + i))
        );
    }
}

#[test]
fn lazy_projection_gathers_exact_aliases_once_and_keeps_offset_slices_distinct() {
    let values = Vector::Flat(FlatVector::Int64 {
        values: AlignedBuffer::from_fn(11, |i| i as i64),
        nulls: Some(Bitmap::from_bools(
            &(0..11).map(|i| i != 4).collect::<Vec<_>>(),
        )),
    });
    for width in [3, 9] {
        let schema = Schema::new(
            (0..width)
                .map(|i| Field::nullable(format!("c{i}"), DataType::Int64))
                .collect(),
        );
        let mut cols = vec![values.slice(0, 10); width];
        cols[1] = values.slice(1, 10);
        let batch = RowVector::new(Arc::new(schema), cols).unwrap();
        let rows = [1, 3, 4, 9];
        for out in [
            batch.take(&rows),
            batch.take_shared(&rows),
            batch
                .clone()
                .with_selection(SelectivityVector::from_sorted_u32_indices(10, &rows))
                .compact(),
        ] {
            let id = out.column(0).storage_identity().unwrap();
            assert_eq!(out.column(width - 1).storage_identity(), Some(id));
            assert_ne!(out.column(1).storage_identity(), Some(id));
            for (i, row) in rows.into_iter().enumerate() {
                assert_eq!(out.get_row(i), batch.get_row(row as usize));
            }
        }
    }
}
