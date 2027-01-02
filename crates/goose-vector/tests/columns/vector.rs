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
use goose_vector::*;

#[test]
fn test_aligned_buffer_alignment_and_zero_copy_slice() {
    let mut mb = MutableBuffer::<i64>::new();
    for i in 0..100 {
        mb.push(i);
    }
    let buf = mb.freeze();
    assert_eq!(buf.as_ptr() as usize % 64, 0);
    let sliced = buf.slice(10, 20);
    assert_eq!(sliced.len(), 20);
    assert_eq!(sliced[0], 10);
    assert_eq!(sliced[19], 29);

    let empty = AlignedBuffer::<i32>::empty();
    assert!(empty.is_empty());
    assert_eq!(empty.slice(0, 0).len(), 0);
}

#[test]
fn payload_limit_observes_only_referenced_active_non_null_values() {
    let source = Vector::from_scalars(
        &DataType::Utf8,
        &[
            ScalarValue::Utf8("x".repeat(8192)),
            ScalarValue::Utf8("small".into()),
        ],
    )
    .unwrap();
    let col = Vector::Dictionary(DictionaryVector {
        values: Arc::new(source.to_flat()),
        indices: AlignedBuffer::from_slice(&[0, 1, 0]),
        nulls: Some(Bitmap::from_bools(&[false, true, true])),
    });
    let rows = SelectivityVector::from_bitmap(Bitmap::from_bools(&[true, true, false]));
    assert_eq!(col.oversized_payload(1024, Some(&rows)).unwrap(), None);
    assert_eq!(col.oversized_payload(1024, None).unwrap(), Some(8192));
    assert_eq!(col.oversized_payload(8192, None).unwrap(), None);
}

#[test]
fn decoded_byte_counts_follow_selected_values_across_encodings() {
    let selected = SelectivityVector::from_bitmap(Bitmap::from_bools(&[true, false, true, true]));
    for (ty, short, long) in [
        (
            DataType::Utf8,
            ScalarValue::Utf8("s".into()),
            ScalarValue::Utf8("x".repeat(20)),
        ),
        (
            DataType::Binary,
            ScalarValue::Binary(vec![1]),
            ScalarValue::Binary(vec![2; 20]),
        ),
    ] {
        let null = ScalarValue::Null(ty.clone());
        for (value, payload) in [(short, 0), (long, 20)] {
            let flat = Vector::from_scalars(
                &ty,
                &[value.clone(), value.clone(), null.clone(), value.clone()],
            )
            .unwrap();
            let dict = Vector::Dictionary(DictionaryVector {
                values: Arc::new(flat.to_flat()),
                indices: AlignedBuffer::from_slice(&[3, 1, 2, 0]),
                nulls: Some(Bitmap::from_bools(&[true, true, true, true])),
            });
            for col in [flat, dict] {
                assert_eq!(col.decoded_bytes(), 65 + 3 * payload);
                assert_eq!(
                    col.decoded_bytes_for(1..4, Some(&selected), 2),
                    33 + payload
                );
            }
            let constant = Vector::new_constant(value, 4);
            assert_eq!(
                constant.decoded_bytes_for(1..4, Some(&selected), 2),
                32 + 2 * payload
            );
        }
    }
}

#[test]
fn selection_difference_respects_sliced_words_and_the_tail() {
    let make = |modulus| {
        let values: Vec<_> = (0..146).map(|row| row % modulus == 0).collect();
        SelectivityVector::from_bitmap(Bitmap::from_bools(&values).slice(7, 133))
    };
    let a = make(2);
    let b = make(3);
    for left in [
        &a,
        &SelectivityVector::all(133),
        &SelectivityVector::empty(133),
    ] {
        for right in [
            &b,
            &SelectivityVector::all(133),
            &SelectivityVector::empty(133),
        ] {
            let expected: Vec<_> = left
                .iter_selected()
                .filter(|&r| !right.is_selected(r))
                .collect();
            assert_eq!(
                left.difference(right).iter_selected().collect::<Vec<_>>(),
                expected
            );
        }
    }
}

#[test]
fn test_bitmap_and_selectivity_vector() {
    let bm = Bitmap::from_bools(&[true, false, true, true, false, false, true]);
    assert_eq!(bm.count_ones(), 4);
    assert!(!bm.all_set());
    let set_indices: Vec<usize> = bm.iter_set_bits().collect();
    assert_eq!(set_indices, vec![0, 2, 3, 6]);

    let sliced = bm.slice(2, 4);
    assert_eq!(sliced.iter_set_bits().collect::<Vec<_>>(), vec![0, 1]);

    let s1 = SelectivityVector::all(7);
    assert!(s1.is_all_selected());
    let s2 = SelectivityVector::from_bitmap(bm);
    let s3 = s1.intersect(&s2);
    assert_eq!(s3.to_indices(), vec![0, 2, 3, 6]);
}

#[test]
fn test_string_view_inline_and_out_of_line() {
    let mut b = StringViewBuilder::with_capacity(4);
    b.append_str("hi");
    b.append_str("exactly12chr");
    b.append_str("this_is_much_longer_than_twelve_bytes");
    b.append_null();
    let flat = b.finish();
    let FlatVector::Utf8 {
        views,
        buffers,
        nulls,
        ..
    } = &flat
    else {
        panic!("Expected Utf8")
    };
    assert_eq!(views[0].len, 2);
    assert!(views[0].is_inline());
    assert!(views[1].is_inline());
    assert!(!views[2].is_inline());
    assert_eq!(views[0].as_str(buffers), "hi");
    assert_eq!(views[1].as_str(buffers), "exactly12chr");
    assert_eq!(
        views[2].as_str(buffers),
        "this_is_much_longer_than_twelve_bytes"
    );
    assert!(nulls.as_ref().is_some());
    assert!(flat.is_null(3));
}

#[test]
fn test_row_vector_compact_and_wire_roundtrip() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, true),
        Field::new("score", DataType::Float64, true),
        Field::new("flag", DataType::Boolean, true),
    ]));
    let c0 = Vector::from_scalars(
        &DataType::Int64,
        &[
            ScalarValue::Int64(1),
            ScalarValue::Int64(2),
            ScalarValue::Int64(3),
        ],
    )
    .unwrap();
    let c1 = Vector::from_scalars(
        &DataType::Utf8,
        &[
            ScalarValue::Utf8("short".into()),
            ScalarValue::Null(DataType::Utf8),
            ScalarValue::Utf8("very_long_string_for_out_of_line_buffer".into()),
        ],
    )
    .unwrap();
    let c2 = Vector::from_scalars(
        &DataType::Float64,
        &[
            ScalarValue::Float64(1.5),
            ScalarValue::Float64(2.5),
            ScalarValue::Float64(3.5),
        ],
    )
    .unwrap();
    let c3 = Vector::from_scalars(
        &DataType::Boolean,
        &[
            ScalarValue::Boolean(true),
            ScalarValue::Boolean(false),
            ScalarValue::Null(DataType::Boolean),
        ],
    )
    .unwrap();

    let batch = RowVector::new(Arc::clone(&schema), vec![c0, c1, c2, c3])
        .unwrap()
        .with_selection(SelectivityVector::from_bitmap(Bitmap::from_bools(&[
            true, false, true,
        ])));
    assert_eq!(batch.active_rows(), 2);

    let bytes = encode_row_vector_chunk(std::slice::from_ref(&batch));
    let decoded = decode_row_vector_chunk(&bytes).unwrap().pop().unwrap();
    assert_eq!(decoded, batch);
    assert_eq!(decoded.num_rows, 2);
    assert_eq!(decoded.get_row(0)[0], ScalarValue::Int64(1));
    assert_eq!(
        decoded.get_row(1)[1],
        ScalarValue::Utf8("very_long_string_for_out_of_line_buffer".into())
    );
    assert_eq!(decoded.get_row(1)[3], ScalarValue::Null(DataType::Boolean));
    assert_eq!(SelectivityVector::all(0), SelectivityVector::empty(0));
}

#[test]
fn test_concrete_vector_decimal_meta_and_macroweave_macros() {
    // Decimal128 carries (precision, scale) cleanly across Builder, VectorView, and
    // DataRange.
    let mut dec_builder = <Decimal128Type as ConcreteType>::Builder::with_capacity_and_meta(
        3,
        DecimalMeta::new(12, 2),
    );
    dec_builder.append(Decimal128(1050));
    dec_builder.append_null();
    dec_builder.append(Decimal128(2500));
    let dec_flat = dec_builder.finish();
    assert_eq!(
        dec_flat.view::<Decimal128Type>().unwrap().meta(),
        DecimalMeta::new(12, 2)
    );
    let dec_vec = Vector::Flat(dec_flat);
    assert_eq!(dec_vec.data_type(), DataType::Decimal(12, 2));
    let concrete_dec = dec_vec.view::<Decimal128Type>().unwrap();
    assert_eq!(concrete_dec.meta(), DecimalMeta::new(12, 2));
    assert_eq!(concrete_dec.get(0), Some(Decimal128(1050)));
    assert_eq!(concrete_dec.get(1), None);
    assert_eq!(concrete_dec.get(2), Some(Decimal128(2500)));

    // Dictionary & Constant encodings borrow as views without eager `.to_flat()`.
    let dict = Vector::Dictionary(DictionaryVector {
        indices: AlignedBuffer::from_slice(&[2u32, 0, 1]),
        values: Arc::new(dec_vec.to_flat()),
        nulls: Some(Bitmap::from_bools(&[true, false, true])),
    });
    let concrete_dict = dict.view::<Decimal128Type>().unwrap();
    assert!(matches!(concrete_dict, VectorView::Dictionary { .. }));
    assert_eq!(concrete_dict.meta(), DecimalMeta::new(12, 2));
    assert_eq!(concrete_dict.get(0), Some(Decimal128(2500)));
    assert_eq!(concrete_dict.get(1), None);
    assert_eq!(concrete_dict.get(2), None);
    assert_eq!(
        Decimal128Type::data_type_with_meta(concrete_dict.meta()),
        DataType::Decimal(12, 2)
    );

    let const_dec = Vector::new_constant(ScalarValue::Decimal128(999, 10, 3), 4);
    let concrete_const = const_dec.view::<Decimal128Type>().unwrap();
    assert!(matches!(concrete_const, VectorView::Const { .. }));
    assert_eq!(concrete_const.meta(), DecimalMeta::new(10, 3));
    assert_eq!(concrete_const.get(3), Some(Decimal128(999)));

    // Verify stable macroweave dispatch macros expand cleanly.
    let mut count = 0usize;
    with_number_types!(|T| {
        let _ = <T as ConcreteType>::default_data_type();
        count += 1;
    });
    assert_eq!(count, 10);

    let flat_tag = |flat: &FlatVector| -> &'static str {
        match_all_types!(|Kind, ConcreteTy| {
            match flat {
                #(FlatVector::Kind { .. } => std::any::type_name::<ConcreteTy>(),)*
            }
        })
    };
    assert!(
        flat_tag(
            &Vector::from_scalars(&DataType::Int32, &[ScalarValue::Int32(1)])
                .unwrap()
                .to_flat()
        )
        .contains("Int32Type")
    );

    let v_scalar =
        ScalarValue::Variant(goose_ir::variant::parse_json(r#"{"a":1,"b":[true,"hi"]}"#).unwrap());
    let v_vec = Vector::from_scalars(
        &DataType::Variant,
        &[v_scalar.clone(), ScalarValue::Null(DataType::Variant)],
    )
    .unwrap();
    let concrete_v = v_vec.view::<VariantType>().unwrap();
    assert_eq!(
        concrete_v.get(0).unwrap().to_json_string(),
        r#"{"a":1,"b":[true,"hi"]}"#
    );
    assert!(concrete_v.get(1).is_none());

    // Wire round-trip + corruption check for FlatVector::Variant.
    let v_schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Variant, true)]));
    let v_batch = RowVector::new(v_schema, vec![v_vec.clone()]).unwrap();
    let wire = encode_row_vector_chunk(std::slice::from_ref(&v_batch));
    let decoded = decode_row_vector_chunk(&wire).unwrap();
    assert_eq!(decoded[0], v_batch);

    // Sparse arena repacking (< 50% above 64 KiB).
    let big_json = format!(r#"{{"pad":"{}"}}"#, "x".repeat(2000));
    let big_v = goose_ir::variant::parse_json(&big_json).unwrap();
    let mut big_b = VariantVectorBuilder::with_capacity(64);
    for _ in 0..64 {
        big_b.try_append_value(&big_v).unwrap();
    }
    let big_flat = Vector::Flat(big_b.finish());
    let taken = big_flat.take(&[0, 1]);
    let Vector::Flat(FlatVector::Variant { arena, .. }) = &taken else {
        unreachable!()
    };
    assert!(
        arena.len() < 8 * 1024,
        "sparse arena should repack, got {}",
        arena.len()
    );

    let primitive_bytes = |v: &FlatVector| -> usize {
        match_primitive_types!(|Variant, Prim| {
            match v {
                #(FlatVector::Variant { .. } => std::mem::size_of::<Prim>(),)*
                _ => 0,
            }
        })
    };
    assert_eq!(
        primitive_bytes(
            &Vector::from_scalars(&DataType::Int32, &[ScalarValue::Int32(1)])
                .unwrap()
                .to_flat()
        ),
        4
    );
    assert_eq!(
        primitive_bytes(
            &Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(1)])
                .unwrap()
                .to_flat()
        ),
        8
    );
    assert_eq!(
        primitive_bytes(
            &Vector::from_scalars(&DataType::Float64, &[ScalarValue::Float64(1.0)])
                .unwrap()
                .to_flat()
        ),
        8
    );
    assert_eq!(primitive_bytes(&dec_vec.to_flat()), 0);

    let is_concrete_supported = |v: &FlatVector| -> bool {
        match_all_types!(|Variant, Ty| {
            match v {
                #(FlatVector::Variant { .. } => {
                    let _ = <Ty as ConcreteType>::default_data_type();
                    true
                })*
            }
        })
    };
    assert!(is_concrete_supported(&dec_vec.to_flat()));
}

#[test]
fn test_vector_take_preserves_dictionary_encoding() {
    let dict_vals = Arc::new(
        Vector::from_scalars(
            &DataType::Utf8,
            &[
                ScalarValue::Utf8("alpha_long_string_value".into()),
                ScalarValue::Utf8("beta_long_string_value".into()),
                ScalarValue::Utf8("gamma_long_string_value".into()),
            ],
        )
        .unwrap()
        .to_flat(),
    );
    let dict = Vector::Dictionary(DictionaryVector {
        indices: AlignedBuffer::from_slice(&[0u32, 2, 1, 2, 0]),
        values: Arc::clone(&dict_vals),
        nulls: Some(Bitmap::from_bools(&[true, true, false, true, true])),
    });
    let taken = dict.take(&[3, 2, 0]);
    assert!(
        matches!(taken, Vector::Dictionary(_)),
        "Vector::take must preserve Dictionary encoding instead of flattening"
    );
    assert_eq!(taken.len(), 3);
    assert_eq!(
        taken.get_scalar(0),
        ScalarValue::Utf8("gamma_long_string_value".into())
    );
    assert!(taken.is_null(1));
    assert_eq!(
        taken.get_scalar(2),
        ScalarValue::Utf8("alpha_long_string_value".into())
    );
}

#[test]
fn test_utf8_repacks_sparse_out_of_line_slabs_on_take_and_compact() {
    // Build > 256 KiB of out-of-line string slabs across 2,000 rows, then select just 4 rows.
    let mut b = StringViewBuilder::with_capacity(2_000);
    for i in 0..2_000 {
        b.append_str(&format!("payload_row_{i:06}_{}", "x".repeat(120)));
    }
    let flat = b.finish();
    let orig_slab_bytes: usize = match &flat {
        FlatVector::Utf8 { buffers, .. } => buffers.iter().map(|s| s.len()).sum(),
        _ => unreachable!(),
    };
    assert!(orig_slab_bytes > 200 * 1024);

    // 1. FlatVector::take must repack sparse slabs (< 25% utilization above 64 KiB).
    let taken = flat.take(&[5, 500, 1_000, 1_999]);
    let repacked_bytes: usize = match &taken {
        FlatVector::Utf8 { buffers, .. } => buffers.iter().map(|s| s.len()).sum(),
        _ => unreachable!(),
    };
    assert!(
        repacked_bytes < 4 * 1024,
        "Expected sparse UTF-8 slab to be repacked below 4 KiB, got {repacked_bytes} bytes (was {orig_slab_bytes})"
    );
    assert_eq!(taken.get_scalar(0), flat.get_scalar(5));
    assert_eq!(taken.get_scalar(3), flat.get_scalar(1_999));

    // 2. RowVector::compact on a sliced batch (selection = None) must also repack sparse slabs.
    let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
    let batch = RowVector::new(schema, vec![Vector::Flat(flat.clone())]).unwrap();
    let sliced = batch.slice(10, 4);
    let compacted = sliced.compact();
    let compacted_bytes: usize = match compacted.column(0) {
        Vector::Flat(FlatVector::Utf8 { buffers, .. }) => buffers.iter().map(|s| s.len()).sum(),
        _ => unreachable!(),
    };
    assert!(
        compacted_bytes < 4 * 1024,
        "RowVector::compact must repack sparse sliced UTF-8 slabs, got {compacted_bytes}"
    );
    assert_eq!(compacted.get_row(0)[0], flat.get_scalar(10));
    assert_eq!(compacted.get_row(3)[0], flat.get_scalar(13));

    // 3. FlatVector::take_shared shares the original slab Arc without repacking, and a subsequent
    //    RowVector::compact still repacks when materialized.
    let shared = flat.take_shared(&[5, 500, 1_000, 1_999]);
    let shared_bytes: usize = match &shared {
        FlatVector::Utf8 { buffers, .. } => buffers.iter().map(|s| s.len()).sum(),
        _ => unreachable!(),
    };
    assert_eq!(shared_bytes, orig_slab_bytes);
    assert_eq!(shared.get_scalar(0), flat.get_scalar(5));
    assert_eq!(shared.get_scalar(3), flat.get_scalar(1_999));
}

#[test]
fn test_utf8_null_repack_dict_and_decimal_meta() {
    // 1. FlatVector::with_validity masking all rows to NULL on a >64 KiB out-of-line slab, then
    //    repacking via RowVector::compact must zero NULL StringViews so eval_comparison and
    //    Vector::concat never OOB-panic against empty buffers.
    let mut b = StringViewBuilder::with_capacity(1_000);
    for i in 0..1_000 {
        b.append_str(&format!("out_of_line_payload_{i:05}_{}", "z".repeat(90)));
    }
    let all_null_flat = b.finish().with_validity(Some(Bitmap::new_all_unset(1_000)));
    let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, true)]));
    let batch = RowVector::new(schema, vec![Vector::Flat(all_null_flat)]).unwrap();
    let compacted = batch.compact();
    let col = compacted.column(0);
    assert_eq!(col.len(), 1_000);
    for i in 0..1_000 {
        assert!(col.is_null(i));
    }
    let joined = Vector::concat(&DataType::Utf8, &[col, col]).unwrap();
    assert_eq!(joined.len(), 2_000);
    assert!(joined.is_null(1_999));

    // 2. Vector::Constant::take must panic on out-of-bounds index even in release builds.
    let c = Vector::new_constant(ScalarValue::Int32(7), 2);
    assert!(std::panic::catch_unwind(|| c.take(&[2])).is_err());

    // 3. All-null Dictionary with empty values must convert via to_flat() without OOB panic.
    let empty_vals = Arc::new(Vector::new_null(DataType::Utf8, 0).to_flat());
    let all_null_dict = Vector::Dictionary(DictionaryVector {
        indices: AlignedBuffer::from_slice(&[0u32, 0, 0]),
        values: empty_vals,
        nulls: Some(Bitmap::new_all_unset(3)),
    });
    let flat_from_empty_dict = all_null_dict.to_flat();
    assert_eq!(flat_from_empty_dict.len(), 3);
    for i in 0..3 {
        assert!(flat_from_empty_dict.is_null(i));
    }

    // 4. RowVector::compact must also repack sparse out-of-line slabs inside Dictionary values.
    let mut dict_builder = StringViewBuilder::with_capacity(2_000);
    for i in 0..2_000 {
        dict_builder.append_str(&format!("dict_val_{i:06}_{}", "q".repeat(120)));
    }
    let sparse_dict_vals = dict_builder.finish().take(&[10, 1_500]);
    let dict_vec = Vector::Dictionary(DictionaryVector {
        indices: AlignedBuffer::from_slice(&[0u32, 1, 0]),
        values: Arc::new(sparse_dict_vals),
        nulls: None,
    });
    let dict_schema = Arc::new(Schema::new(vec![Field::new("d", DataType::Utf8, false)]));
    let dict_batch = RowVector::new(dict_schema, vec![dict_vec]).unwrap();
    let dict_compacted = dict_batch.compact();
    assert_eq!(dict_compacted.num_rows, 3);
    assert_eq!(
        dict_compacted.get_row(1)[0],
        ScalarValue::Utf8(format!("dict_val_{:06}_{}", 1_500, "q".repeat(120)))
    );

    // 5. Decimal128Type default metadata is (38, 0) and survives wire encode/decode.
    assert_eq!(
        <Decimal128Type as ConcreteType>::default_data_type(),
        DataType::Decimal(38, 0)
    );
    let untyped_null = Vector::new_null(DataType::Null, 2);
    assert_eq!(
        Decimal128Type::data_type_with_meta(untyped_null.view::<Decimal128Type>().unwrap().meta()),
        DataType::Decimal(38, 0)
    );
    let null_dec = Vector::new_null(DataType::Decimal(38, 0), 2);
    assert_eq!(null_dec.data_type(), DataType::Decimal(38, 0));
    let dec_schema = Arc::new(Schema::new(vec![Field::new(
        "d",
        DataType::Decimal(38, 0),
        true,
    )]));
    let dec_batch = RowVector::new(dec_schema, vec![null_dec]).unwrap();
    let encoded = encode_row_vector_chunk(std::slice::from_ref(&dec_batch));
    let decoded = decode_row_vector_chunk(&encoded).unwrap();
    assert_eq!(decoded.len(), 1);
    assert_eq!(
        decoded[0].schema.field(0).data_type,
        DataType::Decimal(38, 0)
    );
}

#[test]
fn vector_storage_identity_distinguishes_slices_nulls_and_constants() {
    let base = AlignedBuffer::from_slice(&[10i64, 20, 30, 40]);
    let v_a = Vector::Flat(FlatVector::Int64 {
        values: base.slice(0, 2),
        nulls: None,
    });
    let v_b = Vector::Flat(FlatVector::Int64 {
        values: base.slice(2, 2),
        nulls: None,
    });
    assert_eq!(v_a.storage_identity(), v_a.clone().storage_identity());
    assert!(v_a.storage_identity().is_some());
    assert_ne!(v_a.storage_identity(), v_b.storage_identity());
    assert_ne!(v_a.storage_identity(), v_a.slice(0, 1).storage_identity());

    let nulls_a = Bitmap::from_bools(&[true, false, true, true]);
    let with_nulls_0 = Vector::Flat(FlatVector::Int64 {
        values: base.slice(0, 2),
        nulls: Some(nulls_a.slice(0, 2)),
    });
    let with_nulls_1 = Vector::Flat(FlatVector::Int64 {
        values: base.slice(0, 2),
        nulls: Some(nulls_a.slice(1, 2)),
    });
    assert_ne!(v_a.storage_identity(), with_nulls_0.storage_identity());
    assert_ne!(
        with_nulls_0.storage_identity(),
        with_nulls_1.storage_identity()
    );
    assert_eq!(
        Vector::new_constant(ScalarValue::Int64(7), 4).storage_identity(),
        None
    );
}

#[test]
fn constant_vector_same_value_uses_bitwise_scalar_identity() {
    let variant = |json| ScalarValue::Variant(goose_ir::variant::parse_json(json).unwrap());
    let distinct = [
        ScalarValue::Float32(0.0),
        ScalarValue::Float32(-0.0),
        ScalarValue::Float32(f32::from_bits(0x7fc0_0001)),
        ScalarValue::Float32(f32::from_bits(0xffc0_0001)),
        ScalarValue::Float64(0.0),
        ScalarValue::Float64(-0.0),
        ScalarValue::Float64(f64::from_bits(0x7ff8_0000_0000_0001)),
        ScalarValue::Float64(f64::from_bits(0x7ff8_0000_0000_0002)),
        ScalarValue::Decimal128(10, 5, 1),
        ScalarValue::Decimal128(100, 5, 2),
        ScalarValue::Decimal128(10, 6, 1),
        variant("1"),
        variant("1.0"),
        ScalarValue::Null(DataType::Int32),
        ScalarValue::Null(DataType::Int64),
    ];
    for (i, a) in distinct.iter().enumerate() {
        let ca = ConstantVector::new(a.clone(), 1);
        let ca_other_len = ConstantVector::new(a.clone(), 8);
        assert!(ca.same_value(&ca_other_len));
        for (j, b) in distinct.iter().enumerate() {
            let cb = ConstantVector::new(b.clone(), 4);
            assert_eq!(ca.same_value(&cb), i == j, "{a:?} vs {b:?}");
            assert_eq!(ca.same_value(&cb), a.bitwise_eq(b));
        }
    }
}
