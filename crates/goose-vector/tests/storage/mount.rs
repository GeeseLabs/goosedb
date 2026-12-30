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
fn frame_materialization_budget_counts_width_and_repetitions() {
    // Untrusted mount limit is 512 MiB (`512 * 2^20` bytes).
    // With `rows = 2^20`, nominal widths (`Utf8` = 24B, `Int64` = 8B) plus a 480B repeated
    // constant string charge `(24 + 480 + 8) * 2^20 == 512 MiB` exact (`remaining == 0`).
    let rows = 1 << 20;
    let schema = Arc::new(Schema::new(vec![
        Field::new("s", DataType::Utf8, false),
        Field::new("i", DataType::Int64, false),
    ]));
    let exact = RowVector::new_with_rows(
        Arc::clone(&schema),
        vec![
            Vector::new_constant(ScalarValue::Utf8("x".repeat(480)), rows),
            Vector::new_constant(ScalarValue::Int64(7), rows),
        ],
        rows,
    )
    .unwrap();
    assert!(GooseFrame::mount_slab(GooseFrame::encode_batch_aligned(&exact)).is_ok());

    let over = RowVector::new_with_rows(
        schema,
        vec![
            Vector::new_constant(ScalarValue::Utf8("x".repeat(481)), rows),
            Vector::new_constant(ScalarValue::Int64(7), rows),
        ],
        rows,
    )
    .unwrap();
    let over_slab = GooseFrame::encode_batch_aligned(&over);
    assert!(GooseFrame::mount_slab(over_slab.clone()).is_err());
    assert!(GooseFrame::mount_slab_trusted(over_slab).is_ok());
}

#[test]
fn local_and_public_mounts_validate_utf8_after_ascii_prefixes() {
    let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
    let column = Vector::from_scalars(
        &DataType::Utf8,
        &[
            ScalarValue::Utf8("a".repeat(4096) + "wx"),
            ScalarValue::Utf8("yz".into()),
        ],
    )
    .unwrap();
    let batch = RowVector::new(Arc::clone(&schema), vec![column]).unwrap();
    let encoded = GooseFrame::encode_batch(&batch);
    let start = encoded.windows(4).position(|part| part == b"wxyz").unwrap();
    for pair in [[0xc3, 0xa9], [0xff, 0x80]] {
        let mut bytes = encoded.clone();
        bytes[start + 1..start + 3].copy_from_slice(&pair);
        let slab = AlignedSlab::from_slice(&bytes);
        assert!(GooseFrame::mount_slab(slab.clone()).is_err());
        assert!(GooseFrame::mount_slab_trusted(slab).is_err());
    }
    let ascii_batch = RowVector::new(
        schema,
        vec![
            Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8("x".repeat(12_000))])
                .unwrap(),
        ],
    )
    .unwrap();
    let mounted_ascii =
        GooseFrame::mount_slab(GooseFrame::encode_batch_aligned(&ascii_batch)).unwrap();
    assert!(matches!(
        mounted_ascii.column(0),
        Vector::Flat(FlatVector::Utf8 { is_ascii: true, .. })
    ));
}

#[test]
fn untrusted_mount_rejects_variant_decimal_scale_outside_range() {
    // Distinct coefficient bytes locate the scale byte that precedes them in the payload.
    const COEFFICIENT: i128 = 0x0011_2233_4455_6677_8899_aabb_ccdd_eeff;
    for nested in [false, true] {
        let mut builder = goose_ir::VariantBuilder::new();
        if nested {
            builder.begin_array();
        }
        builder.add_decimal128(COEFFICIENT, 2);
        if nested {
            builder.end_array().unwrap();
        }
        let value = builder.finish().unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Variant, false)]));
        let column =
            Vector::from_scalars(&DataType::Variant, &[ScalarValue::Variant(value)]).unwrap();
        let batch = RowVector::new(schema, vec![column]).unwrap();
        let encoded = GooseFrame::encode_batch(&batch);
        let at = encoded
            .windows(16)
            .position(|w| w == COEFFICIENT.to_le_bytes())
            .unwrap();
        GooseFrame::mount_slab(AlignedSlab::from_slice(&encoded)).unwrap();
        for scale in [-128i8, -1, 39, 127] {
            let mut bytes = encoded.clone();
            bytes[at - 1] = scale as u8;
            assert!(GooseFrame::mount_slab(AlignedSlab::from_slice(&bytes)).is_err());
        }
    }
}

#[test]
fn zero_copy_mounts_all_types_with_64b_alignment_and_dedup_memory() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("i", DataType::Int64, true),
        Field::new("d", DataType::Decimal(12, 2), true),
        Field::new("s", DataType::Utf8, true),
        Field::new("v", DataType::Variant, true),
        Field::new("b", DataType::Boolean, true),
        Field::new("c", DataType::Int32, false),
        Field::new("dict", DataType::Utf8, true),
    ]));
    let i_col = Vector::from_scalars(
        &DataType::Int64,
        &[
            ScalarValue::Int64(10),
            ScalarValue::Null(DataType::Int64),
            ScalarValue::Int64(30),
        ],
    )
    .unwrap();
    let d_col = Vector::from_scalars(
        &DataType::Decimal(12, 2),
        &[
            ScalarValue::Decimal128(12345, 12, 2),
            ScalarValue::Decimal128(-67890, 12, 2),
            ScalarValue::Null(DataType::Decimal(12, 2)),
        ],
    )
    .unwrap();
    let s_col = Vector::from_scalars(
        &DataType::Utf8,
        &[
            ScalarValue::Utf8("short".into()),
            ScalarValue::Utf8("this_is_a_zero_copy_out_of_line_utf8_payload_12345".into()),
            ScalarValue::Null(DataType::Utf8),
        ],
    )
    .unwrap();
    let v0 = goose_ir::variant::parse_json(r#"{"k":[1,2,3],"s":"hello_variant"}"#).unwrap();
    let v2 = goose_ir::variant::parse_json(r#"{"nested":{"ok":true}}"#).unwrap();
    let v_col = Vector::from_scalars(
        &DataType::Variant,
        &[
            ScalarValue::Variant(v0),
            ScalarValue::Null(DataType::Variant),
            ScalarValue::Variant(v2),
        ],
    )
    .unwrap();
    let b_col = Vector::from_scalars(
        &DataType::Boolean,
        &[
            ScalarValue::Boolean(true),
            ScalarValue::Boolean(false),
            ScalarValue::Null(DataType::Boolean),
        ],
    )
    .unwrap();
    let c_col = Vector::new_constant(ScalarValue::Int32(99), 3);
    let dict_vals = Arc::new(
        Vector::from_scalars(
            &DataType::Utf8,
            &[
                ScalarValue::Utf8("dict_long_entry_alpha_0001".into()),
                ScalarValue::Utf8("dict_long_entry_beta_0002".into()),
            ],
        )
        .unwrap()
        .to_flat(),
    );
    let dict_col = Vector::Dictionary(DictionaryVector {
        indices: AlignedBuffer::from_slice(&[0u32, 1, 0]),
        values: dict_vals,
        nulls: Some(Bitmap::from_bools(&[true, false, true])),
    });

    let batch = RowVector::new(
        schema,
        vec![i_col, d_col, s_col, v_col, b_col, c_col, dict_col],
    )
    .unwrap();
    let slab = GooseFrame::encode_batch_aligned(&batch);
    let slab_start = slab.as_ptr() as usize;
    let slab_end = slab_start + slab.len();
    assert_eq!(slab_start % CACHE_LINE_ALIGN, 0);

    let mounted = GooseFrame::mount_slab(slab).unwrap();
    assert_eq!(mounted, batch);

    let check_in_slab = |ptr: usize| {
        assert_eq!(ptr % CACHE_LINE_ALIGN, 0, "pointer must be 64B-aligned");
        assert!(
            ptr >= slab_start && ptr < slab_end,
            "pointer {ptr:#x} must lie inside slab [{slab_start:#x}..{slab_end:#x})"
        );
    };
    if let Vector::Flat(FlatVector::Int64 { values, .. }) = mounted.column(0) {
        check_in_slab(values.as_ptr() as usize);
    } else {
        panic!("expected Int64");
    }
    if let Vector::Flat(FlatVector::Decimal128 { values, .. }) = mounted.column(1) {
        check_in_slab(values.as_ptr() as usize);
    } else {
        panic!("expected Decimal128");
    }
    if let Vector::Flat(FlatVector::Utf8 { buffers, .. }) = mounted.column(2) {
        assert_eq!(buffers.len(), 1);
        check_in_slab(buffers[0].as_ptr() as usize);
    } else {
        panic!("expected Utf8");
    }
    if let Vector::Flat(FlatVector::Variant { slices, arena, .. }) = mounted.column(3) {
        check_in_slab(slices.as_ptr() as usize);
        check_in_slab(arena.as_ptr() as usize);
    } else {
        panic!("expected Variant");
    }
    if let Vector::Dictionary(d) = mounted.column(6) {
        check_in_slab(d.indices.as_ptr() as usize);
    } else {
        panic!("expected Dictionary");
    }
}

#[test]
fn frame_compacts_large_parent_utf8_dictionary_and_respects_bounds() {
    // Parent dictionary is much larger than the batch (200 entries > 64 rows),
    // but this batch only references 5 distinct entries (plus nulls with OOB sentinel index).
    let dict_scalars: Vec<ScalarValue> = (0..200)
        .map(|i| ScalarValue::Utf8(format!("product_name_long_dictionary_entry_{i:04}")))
        .collect();
    let parent_vals = Arc::new(
        Vector::from_scalars(&DataType::Utf8, &dict_scalars)
            .unwrap()
            .to_flat(),
    );
    let picked = [17u32, 42, 88, 131, 199];
    let mut indices = Vec::with_capacity(64);
    let mut valid = Vec::with_capacity(64);
    for row in 0..64 {
        if row % 16 == 0 {
            indices.push(u32::MAX);
            valid.push(false);
        } else {
            indices.push(picked[row % picked.len()]);
            valid.push(true);
        }
    }
    let dict_col = Vector::Dictionary(DictionaryVector {
        indices: AlignedBuffer::from_slice(&indices),
        values: parent_vals,
        nulls: Some(Bitmap::from_bools(&valid)),
    });
    let schema = Arc::new(Schema::new(vec![Field::new("p", DataType::Utf8, true)]));
    let batch = RowVector::new(Arc::clone(&schema), vec![dict_col]).unwrap();

    let bound = GooseFrame::encoded_size_bound(&batch);
    let encoded = GooseFrame::encode_batch(&batch);
    assert!(
        encoded.len() <= bound,
        "compacted frame {} exceeded encoded_size_bound {}",
        encoded.len(),
        bound
    );

    let flat_batch = RowVector::new(
        Arc::clone(&schema),
        vec![Vector::Flat(batch.column(0).to_flat())],
    )
    .unwrap();
    let flat_encoded = GooseFrame::encode_batch(&flat_batch);
    assert!(
        encoded.len() < flat_encoded.len() / 2,
        "expected compacted dictionary ({}) to be less than half of flat ({})",
        encoded.len(),
        flat_encoded.len()
    );

    let mounted = GooseFrame::mount_slab(MutableAlignedSlab::from_slice(&encoded).freeze())
        .expect("mount compacted dictionary frame");
    assert_eq!(mounted, batch);
    let Vector::Dictionary(d) = mounted.column(0) else {
        panic!("expected compacted dictionary column on mount");
    };
    assert_eq!(d.values.len(), picked.len());
}

#[test]
fn frame_dictionary_high_uniqueness_and_all_null_fall_back_to_flat() {
    let dict_scalars: Vec<ScalarValue> = (0..100)
        .map(|i| ScalarValue::Utf8(format!("unique_long_string_value_{i:04}")))
        .collect();
    let parent_vals = Arc::new(
        Vector::from_scalars(&DataType::Utf8, &dict_scalars)
            .unwrap()
            .to_flat(),
    );
    let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, true)]));

    // 100% unique (64 distinct in 64 rows) -> falls back to flat.
    let unique_col = Vector::Dictionary(DictionaryVector {
        indices: AlignedBuffer::from_slice(&(0u32..64).collect::<Vec<_>>()),
        values: Arc::clone(&parent_vals),
        nulls: None,
    });
    let unique_batch = RowVector::new(Arc::clone(&schema), vec![unique_col]).unwrap();
    let mounted_unique =
        GooseFrame::mount_slab(GooseFrame::encode_batch_aligned(&unique_batch)).unwrap();
    assert_eq!(mounted_unique, unique_batch);
    assert!(matches!(
        mounted_unique.column(0),
        Vector::Flat(FlatVector::Utf8 { .. })
    ));

    // All-null dictionary with OOB indices -> falls back to flat cleanly.
    let all_null_col = Vector::Dictionary(DictionaryVector {
        indices: AlignedBuffer::from_slice(&[u32::MAX; 16]),
        values: parent_vals,
        nulls: Some(Bitmap::new_all_unset(16)),
    });
    let all_null_batch = RowVector::new(schema, vec![all_null_col]).unwrap();
    let mounted_null =
        GooseFrame::mount_slab(GooseFrame::encode_batch_aligned(&all_null_batch)).unwrap();
    assert_eq!(mounted_null, all_null_batch);
    assert!(matches!(
        mounted_null.column(0),
        Vector::Flat(FlatVector::Utf8 { .. })
    ));
}
