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
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::variant::parse_json;
use goose_vector::AlignedBuffer;
use goose_vector::CACHE_LINE_ALIGN;
use goose_vector::DictionaryVector;
use goose_vector::FlatVector;
use goose_vector::GooseFrame;
use goose_vector::MutableAlignedSlab;
use goose_vector::RowVector;
use goose_vector::Vector;

#[test]
fn goose_frame_zero_copy_alignment_pointer_identity_dedup_and_corruption() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("i64_col", DataType::Int64, true),
        Field::new("dec_col", DataType::Decimal(24, 2), true),
        Field::new("str_col", DataType::Utf8, true),
        Field::new("var_col", DataType::Variant, true),
        Field::new("bool_col", DataType::Boolean, true),
        Field::new("const_col", DataType::Int64, false),
        Field::new("dict_col", DataType::Utf8, true),
    ]));

    let n = 64usize;
    let i64_vals: Vec<ScalarValue> = (0..n)
        .map(|i| {
            if i.is_multiple_of(9) {
                ScalarValue::Null(DataType::Int64)
            } else {
                ScalarValue::Int64(i as i64 * 17 - 500)
            }
        })
        .collect();
    let dec_vals: Vec<ScalarValue> = (0..n)
        .map(|i| {
            if i.is_multiple_of(11) {
                ScalarValue::Null(DataType::Decimal(24, 2))
            } else {
                ScalarValue::Decimal128(i as i128 * 123_456_789, 24, 2)
            }
        })
        .collect();
    let str_vals: Vec<ScalarValue> = (0..n)
        .map(|i| {
            if i.is_multiple_of(7) {
                ScalarValue::Null(DataType::Utf8)
            } else if i.is_multiple_of(2) {
                ScalarValue::Utf8(format!("s{i}"))
            } else {
                ScalarValue::Utf8(format!(
                    "long_out_of_line_string_payload_index_{i:04}_padded"
                ))
            }
        })
        .collect();
    let var_vals: Vec<ScalarValue> = (0..n)
        .map(|i| {
            if i.is_multiple_of(8) {
                ScalarValue::Null(DataType::Variant)
            } else {
                ScalarValue::Variant(
                    parse_json(&format!(
                        r#"{{"id":{i},"tag":"row_{i:04}","arr":[1,2,{i}]}}"#
                    ))
                    .unwrap(),
                )
            }
        })
        .collect();
    let bool_vals: Vec<ScalarValue> = (0..n)
        .map(|i| {
            if i.is_multiple_of(13) {
                ScalarValue::Null(DataType::Boolean)
            } else {
                ScalarValue::Boolean(i.is_multiple_of(2))
            }
        })
        .collect();
    let dict_values = Vector::from_scalars(
        &DataType::Utf8,
        &[
            ScalarValue::Utf8("alpha_dictionary_entry_long".into()),
            ScalarValue::Utf8("beta".into()),
            ScalarValue::Utf8("gamma_dictionary_entry_long".into()),
        ],
    )
    .unwrap();
    let dict_indices: Vec<u32> = (0..n).map(|i| (i % 3) as u32).collect();
    let dict_vec = Vector::Dictionary(DictionaryVector {
        indices: AlignedBuffer::from(dict_indices),
        values: Arc::new(dict_values.to_flat()),
        nulls: None,
    });

    let batch = RowVector::new_with_rows(
        Arc::clone(&schema),
        vec![
            Vector::from_scalars(&DataType::Int64, &i64_vals).unwrap(),
            Vector::from_scalars(&DataType::Decimal(24, 2), &dec_vals).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &str_vals).unwrap(),
            Vector::from_scalars(&DataType::Variant, &var_vals).unwrap(),
            Vector::from_scalars(&DataType::Boolean, &bool_vals).unwrap(),
            Vector::new_constant(ScalarValue::Int64(42), n),
            dict_vec,
        ],
        n,
    )
    .unwrap();

    let slab = GooseFrame::encode_batch_aligned(&batch);
    assert!(slab.len() <= GooseFrame::encoded_size_bound(&batch));
    let slab_start = slab.as_slice().as_ptr() as usize;
    let slab_end = slab_start + slab.len();
    assert_eq!(slab_start % CACHE_LINE_ALIGN, 0);

    let mounted = GooseFrame::mount_slab(slab.clone()).unwrap();
    assert_eq!(mounted.num_rows, n);
    assert_eq!(mounted.columns.len(), batch.columns.len());

    // Exact row-for-row round-trip check across all 7 columns.
    for r in 0..n {
        assert_eq!(mounted.get_row(r), batch.get_row(r), "row {r} mismatch");
    }

    // Zero-copy pointer identity & 64B alignment verification.
    let assert_zero_copy_ptr = |ptr: usize, label: &str| {
        assert_eq!(
            ptr % CACHE_LINE_ALIGN,
            0,
            "{label} pointer not 64B-aligned: {ptr:#x}"
        );
        assert!(
            ptr >= slab_start && ptr < slab_end,
            "{label} pointer {ptr:#x} outside backing slab [{slab_start:#x}..{slab_end:#x})"
        );
    };

    let mut i64_alloc_id = 0usize;
    if let Vector::Flat(FlatVector::Int64 { values, .. }) = mounted.column(0) {
        assert_zero_copy_ptr(values.as_slice().as_ptr() as usize, "Int64 values");
        values.visit_allocation(&mut |id, _| i64_alloc_id = id);
    } else {
        panic!("expected FlatVector::Int64");
    }
    if let Vector::Flat(FlatVector::Decimal128 { values, .. }) = mounted.column(1) {
        assert_zero_copy_ptr(values.as_slice().as_ptr() as usize, "Decimal128 values");
    } else {
        panic!("expected FlatVector::Decimal128");
    }
    if let Vector::Flat(FlatVector::Utf8 { buffers, .. }) = mounted.column(2) {
        assert_eq!(buffers.len(), 1);
        assert_zero_copy_ptr(
            buffers[0].as_slice().as_ptr() as usize,
            "Utf8 out-of-line slab",
        );
    } else {
        panic!("expected FlatVector::Utf8");
    }
    if let Vector::Flat(FlatVector::Variant { slices, arena, .. }) = mounted.column(3) {
        assert_zero_copy_ptr(slices.as_slice().as_ptr() as usize, "Variant slices");
        assert_zero_copy_ptr(arena.as_slice().as_ptr() as usize, "Variant arena");
    } else {
        panic!("expected FlatVector::Variant");
    }
    if let Vector::Flat(FlatVector::Boolean { values, .. }) = mounted.column(4) {
        let mut bool_alloc_id = 0usize;
        values.visit_allocation(&mut |id, _| bool_alloc_id = id);
        assert_eq!(
            bool_alloc_id, i64_alloc_id,
            "Boolean bitmap must share the exact same backing AlignedSlab allocation"
        );
    } else {
        panic!("expected FlatVector::Boolean");
    }
    assert!(matches!(mounted.column(5), Vector::Constant(_)));
    if let Vector::Dictionary(dict) = mounted.column(6) {
        assert_zero_copy_ptr(dict.indices.as_slice().as_ptr() as usize, "Dict indices");
    } else {
        panic!("expected Vector::Dictionary");
    }

    // Shared slab deduplication: total reported memory must stay close to slab.len() + small views
    // (never N * slab.len()).
    let mem = mounted.approx_memory_bytes();
    assert!(
        mem < slab.len() * 2 + 4096,
        "shared slab double-counted: mem={mem}, slab_len={}",
        slab.len()
    );

    // Corruption & truncation rejection -> ErrorCode::DataCorruption.
    let mut bad_magic = MutableAlignedSlab::zeroed(slab.len());
    bad_magic.as_mut_slice().copy_from_slice(slab.as_slice());
    bad_magic.as_mut_slice()[0] = b'X';
    let err = GooseFrame::mount_slab(bad_magic.freeze()).unwrap_err();
    assert_eq!(err.code, ErrorCode::DataCorruption);

    let trunc_len = 32;
    let mut truncated = MutableAlignedSlab::zeroed(trunc_len);
    truncated
        .as_mut_slice()
        .copy_from_slice(&slab.as_slice()[..trunc_len]);
    let err = GooseFrame::mount_slab(truncated.freeze()).unwrap_err();
    assert_eq!(err.code, ErrorCode::DataCorruption);

    // Corrupt header meta_len so it points past EOF.
    let mut oob_meta = MutableAlignedSlab::zeroed(slab.len());
    oob_meta.as_mut_slice().copy_from_slice(slab.as_slice());
    oob_meta.as_mut_slice()[16..20].copy_from_slice(&u32::MAX.to_le_bytes());
    let err = GooseFrame::mount_slab(oob_meta.freeze()).unwrap_err();
    assert_eq!(err.code, ErrorCode::DataCorruption);
}
