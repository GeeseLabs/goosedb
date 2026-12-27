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
use goose_vector::AlignedBuffer;
use goose_vector::Bitmap;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;
use goose_vector::decode_row_vector_chunk;
use goose_vector::encode_row_vector_chunk;

#[test]
fn mixed_chunk_preserves_selection_dictionary_nulls_and_order() {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
    let values = [7, 9, 7].map(ScalarValue::Int64);
    let flat = Vector::from_scalars(&DataType::Int64, &values).unwrap();
    let dict = Vector::from_dictionary(
        AlignedBuffer::from_slice(&[1, 2, u32::MAX, 1, 0]),
        flat.clone(),
        Some(Bitmap::from_bools(&[true, true, false, true, true])),
    )
    .unwrap();
    let selected = RowVector::new(schema.clone(), vec![dict])
        .unwrap()
        .with_selection(SelectivityVector::from_bitmap(Bitmap::from_bools(&[
            false, true, true, true, false,
        ])));
    let batches = [
        RowVector::new(schema.clone(), vec![flat]).unwrap(),
        RowVector::empty(schema.clone()),
        selected,
    ];
    let chunk = encode_row_vector_chunk(&batches);
    let decoded = decode_row_vector_chunk(&chunk).unwrap();
    assert_eq!(decoded.len(), batches.len());
    let expected = [Some(7), Some(9), Some(7), Some(7), None, Some(9)];
    for input in [&batches[..], &decoded] {
        let merged = RowVector::concat(schema.clone(), input).unwrap();
        assert_eq!(merged.num_rows, expected.len());
        for (i, value) in expected.iter().enumerate() {
            assert_eq!(
                merged.column(0).get_scalar(i),
                value.map_or(ScalarValue::Null(DataType::Int64), ScalarValue::Int64)
            );
        }
    }
    for end in 0..chunk.len() {
        assert!(
            decode_row_vector_chunk(&chunk[..end]).is_err(),
            "prefix {end}"
        );
    }
}

#[test]
fn variant_concat_deduplicates_shared_arena_spans() {
    let big_str = "x".repeat(65_536);
    let mut vb = goose_ir::VariantBuilder::new();
    vb.add_string(&big_str).unwrap();
    let big_variant = vb.finish().unwrap();
    let big_bytes = big_variant.as_bytes().len();

    let mut small_vb = goose_ir::VariantBuilder::new();
    small_vb.add_i64(42);
    let small_variant = small_vb.finish().unwrap();

    let small_flat = Vector::from_scalars(
        &DataType::Variant,
        &[ScalarValue::Variant(small_variant.clone())],
    )
    .unwrap();
    let const_big = Vector::new_constant(ScalarValue::Variant(big_variant.clone()), 2_048);
    let flat_big = Vector::Flat(const_big.to_flat());
    let dict_big = Vector::from_dictionary(
        AlignedBuffer::from_fn(2_048, |i| if i % 2 == 0 { 0 } else { 1 }),
        Vector::from_scalars(
            &DataType::Variant,
            &[
                ScalarValue::Variant(big_variant.clone()),
                ScalarValue::Null(DataType::Variant),
            ],
        )
        .unwrap(),
        None,
    )
    .unwrap();

    let parts: [&Vector; 4] = [&small_flat, &const_big, &flat_big, &dict_big];
    let merged = Vector::concat(&DataType::Variant, &parts).unwrap();
    assert_eq!(merged.len(), 1 + 2_048 + 2_048 + 2_048);

    let Vector::Flat(goose_vector::FlatVector::Variant { arena, .. }) = &merged else {
        panic!("expected Flat Variant output");
    };
    // Three distinct source backing allocations each hold one 64 KiB copy at most (not 6144
    // copies).
    assert!(
        arena.len() <= big_bytes * 3 + 64,
        "expected deduplicated arena <= {} bytes, got {}",
        big_bytes * 3 + 64,
        arena.len()
    );
    assert_eq!(merged.get_scalar(0), ScalarValue::Variant(small_variant));
    assert_eq!(
        merged.get_scalar(1),
        ScalarValue::Variant(big_variant.clone())
    );
    assert_eq!(
        merged.get_scalar(2_049),
        ScalarValue::Variant(big_variant.clone())
    );
    assert_eq!(merged.get_scalar(4_097), ScalarValue::Variant(big_variant));
    assert!(merged.is_null(4_098));
}
