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

use goose_function::kernels::hash_key_column;
use goose_function::kernels::hash_key_row;
use goose_function::kernels::hash_vector;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_vector::Vector;
use goose_vector::bitmap::Bitmap;
use goose_vector::buffer::AlignedBuffer;
use goose_vector::vector::DictionaryVector;

#[test]
fn direct_dictionary_hash_matches_flat_across_nulls_and_combine() {
    // dict_len (64) > num_rows (8) forces the direct indexed dictionary hash path.
    let values: Vec<_> = (0..64)
        .map(|i| {
            if i % 7 == 0 {
                ScalarValue::Null(DataType::Utf8)
            } else if i % 2 == 0 {
                ScalarValue::Utf8(format!("short_{i}"))
            } else {
                ScalarValue::Utf8(format!("out_of_line_dictionary_string_entry_{i:04}"))
            }
        })
        .collect();
    let labels = Arc::new(
        Vector::from_scalars(&DataType::Utf8, &values)
            .unwrap()
            .to_flat(),
    );
    let dict = Vector::Dictionary(DictionaryVector {
        indices: AlignedBuffer::from_slice(&[0u32, 1, 7, 13, 999, 24, 63, 1]),
        values: labels,
        nulls: Some(Bitmap::from_bools(&[
            true, true, true, true, false, true, true, true,
        ])),
    });
    let flat = Vector::Flat(dict.to_flat());
    for width in [1usize, 2, 3] {
        for index in 0..width {
            let mut h_dict = vec![0x9e37_79b9_7f4a_7c15u64; 8];
            let mut h_flat = h_dict.clone();
            hash_key_column(&dict, &mut h_dict, index, width);
            hash_key_column(&flat, &mut h_flat, index, width);
            assert_eq!(h_dict, h_flat, "mismatch width={width} index={index}");
        }
    }
}

#[test]
fn vector_hashes_agree_for_equivalent_variant_keys() {
    let keys = Vector::from_scalars(
        &DataType::Variant,
        &[
            ScalarValue::Variant(goose_ir::variant::parse_json(r#"{"b":1,"a":2}"#).unwrap()),
            ScalarValue::Variant(goose_ir::variant::parse_json(r#"{"a":2.0,"b":1.00}"#).unwrap()),
        ],
    )
    .unwrap();
    let mut hashes = [0, u64::MAX];
    hash_vector(&keys, &mut hashes, false);
    assert_eq!(hashes[0], hashes[1]);
}

#[test]
fn dictionary_key_hashes_match_flat_keys_with_both_null_masks() {
    let values = Vector::from_scalars(
        &DataType::Utf8,
        &[
            ScalarValue::Utf8("an out-of-line string".into()),
            ScalarValue::Null(DataType::Utf8),
            ScalarValue::Utf8("inline".into()),
        ],
    )
    .unwrap();
    let dict = Vector::Dictionary(DictionaryVector {
        indices: AlignedBuffer::from_slice(&[2, 0, 1, u32::MAX, 0, 2]),
        values: Arc::new(values.to_flat()),
        nulls: Some(Bitmap::from_bools(&[true, true, true, false, true, true])),
    });
    for combine in [false, true] {
        let mut reference = [17; 6];
        let mut actual = reference;
        hash_vector(&Vector::Flat(dict.to_flat()), &mut reference, combine);
        hash_vector(&dict, &mut actual, combine);
        assert_eq!(actual, reference);
        let mut flat_pair = [17; 6];
        let mut dictionary_pair = flat_pair;
        let index = usize::from(combine);
        hash_key_column(&Vector::Flat(dict.to_flat()), &mut flat_pair, index, 2);
        hash_key_column(&dict, &mut dictionary_pair, index, 2);
        assert_eq!(dictionary_pair, flat_pair);
    }
}

#[test]
fn selected_key_hashes_match_batch_hashes_through_nested_dictionaries() {
    let values = Vector::from_scalars(
        &DataType::Utf8,
        &[
            ScalarValue::Utf8("out of line grouping label".into()),
            ScalarValue::Null(DataType::Utf8),
            ScalarValue::Utf8("other".into()),
        ],
    )
    .unwrap();
    let dictionary = |values: Vector, indices: &[u32], valid: &[bool]| {
        Vector::from_dictionary(
            AlignedBuffer::from_slice(indices),
            values,
            Some(Bitmap::from_bools(valid)),
        )
        .unwrap()
    };
    let labels = dictionary(
        dictionary(values, &[0, 2, 1, 0], &[true, true, true, false]),
        &[0, 1, 2, 3, 1],
        &[true, true, true, true, false],
    );
    let constant = Vector::new_constant(ScalarValue::Int64(-42), 5);
    for columns in [
        vec![labels.clone()],
        vec![constant.clone(), labels.clone()],
        vec![labels.clone(), constant, labels],
    ] {
        let mut hashes = [0; 5];
        for (i, col) in columns.iter().enumerate() {
            hash_key_column(col, &mut hashes, i, columns.len());
        }
        for (row, expected) in hashes.into_iter().enumerate() {
            assert_eq!(hash_key_row(&columns, row), expected);
        }
    }
}

#[test]
fn equal_decimal_scales_and_integer_widths_route_to_the_same_bucket() {
    let hash = |ty, value, index, width| {
        let vector = Vector::from_scalars(&ty, &[value]).unwrap();
        let mut hashes = [17];
        hash_key_column(&vector, &mut hashes, index, width);
        hashes[0]
    };
    for (index, width) in [(0, 1), (0, 2), (1, 2)] {
        assert_eq!(
            hash(
                DataType::Decimal(10, 2),
                ScalarValue::Decimal128(1230, 10, 2),
                index,
                width
            ),
            hash(
                DataType::Decimal(15, 3),
                ScalarValue::Decimal128(12300, 15, 3),
                index,
                width
            )
        );
        assert_eq!(
            hash(DataType::Int32, ScalarValue::Int32(-19), index, width),
            hash(DataType::Int64, ScalarValue::Int64(-19), index, width)
        );
    }
}

#[test]
fn paired_integer_keys_hash_the_concatenated_words_across_encodings() {
    let first = Vector::new_constant(ScalarValue::Int32(-3), 3);
    let ints = Vector::from_scalars(
        &DataType::Int64,
        &[ScalarValue::Int64(7), ScalarValue::Int64(-8)],
    )
    .unwrap();
    let second = Vector::Dictionary(DictionaryVector {
        values: Arc::new(ints.to_flat()),
        indices: AlignedBuffer::from_slice(&[1, 0, 1]),
        nulls: None,
    });
    let expected = [-8_i64, 7, -8].map(|n| {
        let mut bytes = [0_u8; 16];
        bytes[..8].copy_from_slice(&(-3_i64).to_le_bytes());
        bytes[8..].copy_from_slice(&n.to_le_bytes());
        goose_ir::hash::hash_bytes(&bytes)
    });
    for (left, right) in [
        (first.clone(), second.clone()),
        (
            Vector::Flat(first.to_flat()),
            Vector::Flat(second.to_flat()),
        ),
    ] {
        let mut hashes = [0; 3];
        hash_key_column(&left, &mut hashes, 0, 2);
        hash_key_column(&right, &mut hashes, 1, 2);
        assert_eq!(hashes, expected);
    }
}

#[test]
fn hash_all_types_encodings_and_null_masks_agree_with_flat_and_row_oracle() {
    use goose_ir::variant::parse_json;

    let samples: Vec<(DataType, Vec<ScalarValue>)> = vec![
        (
            DataType::Boolean,
            vec![
                ScalarValue::Boolean(false),
                ScalarValue::Boolean(true),
                ScalarValue::Boolean(false),
                ScalarValue::Boolean(true),
            ],
        ),
        (
            DataType::Int8,
            vec![
                ScalarValue::Int8(i8::MIN),
                ScalarValue::Int8(-1),
                ScalarValue::Int8(0),
                ScalarValue::Int8(i8::MAX),
            ],
        ),
        (
            DataType::Int16,
            vec![
                ScalarValue::Int16(i16::MIN),
                ScalarValue::Int16(-1),
                ScalarValue::Int16(0),
                ScalarValue::Int16(i16::MAX),
            ],
        ),
        (
            DataType::Int32,
            vec![
                ScalarValue::Int32(i32::MIN),
                ScalarValue::Int32(-1),
                ScalarValue::Int32(0),
                ScalarValue::Int32(i32::MAX),
            ],
        ),
        (
            DataType::Int64,
            vec![
                ScalarValue::Int64(i64::MIN),
                ScalarValue::Int64(-1),
                ScalarValue::Int64(0),
                ScalarValue::Int64(i64::MAX),
            ],
        ),
        (
            DataType::UInt8,
            vec![
                ScalarValue::UInt8(0),
                ScalarValue::UInt8(1),
                ScalarValue::UInt8(42),
                ScalarValue::UInt8(u8::MAX),
            ],
        ),
        (
            DataType::UInt16,
            vec![
                ScalarValue::UInt16(0),
                ScalarValue::UInt16(1),
                ScalarValue::UInt16(42),
                ScalarValue::UInt16(u16::MAX),
            ],
        ),
        (
            DataType::UInt32,
            vec![
                ScalarValue::UInt32(0),
                ScalarValue::UInt32(1),
                ScalarValue::UInt32(42),
                ScalarValue::UInt32(u32::MAX),
            ],
        ),
        (
            DataType::UInt64,
            vec![
                ScalarValue::UInt64(0),
                ScalarValue::UInt64(1),
                ScalarValue::UInt64(42),
                ScalarValue::UInt64(u64::MAX),
            ],
        ),
        (
            DataType::Float32,
            vec![
                ScalarValue::Float32(-0.0),
                ScalarValue::Float32(0.0),
                ScalarValue::Float32(f32::NAN),
                ScalarValue::Float32(f32::INFINITY),
            ],
        ),
        (
            DataType::Float64,
            vec![
                ScalarValue::Float64(-0.0),
                ScalarValue::Float64(0.0),
                ScalarValue::Float64(f64::NAN),
                ScalarValue::Float64(f64::NEG_INFINITY),
            ],
        ),
        (
            DataType::Decimal(38, 2),
            vec![
                ScalarValue::Decimal128(0, 38, 2),
                ScalarValue::Decimal128(-500, 38, 2),
                ScalarValue::Decimal128(12345, 38, 2),
                ScalarValue::Decimal128(10_i128.pow(37) + 7, 38, 2),
            ],
        ),
        (
            DataType::Date32,
            vec![
                ScalarValue::Date32(-1),
                ScalarValue::Date32(0),
                ScalarValue::Date32(19_782),
                ScalarValue::Date32(365_242),
            ],
        ),
        (
            DataType::TimestampMicros,
            vec![
                ScalarValue::TimestampMicros(i64::MIN),
                ScalarValue::TimestampMicros(-1),
                ScalarValue::TimestampMicros(0),
                ScalarValue::TimestampMicros(i64::MAX),
            ],
        ),
        (
            DataType::Utf8,
            vec![
                ScalarValue::Utf8(String::new()),
                ScalarValue::Utf8("inline".into()),
                ScalarValue::Utf8("雪🦀".into()),
                ScalarValue::Utf8("an out-of-line string payload longer than twelve bytes".into()),
            ],
        ),
        (
            DataType::Binary,
            vec![
                ScalarValue::Binary(vec![]),
                ScalarValue::Binary(vec![0, 1, 2]),
                ScalarValue::Binary(vec![0xff; 20]),
                ScalarValue::Binary(b"binary_payload_out_of_line".to_vec()),
            ],
        ),
        (
            DataType::Variant,
            vec![
                ScalarValue::Variant(parse_json("null").unwrap()),
                ScalarValue::Variant(parse_json("42").unwrap()),
                ScalarValue::Variant(parse_json(r#"{"a":1,"b":[2,3]}"#).unwrap()),
                ScalarValue::Variant(parse_json(r#""雪""#).unwrap()),
            ],
        ),
    ];

    let mut report = String::new();
    for (dt, non_null_vals) in samples {
        let with_null_vals = vec![
            non_null_vals[0].clone(),
            ScalarValue::Null(dt.clone()),
            non_null_vals[2].clone(),
            non_null_vals[3].clone(),
        ];

        // 1. Constant (valid + null)
        for val in [non_null_vals[0].clone(), ScalarValue::Null(dt.clone())] {
            let c = Vector::new_constant(val, 4);
            let f = Vector::Flat(c.to_flat());
            for width in [1usize, 2, 3] {
                for index in 0..width {
                    let mut hc = [0x1234_u64; 4];
                    let mut hf = hc;
                    hash_key_column(&c, &mut hc, index, width);
                    hash_key_column(&f, &mut hf, index, width);
                    assert_eq!(hc, hf, "{dt} const width={width} index={index}");
                }
            }
        }

        // 2. Flat (non-null & nullable) + Direct indexed Dictionary (dict_len=4 >= len=3) covering
        //    all 4 null-mask combinations: (None, None), (None, Some), (Some, None), (Some, Some)
        let flat_dense = Vector::from_scalars(&dt, &non_null_vals).unwrap();
        let flat_nullable = Vector::from_scalars(&dt, &with_null_vals).unwrap();
        let dict_dense_vals = Arc::new(flat_dense.to_flat());
        let dict_null_vals = Arc::new(flat_nullable.to_flat());

        let direct_dicts = [
            Vector::Dictionary(DictionaryVector {
                values: Arc::clone(&dict_dense_vals),
                indices: AlignedBuffer::from_slice(&[3u32, 0, 2]),
                nulls: None,
            }),
            Vector::Dictionary(DictionaryVector {
                values: Arc::clone(&dict_null_vals),
                indices: AlignedBuffer::from_slice(&[1u32, 0, 3]),
                nulls: None,
            }),
            Vector::Dictionary(DictionaryVector {
                values: Arc::clone(&dict_dense_vals),
                indices: AlignedBuffer::from_slice(&[0u32, 2, 3]),
                nulls: Some(Bitmap::from_bools(&[true, false, true])),
            }),
            Vector::Dictionary(DictionaryVector {
                values: Arc::clone(&dict_null_vals),
                indices: AlignedBuffer::from_slice(&[1u32, 2, 0]),
                nulls: Some(Bitmap::from_bools(&[true, false, true])),
            }),
            // Small-table Dictionary (dict_len=4 < len=6) exercises the code-table path.
            Vector::Dictionary(DictionaryVector {
                values: Arc::clone(&dict_null_vals),
                indices: AlignedBuffer::from_slice(&[0u32, 1, 2, 3, 0, 2]),
                nulls: Some(Bitmap::from_bools(&[true, true, false, true, true, true])),
            }),
        ];

        for dict in direct_dicts {
            let flat = Vector::Flat(dict.to_flat());
            let len = dict.len();
            for width in [1usize, 2, 3] {
                for index in 0..width {
                    let mut hd = vec![0x55aa_u64; len];
                    let mut hf = hd.clone();
                    hash_key_column(&dict, &mut hd, index, width);
                    hash_key_column(&flat, &mut hf, index, width);
                    assert_eq!(hd, hf, "{dt} dict width={width} index={index}");
                }
            }
            // Verify single-column and 2-column hash_key_row agreement
            let mut single = vec![0u64; len];
            hash_key_column(&dict, &mut single, 0, 1);
            for (row, &expected) in single.iter().enumerate() {
                assert_eq!(
                    hash_key_row(std::slice::from_ref(&dict), row),
                    expected,
                    "{dt} row {row}"
                );
            }
            let pair_cols = [dict.clone(), dict.clone()];
            let mut pair = vec![0u64; len];
            hash_key_column(&dict, &mut pair, 0, 2);
            hash_key_column(&dict, &mut pair, 1, 2);
            for (row, &expected) in pair.iter().enumerate() {
                assert_eq!(
                    hash_key_row(&pair_cols, row),
                    expected,
                    "{dt} pair row {row}"
                );
            }
            let triple_cols = [dict.clone(), flat.clone(), dict.clone()];
            let mut triple = vec![0u64; len];
            for (i, col) in triple_cols.iter().enumerate() {
                hash_key_column(col, &mut triple, i, triple_cols.len());
            }
            for (row, &expected) in triple.iter().enumerate() {
                assert_eq!(
                    hash_key_row(&triple_cols, row),
                    expected,
                    "{dt} triple row {row}"
                );
            }
        }

        // Canonicalization spot checks
        let mut h = [0u64; 4];
        hash_vector(&flat_dense, &mut h, false);
        if matches!(dt, DataType::Float32 | DataType::Float64) {
            assert_eq!(h[0], h[1], "{dt}: -0.0 and +0.0 must share hash");
        }
        report.push_str(&format!("{dt}: len=4 non_null_distinct={}\n", {
            let mut sorted = h.to_vec();
            sorted.sort_unstable();
            sorted.dedup();
            sorted.len()
        }));
    }

    // Cross-width canonical equality: Int8(-5) == Int16(-5) == Int32(-5) == Int64(-5) ==
    // Decimal(-5.00)
    let mut ref_hash = [0u64; 1];
    hash_vector(
        &Vector::new_constant(ScalarValue::Int64(-5), 1),
        &mut ref_hash,
        false,
    );
    for eq_val in [
        ScalarValue::Int8(-5),
        ScalarValue::Int16(-5),
        ScalarValue::Int32(-5),
        ScalarValue::Decimal128(-500, 10, 2),
    ] {
        let mut got = [0u64; 1];
        hash_vector(&Vector::new_constant(eq_val.clone(), 1), &mut got, false);
        assert_eq!(got, ref_hash, "{eq_val:?} must match Int64(-5)");
    }

    insta::assert_snapshot!("hash_all_types_canonical_matrix", report);
}
