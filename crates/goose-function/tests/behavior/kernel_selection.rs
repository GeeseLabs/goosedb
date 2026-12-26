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

use goose_function::FuncRegistry;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::ScalarValue::Decimal128;
use goose_ir::ScalarValue::Float64;
use goose_ir::ScalarValue::Int64;
use goose_ir::ScalarValue::TimestampMicros;
use goose_ir::ScalarValue::Utf8;
use goose_vector::AlignedBuffer;
use goose_vector::Bitmap;
use goose_vector::DictionaryVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

fn check(
    live: ScalarValue,
    hidden: ScalarValue,
    expected: ScalarValue,
    eval: impl Fn(&Vector, &SelectivityVector) -> Vector,
) {
    // Cross the bitmap word boundary. Code 1 is either masked out or outer NULL.
    let codes: [u32; 67] = std::array::from_fn(|i| [0, 1, 1, 2][i % 4]);
    let valid: [bool; 67] = std::array::from_fn(|i| i % 4 != 2);
    let len = codes.len();
    let entries = [live.clone(), hidden, ScalarValue::Null(live.data_type())];
    let dict = Vector::Dictionary(DictionaryVector {
        values: Vector::from_scalars(&live.data_type(), &entries)
            .unwrap()
            .to_flat()
            .into(),
        indices: AlignedBuffer::from_slice(&codes),
        nulls: Some(Bitmap::from_bools(&valid)),
    });
    let flat = Vector::Flat(dict.to_flat());
    let constant = Vector::new_constant(live, len);
    for stride in [1, 8] {
        let selected: Vec<_> = (0..len).map(|i| i % 4 != 1 && i % stride == 0).collect();
        let mask = SelectivityVector::from_bitmap(Bitmap::from_bools(&selected));
        for input in [&flat, &dict, &constant] {
            let result = eval(input, &mask);
            assert_eq!(result.data_type(), expected.data_type());
            for (row, active) in selected.iter().enumerate() {
                if *active && (codes[row] == 0 || matches!(input, Vector::Constant(_))) {
                    assert_eq!(
                        Expr::Literal(result.get_scalar(row)),
                        Expr::Literal(expected.clone()),
                        "row {row}"
                    );
                } else {
                    assert!(result.is_null(row), "row {row}");
                }
            }
        }
    }
}

#[test]
fn division_skips_zero_and_overflow_in_dead_lanes() {
    for hidden in [0, -1] {
        check(Int64(1), Int64(hidden), Int64(i64::MIN), |divisor, mask| {
            let lhs = Vector::new_constant(Int64(i64::MIN), divisor.len());
            FuncRegistry::get()
                .eval_binary(
                    BinaryOp::IntDiv,
                    &lhs,
                    divisor,
                    Some(mask),
                    &DataType::Int64,
                )
                .unwrap()
        });
    }
}

#[test]
fn precision_unicode_and_timestamp_intervals() {
    let large = Float64(9_007_199_254_740_991.0);
    for (func, live, hidden, rest, expected) in [
        (
            ScalarFunc::Round,
            large.clone(),
            Float64(1.25),
            vec![Int64(1)],
            large,
        ),
        (
            ScalarFunc::Round,
            Float64(-0.0),
            Float64(1.0),
            vec![Int64(2)],
            Float64(-0.0),
        ),
        (
            ScalarFunc::Round,
            Decimal128(145, 3, 1),
            Decimal128(999, 3, 1),
            vec![Int64(0)],
            Decimal128(150, 3, 1),
        ),
        (
            ScalarFunc::WidthBucket,
            Float64(29.0),
            Float64(71.0),
            vec![Float64(0.0), Float64(100.0), Int64(100)],
            Int64(30),
        ),
        (
            ScalarFunc::Upper,
            Utf8("straße界".into()),
            Utf8("ß".into()),
            vec![],
            Utf8("STRASSE界".into()),
        ),
    ] {
        check(live, hidden, expected.clone(), |input, mask| {
            let args: Vec<_> = rest
                .iter()
                .map(|v| Vector::new_constant(v.clone(), input.len()))
                .collect();
            let args: Vec<_> = std::iter::once(input).chain(&args).collect();
            FuncRegistry::get()
                .eval_scalar(func, &args, Some(mask), &expected.data_type(), input.len())
                .unwrap()
        });
    }
    check(
        TimestampMicros(-1),
        TimestampMicros(i64::MAX),
        TimestampMicros(0),
        |input, mask| {
            let unit = Vector::new_constant(Utf8("microsecond".into()), input.len());
            let count = Vector::new_constant(Int64(1), input.len());
            FuncRegistry::get()
                .eval_scalar(
                    ScalarFunc::DateAdd,
                    &[&unit, &count, input],
                    Some(mask),
                    &DataType::TimestampMicros,
                    input.len(),
                )
                .unwrap()
        },
    );
}

fn bitmap_fn(len: usize, f: impl Fn(usize) -> bool) -> Bitmap {
    let bits: Vec<bool> = (0..len).map(f).collect();
    Bitmap::from_bools(&bits)
}

#[test]
fn coalesce_variant_constant_fallback_avoids_payload_amplification() {
    let reg = FuncRegistry::get();
    let n = 4_096usize;
    let payload = "x".repeat(65_536);
    let mut vb = goose_ir::VariantBuilder::new();
    vb.add_string(&payload).unwrap();
    let big = vb.finish().unwrap();
    let big_bytes = big.as_bytes().len();

    let mut small_vb = goose_ir::VariantBuilder::new();
    small_vb.add_i64(7);
    let small = small_vb.finish().unwrap();

    // Case 1: all-null nullable variant column + 64 KiB constant fallback.
    let all_null_flat = Vector::from_scalars(
        &DataType::Variant,
        &vec![ScalarValue::Null(DataType::Variant); n],
    )
    .unwrap();
    let fallback = Vector::new_constant(ScalarValue::Variant(big.clone()), n);
    let out_all = reg
        .eval_scalar(
            ScalarFunc::Coalesce,
            &[&all_null_flat, &fallback],
            None,
            &DataType::Variant,
            n,
        )
        .unwrap();
    assert!(matches!(out_all, Vector::Constant(_)));
    assert_eq!(out_all.get_scalar(0), ScalarValue::Variant(big.clone()));

    // Case 2: 1 non-null row + 4,095 null rows + 64 KiB constant fallback -> flat arena ~64 KiB.
    let mut rows = vec![ScalarValue::Null(DataType::Variant); n];
    rows[17] = ScalarValue::Variant(small.clone());
    let sparse_flat = Vector::from_scalars(&DataType::Variant, &rows).unwrap();
    let out_mixed = reg
        .eval_scalar(
            ScalarFunc::Coalesce,
            &[&sparse_flat, &fallback],
            None,
            &DataType::Variant,
            n,
        )
        .unwrap();
    let Vector::Flat(goose_vector::FlatVector::Variant { arena, .. }) = &out_mixed else {
        panic!("expected Flat Variant output");
    };
    assert!(
        arena.len() <= big_bytes + 64,
        "expected deduplicated arena <= {} bytes, got {}",
        big_bytes + 64,
        arena.len()
    );
    assert_eq!(out_mixed.get_scalar(17), ScalarValue::Variant(small));
    assert_eq!(out_mixed.get_scalar(0), ScalarValue::Variant(big.clone()));
    assert_eq!(out_mixed.get_scalar(n - 1), ScalarValue::Variant(big));
}

#[test]
fn json_extract_projected_leaf_matches_parsed_variant_and_preserves_errors() {
    let reg = FuncRegistry::get();
    let pad = "p".repeat(4_096);
    let docs = [
        ScalarValue::Utf8(format!(
            r#"{{"pad":"{pad}","a":{{"b":1}},"a":{{"b":42,"arr":[10,20,30]}}}}"#
        )),
        ScalarValue::Utf8(format!(r#"{{"pad":"{pad}","a":{{"b":null,"arr":[99]}}}}"#)),
        ScalarValue::Utf8(format!(r#"{{"pad":"{pad}","a":{{"c":7}}}}"#)),
        ScalarValue::Null(DataType::Utf8),
    ];
    let len = 12;
    let dict = Vector::Dictionary(DictionaryVector {
        values: Vector::from_scalars(&DataType::Utf8, &docs)
            .unwrap()
            .to_flat()
            .into(),
        indices: AlignedBuffer::from_fn(len, |i| (i % docs.len()) as u32),
        nulls: Some(bitmap_fn(len, |i| i != 5)),
    });
    let flat = Vector::Flat(dict.to_flat());
    let parsed_flat = reg
        .eval_scalar(
            ScalarFunc::ParseJson,
            &[&flat],
            None,
            &DataType::Variant,
            len,
        )
        .unwrap();
    let active = SelectivityVector::from_bitmap(bitmap_fn(len, |i| i % 3 != 1));

    for path_str in ["$.a.b", "$.a.arr[1]", "$.a.arr[-1]", "$"] {
        let path = Vector::new_constant(Utf8(path_str.into()), len);
        for (func, out_dt) in [
            (ScalarFunc::JsonExtract, DataType::Variant),
            (ScalarFunc::JsonExtractString, DataType::Utf8),
            (ScalarFunc::JsonExtractScalar, DataType::Utf8),
        ] {
            if func == ScalarFunc::JsonExtractScalar && path_str.contains("-1") {
                continue;
            }
            let expected = reg
                .eval_scalar(func, &[&parsed_flat, &path], Some(&active), &out_dt, len)
                .unwrap();
            for input in [&flat, &dict] {
                let actual = reg
                    .eval_scalar(func, &[input, &path], Some(&active), &out_dt, len)
                    .unwrap();
                assert_eq!(actual, expected, "{func:?} path={path_str}");
            }
        }
        // Constant UTF-8 vs constant Variant.
        let c_utf8 = Vector::new_constant(docs[0].clone(), len);
        let c_var = reg
            .eval_scalar(
                ScalarFunc::ParseJson,
                &[&c_utf8],
                None,
                &DataType::Variant,
                len,
            )
            .unwrap();
        let got = reg
            .eval_scalar(
                ScalarFunc::JsonExtract,
                &[&c_utf8, &path],
                Some(&active),
                &DataType::Variant,
                len,
            )
            .unwrap();
        let want = reg
            .eval_scalar(
                ScalarFunc::JsonExtract,
                &[&c_var, &path],
                Some(&active),
                &DataType::Variant,
                len,
            )
            .unwrap();
        assert_eq!(got, want, "constant path={path_str}");
    }

    // Invalid JSON in an unprojected field must still error.
    let bad = Vector::from_scalars(&DataType::Utf8, &[Utf8(r#"{"a":1,"bad":}"#.into())]).unwrap();
    let p = Vector::new_constant(Utf8("$.a".into()), 1);
    assert!(
        reg.eval_scalar(
            ScalarFunc::JsonExtract,
            &[&bad, &p],
            None,
            &DataType::Variant,
            1
        )
        .is_err()
    );
    // Invalid path on all-null UTF-8 input preserves NULL without error.
    let nulls = Vector::new_null(DataType::Utf8, 3);
    let bad_path = Vector::new_constant(Utf8("".into()), 3);
    let out = reg
        .eval_scalar(
            ScalarFunc::JsonExtract,
            &[&nulls, &bad_path],
            None,
            &DataType::Variant,
            3,
        )
        .unwrap();
    assert!((0..3).all(|i| out.is_null(i)));
}

#[test]
fn length_and_xxhash64_dictionary_constant_flat_equivalence() {
    let reg = FuncRegistry::get();
    let len = 512;
    let dict_entries = [
        Utf8("hello".into()),
        Utf8("🦀中文é".into()),
        ScalarValue::Null(DataType::Utf8),
        Utf8("unused-entry-never-referenced".into()),
    ];
    let dict =
        Vector::Dictionary(DictionaryVector {
            values: Vector::from_scalars(&DataType::Utf8, &dict_entries)
                .unwrap()
                .to_flat()
                .into(),
            indices: AlignedBuffer::from_fn(len, |i| {
                if i % 7 == 0 { u32::MAX } else { (i % 3) as u32 }
            }),
            nulls: Some(bitmap_fn(len, |i| i % 7 != 0)),
        });
    let flat = Vector::Flat(dict.to_flat());
    let active = SelectivityVector::from_bitmap(bitmap_fn(len, |i| i % 5 != 0));

    for func in [ScalarFunc::Length, ScalarFunc::OctetLength] {
        let out_dict = reg
            .eval_scalar(func, &[&dict], Some(&active), &DataType::Int32, len)
            .unwrap();
        let out_flat = reg
            .eval_scalar(func, &[&flat], Some(&active), &DataType::Int32, len)
            .unwrap();
        assert_eq!(out_dict, out_flat, "{func:?}");
    }

    // Multi-arg XXHASH64 mixing constant salt, dictionary UTF-8, dictionary Float64 (-0.0/NaN),
    // dictionary Decimal128 (unnormalized scale), and flat Int64.
    let const_salt = Vector::new_constant(Utf8("salt-payload".into()), len);
    let flat_salt = Vector::Flat(const_salt.to_flat());
    let dec_dict = Vector::Dictionary(DictionaryVector {
        values: Vector::from_scalars(
            &DataType::Decimal(10, 2),
            &[
                Decimal128(100, 10, 2),
                Decimal128(-250, 10, 2),
                ScalarValue::Null(DataType::Decimal(10, 2)),
            ],
        )
        .unwrap()
        .to_flat()
        .into(),
        indices: AlignedBuffer::from_fn(len, |i| (i % 3) as u32),
        nulls: Some(bitmap_fn(len, |i| i % 11 != 0)),
    });
    let dec_flat = Vector::Flat(dec_dict.to_flat());
    let flt_dict = Vector::Dictionary(DictionaryVector {
        values: Vector::from_scalars(
            &DataType::Float64,
            &[Float64(-0.0), Float64(0.0), Float64(f64::NAN), Float64(3.5)],
        )
        .unwrap()
        .to_flat()
        .into(),
        indices: AlignedBuffer::from_fn(len, |i| (i % 4) as u32),
        nulls: None,
    });
    let flt_flat = Vector::Flat(flt_dict.to_flat());
    let id_flat = Vector::from_scalars(
        &DataType::Int64,
        &(0..len).map(|i| Int64(i as i64)).collect::<Vec<_>>(),
    )
    .unwrap();

    let fast = reg
        .eval_scalar(
            ScalarFunc::Xxhash64,
            &[&const_salt, &dict, &dec_dict, &flt_dict, &id_flat],
            Some(&active),
            &DataType::Int64,
            len,
        )
        .unwrap();
    let slow = reg
        .eval_scalar(
            ScalarFunc::Xxhash64,
            &[&flat_salt, &flat, &dec_flat, &flt_flat, &id_flat],
            Some(&active),
            &DataType::Int64,
            len,
        )
        .unwrap();
    assert_eq!(fast, slow);
}

#[test]
fn nullif_mixed_width_numerics_and_variant_shares_storage_and_matches_scalar() {
    let reg = FuncRegistry::get();
    let len = 64;
    let active = SelectivityVector::from_bitmap(bitmap_fn(len, |i| i % 4 != 3));

    // Mixed-width numerics: Int32 vs Int64.
    let left_i32 = Vector::from_scalars(
        &DataType::Int32,
        &(0..len)
            .map(|i| {
                if i % 5 == 0 {
                    ScalarValue::Null(DataType::Int32)
                } else {
                    ScalarValue::Int32(i as i32)
                }
            })
            .collect::<Vec<_>>(),
    )
    .unwrap();
    let right_i64 = Vector::from_scalars(
        &DataType::Int64,
        &(0..len)
            .map(|i| {
                if i % 3 == 0 {
                    ScalarValue::Null(DataType::Int64)
                } else if i % 2 == 0 {
                    Int64(i as i64)
                } else {
                    Int64(i64::from(i32::MAX) + 1)
                }
            })
            .collect::<Vec<_>>(),
    )
    .unwrap();
    let out_num = reg
        .eval_scalar(
            ScalarFunc::NullIf,
            &[&left_i32, &right_i64],
            Some(&active),
            &DataType::Int32,
            len,
        )
        .unwrap();
    assert!(out_num.shares_storage(&left_i32));
    for i in 0..len {
        let expect_null = !active.is_selected(i) || i % 5 == 0 || (i % 3 != 0 && i % 2 == 0);
        if expect_null {
            assert!(out_num.is_null(i), "row {i}");
        } else {
            assert_eq!(
                out_num.get_scalar(i),
                ScalarValue::Int32(i as i32),
                "row {i}"
            );
        }
    }

    // Variant NULLIF (flat vs constant) shares arena/slices zero-copy.
    let v_a = goose_ir::variant::parse_json(r#"{"k":1}"#).unwrap();
    let v_b = goose_ir::variant::parse_json(r#"{"k":2}"#).unwrap();
    let left_var = Vector::from_scalars(
        &DataType::Variant,
        &(0..len)
            .map(|i| {
                if i % 6 == 0 {
                    ScalarValue::Null(DataType::Variant)
                } else if i % 2 == 0 {
                    ScalarValue::Variant(v_a.clone())
                } else {
                    ScalarValue::Variant(v_b.clone())
                }
            })
            .collect::<Vec<_>>(),
    )
    .unwrap();
    let right_var_const = Vector::new_constant(ScalarValue::Variant(v_a.clone()), len);
    let out_var = reg
        .eval_scalar(
            ScalarFunc::NullIf,
            &[&left_var, &right_var_const],
            Some(&active),
            &DataType::Variant,
            len,
        )
        .unwrap();
    assert!(out_var.shares_storage(&left_var));
    for i in 0..len {
        if !active.is_selected(i) || i % 6 == 0 || i % 2 == 0 {
            assert!(out_var.is_null(i), "variant row {i}");
        } else {
            assert_eq!(out_var.get_scalar(i), ScalarValue::Variant(v_b.clone()));
        }
    }
}
