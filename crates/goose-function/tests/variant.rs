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
use goose_function::variant::eval_variant_field_path;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::variant::VariantRef;
use goose_ir::variant::parse_json;
use goose_vector::Bitmap;
use goose_vector::MutableBitmap;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

#[test]
fn json_escape_buffer_does_not_leak_across_rows_or_errors() {
    let rows = [
        r#"{"k":"long\nvalue"}"#,
        r#"{"k":"bad\q"}"#,
        r#"{"k":"\u96ea"}"#,
        r#"{"k":"x"}"#,
    ];
    let input = Vector::from_scalars(&DataType::Utf8, &rows.map(ScalarValue::from)).unwrap();
    let reg = FuncRegistry::get();
    let values = reg
        .eval_scalar(
            ScalarFunc::TryParseJson,
            &[&input],
            None,
            &DataType::Variant,
            input.len(),
        )
        .unwrap();
    assert!(values.is_null(1));
    for (row, expected) in [(0, "long\nvalue"), (2, "雪"), (3, "x")] {
        assert_eq!(
            values.variant_at(row).unwrap().get_field("k"),
            Some(VariantRef::String(expected))
        );
    }
    assert!(
        reg.eval_scalar(
            ScalarFunc::ParseJson,
            &[&input],
            None,
            &DataType::Variant,
            input.len(),
        )
        .is_err()
    );
}

#[test]
fn variant_masks_keep_sql_null_and_json_null_distinct_across_bitmap_words() {
    let rows: Vec<_> = (0..131)
        .map(|i| match i {
            64 => ScalarValue::Null(DataType::Variant),
            65 => ScalarValue::Variant(parse_json("null").unwrap()),
            66 => ScalarValue::Variant(parse_json("false").unwrap()),
            _ => ScalarValue::Variant(parse_json("[1,2]").unwrap()),
        })
        .collect();
    let input = Vector::from_scalars(&DataType::Variant, &rows).unwrap();
    let mut mask = MutableBitmap::new_all_set(rows.len());
    mask.unset(127);
    let active = SelectivityVector::from_bitmap(mask.freeze());
    let reg = FuncRegistry::get();
    let lengths = reg
        .eval_scalar(
            ScalarFunc::ArrayLength,
            &[&input],
            Some(&active),
            &DataType::Int64,
            rows.len(),
        )
        .unwrap();
    let nulls = reg
        .eval_scalar(
            ScalarFunc::IsNullValue,
            &[&input],
            Some(&active),
            &DataType::Boolean,
            rows.len(),
        )
        .unwrap();
    for i in 0..rows.len() {
        if matches!(i, 64..=66 | 127) {
            assert!(lengths.is_null(i));
        } else {
            assert_eq!(lengths.get_scalar(i), ScalarValue::Int64(2));
        }
        if matches!(i, 64 | 127) {
            assert!(nulls.is_null(i));
        } else {
            assert_eq!(nulls.get_scalar(i), ScalarValue::Boolean(i == 65));
        }
    }
}

#[test]
fn masked_scalar_extraction_preserves_lanes_and_skips_invalid_input() {
    let json =
        Vector::from_scalars(&DataType::Utf8, &[r#"{"x":17}"#.into(), "malformed".into()]).unwrap();
    let path = Vector::new_constant("$.x".into(), 2);
    let selected = SelectivityVector::from_bitmap(Bitmap::from_bools(&[true, false]));
    let reg = FuncRegistry::get();
    let args = [&json, &path];
    let output = reg
        .eval_scalar(
            ScalarFunc::JsonExtractScalar,
            &args,
            Some(&selected),
            &DataType::Utf8,
            2,
        )
        .unwrap();
    assert_eq!(output.get_scalar(0), "17".into());
    assert!(output.is_null(1));
    assert!(
        reg.eval_scalar(
            ScalarFunc::JsonExtractScalar,
            &args,
            None,
            &DataType::Utf8,
            2
        )
        .is_err()
    );
}

#[test]
fn series_rejects_values_beyond_bigint() {
    let reg = FuncRegistry::get();
    let start = Vector::new_constant(ScalarValue::UInt64(u64::MAX - 1), 1);
    let stop = Vector::new_constant(ScalarValue::UInt64(u64::MAX), 1);
    assert!(
        reg.eval_scalar(
            ScalarFunc::GenerateSeries,
            &[&start, &stop],
            None,
            &DataType::Variant,
            1
        )
        .is_err()
    );
    let start = Vector::new_constant(ScalarValue::Int64(i64::MAX - 1), 1);
    let stop = Vector::new_constant(ScalarValue::Int64(i64::MAX), 1);
    assert!(
        reg.eval_scalar(
            ScalarFunc::GenerateSeries,
            &[&start, &stop],
            None,
            &DataType::Variant,
            1
        )
        .is_ok()
    );
}

/// Runs one series row; `Ok(None)` is a NULL row.
fn series(args: &[ScalarValue], inclusive: bool) -> Result<Option<Vec<i64>>, ErrorCode> {
    let reg = FuncRegistry::get();
    let func = if inclusive {
        ScalarFunc::GenerateSeries
    } else {
        ScalarFunc::Range
    };
    let vectors: Vec<Vector> = args
        .iter()
        .map(|value| Vector::new_constant(value.clone(), 1))
        .collect();
    let refs: Vec<&Vector> = vectors.iter().collect();
    let out = reg
        .eval_scalar(func, &refs, None, &DataType::Variant, 1)
        .map_err(|err| err.code)?;
    Ok(out.variant_at(0).map(|value| {
        let VariantRef::Array(items) = value else {
            panic!("expected an array, got {value:?}");
        };
        items
            .iter()
            .map(|item| match item {
                VariantRef::Int(v) => v,
                other => panic!("expected an integer, got {other:?}"),
            })
            .collect()
    }))
}

#[test]
fn series_steps_cover_empty_negative_and_boundary_ranges() {
    let int = ScalarValue::Int64;
    let (min, max) = (i64::MIN, i64::MAX);
    // (arguments, GENERATE_SERIES result, RANGE result)
    let cases: [(Vec<ScalarValue>, Vec<i64>, Vec<i64>); 11] = [
        (vec![int(1), int(5)], vec![1, 2, 3, 4, 5], vec![1, 2, 3, 4]),
        (
            vec![int(1), int(10), int(3)],
            vec![1, 4, 7, 10],
            vec![1, 4, 7],
        ),
        (vec![int(1), int(9), int(3)], vec![1, 4, 7], vec![1, 4, 7]),
        (vec![int(5), int(1), int(-2)], vec![5, 3, 1], vec![5, 3]),
        (vec![int(5), int(5)], vec![5], vec![]),
        (vec![int(5), int(1)], vec![], vec![]),
        (vec![int(1), int(5), int(-1)], vec![], vec![]),
        (
            vec![int(min), int(min + 2)],
            vec![min, min + 1, min + 2],
            vec![min, min + 1],
        ),
        (
            vec![int(max - 2), int(max), int(2)],
            vec![max - 2, max],
            vec![max - 2],
        ),
        (
            vec![int(min), int(max), int(max)],
            vec![min, -1, max - 1],
            vec![min, -1, max - 1],
        ),
        (
            vec![int(max), int(min), int(min)],
            vec![max, -1],
            vec![max, -1],
        ),
    ];
    for (args, inclusive, exclusive) in cases {
        assert_eq!(series(&args, true), Ok(Some(inclusive)), "{args:?}");
        assert_eq!(series(&args, false), Ok(Some(exclusive)), "{args:?}");
    }
    // Mixed integer widths and signedness share one exact domain.
    assert_eq!(
        series(&[ScalarValue::Int8(-2), ScalarValue::UInt64(2)], true),
        Ok(Some(vec![-2, -1, 0, 1, 2]))
    );
    // A NULL argument yields a NULL row rather than an empty array.
    assert_eq!(
        series(&[int(1), ScalarValue::Null(DataType::Int64)], true),
        Ok(None)
    );
    for inclusive in [true, false] {
        assert_eq!(
            series(&[int(1), int(1), int(0)], inclusive),
            Err(ErrorCode::InvalidSql)
        );
        for args in [vec![int(0), int(max)], vec![int(min), int(max), int(1)]] {
            assert_eq!(
                series(&args, inclusive),
                Err(ErrorCode::Overflow),
                "{args:?}"
            );
        }
    }
}

#[test]
fn variant_json_array_map_and_path_matrix_snapshot() {
    let reg = FuncRegistry::get();
    let mut report = String::new();

    // 1. TO_JSON across all SQL scalar types (including NaN/Inf, escapes, dates, binary, variant,
    //    null)
    let to_json_inputs: &[(&str, ScalarValue)] = &[
        ("null", ScalarValue::Null(DataType::Int64)),
        ("bool_t", ScalarValue::Boolean(true)),
        ("bool_f", ScalarValue::Boolean(false)),
        ("i8", ScalarValue::Int8(-42)),
        ("i16", ScalarValue::Int16(1024)),
        ("i32", ScalarValue::Int32(-99_999)),
        ("i64", ScalarValue::Int64(i64::MIN)),
        ("u8", ScalarValue::UInt8(255)),
        ("u16", ScalarValue::UInt16(65_535)),
        ("u32", ScalarValue::UInt32(4_000_000_000)),
        ("u64", ScalarValue::UInt64(u64::MAX)),
        ("f32_finite", ScalarValue::Float32(1.5)),
        ("f32_nan", ScalarValue::Float32(f32::NAN)),
        ("f64_finite", ScalarValue::Float64(-2.25)),
        ("f64_inf", ScalarValue::Float64(f64::INFINITY)),
        ("dec", ScalarValue::Decimal128(-12345, 10, 2)),
        (
            "utf8_esc",
            ScalarValue::Utf8("a\"b\\c\n\t\r\u{0008}雪".into()),
        ),
        (
            "date32",
            ScalarValue::Date32(goose_ir::days_from_civil(2024, 2, 29)),
        ),
        ("ts", ScalarValue::TimestampMicros(0)),
        ("binary", ScalarValue::Binary(vec![0xde, 0xad])),
        (
            "variant",
            ScalarValue::Variant(parse_json(r#"{"k":[1,true,null]}"#).unwrap()),
        ),
    ];
    for (label, val) in to_json_inputs {
        let v = Vector::new_constant(val.clone(), 1);
        let out = reg
            .eval_scalar(ScalarFunc::ToJson, &[&v], None, &DataType::Utf8, 1)
            .unwrap()
            .get_scalar(0);
        report.push_str(&format!("TO_JSON({label}) => {out}\n"));
    }

    // Flat TO_JSON with mask & null
    let flat_ints = Vector::from_scalars(
        &DataType::Int64,
        &[
            ScalarValue::Int64(1),
            ScalarValue::Null(DataType::Int64),
            ScalarValue::Int64(3),
        ],
    )
    .unwrap();
    let mask = SelectivityVector::from_bitmap(Bitmap::from_bools(&[true, true, false]));
    let flat_json = reg
        .eval_scalar(
            ScalarFunc::ToJson,
            &[&flat_ints],
            Some(&mask),
            &DataType::Utf8,
            3,
        )
        .unwrap();
    assert_eq!(flat_json.get_scalar(0), ScalarValue::Utf8("1".into()));
    assert!(flat_json.is_null(1) && flat_json.is_null(2));

    // 2. VARIANT_TYPEOF, ARRAY_LENGTH, OBJECT_KEYS, IS_NULL_VALUE across every JSON kind
    let docs = [
        ScalarValue::Variant(parse_json("null").unwrap()),
        ScalarValue::Variant(parse_json("true").unwrap()),
        ScalarValue::Variant(parse_json("42").unwrap()),
        ScalarValue::Variant(parse_json("3.5").unwrap()),
        ScalarValue::Variant(parse_json(r#""hello""#).unwrap()),
        ScalarValue::Variant(parse_json("[10, 20, 30]").unwrap()),
        ScalarValue::Variant(parse_json(r#"{"b":2,"a":1}"#).unwrap()),
        ScalarValue::Null(DataType::Variant),
    ];
    let doc_vec = Vector::from_scalars(&DataType::Variant, &docs).unwrap();
    let n_docs = docs.len();
    let typeof_out = reg
        .eval_scalar(
            ScalarFunc::VariantTypeof,
            &[&doc_vec],
            None,
            &DataType::Utf8,
            n_docs,
        )
        .unwrap();
    let len_out = reg
        .eval_scalar(
            ScalarFunc::ArrayLength,
            &[&doc_vec],
            None,
            &DataType::Int64,
            n_docs,
        )
        .unwrap();
    let keys_out = reg
        .eval_scalar(
            ScalarFunc::ObjectKeys,
            &[&doc_vec],
            None,
            &DataType::Variant,
            n_docs,
        )
        .unwrap();
    let is_null_out = reg
        .eval_scalar(
            ScalarFunc::IsNullValue,
            &[&doc_vec],
            None,
            &DataType::Boolean,
            n_docs,
        )
        .unwrap();
    for i in 0..docs.len() {
        report.push_str(&format!(
            "doc[{i}]: typeof={:?} array_len={:?} keys={:?} is_null_val={:?}\n",
            typeof_out.get_scalar(i),
            len_out.get_scalar(i),
            keys_out.get_scalar(i),
            is_null_out.get_scalar(i),
        ));
    }

    // 3. eval_variant_get, eval_variant_field_path, eval_json_extract_scalar (constant & dynamic
    //    paths/keys)
    let nested = Vector::from_scalars(
        &DataType::Variant,
        &[
            ScalarValue::Variant(parse_json(r#"{"a":{"b":[10,"雪",null]}}"#).unwrap()),
            ScalarValue::Variant(parse_json(r#"[100,200,300]"#).unwrap()),
            ScalarValue::Null(DataType::Variant),
        ],
    )
    .unwrap();
    let key_a = Vector::new_constant(ScalarValue::Utf8("a".into()), 3);
    let key_idx = Vector::new_constant(ScalarValue::Int64(1), 3);
    let dyn_keys = Vector::from_scalars(
        &DataType::Utf8,
        &[
            ScalarValue::Utf8("a".into()),
            ScalarValue::Utf8("missing".into()),
            ScalarValue::Utf8("a".into()),
        ],
    )
    .unwrap();
    let vg_const_str = reg
        .eval_scalar(
            ScalarFunc::VariantGet,
            &[&nested, &key_a],
            None,
            &DataType::Variant,
            3,
        )
        .unwrap();
    let vg_const_idx = reg
        .eval_scalar(
            ScalarFunc::VariantGetStr,
            &[&nested, &key_idx],
            None,
            &DataType::Utf8,
            3,
        )
        .unwrap();
    let vg_dyn = reg
        .eval_scalar(
            ScalarFunc::VariantGetFieldStr,
            &[&nested, &dyn_keys],
            None,
            &DataType::Utf8,
            3,
        )
        .unwrap();
    let vfp =
        eval_variant_field_path(&nested, &["a".to_owned(), "b".to_owned()], true, None).unwrap();
    let path_vec = Vector::new_constant(ScalarValue::Utf8("$.a.b[1]".into()), 3);
    let jes = reg
        .eval_scalar(
            ScalarFunc::JsonExtractScalar,
            &[&nested, &path_vec],
            None,
            &DataType::Utf8,
            3,
        )
        .unwrap();
    for i in 0..3 {
        report.push_str(&format!(
            "extract[{i}]: get_a={:?} get_1_str={:?} dyn={:?} field_path={:?} scalar={:?}\n",
            vg_const_str.get_scalar(i),
            vg_const_idx.get_scalar(i),
            vg_dyn.get_scalar(i),
            vfp.get_scalar(i),
            jes.get_scalar(i),
        ));
    }

    // 4. MAKE_ARRAY, MAP, STRING_SPLIT, ARRAY_ELEMENT, ARRAY_SLICE, SUBSCRIPT
    let a1 = Vector::from_scalars(
        &DataType::Int64,
        &[ScalarValue::Int64(1), ScalarValue::Null(DataType::Int64)],
    )
    .unwrap();
    let a2 = Vector::from_scalars(
        &DataType::Utf8,
        &[ScalarValue::Utf8("x".into()), ScalarValue::Utf8("y".into())],
    )
    .unwrap();
    let a3 = Vector::from_scalars(
        &DataType::Binary,
        &[
            ScalarValue::Binary(vec![1, 2]),
            ScalarValue::Binary(vec![3]),
        ],
    )
    .unwrap();
    let arr = reg
        .eval_scalar(
            ScalarFunc::MakeArray,
            &[&a1, &a2, &a3],
            None,
            &DataType::Variant,
            2,
        )
        .unwrap();
    report.push_str(&format!(
        "MAKE_ARRAY => [{}, {}]\n",
        arr.get_scalar(0),
        arr.get_scalar(1)
    ));

    // MAP valid + error cases (non-array, mismatched length, duplicate key, null key)
    let map_eval = |k: &str, v: &str| {
        reg.eval_scalar_func(
            ScalarFunc::MakeMap,
            &[
                ScalarValue::Variant(parse_json(k).unwrap()),
                ScalarValue::Variant(parse_json(v).unwrap()),
            ],
            &DataType::Variant,
        )
    };
    for (label, k, v) in [
        ("ok", r#"["a","b"]"#, r#"[1,"two"]"#),
        ("int_keys", r#"[1,2]"#, r#"[true,null]"#),
        ("non_array_err", r#"{"a":1}"#, r#"[1]"#),
        ("len_mismatch_err", r#"["a"]"#, r#"[1,2]"#),
        ("dup_key_err", r#"["a","a"]"#, r#"[1,2]"#),
        ("null_key_err", r#"[null]"#, r#"[1]"#),
        ("nested_key_err", r#"[[1]]"#, r#"[1]"#),
    ] {
        let out = match map_eval(k, v) {
            Ok(val) => format!("Ok({val})"),
            Err(e) => format!("Err({:?})", e.code),
        };
        report.push_str(&format!("MAP({label}) => {out}\n"));
    }

    // STRING_SPLIT normal, empty delimiter (splits into unicode chars), null
    for (label, text, delim) in [
        ("csv", "a,b,,c", ","),
        ("empty_delim", "a雪🦀", ""),
        ("empty_text", "", ","),
    ] {
        let out = reg
            .eval_scalar_func(
                ScalarFunc::StringSplit,
                &[
                    ScalarValue::Utf8(text.into()),
                    ScalarValue::Utf8(delim.into()),
                ],
                &DataType::Variant,
            )
            .unwrap();
        report.push_str(&format!("STRING_SPLIT({label}) => {out}\n"));
    }

    // ARRAY_ELEMENT & ARRAY_SLICE & SUBSCRIPT
    let list_doc = ScalarValue::Variant(parse_json(r#"[10, 20, 30, 40]"#).unwrap());
    let obj_doc = ScalarValue::Variant(parse_json(r#"{"k": "val"}"#).unwrap());
    for idx in [1_i64, -1, 0, 5, -5] {
        let el = reg
            .eval_scalar_func(
                ScalarFunc::ArrayElement,
                &[list_doc.clone(), ScalarValue::Int64(idx)],
                &DataType::Variant,
            )
            .unwrap();
        report.push_str(&format!("ARRAY_ELEMENT([10..40], {idx}) => {el}\n"));
    }
    for (start, stop) in [(1_i64, 3_i64), (-2, -1), (2, 10), (3, 1)] {
        let sl = reg
            .eval_scalar_func(
                ScalarFunc::ArraySlice,
                &[
                    list_doc.clone(),
                    ScalarValue::Int64(start),
                    ScalarValue::Int64(stop),
                ],
                &DataType::Variant,
            )
            .unwrap();
        report.push_str(&format!("ARRAY_SLICE([10..40], {start}, {stop}) => {sl}\n"));
    }
    let sub_arr = reg
        .eval_scalar_func(
            ScalarFunc::ArrayElement,
            &[list_doc, ScalarValue::Int64(2)],
            &DataType::Variant,
        )
        .unwrap();
    let sub_obj = reg
        .eval_scalar_func(
            ScalarFunc::ArrayElement,
            &[obj_doc, ScalarValue::Utf8("k".into())],
            &DataType::Variant,
        )
        .unwrap();
    report.push_str(&format!("SUBSCRIPT arr[2]={sub_arr} obj['k']={sub_obj}\n"));

    insta::assert_snapshot!("variant_json_array_map_matrix", report);
}

#[test]
fn variant_kernels_cover_constant_dictionary_null_and_utf8_inputs() {
    use std::sync::Arc;

    use goose_vector::AlignedBuffer;
    use goose_vector::DictionaryVector;

    let reg = FuncRegistry::get();
    let eval_variant_typeof = |v: &Vector, m: Option<&SelectivityVector>| {
        reg.eval_scalar(ScalarFunc::VariantTypeof, &[v], m, &DataType::Utf8, v.len())
    };
    let eval_array_length = |v: &Vector, m: Option<&SelectivityVector>| {
        reg.eval_scalar(ScalarFunc::ArrayLength, &[v], m, &DataType::Int64, v.len())
    };
    let eval_object_keys = |v: &Vector, m: Option<&SelectivityVector>| {
        reg.eval_scalar(ScalarFunc::ObjectKeys, &[v], m, &DataType::Variant, v.len())
    };
    let eval_is_null_value = |v: &Vector, m: Option<&SelectivityVector>| {
        reg.eval_scalar(
            ScalarFunc::IsNullValue,
            &[v],
            m,
            &DataType::Boolean,
            v.len(),
        )
    };
    let eval_parse_json = |v: &Vector, m: Option<&SelectivityVector>, strict: bool| {
        let f = if strict {
            ScalarFunc::ParseJson
        } else {
            ScalarFunc::TryParseJson
        };
        reg.eval_scalar(f, &[v], m, &DataType::Variant, v.len())
    };
    let eval_to_json = |v: &Vector, m: Option<&SelectivityVector>| {
        reg.eval_scalar(ScalarFunc::ToJson, &[v], m, &DataType::Utf8, v.len())
    };
    let eval_variant_get = |args: &[&Vector],
                            m: Option<&SelectivityVector>,
                            as_text: bool,
                            field_only: bool,
                            len: usize| {
        let (f, dt) = match (as_text, field_only) {
            (false, false) => (ScalarFunc::VariantGet, DataType::Variant),
            (true, false) => (ScalarFunc::VariantGetStr, DataType::Utf8),
            (false, true) => (ScalarFunc::VariantGetField, DataType::Variant),
            (true, true) => (ScalarFunc::VariantGetFieldStr, DataType::Utf8),
        };
        reg.eval_scalar(f, args, m, &dt, len)
    };

    let doc = parse_json(r#"{"a":{"b":1},"c":[10,20]}"#).unwrap();
    let const_var = Vector::new_constant(ScalarValue::Variant(doc.clone()), 3);
    let const_null = Vector::new_null(DataType::Variant, 3);
    let empty_var = Vector::from_scalars(&DataType::Variant, &[]).unwrap();
    let mask = SelectivityVector::from_bitmap(Bitmap::from_bools(&[true, false, true]));
    let empty_mask = SelectivityVector::empty(3);

    let vals = Vector::from_scalars(
        &DataType::Variant,
        &[
            ScalarValue::Variant(doc),
            ScalarValue::Variant(parse_json("[1,2,3]").unwrap()),
            ScalarValue::Variant(parse_json("null").unwrap()),
        ],
    )
    .unwrap();
    let dict_var = Vector::Dictionary(DictionaryVector {
        values: Arc::new(vals.to_flat()),
        indices: AlignedBuffer::from_slice(&[0, 1, 2, 0]),
        nulls: Some(Bitmap::from_bools(&[true, true, true, false])),
    });
    let dict_mask = SelectivityVector::from_bitmap(Bitmap::from_bools(&[true, true, false, true]));

    // Constant, Dictionary, Null, and empty paths for unary variant kernels
    assert_eq!(
        eval_variant_typeof(&const_var, Some(&mask))
            .unwrap()
            .get_scalar(0),
        ScalarValue::Utf8("object".into())
    );
    assert!(eval_variant_typeof(&const_null, None).unwrap().is_null(0));
    assert_eq!(eval_variant_typeof(&empty_var, None).unwrap().len(), 0);
    let dict_ty = eval_variant_typeof(&dict_var, Some(&dict_mask)).unwrap();
    assert_eq!(dict_ty.get_scalar(0), ScalarValue::Utf8("object".into()));
    assert_eq!(dict_ty.get_scalar(1), ScalarValue::Utf8("array".into()));
    assert!(dict_ty.is_null(2) && dict_ty.is_null(3));

    assert!(
        eval_array_length(&const_var, Some(&mask))
            .unwrap()
            .is_null(0)
    );
    assert!(eval_array_length(&const_null, None).unwrap().is_null(0));
    let dict_len = eval_array_length(&dict_var, Some(&dict_mask)).unwrap();
    assert!(dict_len.is_null(0));
    assert_eq!(dict_len.get_scalar(1), ScalarValue::Int64(3));
    assert!(dict_len.is_null(2) && dict_len.is_null(3));

    let const_keys = eval_object_keys(&const_var, Some(&mask)).unwrap();
    assert!(const_keys.variant_at(0).is_some());
    assert!(const_keys.variant_at(2).is_some());
    assert!(eval_object_keys(&const_null, None).unwrap().is_null(0));
    let dict_keys = eval_object_keys(&dict_var, Some(&dict_mask)).unwrap();
    assert!(dict_keys.variant_at(0).is_some());
    assert!(dict_keys.is_null(1) && dict_keys.is_null(2) && dict_keys.is_null(3));

    let const_is_null = eval_is_null_value(&const_var, Some(&mask)).unwrap();
    assert_eq!(const_is_null.get_scalar(0), ScalarValue::Boolean(false));
    assert_eq!(const_is_null.get_scalar(2), ScalarValue::Boolean(false));
    assert!(eval_is_null_value(&const_null, None).unwrap().is_null(0));
    let dict_is_null = eval_is_null_value(&dict_var, None).unwrap();
    assert_eq!(dict_is_null.get_scalar(2), ScalarValue::Boolean(true));
    assert!(dict_is_null.is_null(3));

    // eval_parse_json on Constant (valid, invalid strict/try, null) & Dictionary
    let const_json = Vector::new_constant(ScalarValue::Utf8(r#"{"k":1}"#.into()), 3);
    let parsed_c = eval_parse_json(&const_json, Some(&mask), true).unwrap();
    assert!(parsed_c.variant_at(0).is_some());
    assert!(parsed_c.variant_at(2).is_some());
    let const_bad = Vector::new_constant(ScalarValue::Utf8("{bad".into()), 3);
    assert!(eval_parse_json(&const_bad, Some(&mask), true).is_err());
    assert!(
        eval_parse_json(&const_bad, Some(&mask), false)
            .unwrap()
            .is_null(0)
    );
    assert!(
        eval_parse_json(&const_bad, Some(&empty_mask), true)
            .unwrap()
            .is_null(0)
    );
    let json_vals = Vector::from_scalars(
        &DataType::Utf8,
        &[
            ScalarValue::Utf8(r#"{"k":7}"#.into()),
            ScalarValue::Utf8("bad".into()),
        ],
    )
    .unwrap();
    let dict_json = Vector::Dictionary(DictionaryVector {
        values: Arc::new(json_vals.to_flat()),
        indices: AlignedBuffer::from_slice(&[0, 1, 0]),
        nulls: Some(Bitmap::from_bools(&[true, false, true])),
    });
    let parsed_d = eval_parse_json(&dict_json, None, true).unwrap();
    assert!(parsed_d.variant_at(0).is_some());
    assert!(parsed_d.is_null(1));

    // eval_to_json on Dictionary, Null, and empty selection
    let dict_to_json = eval_to_json(&dict_var, Some(&dict_mask)).unwrap();
    assert_eq!(
        dict_to_json.get_scalar(1),
        ScalarValue::Utf8("[1,2,3]".into())
    );
    assert!(dict_to_json.is_null(2) && dict_to_json.is_null(3));
    assert!(
        eval_to_json(&Vector::new_null(DataType::Null, 2), None)
            .unwrap()
            .is_null(0)
    );
    assert!(
        eval_to_json(&const_var, Some(&empty_mask))
            .unwrap()
            .is_null(0)
    );

    // eval_variant_get & eval_variant_field_path on Utf8 JSON text, Constant, and Dictionary
    let key_a = Vector::new_constant(ScalarValue::Utf8("a".into()), 3);
    let key_c = Vector::new_constant(ScalarValue::Utf8("c".into()), 4);
    let got_c = eval_variant_get(&[&const_var, &key_a], Some(&mask), true, false, 3).unwrap();
    assert_eq!(got_c.get_scalar(0), ScalarValue::Utf8(r#"{"b":1}"#.into()));
    assert_eq!(got_c.get_scalar(2), ScalarValue::Utf8(r#"{"b":1}"#.into()));
    let got_d = eval_variant_get(&[&dict_var, &key_c], Some(&dict_mask), false, true, 4).unwrap();
    assert!(got_d.variant_at(0).is_some());
    assert!(got_d.is_null(1) && got_d.is_null(2) && got_d.is_null(3));
    let got_utf8 = eval_variant_get(
        &[
            &const_json,
            &Vector::new_constant(ScalarValue::Utf8("k".into()), 3),
        ],
        Some(&mask),
        true,
        false,
        3,
    )
    .unwrap();
    assert_eq!(got_utf8.get_scalar(0), ScalarValue::Utf8("1".into()));
    let fp_c = eval_variant_field_path(&const_var, &["a", "b"], false, Some(&mask)).unwrap();
    assert!(fp_c.variant_at(0).is_some());
    assert!(fp_c.is_null(1), "inactive row must be masked to NULL");
    assert!(fp_c.variant_at(2).is_some());
    let fp_c_text = eval_variant_field_path(&const_var, &["a"], true, Some(&mask)).unwrap();
    assert_eq!(
        fp_c_text.get_scalar(0),
        ScalarValue::Utf8(r#"{"b":1}"#.into())
    );
    assert!(
        fp_c_text.is_null(1),
        "inactive row on Constant Variant text extraction must be NULL"
    );
    assert_eq!(
        fp_c_text.get_scalar(2),
        ScalarValue::Utf8(r#"{"b":1}"#.into())
    );
    let fp_d = eval_variant_field_path(&dict_var, &["a", "b"], true, Some(&dict_mask)).unwrap();
    assert_eq!(fp_d.get_scalar(0), ScalarValue::Utf8("1".into()));
    assert!(fp_d.is_null(1) && fp_d.is_null(2) && fp_d.is_null(3));
    assert!(
        eval_variant_field_path(&const_var, &["a"], true, Some(&empty_mask))
            .unwrap()
            .is_null(0)
    );
}
