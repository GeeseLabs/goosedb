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
use goose_ir::DataType;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::variant::parse_json;
use goose_vector::AlignedBuffer;
use goose_vector::Bitmap;
use goose_vector::DictionaryVector;
use goose_vector::SelectivityVector;
use goose_vector::StringViewBuilder;
use goose_vector::VariantVectorBuilder;
use goose_vector::Vector;

fn reg() -> &'static FuncRegistry {
    FuncRegistry::get()
}

fn sv_var(json: &str) -> ScalarValue {
    ScalarValue::Variant(parse_json(json).unwrap())
}

fn const_var(json: &str, len: usize) -> Vector {
    Vector::new_constant(sv_var(json), len)
}

fn const_str(s: &str, len: usize) -> Vector {
    Vector::new_constant(ScalarValue::Utf8(s.to_owned()), len)
}

fn const_i64(v: i64, len: usize) -> Vector {
    Vector::new_constant(ScalarValue::Int64(v), len)
}

fn flat_var(items: &[Option<&str>]) -> Vector {
    let mut b = VariantVectorBuilder::with_capacity(items.len());
    for item in items {
        match item {
            Some(json) => {
                let v = parse_json(json).unwrap();
                b.try_append_variant_bytes(v.as_bytes()).unwrap();
            }
            None => b.append_null(),
        }
    }
    Vector::Flat(b.finish())
}

fn flat_str(items: &[Option<&str>]) -> Vector {
    let mut b = StringViewBuilder::with_capacity(items.len());
    for item in items {
        match item {
            Some(s) => b.append_str(s),
            None => b.append_null(),
        }
    }
    Vector::Flat(b.finish())
}

fn mask(bits: &[bool]) -> SelectivityVector {
    SelectivityVector::from_bitmap(Bitmap::from_bools(bits))
}

#[test]
fn constant_active_mask_applies_to_all_batch3_functions() {
    let len = 4;
    let partial = mask(&[false, true, false, true]);
    let empty = mask(&[false, false, false, false]);

    let obj = const_var(r#"{"a":1,"b":null}"#, len);
    let arr = const_var(r#"[3,1,null,2,1]"#, len);
    let arr2 = const_var(r#"[2,4]"#, len);
    let k = const_str("x", len);
    let v = const_i64(42, len);
    let two = const_i64(2, len);
    let path_a = const_str("$.a", len);
    let path_c = const_str("$.c", len);
    let sep = const_str("-", len);
    let desc = const_str("DESC", len);
    let raw_json = const_str(r#"{"ok":true}"#, len);

    let cases: Vec<(ScalarFunc, DataType, Vec<&Vector>, ScalarValue)> = vec![
        (
            ScalarFunc::JsonObject,
            DataType::Variant,
            vec![],
            sv_var("{}"),
        ),
        (
            ScalarFunc::JsonObject,
            DataType::Variant,
            vec![&k, &v],
            sv_var(r#"{"x":42}"#),
        ),
        (
            ScalarFunc::JsonSet,
            DataType::Variant,
            vec![&obj, &path_c, &v],
            sv_var(r#"{"a":1,"b":null,"c":42}"#),
        ),
        (
            ScalarFunc::JsonRemove,
            DataType::Variant,
            vec![&obj, &path_a],
            sv_var(r#"{"b":null}"#),
        ),
        (
            ScalarFunc::StripNullValues,
            DataType::Variant,
            vec![&obj],
            sv_var(r#"{"a":1}"#),
        ),
        (
            ScalarFunc::JsonValid,
            DataType::Boolean,
            vec![&raw_json],
            ScalarValue::Boolean(true),
        ),
        (
            ScalarFunc::JsonValid,
            DataType::Boolean,
            vec![&obj],
            ScalarValue::Boolean(true),
        ),
        (
            ScalarFunc::ArrayContains,
            DataType::Boolean,
            vec![&arr, &two],
            ScalarValue::Boolean(true),
        ),
        (
            ScalarFunc::ArrayPosition,
            DataType::Int64,
            vec![&arr, &two],
            ScalarValue::Int64(4),
        ),
        (
            ScalarFunc::ArrayConcat,
            DataType::Variant,
            vec![&arr, &arr2],
            sv_var(r#"[3,1,null,2,1,2,4]"#),
        ),
        (
            ScalarFunc::ArrayCompact,
            DataType::Variant,
            vec![&arr],
            sv_var(r#"[3,1,2,1]"#),
        ),
        (
            ScalarFunc::ArrayDistinct,
            DataType::Variant,
            vec![&arr],
            sv_var(r#"[3,1,null,2]"#),
        ),
        (
            ScalarFunc::ArraySort,
            DataType::Variant,
            vec![&arr, &desc],
            sv_var(r#"[3,2,1,1,null]"#),
        ),
        (
            ScalarFunc::ArrayToString,
            DataType::Utf8,
            vec![&arr, &sep],
            ScalarValue::Utf8("3-1-2-1".into()),
        ),
        (
            ScalarFunc::ArraysOverlap,
            DataType::Boolean,
            vec![&arr, &arr2],
            ScalarValue::Boolean(true),
        ),
    ];

    for (func, out_dt, args, expected) in cases {
        let partial_out = reg()
            .eval_scalar(func, &args, Some(&partial), &out_dt, len)
            .unwrap();
        assert!(partial_out.is_null(0), "{func} row 0 should be NULL");
        assert_eq!(partial_out.get_scalar(1), expected, "{func} row 1");
        assert!(partial_out.is_null(2), "{func} row 2 should be NULL");
        assert_eq!(partial_out.get_scalar(3), expected, "{func} row 3");

        let empty_out = reg()
            .eval_scalar(func, &args, Some(&empty), &out_dt, len)
            .unwrap();
        for row in 0..len {
            assert!(empty_out.is_null(row), "{func} empty-mask row {row}");
        }
    }
}

#[test]
fn empty_and_partial_active_masks_suppress_errors_on_inactive_rows() {
    let len = 3;
    let empty = mask(&[false, false, false]);
    let only_mid = mask(&[false, true, false]);

    // Constant invalid inputs must NOT error when active mask is empty.
    let bad_obj = const_var(r#"{"not":"array"}"#, len);
    let good_arr = const_var("[1,2]", len);
    let bad_path = const_str("not_a_path", len);
    let root_path = const_str("$", len);
    let null_str = Vector::new_null(DataType::Utf8, len);
    let bad_dir = const_str("SIDEWAYS", len);
    let one = const_i64(1, len);
    let sep = const_str(",", len);

    let empty_error_cases: Vec<(ScalarFunc, DataType, Vec<&Vector>)> = vec![
        (
            ScalarFunc::JsonObject,
            DataType::Variant,
            vec![&null_str, &one],
        ),
        (
            ScalarFunc::JsonSet,
            DataType::Variant,
            vec![&bad_obj, &bad_path, &one],
        ),
        (
            ScalarFunc::JsonRemove,
            DataType::Variant,
            vec![&bad_obj, &root_path],
        ),
        (
            ScalarFunc::ArrayContains,
            DataType::Boolean,
            vec![&bad_obj, &one],
        ),
        (
            ScalarFunc::ArrayPosition,
            DataType::Int64,
            vec![&bad_obj, &one],
        ),
        (
            ScalarFunc::ArrayConcat,
            DataType::Variant,
            vec![&bad_obj, &good_arr],
        ),
        (ScalarFunc::ArrayCompact, DataType::Variant, vec![&bad_obj]),
        (ScalarFunc::ArrayDistinct, DataType::Variant, vec![&bad_obj]),
        (ScalarFunc::ArraySort, DataType::Variant, vec![&bad_obj]),
        (
            ScalarFunc::ArraySort,
            DataType::Variant,
            vec![&good_arr, &bad_dir],
        ),
        (
            ScalarFunc::ArrayToString,
            DataType::Utf8,
            vec![&bad_obj, &sep],
        ),
        (
            ScalarFunc::ArraysOverlap,
            DataType::Boolean,
            vec![&bad_obj, &good_arr],
        ),
    ];
    for (func, out_dt, args) in empty_error_cases {
        let out = reg()
            .eval_scalar(func, &args, Some(&empty), &out_dt, len)
            .unwrap();
        for row in 0..len {
            assert!(out.is_null(row), "{func} empty mask row {row}");
        }
    }

    // Flat inputs with invalid values only on inactive rows 0 and 2 must succeed on active row 1.
    let mixed_arr = flat_var(&[Some(r#"{"bad":1}"#), Some("[1,null,2]"), Some("123")]);
    let compact = reg()
        .eval_scalar(
            ScalarFunc::ArrayCompact,
            &[&mixed_arr],
            Some(&only_mid),
            &DataType::Variant,
            len,
        )
        .unwrap();
    assert!(compact.is_null(0));
    assert_eq!(compact.get_scalar(1), sv_var("[1,2]"));
    assert!(compact.is_null(2));

    let mixed_keys = flat_str(&[None, Some("ok"), None]);
    let objs = reg()
        .eval_scalar(
            ScalarFunc::JsonObject,
            &[&mixed_keys, &one],
            Some(&only_mid),
            &DataType::Variant,
            len,
        )
        .unwrap();
    assert!(objs.is_null(0));
    assert_eq!(objs.get_scalar(1), sv_var(r#"{"ok":1}"#));
    assert!(objs.is_null(2));

    let mixed_paths = flat_str(&[Some("bad"), Some("$.a"), Some("$[")]);
    let docs = flat_var(&[Some("{}"), Some(r#"{"a":1}"#), Some("{}")]);
    let set_out = reg()
        .eval_scalar(
            ScalarFunc::JsonSet,
            &[&docs, &mixed_paths, &one],
            Some(&only_mid),
            &DataType::Variant,
            len,
        )
        .unwrap();
    assert!(set_out.is_null(0));
    assert_eq!(set_out.get_scalar(1), sv_var(r#"{"a":1}"#));
    assert!(set_out.is_null(2));
}

#[test]
fn deep_path_out_of_bounds_and_invalid_paths_behave_safely() {
    let deep = const_var(r#"{"a":{"b":[{"c":1},{"c":2}]}}"#, 1);
    let val = const_i64(99, 1);

    // Deep out-of-bounds array index and missing intermediate paths leave the document unchanged.
    for path in [
        "$.a.b[99]",
        "$.a.b[99].c",
        "$.a.b[999999999].c.d.e",
        "$.a.missing.c",
        "$.a.b[0].c.nested",
        "$[0]",
    ] {
        let p = const_str(path, 1);
        let set_res = reg()
            .eval_scalar(
                ScalarFunc::JsonSet,
                &[&deep, &p, &val],
                None,
                &DataType::Variant,
                1,
            )
            .unwrap();
        assert_eq!(set_res.get_scalar(0), deep.get_scalar(0), "JSON_SET {path}");

        let rm_res = reg()
            .eval_scalar(
                ScalarFunc::JsonRemove,
                &[&deep, &p],
                None,
                &DataType::Variant,
                1,
            )
            .unwrap();
        assert_eq!(
            rm_res.get_scalar(0),
            deep.get_scalar(0),
            "JSON_REMOVE {path}"
        );
    }

    // Valid deep update & remove.
    let p_hit = const_str("$.a.b[1].c", 1);
    let updated = reg()
        .eval_scalar(
            ScalarFunc::JsonSet,
            &[&deep, &p_hit, &val],
            None,
            &DataType::Variant,
            1,
        )
        .unwrap();
    assert_eq!(
        updated.get_scalar(0),
        sv_var(r#"{"a":{"b":[{"c":1},{"c":99}]}}"#)
    );

    let removed = reg()
        .eval_scalar(
            ScalarFunc::JsonRemove,
            &[&deep, &p_hit],
            None,
            &DataType::Variant,
            1,
        )
        .unwrap();
    assert_eq!(removed.get_scalar(0), sv_var(r#"{"a":{"b":[{"c":1},{}]}}"#));

    // Invalid paths must error explicitly.
    for bad in [
        "", "a.b", "$.", "$.a.", "$.a[", "$.a[-1]", "$.a[abc]", "$[*]",
    ] {
        let p = const_str(bad, 1);
        assert!(
            reg()
                .eval_scalar(
                    ScalarFunc::JsonSet,
                    &[&deep, &p, &val],
                    None,
                    &DataType::Variant,
                    1
                )
                .is_err(),
            "JSON_SET should reject '{bad}'"
        );
        assert!(
            reg()
                .eval_scalar(
                    ScalarFunc::JsonRemove,
                    &[&deep, &p],
                    None,
                    &DataType::Variant,
                    1
                )
                .is_err(),
            "JSON_REMOVE should reject '{bad}'"
        );
    }

    // Root '$' replaces entire document in JSON_SET, but errors in JSON_REMOVE.
    let root = const_str("$", 1);
    let replaced = reg()
        .eval_scalar(
            ScalarFunc::JsonSet,
            &[&deep, &root, &val],
            None,
            &DataType::Variant,
            1,
        )
        .unwrap();
    assert_eq!(replaced.get_scalar(0), sv_var("99"));
    assert!(
        reg()
            .eval_scalar(
                ScalarFunc::JsonRemove,
                &[&deep, &root],
                None,
                &DataType::Variant,
                1
            )
            .is_err()
    );
}

#[test]
fn dictionary_inputs_match_flat_for_batch3_kernels() {
    let entries = flat_var(&[Some(r#"{"a":1,"b":null}"#), None]);
    let obj_dict = Vector::Dictionary(DictionaryVector {
        indices: AlignedBuffer::from_slice(&[0, 0, 1, 0, 1, 0]),
        values: entries.to_flat().into(),
        nulls: Some(Bitmap::from_bools(&[true, false, true, true, true, true])),
    });
    let arr_entries = flat_var(&[Some("[3,1,null,1,2]"), None]);
    let arr_dict = Vector::Dictionary(DictionaryVector {
        indices: AlignedBuffer::from_slice(&[0, 0, 1, 0, 1, 0]),
        values: arr_entries.to_flat().into(),
        nulls: Some(Bitmap::from_bools(&[true, false, true, true, true, true])),
    });
    let str_entries = flat_str(&[Some(r#"{"ok":1}"#), None]);
    let str_dict = Vector::Dictionary(DictionaryVector {
        indices: AlignedBuffer::from_slice(&[0, 0, 1, 0, 1, 0]),
        values: str_entries.to_flat().into(),
        nulls: Some(Bitmap::from_bools(&[true, false, true, true, true, true])),
    });

    let check = |func: ScalarFunc, out_dt: DataType, first: &Vector, rest: &[Vector]| {
        let len = first.len();
        let flat_first = Vector::Flat(first.to_flat());
        let dict_args: Vec<&Vector> = std::iter::once(first).chain(rest.iter()).collect();
        let flat_args: Vec<&Vector> = std::iter::once(&flat_first).chain(rest.iter()).collect();
        let actual = reg()
            .eval_scalar(func, &dict_args, None, &out_dt, len)
            .unwrap();
        let expected = reg()
            .eval_scalar(func, &flat_args, None, &out_dt, len)
            .unwrap();
        assert!(matches!(actual, Vector::Dictionary(_)), "{func}");
        for row in 0..len {
            assert_eq!(
                actual.get_scalar(row),
                expected.get_scalar(row),
                "{func} row {row}"
            );
        }
    };

    let len = obj_dict.len();
    check(
        ScalarFunc::StripNullValues,
        DataType::Variant,
        &obj_dict,
        &[],
    );
    check(
        ScalarFunc::JsonRemove,
        DataType::Variant,
        &obj_dict,
        &[const_str("$.a", len)],
    );
    check(ScalarFunc::JsonValid, DataType::Boolean, &obj_dict, &[]);
    check(ScalarFunc::JsonValid, DataType::Boolean, &str_dict, &[]);
    check(ScalarFunc::ArrayCompact, DataType::Variant, &arr_dict, &[]);
    check(ScalarFunc::ArrayDistinct, DataType::Variant, &arr_dict, &[]);
    check(
        ScalarFunc::ArraySort,
        DataType::Variant,
        &arr_dict,
        &[const_str("DESC", len)],
    );
    check(
        ScalarFunc::ArrayContains,
        DataType::Boolean,
        &arr_dict,
        &[const_i64(2, len)],
    );
    check(
        ScalarFunc::ArrayPosition,
        DataType::Int64,
        &arr_dict,
        &[const_i64(2, len)],
    );
    check(
        ScalarFunc::ArrayToString,
        DataType::Utf8,
        &arr_dict,
        &[const_str("|", len)],
    );
    check(
        ScalarFunc::ArraysOverlap,
        DataType::Boolean,
        &arr_dict,
        &[const_var("[2,9]", len)],
    );
}

#[test]
fn large_arrays_overlap_and_distinct_use_hash_path_correctly() {
    let a = const_var("[1,2,3,4,5,6,7,8,9,10,null]", 1);
    let b_hit = const_var("[null,20,19,18,17,16,15,14,13,12,10.0]", 1);
    let b_miss = const_var("[null,20,19,18,17,16,15,14,13,12,11]", 1);
    let nulls_only = const_var("[null,null,null,null,null,null,null,null,null]", 1);

    let hit = reg()
        .eval_scalar(
            ScalarFunc::ArraysOverlap,
            &[&a, &b_hit],
            None,
            &DataType::Boolean,
            1,
        )
        .unwrap();
    assert_eq!(hit.get_scalar(0), ScalarValue::Boolean(true));

    let miss = reg()
        .eval_scalar(
            ScalarFunc::ArraysOverlap,
            &[&a, &b_miss],
            None,
            &DataType::Boolean,
            1,
        )
        .unwrap();
    assert_eq!(miss.get_scalar(0), ScalarValue::Boolean(false));

    let null_overlap = reg()
        .eval_scalar(
            ScalarFunc::ArraysOverlap,
            &[&nulls_only, &b_miss],
            None,
            &DataType::Boolean,
            1,
        )
        .unwrap();
    assert_eq!(null_overlap.get_scalar(0), ScalarValue::Boolean(false));

    let dup = const_var("[1,1.0,2,null,2.0,3,null,1,4,5,6,7,8,9,10]", 1);
    let dist = reg()
        .eval_scalar(
            ScalarFunc::ArrayDistinct,
            &[&dup],
            None,
            &DataType::Variant,
            1,
        )
        .unwrap();
    assert_eq!(dist.get_scalar(0), sv_var("[1,2,null,3,4,5,6,7,8,9,10]"));
}
