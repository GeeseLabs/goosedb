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

use std::cmp::Ordering;

use goose_common::ErrorCode;
use goose_variant::Entry;
use goose_variant::VariantBuilder;
use goose_variant::VariantRef;
use goose_variant::VariantValue;
use goose_variant::parse_json;
use goose_variant::test_utils::validate_with_budget;

use super::hash_of;

#[test]
fn validation_budget_counts_nodes_and_text_bytes() {
    let value = parse_json(r#"{"x":["text",null]}"#).unwrap();
    let value = value.as_ref();
    let mut exact_budget = 9;
    validate_with_budget(value, &mut exact_budget).unwrap();
    assert_eq!(exact_budget, 0);
    assert!(validate_with_budget(value, &mut 8).is_err());
    value.validate_deep().unwrap();
}

fn decimal_bytes(value: i128, scale: i8, nested: bool) -> Vec<u8> {
    let mut body = vec![scale as u8];
    body.extend_from_slice(&value.to_le_bytes());
    let decimal = Entry::decimal128(0);
    if !nested {
        return with_root(&body, decimal);
    }
    body.extend_from_slice(decimal.as_bytes());
    body.extend_from_slice(&1_u32.to_le_bytes());
    let total = body.len() + 4;
    body.extend_from_slice(&(total as u32).to_le_bytes());
    with_root(&body, Entry::array(body.len()))
}

#[test]
fn decimal_payloads_reject_invalid_scale_and_digits() {
    let max = 10i128.pow(38) - 1;
    for (value, scale) in [(0, 0), (-12_345, 2), (max, 38), (-max, 0)] {
        let decoded = VariantValue::from_bytes(&decimal_bytes(value, scale, false));
        assert_eq!(decoded.unwrap(), VariantValue::decimal128(value, scale));
        let nested = VariantValue::from_bytes(&decimal_bytes(value, scale, true));
        let nested = nested.unwrap();
        let VariantRef::Array(items) = nested.as_ref() else {
            panic!("expected an array");
        };
        assert!(matches!(
            items.iter().next(),
            Some(VariantRef::Decimal(v, s)) if v == value && s == scale
        ));
        let built = VariantValue::try_decimal128(value, scale).unwrap();
        assert!(matches!(
            built.as_ref(),
            VariantRef::Decimal(v, s) if v == value && s == scale
        ));
    }
    let invalid = [
        (1, -128),
        (1, -1),
        (1, 39),
        (1, 127),
        (max + 1, 0),
        (-(max + 1), 2),
        (i128::MIN, 0),
        (i128::MAX, 38),
    ];
    for (value, scale) in invalid {
        assert!(VariantValue::try_decimal128(value, scale).is_err());
        let root = decimal_bytes(value, scale, false);
        assert!(VariantRef::from_bytes(&root).is_err());
        assert!(VariantValue::from_bytes(&root).is_err());
        let nested = decimal_bytes(value, scale, true);
        let array = VariantRef::from_bytes(&nested).unwrap();
        assert!(array.validate_deep().is_err());
        assert!(VariantValue::from_bytes(&nested).is_err());
    }
}

fn with_root(body: &[u8], root: Entry) -> Vec<u8> {
    let mut bytes = body.to_vec();
    bytes.extend_from_slice(root.as_bytes());
    bytes
}

/// Hand-assembles an object whose pairs keep the given order, each value an `Int8`.
fn object_bytes(pairs: &[(&[u8], i8)]) -> Vec<u8> {
    let mut body = Vec::new();
    let mut entries = Vec::new();
    for (key, value) in pairs {
        entries.push(Entry::string(body.len()));
        body.extend_from_slice(&(key.len() as u32).to_le_bytes());
        body.extend_from_slice(key);
        entries.push(Entry::i8(body.len()));
        body.push(*value as u8);
    }
    for entry in &entries {
        body.extend_from_slice(entry.as_bytes());
    }
    body.extend_from_slice(&(pairs.len() as u32).to_le_bytes());
    let total = body.len() + 4;
    body.extend_from_slice(&(total as u32).to_le_bytes());
    let root = Entry::object(body.len());
    with_root(&body, root)
}

fn assert_rejected(bytes: &[u8]) {
    let err = VariantValue::from_bytes(bytes).expect_err("malformed Variant must be rejected");
    assert_eq!(err.code(), ErrorCode::InvalidSql, "{err}");
}

#[test]
fn scalar_round_trips_use_the_narrowest_encoding() {
    let signed: [(i64, usize); 13] = [
        (0, 1),
        (-128, 1),
        (127, 1),
        (-129, 2),
        (128, 2),
        (i16::MIN.into(), 2),
        (i16::MAX.into(), 2),
        (32_768, 4),
        (i32::MIN.into(), 4),
        (i32::MAX.into(), 4),
        (i64::from(i32::MAX) + 1, 8),
        (i64::MIN, 8),
        (i64::MAX, 8),
    ];
    for (v, width) in signed {
        let value = VariantValue::int(v);
        assert_eq!(value.as_bytes().len(), width + 8, "{v}");
        let decoded = VariantValue::from_bytes(value.as_bytes()).unwrap();
        assert!(
            matches!(decoded.as_ref(), VariantRef::Int(x) if x == v),
            "{v}"
        );
    }
    let unsigned: [(u64, usize); 8] = [
        (0, 1),
        (255, 1),
        (256, 2),
        (65_535, 2),
        (65_536, 4),
        (u32::MAX.into(), 4),
        (u64::from(u32::MAX) + 1, 8),
        (u64::MAX, 8),
    ];
    for (v, width) in unsigned {
        let value = VariantValue::uint(v);
        assert_eq!(value.as_bytes().len(), width + 8, "{v}");
        let decoded = VariantValue::from_bytes(value.as_bytes()).unwrap();
        assert!(
            matches!(decoded.as_ref(), VariantRef::UInt(x) if x == v),
            "{v}"
        );
    }
    // Floats narrow to four bytes only when the `f32` round trip is exact. Negative zero
    // is stored as positive zero and every NaN payload as the canonical NaN.
    let floats: [(f64, usize, u64); 8] = [
        (1.5, 4, 1.5f64.to_bits()),
        (-0.0, 4, 0),
        (f64::INFINITY, 4, f64::INFINITY.to_bits()),
        (f64::NEG_INFINITY, 4, f64::NEG_INFINITY.to_bits()),
        (0.1, 8, 0.1f64.to_bits()),
        (f64::MAX, 8, f64::MAX.to_bits()),
        (f64::MIN_POSITIVE, 8, f64::MIN_POSITIVE.to_bits()),
        (
            -f64::MIN_POSITIVE / 4.0,
            8,
            (-f64::MIN_POSITIVE / 4.0).to_bits(),
        ),
    ];
    for (v, width, bits) in floats {
        let value = VariantValue::float(v);
        assert_eq!(value.as_bytes().len(), width + 8, "{v}");
        let decoded = VariantValue::from_bytes(value.as_bytes()).unwrap();
        assert!(
            matches!(decoded.as_ref(), VariantRef::Float(x) if x.to_bits() == bits),
            "{v}"
        );
    }
    for nan in [f64::NAN, -f64::NAN, f64::from_bits(0x7ff0_0000_0000_0001)] {
        let value = VariantValue::float(nan);
        assert_eq!(value.as_bytes().len(), 4 + 8);
        assert_eq!(&value.as_bytes()[..4], &f32::NAN.to_bits().to_le_bytes());
    }
    for days in [i32::MIN, -719_163, 0, 2_932_896, i32::MAX] {
        let decoded = VariantValue::from_bytes(VariantValue::date32(days).as_bytes()).unwrap();
        assert!(matches!(decoded.as_ref(), VariantRef::Date32(d) if d == days));
    }
    for micros in [i64::MIN, -1, 0, i64::MAX] {
        let value = VariantValue::timestamp_micros(micros);
        let decoded = VariantValue::from_bytes(value.as_bytes()).unwrap();
        assert!(matches!(decoded.as_ref(), VariantRef::TimestampMicros(t) if t == micros));
    }
    for text in ["", "a", "\u{e9}\u{6c34}"] {
        let decoded =
            VariantValue::from_bytes(VariantValue::string(text).unwrap().as_bytes()).unwrap();
        assert_eq!(decoded.as_ref().as_str(), Some(text));
    }
    for bytes in [&[][..], &[0x00, 0xff][..]] {
        let decoded =
            VariantValue::from_bytes(VariantValue::binary(bytes).unwrap().as_bytes()).unwrap();
        assert!(matches!(decoded.as_ref(), VariantRef::Binary(b) if b == bytes));
    }
}

#[test]
fn numeric_kinds_compare_and_hash_by_exact_value() {
    let max = 10i128.pow(38) - 1;
    let equal_groups = [
        vec![
            VariantValue::int(0),
            VariantValue::uint(0),
            VariantValue::float(0.0),
            VariantValue::float(-0.0),
            VariantValue::decimal128(0, 0),
            VariantValue::decimal128(0, 38),
        ],
        vec![
            VariantValue::int(i64::MAX),
            VariantValue::uint(i64::MAX as u64),
            VariantValue::decimal128(i128::from(i64::MAX) * 10, 1),
        ],
        vec![
            VariantValue::uint(1 << 63),
            VariantValue::float(9_223_372_036_854_775_808.0),
            VariantValue::decimal128(1 << 63, 0),
        ],
        vec![
            VariantValue::float(-0.5),
            VariantValue::decimal128(-5, 1),
            VariantValue::decimal128(-50_000, 5),
        ],
        vec![
            VariantValue::float(f64::NAN),
            VariantValue::float(-f64::NAN),
            VariantValue::float(f64::from_bits(0x7ff0_0000_0000_0001)),
        ],
    ];
    for group in &equal_groups {
        for a in group {
            for b in group {
                assert_eq!(a, b);
                assert_eq!(a.cmp(b), Ordering::Equal);
                assert_eq!(hash_of(a), hash_of(b), "{a:?} and {b:?}");
            }
        }
    }
    // `i64::MAX` is not equal to `2^63` even though it rounds to that `f64`.
    assert_eq!(
        VariantValue::int(i64::MAX).cmp(&VariantValue::float(9_223_372_036_854_775_808.0)),
        Ordering::Less
    );
    let ascending = [
        VariantValue::float(f64::NEG_INFINITY),
        VariantValue::float(-f64::MAX),
        VariantValue::decimal128(-max, 0),
        VariantValue::int(i64::MIN),
        VariantValue::int(-1),
        VariantValue::float(-0.5),
        VariantValue::int(0),
        VariantValue::decimal128(1, 38),
        VariantValue::decimal128(1, 1),
        VariantValue::float(0.1),
        VariantValue::uint(1),
        VariantValue::int(i64::MAX),
        VariantValue::uint(1 << 63),
        VariantValue::uint(u64::MAX),
        VariantValue::float(18_446_744_073_709_551_616.0),
        VariantValue::decimal128(max, 0),
        VariantValue::float(f64::MAX),
        VariantValue::float(f64::INFINITY),
        VariantValue::float(f64::NAN),
    ];
    for pair in ascending.windows(2) {
        assert_eq!(pair[0].cmp(&pair[1]), Ordering::Less, "{pair:?}");
        assert_eq!(pair[1].cmp(&pair[0]), Ordering::Greater, "{pair:?}");
        assert_ne!(pair[0], pair[1]);
    }
}

#[test]
fn json_integers_outside_machine_width_round_trip_through_38_digits() {
    let limit = 10_i128.pow(38);
    for n in [
        i128::from(i64::MIN) - 1,
        i128::from(u64::MAX) + 1,
        i128::from(u64::MAX) + 2,
        limit - 1,
        1 - limit,
    ] {
        let text = n.to_string();
        let value = parse_json(&text).unwrap();
        assert!(matches!(value.as_ref(), VariantRef::Decimal(v, 0) if v == n));
        assert_eq!(value.to_json_string(), text);
    }
    for n in [limit, -limit, i128::MAX] {
        let value = parse_json(&n.to_string()).unwrap();
        assert!(matches!(value.as_ref(), VariantRef::Float(_)));
    }
}

#[test]
fn kinds_order_by_rank_and_containers_compare_lexicographically() {
    let json = |text: &str| parse_json(text).unwrap();
    let ascending = [
        VariantValue::json_null(),
        VariantValue::boolean(false),
        VariantValue::boolean(true),
        VariantValue::float(f64::NAN),
        VariantValue::date32(i32::MIN),
        VariantValue::date32(i32::MAX),
        VariantValue::timestamp_micros(i64::MIN),
        VariantValue::timestamp_micros(i64::MAX),
        VariantValue::string("").unwrap(),
        VariantValue::string("Z").unwrap(),
        VariantValue::string("a").unwrap(),
        VariantValue::string("\u{e9}").unwrap(),
        VariantValue::binary(&[]).unwrap(),
        VariantValue::binary(&[0x00]).unwrap(),
        VariantValue::binary(&[0xff]).unwrap(),
        json("[]"),
        json("[null]"),
        json("[1, 2]"),
        json("[1, 2, 3]"),
        json("[1, 3]"),
        json("{}"),
        json(r#"{"a": 1}"#),
        json(r#"{"a": 1, "b": 0}"#),
        json(r#"{"b": 0}"#),
    ];
    for pair in ascending.windows(2) {
        assert_eq!(pair[0].cmp(&pair[1]), Ordering::Less, "{pair:?}");
        assert_ne!(pair[0], pair[1]);
    }
    // Dates and timestamps never equal the integer with the same payload.
    assert_ne!(VariantValue::date32(0), VariantValue::int(0));
    assert_ne!(VariantValue::timestamp_micros(0), VariantValue::int(0));

    // Nested numbers compare by value regardless of their encoded widths.
    let parsed = json(r#"[1, {"k": [2.0, -0.0]}]"#);
    let mut builder = VariantBuilder::new();
    builder.begin_array();
    builder.add_u64(1);
    builder.begin_object();
    builder.add_string("k").unwrap();
    builder.begin_array();
    builder.add_decimal128(20, 1);
    builder.add_i64(0);
    builder.end_array().unwrap();
    builder.end_object().unwrap();
    builder.end_array().unwrap();
    let built = builder.finish().unwrap();
    assert_eq!(parsed, built);
    assert_eq!(hash_of(&parsed), hash_of(&built));
    let decoded = VariantValue::from_bytes(built.as_bytes()).unwrap();
    assert_eq!(decoded, parsed);
}

#[test]
fn object_equality_and_hash_ignore_key_order_and_numeric_width() {
    let a = parse_json(r#"{"b":1,"a":2}"#).unwrap();
    let b = parse_json(r#"{"a":2.0,"b":1.00}"#).unwrap();
    assert_eq!(a.to_json_string(), r#"{"a":2,"b":1}"#);
    assert_eq!(a, b);
    assert_eq!(a.cmp(&b), Ordering::Equal);
    assert_eq!(hash_of(&a), hash_of(&b));
}

#[test]
fn array_indices_count_from_either_end_and_reject_out_of_bounds() {
    let value = parse_json(r#"{"arr":[10,20,30]}"#).unwrap();
    let arr = value.as_ref().get_field("arr").unwrap();
    assert_eq!(arr.get_index(0), Some(VariantRef::Int(10)));
    assert_eq!(arr.get_index(-3), arr.get_index(0));
    assert_eq!(arr.get_index(-1), Some(VariantRef::Int(30)));
    assert_eq!(arr.get_index(3), None);
    assert_eq!(arr.get_index(-4), None);
}

#[test]
fn deep_json_round_trip_and_comparison_reach_the_leaf() {
    let nested = |leaf: &str| format!("{}{leaf}{}", "[".repeat(2000), "]".repeat(2000));
    let json = nested("7");
    let integer = parse_json(&json).unwrap();
    let float = parse_json(&nested("7.0")).unwrap();
    let larger = parse_json(&nested("8")).unwrap();
    assert_eq!(integer.to_json_string(), json);
    assert_eq!(integer, float);
    assert_eq!(hash_of(&integer), hash_of(&float));
    assert!(integer < larger);
}

#[test]
fn two_key_objects_sort_and_compact_nested_duplicates() {
    for input in [r#"{"a":1,"雪":2}"#, r#"{"雪":2,"a":1}"#] {
        let value = parse_json(input).unwrap();
        assert_eq!(value.to_json_string(), r#"{"a":1,"雪":2}"#);
        value.as_ref().validate_deep().unwrap();
    }
    let duplicate = parse_json(r#"{"k":[1,2],"k":{"x":true}}"#).unwrap();
    let canonical = parse_json(r#"{"k":{"x":true}}"#).unwrap();
    assert_eq!(duplicate.as_bytes(), canonical.as_bytes());
}

#[test]
fn object_lookup_rejects_invalid_utf8_keys() {
    let bytes = object_bytes(&[(b"\xff", 1)]);
    let object = VariantRef::from_bytes(&bytes).unwrap().as_object().unwrap();
    assert!(object.get_entry_checked(0).is_err());
    assert!(object.get("x").is_none());
}

#[test]
fn object_lookup_searches_wide_objects() {
    let value = parse_json(r#"{"a":0,"b":1,"c":2,"d":3,"e":4,"f":5,"g":6,"h":7,"雪":8}"#).unwrap();
    let object = value.as_ref().as_object().unwrap();
    for (i, key) in ["a", "b", "c", "d", "e", "f", "g", "h", "雪"]
        .iter()
        .enumerate()
    {
        assert_eq!(object.get(key), Some(VariantRef::Int(i as i64)));
    }
    assert!(object.get("x").is_none());
}

#[test]
fn duplicate_object_keys_keep_the_last_value_and_compact_the_payload() {
    let mut dup = VariantBuilder::new();
    dup.begin_object();
    dup.add_string("k").unwrap();
    dup.add_string("a long value that is discarded").unwrap();
    dup.add_string("a").unwrap();
    dup.begin_array();
    dup.add_i64(1);
    dup.end_array().unwrap();
    dup.add_string("k").unwrap();
    dup.add_string("new").unwrap();
    dup.end_object().unwrap();
    let dup = dup.finish().unwrap();

    let mut plain = VariantBuilder::new();
    plain.begin_object();
    plain.add_string("a").unwrap();
    plain.begin_array();
    plain.add_i64(1);
    plain.end_array().unwrap();
    plain.add_string("k").unwrap();
    plain.add_string("new").unwrap();
    plain.end_object().unwrap();
    let plain = plain.finish().unwrap();

    assert_eq!(dup.as_bytes(), plain.as_bytes());
    let decoded = VariantValue::from_bytes(dup.as_bytes()).unwrap();
    let object = decoded.as_ref().as_object().unwrap();
    assert_eq!(object.len(), 2);
    assert_eq!(object.get("k"), Some(VariantRef::String("new")));
    assert_eq!(decoded.to_json_string(), r#"{"a":[1],"k":"new"}"#);
}

#[test]
fn truncated_buffers_and_bad_scalar_entries_are_rejected() {
    for len in 0..8 {
        let bytes = vec![0u8; len];
        assert!(VariantRef::from_bytes(&bytes).is_err());
        assert_rejected(&bytes);
    }
    let malformed = [
        // Unknown tags.
        with_root(&[], Entry::new(0x12, 0)),
        with_root(&[], Entry::new(0x22, 0)),
        with_root(&[], Entry::new(0xff, 0)),
        // Fixed-width payloads past the end of the body.
        with_root(&[], Entry::i8(0)),
        with_root(&[1, 2, 3], Entry::i64(0)),
        with_root(&[1, 2, 3, 4], Entry::u32(1)),
        with_root(&[0; 4], Entry::i8(Entry::LEN_MASK as usize)),
        with_root(&[0; 16], Entry::decimal128(0)),
        with_root(&[0; 7], Entry::timestamp_micros(0)),
        // Strings and binaries with truncated headers or lengths past the end.
        with_root(&[1, 0], Entry::string(0)),
        with_root(&[5, 0, 0, 0, b'a'], Entry::string(0)),
        with_root(&[0xff, 0xff, 0xff, 0xff], Entry::string(0)),
        with_root(&[2, 0, 0, 0, 0], Entry::binary(0)),
        // Invalid UTF-8: a bad continuation, a lone continuation, and a surrogate.
        with_root(&[2, 0, 0, 0, 0xc3, 0x28], Entry::string(0)),
        with_root(&[1, 0, 0, 0, 0x80], Entry::string(0)),
        with_root(&[3, 0, 0, 0, 0xed, 0xa0, 0x80], Entry::string(0)),
    ];
    for bytes in &malformed {
        assert!(VariantRef::from_bytes(bytes).is_err(), "{bytes:?}");
        assert_rejected(bytes);
    }
    // A well-formed body with a valid entry still decodes.
    let valid = with_root(&[2, 0, 0, 0, b'o', b'k'], Entry::string(0));
    assert_eq!(
        VariantValue::from_bytes(&valid).unwrap().as_ref().as_str(),
        Some("ok")
    );
}

#[test]
fn malformed_containers_are_rejected_by_deep_validation() {
    let header = |len: u32, total: u32| {
        let mut body = len.to_le_bytes().to_vec();
        body.extend_from_slice(&total.to_le_bytes());
        body
    };
    // Container headers that fail the constant-time root checks.
    for bytes in [
        with_root(&header(0, 8), Entry::array(4)),
        with_root(&header(0, 8), Entry::array(100)),
        with_root(&header(1, 8), Entry::array(8)),
        with_root(&header(0, 9), Entry::array(8)),
        with_root(&header(u32::MAX, 8), Entry::array(8)),
        with_root(&header(1, 16), Entry::object(8)),
        with_root(&header(0, 9), Entry::object(8)),
    ] {
        assert!(VariantRef::from_bytes(&bytes).is_err(), "{bytes:?}");
        assert_rejected(&bytes);
    }
    let empty = VariantValue::from_bytes(&with_root(&header(0, 8), Entry::array(8))).unwrap();
    assert_eq!(empty, parse_json("[]").unwrap());

    // An element entry pointing past the payload passes the root check only.
    let mut body = Entry::i64(100).as_bytes().to_vec();
    body.extend_from_slice(&header(1, 16));
    let bytes = with_root(&body, Entry::array(16));
    let root = VariantRef::from_bytes(&bytes).unwrap();
    let VariantRef::Array(array) = root else {
        panic!("expected an array");
    };
    assert!(array.get(0).is_none());
    assert!(array.get_checked(0).is_err());
    assert!(root.validate_deep().is_err());
    assert_rejected(&bytes);

    // Invalid UTF-8 nested inside a container.
    let mut builder = VariantBuilder::new();
    builder.begin_array();
    builder.add_string("ok").unwrap();
    builder.end_array().unwrap();
    let mut bytes = builder.finish_into_vec().unwrap();
    let at = bytes.windows(2).position(|w| w == b"ok").unwrap();
    bytes[at..at + 2].copy_from_slice(&[0xff, 0xfe]);
    assert!(VariantRef::from_bytes(&bytes).is_ok());
    assert_rejected(&bytes);

    // Hand-assembled objects: sorted unique keys are accepted, anything else is not.
    let sorted = object_bytes(&[(&b"a"[..], 1), (&b"b"[..], 2)]);
    assert_eq!(
        VariantValue::from_bytes(&sorted).unwrap(),
        parse_json(r#"{"a": 1, "b": 2}"#).unwrap()
    );
    for pairs in [
        &[(&b"b"[..], 1), (&b"a"[..], 2)][..],
        &[(&b"a"[..], 1), (&b"a"[..], 2)][..],
        &[(&b"a"[..], 1), (&b"\xff"[..], 2)][..],
    ] {
        let bytes = object_bytes(pairs);
        let root = VariantRef::from_bytes(&bytes).unwrap();
        assert!(root.validate_deep().is_err(), "{pairs:?}");
        assert_rejected(&bytes);
    }
    // A key entry that is not a string.
    let mut bytes = object_bytes(&[(&b"a"[..], 1)]);
    bytes[6..14].copy_from_slice(Entry::i8(0).as_bytes());
    assert!(VariantRef::from_bytes(&bytes).is_ok());
    assert_rejected(&bytes);
}
