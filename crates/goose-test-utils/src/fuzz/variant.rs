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

//! `Variant` binary decoding, deep validation, JSON parsing, and path parsing.

use std::cmp::Ordering;
use std::hash::BuildHasher;
use std::hash::RandomState;

use goose_ir::variant::VariantPath;
use goose_ir::variant::VariantRef;
use goose_ir::variant::VariantValue;
use goose_ir::variant::parse_json;

/// Upper bound on nodes visited per input so pathological fan-out stays cheap.
const MAX_VISITED_NODES: usize = 4096;

/// Decodes `data` as a trailer-rooted `Variant` buffer, then as JSON text and a path expression.
pub fn fuzz_once(data: &[u8]) {
    let deep = VariantRef::from_bytes(data).and_then(|value| value.validate_deep());
    let owned = VariantValue::from_bytes(data);
    assert_eq!(
        deep.is_ok(),
        owned.is_ok(),
        "shallow decode plus validate_deep must agree with VariantValue::from_bytes"
    );
    if let Ok(value) = owned {
        assert_eq!(value.as_bytes(), data);
        exercise(&value);
    }

    let text = String::from_utf8_lossy(data);
    if let Ok(value) = parse_json(&text) {
        exercise(&value);
        // JSON input only produces JSON-representable values, so its rendering parses back to an
        // equal value.
        let rendered = value.to_json_string();
        let reparsed = parse_json(&rendered)
            .unwrap_or_else(|err| panic!("rendered JSON {rendered:?} does not parse: {err}"));
        assert_eq!(reparsed, value, "JSON round trip changed {rendered:?}");
    }
    if let Ok(path) = VariantPath::parse(&text)
        && let Ok(value) = parse_json(r#"{"a":[1,{"b":null}],"c":"d"}"#)
    {
        let _ = value.as_ref().navigate(&path);
    }
}

/// Visits a validated value without recursion, checking that every checked accessor succeeds
/// and that comparison and hashing are reflexive.
fn exercise(value: &VariantValue) {
    let copy = value.clone();
    assert_eq!(value.cmp(&copy), Ordering::Equal);
    let hasher = RandomState::new();
    assert_eq!(hasher.hash_one(value), hasher.hash_one(&copy));
    let _ = value.to_json_string();
    let _ = value.to_json_with_numeric_timestamps();

    let mut pending = vec![value.as_ref()];
    let mut visited = 0;
    while let Some(node) = pending.pop() {
        visited += 1;
        if visited > MAX_VISITED_NODES {
            break;
        }
        assert_eq!(node.cmp(&node), Ordering::Equal);
        let _ = node.to_display_string();
        let _ = node.type_name();
        if let Some(array) = node.as_array() {
            for index in 0..array.len() {
                let item = array
                    .get_checked(index)
                    .unwrap_or_else(|err| panic!("validated array item {index}: {err}"));
                pending.push(item);
            }
        } else if let Some(object) = node.as_object() {
            for index in 0..object.len() {
                let (key, item) = object
                    .get_entry_checked(index)
                    .unwrap_or_else(|err| panic!("validated object entry {index}: {err}"));
                let found = object.get(key).expect("validated object key lookup");
                assert_eq!(found, item, "lookup of key {key:?} returned another entry");
                pending.push(item);
            }
        }
    }
}

/// Valid binary encodings and JSON texts covering every value kind and nesting form.
pub fn corpus() -> Vec<Vec<u8>> {
    const JSON: [&str; 8] = [
        "null",
        "true",
        "-9223372036854775808",
        "18446744073709551615",
        "-0.0",
        r#""héllo, 日本語 🦆""#,
        r#"[1,2.5,"x",[[]],{}]"#,
        r#"{"a":{"b":[null,false,{"c":1e-7}]},"d":"e"}"#,
    ];
    let mut corpus: Vec<Vec<u8>> = JSON.iter().map(|text| text.as_bytes().to_vec()).collect();
    corpus.extend(
        JSON.iter()
            .filter_map(|text| parse_json(text).ok())
            .chain([
                VariantValue::decimal128(-12_345, 2),
                VariantValue::date32(-719_162),
                VariantValue::timestamp_micros(i64::MIN + 1),
                VariantValue::float(f64::NAN),
                VariantValue::uint(u64::MAX),
            ])
            .chain(VariantValue::binary(&[0, 0xFF, 0x80]).ok())
            .map(|value| value.as_bytes().to_vec()),
    );
    corpus
}
