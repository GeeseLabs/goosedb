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

use goose_variant::VariantBuilder;

#[test]
fn invalid_nested_decimal_cannot_enter_a_trusted_buffer() {
    let mut builder = VariantBuilder::new();
    for (value, scale) in [(1, -1), (1, 39), (i128::MIN, 0), (10_i128.pow(38), 0)] {
        builder.begin_array();
        builder.add_decimal128(value, scale);
        builder.end_array().unwrap();
        assert!(builder.clone().finish().is_err());
        assert!(builder.finish_append_to(&mut Vec::new()).is_err());
        builder.clear();
    }
    builder.add_decimal128(10_i128.pow(38) - 1, 38);
    builder.finish().unwrap().as_ref();
}

#[test]
fn invalid_decimal_keeps_object_pairs_balanced_until_finish() {
    let mut builder = VariantBuilder::new();
    builder.begin_object();
    builder.add_string("k").unwrap();
    builder.add_decimal128(1, -1);
    builder.end_object().unwrap();
    assert!(builder.finish().is_err());
}

#[test]
fn json_path_leaf_handles_fields_arrays_duplicates_and_syntax_errors() {
    use goose_variant::PathSegment;
    use goose_variant::json::json_path_leaf_with_scratch;

    let mut scratch = String::new();
    let doc = r#"{"a":{"b":1},"a":{"b":2,"items":[{"id":"x"},{"id":null}]},"extra":[1,2,3]}"#;

    let leaf = json_path_leaf_with_scratch(
        doc,
        &[
            PathSegment::Field("a".into()),
            PathSegment::Field("b".into()),
        ],
        &mut scratch,
    )
    .unwrap();
    assert_eq!(leaf, Some("2"));

    let item = json_path_leaf_with_scratch(
        doc,
        &[
            PathSegment::Field("a".into()),
            PathSegment::Field("items".into()),
            PathSegment::Index(1),
            PathSegment::Field("id".into()),
        ],
        &mut scratch,
    )
    .unwrap();
    assert_eq!(item, Some("null"));

    // Duplicate ancestor key omitting the descendant clears earlier match (last-wins).
    let cleared = json_path_leaf_with_scratch(
        r#"{"a":{"b":1},"a":{"c":2}}"#,
        &[
            PathSegment::Field("a".into()),
            PathSegment::Field("b".into()),
        ],
        &mut scratch,
    )
    .unwrap();
    assert_eq!(cleared, None);

    // Malformed sibling or trailing garbage still fails full JSON validation.
    assert!(
        json_path_leaf_with_scratch(
            r#"{"a":1,"bad":}"#,
            &[PathSegment::Field("a".into())],
            &mut scratch,
        )
        .is_err()
    );
    assert!(
        json_path_leaf_with_scratch(
            r#"{"a":1,"overflow":1e999}"#,
            &[PathSegment::Field("a".into())],
            &mut scratch,
        )
        .is_err()
    );
}
