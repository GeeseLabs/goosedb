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

use goose_ir::variant::VariantBuilder;
use goose_parquet::variant::test_utils::Dictionary;
use goose_parquet::variant::test_utils::decode_value;

#[test]
fn arrays_validate_offsets_and_preserve_json_null() {
    let keys = Dictionary::read(&[1, 0]).unwrap();
    assert!(Dictionary::read(&[1, 0, 0]).unwrap().key(0).is_err());
    let mut builder = VariantBuilder::new();
    decode_value(&[3, 3, 0, 1, 2, 4, 0, 4, 5, b'x'], &keys, &mut builder, 0).unwrap();
    assert_eq!(
        builder.finish().unwrap().to_json_string(),
        r#"[null,true,"x"]"#
    );
    for bad in [
        &[3, 2, 0, 4, 2, 0, 0][..],
        &[2, 1, 9, 0, 1, 0],
        &[3, 2, 0, 0, 0],
        &[20, 1],
        &[5, 0xff],
    ] {
        assert!(decode_value(bad, &keys, &mut VariantBuilder::new(), 0).is_err());
    }
}

#[test]
fn unshredded_binary_roundtrip_preserves_primitive_tags_and_shared_keys() {
    use goose_ir::VariantValue;

    for (value, tag) in [
        (VariantValue::json_null(), 0),
        (VariantValue::int((1 << 53) + 1), 6 << 2),
        (
            VariantValue::decimal128(-123456789012345678901, 11),
            10 << 2,
        ),
        (VariantValue::timestamp_micros(-123456), 13 << 2),
        (VariantValue::binary(&[0, 255]).unwrap(), 15 << 2),
        (
            goose_ir::variant::parse_json(r#"[{"a":{"b":true}},{"a":null}]"#).unwrap(),
            31,
        ),
    ] {
        let (mut metadata, mut bytes) = (Vec::new(), Vec::new());
        goose_parquet::variant::encode_variant(value.as_ref(), &mut metadata, &mut bytes).unwrap();
        assert_eq!(bytes[0], tag);
        let mut builder = VariantBuilder::new();
        decode_value(
            &bytes,
            &Dictionary::read(&metadata).unwrap(),
            &mut builder,
            0,
        )
        .unwrap();
        assert_eq!(builder.finish().unwrap().as_bytes(), value.as_bytes());
    }
}
