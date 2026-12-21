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
