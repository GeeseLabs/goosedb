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

use goose_ir::Schema;
use goose_vector::*;
#[test]
fn memory_bounds_ignore_nulls_and_cover_all_batches() {
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_vector::Vector;

    for ty in [
        DataType::Int8,
        DataType::Int16,
        DataType::Int32,
        DataType::Int64,
        DataType::UInt8,
        DataType::UInt16,
        DataType::UInt32,
        DataType::UInt64,
    ] {
        let schema = Schema::new(vec![Field::new("x", ty.clone(), true)]);
        let batch = |n| {
            let values = [
                ScalarValue::Null(ty.clone()),
                ScalarValue::from_integer(n, &ty).unwrap(),
            ];
            RowVector::new(
                Arc::new(schema.clone()),
                vec![Vector::from_scalars(&ty, &values).unwrap()],
            )
            .unwrap()
        };
        let lo = if ty.is_signed_integer() { -7 } else { 1 };
        let hi = if ty == DataType::UInt64 {
            i128::from(u64::MAX)
        } else {
            99
        };
        let table = MemoryTableSource::new("t", schema.clone(), vec![batch(hi), batch(lo)]);
        assert_eq!(table.integer_bounds("x"), Some((lo, hi)));
        assert_eq!(table.integer_bounds("other"), None);
        let nulls =
            RowVector::new(Arc::new(schema.clone()), vec![Vector::new_null(ty, 2)]).unwrap();
        assert_eq!(
            MemoryTableSource::new("t", schema, vec![nulls]).integer_bounds("x"),
            None
        );
    }
}

#[test]
fn wire_grant_entry_debug_redacts_secrets_and_uri_userinfo() {
    let secret_key = "SUPER_SECRET_AWS_KEY_VALUE_12345";
    let session_tok = "FwoGZXIvYXdzE_SECRET_SESSION_TOKEN_98765";
    let uri_pass = "inline-uri-password-secret";
    let uri_sig = "inline-query-sig-secret";
    let entry = WireGrantEntry::new(
        format!("https://svc:{uri_pass}@storage.example.com/warehouse/orders?sig={uri_sig}#frag"),
        vec![
            ("s3.access-key-id".into(), "AKIA_FAKE_KEY_ID".into()),
            ("s3.secret-access-key".into(), secret_key.into()),
            ("s3.session-token".into(), session_tok.into()),
        ],
        Some(1_900_000_000_000),
    );
    let compact = format!("{entry:?}");
    let pretty = format!("{entry:#?}");
    for rendered in [&compact, &pretty] {
        assert!(rendered.contains("https://storage.example.com/warehouse/orders"));
        assert!(rendered.contains("property_count"));
        assert!(rendered.contains("3"));
        for forbidden in [
            secret_key,
            session_tok,
            uri_pass,
            uri_sig,
            "AKIA_FAKE_KEY_ID",
            "s3.secret-access-key",
            "s3.session-token",
        ] {
            assert!(
                !rendered.contains(forbidden),
                "WireGrantEntry Debug leaked {forbidden:?}: {rendered}"
            );
        }
    }
}
