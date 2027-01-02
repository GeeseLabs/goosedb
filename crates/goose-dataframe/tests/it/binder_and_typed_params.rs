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

use goose_dataframe::Database;
use goose_dataframe::Session;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::ScalarValue;
use goose_ir::VariantBuilder;
use goose_ir::VariantValue;

fn session() -> Session {
    Database::open(":memory:", Default::default())
        .unwrap()
        .session(Default::default())
        .unwrap()
}

fn rows(s: &Session, sql: &str) -> Vec<Vec<ScalarValue>> {
    s.query(sql, &[])
        .unwrap()
        .collect_with_profile()
        .unwrap()
        .0
        .iter()
        .flat_map(|batch| (0..batch.num_rows).map(move |i| batch.get_row(i)))
        .collect()
}

fn iceberg(dir: &tempfile::TempDir) -> Session {
    let s = session();
    rows(
        &s,
        &format!(
            "CREATE TABLE s.t (id BIGINT) USING ICEBERG LOCATION '{}'",
            dir.path().join("t").display()
        ),
    );
    rows(&s, "INSERT INTO s.t VALUES (7)");
    s
}

#[test]
fn snapshot_qualifier_shadows_delete_target() {
    let dir = tempfile::tempdir().unwrap();
    let s = iceberg(&dir);
    let snapshot = &rows(&s, "SELECT snapshot_id FROM iceberg_snapshots('s.t')")[0][0];
    // Only the current table has parent_id. The snapshot supplies id.
    rows(&s, "ALTER TABLE s.t ADD COLUMN parent_id BIGINT");
    rows(&s, "INSERT INTO s.t VALUES (8, 7), (9, 8)");
    rows(
        &s,
        &format!(
            "DELETE FROM s.t WHERE EXISTS (SELECT 1 FROM s.t AT (VERSION => {snapshot}) \
             WHERE s.t.id = 7 AND s.t.id = parent_id)"
        ),
    );
    assert_eq!(
        rows(&s, "SELECT id FROM s.t ORDER BY id"),
        [vec![ScalarValue::Int64(7)], vec![ScalarValue::Int64(9)]]
    );
}

#[test]
fn volatile_windows_draw_independently() {
    let result = rows(
        &session(),
        "SELECT FIRST_VALUE(UUID()) OVER (), FIRST_VALUE(UUID()) OVER ()",
    );
    assert!(matches!(&result[0][..], [ScalarValue::Utf8(a), ScalarValue::Utf8(b)] if a != b));
}

#[test]
fn incompatible_assignments_fail_during_binding() {
    let dir = tempfile::tempdir().unwrap();
    let s = iceberg(&dir);
    for sql in [
        "UPDATE s.t SET id = CAST('abc' AS BINARY)",
        "INSERT INTO s.t VALUES (X'ff')",
        "MERGE INTO s.t USING (SELECT 7 AS k) src ON s.t.id = src.k \
         WHEN MATCHED THEN UPDATE SET id = X'ff'",
        "MERGE INTO s.t USING (SELECT 8 AS k) src ON s.t.id = src.k \
         WHEN NOT MATCHED THEN INSERT VALUES (X'ff')",
    ] {
        let err = s.query(sql, &[]).err().expect(sql);
        assert_eq!(err.code, ErrorCode::TypeMismatch, "{sql}: {err}");
        assert!(
            err.sql_error.is_some() && err.message.contains("Unsupported cast"),
            "{sql}: {err}"
        );
    }
    assert_eq!(
        rows(&s, "SELECT id FROM s.t"),
        [vec![ScalarValue::Int64(7)]]
    );
}

#[test]
fn parameters_preserve_types_and_bits() {
    let s = session();
    let mut nested = VariantBuilder::new();
    nested.begin_object();
    nested.add_string("values").unwrap();
    nested.begin_array();
    nested.add_date32(0);
    nested.add_timestamp_micros(-1);
    nested.add_binary(&[0, 255]).unwrap();
    nested.add_f64(f64::NAN);
    nested.end_array().unwrap();
    nested.end_object().unwrap();
    for value in [
        ScalarValue::Boolean(true),
        ScalarValue::Int8(i8::MIN),
        ScalarValue::Int16(i16::MIN),
        ScalarValue::Int32(i32::MIN),
        ScalarValue::Int64(i64::MIN),
        ScalarValue::UInt8(u8::MAX),
        ScalarValue::UInt16(u16::MAX),
        ScalarValue::UInt32(u32::MAX),
        ScalarValue::UInt64(u64::MAX),
        ScalarValue::Float32(-0.0),
        ScalarValue::Float64(-0.0),
        ScalarValue::Float64(f64::from_bits(0x7ff8_0000_0000_0042)),
        ScalarValue::Decimal128(12345678901234567890, 26, 5),
        ScalarValue::Date32(0),
        ScalarValue::TimestampMicros(-1234567),
        ScalarValue::Binary(vec![0, 255]),
        ScalarValue::Utf8("'; SELECT $x --".into()),
        ScalarValue::Null(DataType::Null),
        ScalarValue::Null(DataType::Int16),
        ScalarValue::Null(DataType::Decimal(9, 4)),
        ScalarValue::Null(DataType::Variant),
        ScalarValue::Variant(VariantValue::date32(0)),
        ScalarValue::Variant(VariantValue::timestamp_micros(-1)),
        ScalarValue::Variant(VariantValue::binary(&[0, 255]).unwrap()),
        ScalarValue::Variant(VariantValue::float(f64::NAN)),
        ScalarValue::Variant(nested.finish().unwrap()),
    ] {
        let stream = s
            .query("SELECT $param", &[("param", value.clone())])
            .unwrap();
        assert_eq!(stream.schema().field(0).data_type, value.data_type());
        let batches = stream.collect_with_profile().unwrap().0;
        let actual = &batches[0].get_row(0)[0];
        match (&value, actual) {
            (ScalarValue::Float32(a), ScalarValue::Float32(b)) => {
                assert_eq!(a.to_bits(), b.to_bits())
            }
            (ScalarValue::Float64(a), ScalarValue::Float64(b)) => {
                assert_eq!(a.to_bits(), b.to_bits())
            }
            (ScalarValue::Variant(a), ScalarValue::Variant(b)) => {
                assert_eq!(a.as_bytes(), b.as_bytes())
            }
            _ => assert_eq!(&value, actual),
        }
    }
}

#[test]
fn parameters_in_nested_queries_and_literal_positions() {
    let s = session();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("input.csv");
    std::fs::write(&path, "id\n1\n2\n").unwrap();
    let mut stream = s
        .query(
            "SELECT $1; SELECT id + $1 FROM (SELECT * FROM read_csv($path, header => $header)) x \
         ORDER BY id LIMIT $count OFFSET $count",
            &[
                ("1", ScalarValue::Int64(40)),
                (
                    "path",
                    ScalarValue::Utf8(path.to_string_lossy().into_owned()),
                ),
                ("header", ScalarValue::Boolean(true)),
                ("count", ScalarValue::UInt32(1)),
            ],
        )
        .unwrap();
    assert_eq!(
        stream.next_batch().unwrap().unwrap().get_row(0),
        [ScalarValue::Int64(42)]
    );
    assert!(stream.next_batch().unwrap().is_none());

    let sql = "SELECT 1; SELECT '市', $missing";
    let error = s.query(sql, &[]).err().unwrap();
    let span = error.sql_error.as_ref().unwrap().span.unwrap();
    assert_eq!(&sql[span.start..span.end], "$missing");
    for bad in [
        ScalarValue::Int64(-1),
        ScalarValue::Float64(1.5),
        ScalarValue::Null(DataType::Int64),
    ] {
        assert!(s.query("SELECT 1 LIMIT $n", &[("n", bad)]).is_err());
    }
}

#[test]
fn placeholder_output_names_stay_value_independent_and_roundtrip_nul_arrow_c_stream() {
    let s = session();

    let first = s
        .sql("SELECT $1, $tag")
        .param("secret_payload_alpha")
        .bind("tag", "secret_tag_beta")
        .execute()
        .unwrap();
    let second = s
        .sql("SELECT $1, $tag")
        .param("different_value_gamma")
        .bind("tag", "different_tag_delta")
        .execute()
        .unwrap();
    let names = |stream: &goose_dataframe::QueryStream| -> Vec<String> {
        stream
            .schema()
            .fields
            .iter()
            .map(|f| f.name.clone())
            .collect()
    };
    assert_eq!(names(&first), vec!["$1", "$tag"]);
    assert_eq!(names(&second), vec!["$1", "$tag"]);

    let aliased = s
        .sql("SELECT $1 AS col_pos, $tag AS col_named")
        .param("secret_payload_alpha")
        .bind("tag", "secret_tag_beta")
        .execute()
        .unwrap();
    assert_eq!(names(&aliased), vec!["col_pos", "col_named"]);

    let nul_payload = "nul\0byte'\"\\;--end";
    let mut arrow_stream = s
        .sql("SELECT $1, $tag")
        .param(nul_payload)
        .bind("tag", nul_payload)
        .into_arrow_c_stream()
        .unwrap();
    // SAFETY: `arrow_stream` was just exported by `Query::into_arrow_c_stream`.
    let (schema, batches) = unsafe { goose_io::import_arrow_stream(&mut arrow_stream) }.unwrap();
    let exported_names: Vec<&str> = schema.fields.iter().map(|f| f.name.as_str()).collect();
    assert_eq!(exported_names, vec!["$1", "$tag"]);
    assert_eq!(batches.len(), 1);
    assert_eq!(
        batches[0].get_row(0),
        vec![
            ScalarValue::Utf8(nul_payload.to_owned()),
            ScalarValue::Utf8(nul_payload.to_owned()),
        ]
    );
}
