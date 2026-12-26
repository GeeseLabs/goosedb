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

use std::ffi::CStr;
use std::ffi::CString;
use std::path::Path;
use std::sync::Arc;

use goose_dataframe::SessionContext;
use goose_dataframe::ffi::goose_session_close;
use goose_dataframe::ffi::goose_session_import_arrow_stream;
use goose_dataframe::ffi::goose_session_last_error;
use goose_dataframe::ffi::goose_session_open;
use goose_dataframe::ffi::goose_session_query_arrow_stream;
use goose_io::ArrowArrayStream;
use goose_io::export_arrow_stream;
use goose_io::import_arrow_stream;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::Vector;

use crate::parquet_fixture::batch_from_columns;
use crate::parquet_fixture::json_var;
use crate::parquet_fixture::write_parquet_users;
use crate::sql_fixture::SqlFixture;

fn write_iceberg_table(dir: &Path) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("event_id", DataType::Int64, false),
        Field::new("user_id", DataType::Int64, false),
        Field::new("amount", DataType::Decimal(10, 2), false),
    ]));
    let batch = batch_from_columns(
        &schema,
        &[
            &[
                ScalarValue::Int64(100),
                ScalarValue::Int64(101),
                ScalarValue::Int64(102),
            ],
            &[
                ScalarValue::Int64(1),
                ScalarValue::Int64(2),
                ScalarValue::Int64(1),
            ],
            &[
                ScalarValue::Decimal128(1250, 10, 2),
                ScalarValue::Decimal128(3400, 10, 2),
                ScalarValue::Decimal128(750, 10, 2),
            ],
        ],
        3,
    );
    let mut session = goose_dataframe::SessionContext::new();
    session.register_memory("rows_to_write", schema.as_ref().clone(), vec![batch]);
    session
        .execute_etl_sql(&format!(
            "CREATE TABLE events USING ICEBERG LOCATION '{}' AS SELECT * FROM rows_to_write",
            dir.display(),
        ))
        .unwrap();
}

#[test]
fn arrow_c_ffi_session_joins_imported_stream_with_parquet_and_iceberg() {
    let dir = std::env::temp_dir().join(format!("goose_arrow_ffi_e2e_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    let pq_path = dir.join("users.parquet");
    write_parquet_users(&pq_path);
    let iceberg_dir = dir.join("iceberg_events");
    write_iceberg_table(&iceberg_dir);

    // 1. Rust QueryStream::into_arrow_c_stream -> SessionContext::register_arrow_c_stream
    //    round-trip across all Goose types including NULL bitmaps and Variant extension metadata.
    let v0 = json_var(r#"{"tags":["a","b"],"score":99}"#);
    let v2 = json_var(r#"{"nested":{"ok":true}}"#);
    let all_types_schema = Schema::new(vec![
        Field::new("b", DataType::Boolean, true),
        Field::new("i32", DataType::Int32, true),
        Field::new("i64", DataType::Int64, false),
        Field::new("f32", DataType::Float32, true),
        Field::new("f64", DataType::Float64, true),
        Field::new("dt", DataType::Date32, true),
        Field::new("ts", DataType::TimestampMicros, true),
        Field::new("dec", DataType::Decimal(10, 2), true),
        Field::new("txt", DataType::Utf8, true),
        Field::new("var", DataType::Variant, true),
        Field::new("nil", DataType::Null, true),
    ]);
    let all_types_batch = RowVector::new_with_rows(
        Arc::new(all_types_schema.clone()),
        vec![
            Vector::from_scalars(
                &DataType::Boolean,
                &[
                    ScalarValue::Boolean(true),
                    ScalarValue::Null(DataType::Boolean),
                    ScalarValue::Boolean(false),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Int32,
                &[
                    ScalarValue::Int32(10),
                    ScalarValue::Null(DataType::Int32),
                    ScalarValue::Int32(-7),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Int64,
                &[
                    ScalarValue::Int64(1),
                    ScalarValue::Int64(2),
                    ScalarValue::Int64(3),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Float32,
                &[
                    ScalarValue::Float32(1.5),
                    ScalarValue::Null(DataType::Float32),
                    ScalarValue::Float32(-2.25),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Float64,
                &[
                    ScalarValue::Float64(10.125),
                    ScalarValue::Null(DataType::Float64),
                    ScalarValue::Float64(42.5),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Date32,
                &[
                    ScalarValue::Date32(19723),
                    ScalarValue::Null(DataType::Date32),
                    ScalarValue::Date32(20000),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::TimestampMicros,
                &[
                    ScalarValue::TimestampMicros(1_700_000_000_000_000),
                    ScalarValue::Null(DataType::TimestampMicros),
                    ScalarValue::TimestampMicros(1_700_000_000_123_456),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Decimal(10, 2),
                &[
                    ScalarValue::Decimal128(12345, 10, 2),
                    ScalarValue::Null(DataType::Decimal(10, 2)),
                    ScalarValue::Decimal128(-99, 10, 2),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Utf8,
                &[
                    ScalarValue::Utf8("inline".into()),
                    ScalarValue::Null(DataType::Utf8),
                    ScalarValue::Utf8("out-of-line longer utf8 string payload".into()),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Variant,
                &[
                    ScalarValue::Variant(v0.clone()),
                    ScalarValue::Null(DataType::Variant),
                    ScalarValue::Variant(v2.clone()),
                ],
            )
            .unwrap(),
            Vector::new_null(DataType::Null, 3),
        ],
        3,
    )
    .unwrap();

    let mut producer_ctx = SessionContext::new();
    producer_ctx.register_memory(
        "src_types",
        all_types_schema.clone(),
        vec![all_types_batch.clone()],
    );
    let mut df_stream = producer_ctx
        .fixture_table("src_types")
        .unwrap()
        .into_arrow_c_stream()
        .unwrap();
    assert!(!df_stream.is_released());

    let mut consumer_ctx = SessionContext::new();
    // SAFETY: `df_stream` was freshly produced by `DataFrame::into_arrow_c_stream`.
    unsafe {
        consumer_ctx
            .register_arrow_c_stream("imported_types", &mut df_stream)
            .unwrap();
    }
    assert!(df_stream.is_released());
    let roundtripped = consumer_ctx
        .fixture_query("SELECT * FROM imported_types ORDER BY i64")
        .unwrap()
        .collect()
        .unwrap();
    let combined = RowVector::concat(Arc::new(all_types_schema), &roundtripped).unwrap();
    assert_eq!(combined.num_rows, 3);
    for r in 0..3 {
        assert_eq!(combined.get_row(r), all_types_batch.get_row(r));
    }

    // 2. C session (`goose_session_*`): import external Arrow C Stream, join with local Parquet
    //    (`read_parquet`) AND Iceberg (`iceberg_scan`), export joined Arrow C Stream!
    let ext_schema = Schema::new(vec![
        Field::new("user_id", DataType::Int64, false),
        Field::new("multiplier", DataType::Int64, false),
        Field::new("tag", DataType::Variant, true),
    ]);
    let t1 = json_var(r#"{"cohort":"alpha"}"#);
    let t2 = json_var(r#"{"cohort":"beta"}"#);
    let ext_batch = RowVector::new_with_rows(
        Arc::new(ext_schema.clone()),
        vec![
            Vector::from_scalars(
                &DataType::Int64,
                &[ScalarValue::Int64(1), ScalarValue::Int64(2)],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Int64,
                &[ScalarValue::Int64(2), ScalarValue::Int64(3)],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Variant,
                &[ScalarValue::Variant(t1), ScalarValue::Variant(t2)],
            )
            .unwrap(),
        ],
        2,
    )
    .unwrap();

    // SAFETY: Valid C-ABI lifecycle open -> import -> query -> error check -> close.
    unsafe {
        let sandbox =
            goose_session_open(std::ptr::null_mut(), std::ptr::null(), std::ptr::null_mut());
        assert!(!sandbox.is_null());

        let mut in_stream = export_arrow_stream(ext_schema, vec![ext_batch]);
        let table_c = CString::new("py_weights").unwrap();
        let rc = goose_session_import_arrow_stream(sandbox, table_c.as_ptr(), &mut in_stream);
        assert_eq!(rc, 0);
        assert!(in_stream.is_released());

        let join_sql = format!(
            "SELECT u.user_id, u.tier, w.multiplier, w.tag, COUNT(*) AS ev_cnt \
             FROM py_weights AS w \
             JOIN read_parquet('{}') AS u ON w.user_id = u.user_id \
             JOIN iceberg_scan('{}') AS d ON d.user_id = u.user_id \
             GROUP BY u.user_id, u.tier, w.multiplier, w.tag \
             ORDER BY u.user_id",
            pq_path.display(),
            iceberg_dir.display(),
        );
        let sql_c = CString::new(join_sql).unwrap();
        let mut out_stream = ArrowArrayStream::empty();
        let rc = goose_session_query_arrow_stream(
            sandbox,
            sql_c.as_ptr(),
            std::ptr::null(),
            std::ptr::null(),
            &mut out_stream,
        );
        assert_eq!(rc, 0);
        assert!(!out_stream.is_released());

        let (out_schema, out_batches) = import_arrow_stream(&mut out_stream).unwrap();
        assert!(out_stream.is_released());
        assert_eq!(out_schema.fields[3].data_type, DataType::Variant);
        let out_comb = RowVector::concat(Arc::new(out_schema), &out_batches).unwrap();
        assert_eq!(out_comb.num_rows, 2);
        // user_id=1: gold, multiplier=2, cohort=alpha, ev_cnt=2
        assert_eq!(out_comb.get_row(0)[0], ScalarValue::Int64(1));
        assert_eq!(out_comb.get_row(0)[1], ScalarValue::Utf8("gold".into()));
        assert_eq!(out_comb.get_row(0)[2], ScalarValue::Int64(2));
        assert_eq!(
            out_comb.get_row(0)[3],
            ScalarValue::Variant(json_var(r#"{"cohort":"alpha"}"#))
        );
        assert_eq!(out_comb.get_row(0)[4], ScalarValue::Int64(2));
        // user_id=2: silver, multiplier=3, cohort=beta, ev_cnt=1
        assert_eq!(out_comb.get_row(1)[0], ScalarValue::Int64(2));
        assert_eq!(out_comb.get_row(1)[1], ScalarValue::Utf8("silver".into()));
        assert_eq!(out_comb.get_row(1)[2], ScalarValue::Int64(3));
        assert_eq!(
            out_comb.get_row(1)[3],
            ScalarValue::Variant(json_var(r#"{"cohort":"beta"}"#))
        );
        assert_eq!(out_comb.get_row(1)[4], ScalarValue::Int64(1));

        // Verify error reporting via goose_session_last_error
        let bad_sql = CString::new("SELECT * FROM non_existent_table_xyz").unwrap();
        let mut bad_stream = ArrowArrayStream::empty();
        let err_rc = goose_session_query_arrow_stream(
            sandbox,
            bad_sql.as_ptr(),
            std::ptr::null(),
            std::ptr::null(),
            &mut bad_stream,
        );
        assert_ne!(err_rc, 0);
        let err_ptr = goose_session_last_error(sandbox);
        assert!(!err_ptr.is_null());
        let err_msg = CStr::from_ptr(err_ptr).to_str().unwrap();
        assert!(err_msg.contains("non_existent_table_xyz"), "{err_msg}");
        assert!(bad_stream.is_released());

        goose_session_close(sandbox);
    }

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn arrow_c_exports_native_integer_and_binary_columns() {
    use std::ffi::CStr;
    use std::sync::Arc;

    use goose_io::arrow_ffi::export_arrow_batch;
    use goose_io::arrow_ffi::import_arrow_batch;
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_vector::RowVector;
    use goose_vector::Vector;

    let cells = [
        (ScalarValue::Int8(i8::MIN), "c"),
        (ScalarValue::Int16(i16::MIN), "s"),
        (ScalarValue::UInt8(u8::MAX), "C"),
        (ScalarValue::UInt16(u16::MAX), "S"),
        (ScalarValue::UInt32(u32::MAX), "I"),
        (ScalarValue::UInt64(u64::MAX), "L"),
        (ScalarValue::Binary(vec![0xff; 18]), "z"),
    ];
    let schema = Arc::new(Schema::new(
        cells
            .iter()
            .enumerate()
            .map(|(i, (v, _))| Field::new(format!("c{i}"), v.data_type(), true))
            .collect(),
    ));
    let columns = cells
        .iter()
        .map(|(v, _)| {
            let dt = v.data_type();
            Vector::from_scalars(&dt, &[v.clone(), ScalarValue::Null(dt.clone())]).unwrap()
        })
        .collect();
    let expected = RowVector::new(schema, columns).unwrap();
    let (arrow_schema, array) = export_arrow_batch(&expected).unwrap();
    // SAFETY: Both structs and their children are owned by the matching Arrow export.
    unsafe {
        for (i, (_, format)) in cells.iter().enumerate() {
            let child = *arrow_schema.children.add(i);
            assert_eq!(CStr::from_ptr((*child).format).to_str().unwrap(), *format);
        }
        let actual = import_arrow_batch(&arrow_schema, &array).unwrap();
        assert_eq!(actual.schema.as_ref(), expected.schema.as_ref());
        assert_eq!(actual.get_row(0), expected.get_row(0));
        assert_eq!(actual.get_row(1), expected.get_row(1));
    }
    assert_eq!(expected.schema.field(6).data_type, DataType::Binary);
}
