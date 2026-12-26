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

use goose_control::jobs::results::*;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::Schema;

#[test]
fn forced_spill_requires_storage_even_for_empty_results() {
    let results = Results::memory(128, 1024);
    let schema = Schema::new(vec![Field::new("n", DataType::Int64, false)]);
    let err = results
        .writer("job_empty", &schema, true)
        .finish(&results)
        .unwrap_err();
    assert_eq!(err.code, goose_ir::ErrorCode::MemoryLimitExceeded);
    assert!(results.cached("job_empty").is_none());
}

#[test]
fn column_stats_excludes_non_finite_floats_from_average() {
    let results = Results::memory(1 << 20, 1 << 20);
    let schema = Schema::new(vec![
        Field::new("mixed", DataType::Float64, true),
        Field::new("non_finite_only", DataType::Float64, true),
    ]);
    let mixed = goose_vector::Vector::from_scalars(
        &DataType::Float64,
        &[
            goose_ir::ScalarValue::Float64(1.0),
            goose_ir::ScalarValue::Float64(3.0),
            goose_ir::ScalarValue::Float64(f64::NAN),
            goose_ir::ScalarValue::Float64(f64::INFINITY),
            goose_ir::ScalarValue::Float64(f64::NEG_INFINITY),
            goose_ir::ScalarValue::Null(DataType::Float64),
        ],
    )
    .unwrap();
    let non_finite_only = goose_vector::Vector::from_scalars(
        &DataType::Float64,
        &[
            goose_ir::ScalarValue::Float64(f64::NAN),
            goose_ir::ScalarValue::Float64(f64::INFINITY),
            goose_ir::ScalarValue::Float64(f64::NEG_INFINITY),
            goose_ir::ScalarValue::Null(DataType::Float64),
            goose_ir::ScalarValue::Null(DataType::Float64),
            goose_ir::ScalarValue::Null(DataType::Float64),
        ],
    )
    .unwrap();
    let batch = goose_vector::RowVector::new(
        std::sync::Arc::new(schema.clone()),
        vec![mixed, non_finite_only],
    )
    .unwrap();
    let mut writer = results.writer("job_non_finite_stats", &schema, false);
    writer.push(batch).unwrap();
    let uri = writer.finish(&results).unwrap();

    let mut record = goose_control::jobs::JobRecord::new_for_test(
        "job_non_finite_stats".into(),
        &goose_control::jobs::JobRequest::sql("SELECT 1"),
    );
    record.state = goose_control::jobs::JobState::Succeeded;
    record.total_rows = 6;
    record.result_uri = uri;
    record.columns = vec![
        goose_control::FieldDto {
            name: "mixed".into(),
            data_type: "DOUBLE".into(),
            nullable: true,
        },
        goose_control::FieldDto {
            name: "non_finite_only".into(),
            data_type: "DOUBLE".into(),
            nullable: true,
        },
    ];
    let stats = results.column_stats(&record).unwrap();
    assert_eq!(stats.total_rows, 6);
    assert_eq!(stats.columns.len(), 2);

    let col0 = &stats.columns[0];
    assert_eq!(col0.non_null, 5);
    assert_eq!(col0.null_count, 1);
    assert_eq!(col0.avg, Some(2.0));
    assert_eq!(col0.min.as_deref(), Some("1"));
    assert_eq!(col0.max.as_deref(), Some("3"));

    let col1 = &stats.columns[1];
    assert_eq!(col1.non_null, 3);
    assert_eq!(col1.null_count, 3);
    assert_eq!(col1.avg, None);
    assert_eq!(col1.min, None);
    assert_eq!(col1.max, None);
}

#[test]
fn json_format_without_window_emits_valid_array() {
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, false),
    ]);
    let ids = goose_vector::Vector::from_scalars(
        &DataType::Int64,
        &[
            goose_ir::ScalarValue::Int64(1),
            goose_ir::ScalarValue::Int64(2),
        ],
    )
    .unwrap();
    let names = goose_vector::Vector::from_scalars(
        &DataType::Utf8,
        &[
            goose_ir::ScalarValue::Utf8("a".into()),
            goose_ir::ScalarValue::Utf8("b".into()),
        ],
    )
    .unwrap();
    let batch = goose_vector::RowVector::new(std::sync::Arc::new(schema.clone()), vec![ids, names])
        .unwrap();
    let bytes =
        goose_control::jobs::format::encode_json_unwrapped_for_test(&schema, &[batch]).unwrap();
    let parsed: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(parsed, serde_json::json!([[1, "a"], [2, "b"]]));
}

#[cfg(unix)]
#[test]
fn results_scratch_dir_enforces_0700_on_preexisting_directory() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();
    let results_dir = dir.path().join("results");
    std::fs::create_dir(&results_dir).unwrap();
    std::fs::set_permissions(&results_dir, std::fs::Permissions::from_mode(0o755)).unwrap();

    let _results = Results::new(Some(dir.path()), 1024, 1 << 20).unwrap();
    let mode = std::fs::metadata(&results_dir)
        .unwrap()
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(mode, 0o700);
}
