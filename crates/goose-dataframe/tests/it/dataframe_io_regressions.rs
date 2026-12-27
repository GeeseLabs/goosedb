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

use goose_dataframe::SessionContext;
use goose_dataframe::internal::SqlOutput;
use goose_ir::DataType;
use goose_ir::GlobalContext;
use goose_ir::ScalarValue;

#[test]
fn relative_copy_and_timestamp_extrema_use_session_paths_and_micros() {
    let dir = tempfile::tempdir().unwrap();
    let context = GlobalContext::isolated()
        .working_dir(dir.path().to_owned())
        .build();
    let mut session = SessionContext::new().with_global_context(context);
    let name = format!("{}.goose", goose_io::new_run_id());
    session.execute_etl_sql(&format!(
        "COPY (SELECT TIMESTAMP '1969-12-31 23:59:59.999999' AS ts UNION ALL SELECT TIMESTAMP '1970-01-01 00:00:00.000002') TO '{name}' WITH (FORMAT GOOSE)"
    )).unwrap();
    let path = dir.path().join(name);
    assert!(path.is_file());
    let SqlOutput::Rows { batches, .. } = session
        .execute_etl_sql(&format!(
            "SELECT min(ts), max(ts) FROM '{}'",
            path.display()
        ))
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(
        batches[0].get_row(0),
        [
            ScalarValue::TimestampMicros(-1),
            ScalarValue::TimestampMicros(2)
        ]
    );
}

#[test]
fn padded_csv_distinguishes_quoted_empty_from_a_blank_line() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sample.csv");
    std::fs::write(&path, b"a,b\ntext,value\n\n\"\"\n").unwrap();
    let SqlOutput::Rows { batches, .. } = SessionContext::new().execute_etl_sql(&format!(
        "SELECT a,b FROM read_csv('{}', header=true, all_varchar=true, null_padding=true) WHERE b IS NULL", path.display()
    )).unwrap() else { panic!() };
    assert_eq!(batches.iter().map(|batch| batch.num_rows).sum::<usize>(), 1);
    assert_eq!(
        batches[0].get_row(0),
        [
            ScalarValue::Utf8(String::new()),
            ScalarValue::Null(DataType::Utf8)
        ]
    );
}
