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

//! Ungrouped MIN/MAX over Parquet files with NULLs, NaN, signed extremes and no rows.

use std::path::PathBuf;

use goose_dataframe::SessionContext;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;

use crate::parquet_fixture::collect_rows;
use crate::parquet_fixture::make_batch;
use crate::parquet_fixture::run_sql_with_profile;
use crate::parquet_fixture::write_parquet_file;
use crate::test_dir::TestDir;

const FILES: i64 = 3;
const ROWS_PER_FILE: i64 = 4_000;
const ROW_GROUP_ROWS: usize = 1_000;

fn schema() -> Schema {
    Schema::new(vec![
        Field::new("seq", DataType::Int64, true),
        Field::new("day", DataType::Date32, true),
        Field::new("ts", DataType::TimestampMicros, true),
        Field::new("late", DataType::Int64, true),
        Field::new("blank", DataType::Int64, true),
        Field::new("ratio", DataType::Float64, true),
    ])
}

/// Several files of several row groups. `seq` reaches both signed extremes, `late`
/// has values only in the last file, `blank` is always NULL and `ratio` holds NaN.
fn write_logs(dir: &TestDir) -> Vec<PathBuf> {
    let schema = schema();
    (0..FILES)
        .map(|file| {
            let ids = (0..ROWS_PER_FILE).map(|i| file * ROWS_PER_FILE + i);
            let seq = ids
                .clone()
                .map(|id| match id {
                    7 => ScalarValue::Int64(i64::MIN),
                    9_000 => ScalarValue::Int64(i64::MAX),
                    id if id % 11 == 0 => ScalarValue::Null(DataType::Int64),
                    id => ScalarValue::Int64(id),
                })
                .collect::<Vec<_>>();
            let day = ids
                .clone()
                .map(|id| ScalarValue::Date32(i32::try_from(id).unwrap() - 6_000))
                .collect::<Vec<_>>();
            let ts = ids
                .clone()
                .map(|id| ScalarValue::TimestampMicros(id * 1_000_000))
                .collect::<Vec<_>>();
            let late = ids
                .clone()
                .map(|id| {
                    if file == FILES - 1 && id % 2 == 0 {
                        ScalarValue::Int64(-id)
                    } else {
                        ScalarValue::Null(DataType::Int64)
                    }
                })
                .collect::<Vec<_>>();
            let blank = vec![ScalarValue::Null(DataType::Int64); ROWS_PER_FILE as usize];
            let ratio = ids
                .map(|id| ScalarValue::Float64(if id == 5 { f64::NAN } else { id as f64 }))
                .collect::<Vec<_>>();
            let batch = make_batch(&schema, [seq, day, ts, late, blank, ratio]);
            let path = dir.path().join(format!("logs-{file}.parquet"));
            write_parquet_file(&path, &schema, ROW_GROUP_ROWS, &[batch]);
            path
        })
        .collect()
}

fn session(dir: &TestDir) -> SessionContext {
    let mut ctx = SessionContext::new();
    ctx.register_parquet("logs", write_logs(dir)).unwrap();
    let empty = dir.path().join("empty.parquet");
    write_parquet_file(&empty, &schema(), ROW_GROUP_ROWS, &[]);
    ctx.register_parquet("empty", vec![empty]).unwrap();
    ctx
}

fn query(ctx: &SessionContext, sql: &str) -> Vec<Vec<ScalarValue>> {
    let (batches, _) = run_sql_with_profile(ctx, sql).unwrap();
    collect_rows(&batches)
}

#[test]
fn parquet_min_max_spans_files_nulls_and_signed_extremes() {
    let dir = TestDir::new("parquet-extrema");
    let ctx = session(&dir);
    let rows = query(
        &ctx,
        "SELECT min(seq), max(seq), min(day), max(day), max(ts), min(late), max(late), \
         min(blank), max(blank) FROM logs",
    );
    let last = FILES * ROWS_PER_FILE - 1;
    assert_eq!(
        rows,
        [vec![
            ScalarValue::Int64(i64::MIN),
            ScalarValue::Int64(i64::MAX),
            ScalarValue::Date32(-6_000),
            ScalarValue::Date32(i32::try_from(last).unwrap() - 6_000),
            ScalarValue::TimestampMicros(last * 1_000_000),
            ScalarValue::Int64(-(last - 1)),
            ScalarValue::Int64(-(FILES - 1) * ROWS_PER_FILE),
            ScalarValue::Null(DataType::Int64),
            ScalarValue::Null(DataType::Int64),
        ]]
    );

    let rows = query(&ctx, "SELECT min(seq), max(seq) FROM empty");
    assert_eq!(rows, [vec![ScalarValue::Null(DataType::Int64); 2]]);
}

#[test]
fn parquet_scalar_subquery_max_selects_its_row() {
    let dir = TestDir::new("parquet-extrema-dmax");
    let ctx = session(&dir);
    let rows = query(
        &ctx,
        "SELECT seq, day FROM logs WHERE seq = (SELECT max(seq) FROM logs)",
    );
    assert_eq!(
        rows,
        [vec![
            ScalarValue::Int64(i64::MAX),
            ScalarValue::Date32(3_000)
        ]]
    );
}

#[test]
fn parquet_min_max_honors_filters_distinct_and_nan() {
    let dir = TestDir::new("parquet-extrema-fallback");
    let ctx = session(&dir);
    for (sql, expected) in [
        (
            "SELECT max(seq) FROM logs WHERE seq < 100",
            ScalarValue::Int64(98),
        ),
        (
            "SELECT max(seq) FILTER (WHERE seq < 100) FROM logs",
            ScalarValue::Int64(98),
        ),
        (
            "SELECT max(DISTINCT day) FROM logs",
            ScalarValue::Date32(i32::try_from(FILES * ROWS_PER_FILE).unwrap() - 6_001),
        ),
        ("SELECT min(ratio) FROM logs", ScalarValue::Float64(0.0)),
    ] {
        let rows = query(&ctx, sql);
        assert_eq!(rows, [vec![expected]], "{sql}");
    }
    // NaN sorts above every number, yet floating statistics omit it.
    let rows = query(&ctx, "SELECT max(ratio) FROM logs");
    assert!(
        matches!(rows.as_slice(), [row] if matches!(row.as_slice(), [ScalarValue::Float64(v)] if v.is_nan()))
    );
}
