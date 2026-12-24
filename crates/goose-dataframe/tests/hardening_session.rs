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

use std::sync::Barrier;
use std::sync::mpsc;
use std::time::Duration;

use goose_dataframe::Database;
use goose_dataframe::DatabaseOptions;
use goose_dataframe::QueryStream;
use goose_dataframe::SessionOptions;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::ScalarValue;

fn assert_released(stream: &QueryStream) {
    stream.with_locked_stream_for_test(|pool| assert_eq!(pool.reserved_bytes(), 0));
}

#[test]
fn concurrent_cancellation_is_scoped_to_each_stream() {
    let db = Database::open("", Default::default()).unwrap();
    let session = db.session(Default::default()).unwrap();
    let start = || {
        let mut stream = session
            .query("SELECT * FROM generate_series(1, 1000000)", &[])
            .unwrap();
        assert!(stream.next_batch().unwrap().is_some());
        stream
    };
    let cancelled = start();
    let barrier = Barrier::new(4);
    std::thread::scope(|scope| {
        let (done, completed) = mpsc::channel();
        cancelled.with_locked_stream_for_test(|_| {
            for _ in 0..4 {
                let (session, barrier, done) = (&session, &barrier, done.clone());
                scope.spawn(move || {
                    barrier.wait();
                    session.cancel();
                    done.send(()).unwrap();
                });
            }
            for _ in 0..4 {
                completed.recv_timeout(Duration::from_secs(5)).unwrap();
            }
        });
    });
    assert_eq!(session.progress().phase, "cancelled");
    let mut second = start();
    let mut current = session.query("SELECT 42", &[]).unwrap();
    assert!(second.next_batch().unwrap().is_some());
    second.cancel_handle().cancel();
    for mut old in [cancelled, second] {
        assert_eq!(old.next_batch().unwrap_err().code, ErrorCode::Cancelled);
        assert!(old.next_batch().unwrap().is_none());
        assert_released(&old);
    }
    assert_eq!(
        current.next_batch().unwrap().unwrap().get_row(0),
        [ScalarValue::Int64(42)]
    );
    assert!(current.next_batch().unwrap().is_none());
    assert_eq!(session.progress().phase, "succeeded");
    assert_released(&current);
}

#[test]
fn spill_and_execution_error_release_the_query_pool() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open("", DatabaseOptions::new().with_scratch_dir(dir.path())).unwrap();
    let session = db
        .session(
            SessionOptions::new()
                .with_num_threads(1)
                .with_memory_limit_bytes(512 * 1024),
        )
        .unwrap();
    let mut stream = session
        .query("SELECT MEDIAN(x) FROM generate_series(1, 100001) g(x)", &[])
        .unwrap();
    assert_eq!(
        stream.next_batch().unwrap().unwrap().get_row(0),
        [ScalarValue::Float64(50001.0)]
    );
    assert!(stream.next_batch().unwrap().is_none());
    assert!(session.progress().spilled_bytes > 0);
    assert_released(&stream);

    let mut failed = session
        .query(
            "SELECT SUM(1 / x) FROM generate_series(-10000, 0) g(x)",
            &[],
        )
        .unwrap();
    assert_eq!(
        failed.next_batch().unwrap_err().code,
        ErrorCode::DivisionByZero
    );
    assert_eq!(session.progress().phase, "failed");
    assert_released(&failed);
}

#[test]
fn binding_errors_do_not_contaminate_the_next_query() {
    let db = Database::open("", Default::default()).unwrap();
    let session = db.session(Default::default()).unwrap();
    let arg = ("x", ScalarValue::Int64(7));
    for params in [&[][..], &[arg.clone(), arg], &[("", ScalarValue::Int64(0))]] {
        let err = session.query("SELECT $x", params).err().unwrap();
        assert_eq!(err.code, ErrorCode::InvalidSql);
    }
    let text = ScalarValue::Utf8("it's $x".into());
    let null = ScalarValue::Null(DataType::Int64);
    let mut stream = session
        .query(
            "SELECT $x, '$x', $n, $x -- $ignored",
            &[("x", text.clone()), ("n", null.clone())],
        )
        .unwrap();
    assert_eq!(
        stream.next_batch().unwrap().unwrap().get_row(0),
        [text.clone(), ScalarValue::Utf8("$x".into()), null, text]
    );
    assert!(stream.next_batch().unwrap().is_none());
    assert_released(&stream);
}

#[test]
fn csv_leading_zero_minute_timestamp_and_partial_insert_end_to_end() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open("", Default::default()).unwrap();
    let session = db.session(Default::default()).unwrap();
    let run_rows = |sql: &str| -> Vec<Vec<ScalarValue>> {
        let mut stream = session.query(sql, &[]).unwrap();
        let mut out = Vec::new();
        while let Some(batch) = stream.next_batch().unwrap() {
            for r in 0..batch.num_rows {
                out.push(batch.get_row(r));
            }
        }
        out
    };

    // 1. Schema-less CSV > 8,192 rows followed by '02139' fails instead of silently reading 2139.
    let zz = dir.path().join("zz.csv");
    let mut body = String::from("zip\n");
    for n in 10_000..=20_000 {
        body.push_str(&format!("{n}\n"));
    }
    body.push_str("02139\n");
    std::fs::write(&zz, body).unwrap();
    let zz_path = zz.to_string_lossy();
    let mut stream = session
        .query(
            &format!("SELECT typeof(zip), min(zip) FROM '{zz_path}' GROUP BY 1"),
            &[],
        )
        .unwrap();
    let err = loop {
        match stream.next_batch() {
            Ok(Some(_)) => continue,
            Ok(None) => panic!("expected error for leading-zero code outside sample window"),
            Err(e) => break e,
        }
    };
    assert!(
        err.message.contains("zz.csv")
            && err.message.contains("at line 10003")
            && err.message.contains("02139"),
        "{err}"
    );
    let rows = run_rows(&format!(
        "SELECT min(zip) FROM read_csv('{zz_path}', types => {{'zip': 'VARCHAR'}})"
    ));
    assert_eq!(rows, vec![vec![ScalarValue::Utf8("02139".into())]]);

    // 2. CSV COPY into TIMESTAMP / TIMESTAMPTZ accepts 'YYYY-MM-DD HH:MM' without seconds.
    let ts_csv = dir.path().join("ts.csv");
    std::fs::write(&ts_csv, "a,b\n2024-01-02 03:04,2024-01-02 11:04+08:00\n").unwrap();
    run_rows("CREATE TEMP TABLE ts_t (a TIMESTAMP, b TIMESTAMPTZ)");
    run_rows(&format!("COPY ts_t FROM '{}'", ts_csv.to_string_lossy()));
    let expected = run_rows("SELECT CAST('2024-01-02 03:04' AS TIMESTAMP)");
    let loaded = run_rows("SELECT a, b FROM ts_t");
    assert_eq!(
        loaded,
        vec![vec![expected[0][0].clone(), expected[0][0].clone()]]
    );

    // 3. Partial-column INSERT auto-pads nullable columns with NULL and rejects missing NOT NULL.
    run_rows("CREATE TEMP TABLE part_t (a INT NOT NULL, b VARCHAR, c INT)");
    run_rows("INSERT INTO part_t (a) VALUES (1)");
    run_rows("INSERT INTO part_t (c, a) SELECT 9, 2");
    let rows = run_rows("SELECT a, b, c FROM part_t ORDER BY a");
    assert_eq!(
        rows,
        vec![
            vec![
                ScalarValue::Int32(1),
                ScalarValue::Null(DataType::Utf8),
                ScalarValue::Null(DataType::Int32),
            ],
            vec![
                ScalarValue::Int32(2),
                ScalarValue::Null(DataType::Utf8),
                ScalarValue::Int32(9),
            ],
        ]
    );
    let missing_err = session
        .query("INSERT INTO part_t (b) VALUES ('x')", &[])
        .err()
        .unwrap();
    assert_eq!(missing_err.code, ErrorCode::InvalidSql);
    assert!(
        missing_err.message.contains("non-nullable") && missing_err.message.contains("a"),
        "{missing_err}"
    );
}
