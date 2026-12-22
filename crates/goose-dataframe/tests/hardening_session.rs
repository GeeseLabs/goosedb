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
