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

use goosedb::Database;
use goosedb::DatabaseOptions;
use goosedb::Error;
use goosedb::ExecutionProgressSnapshot;
use goosedb::QueryStream;
use goosedb::Result;
use goosedb::Session;
use goosedb::SessionOptions;
use goosedb::types::ArrowArrayStream;
use goosedb::types::ErrorCode;
use goosedb::types::Exn;
use goosedb::types::RowVector;
use goosedb::types::ScalarValue;
use goosedb::types::Schema;

fn run_select_sum(
    session: &Session,
    upper: i64,
) -> Result<(Schema, Vec<RowVector>, ExecutionProgressSnapshot)> {
    let mut stream: QueryStream = session.query(
        "SELECT SUM(x) AS total FROM range(1, $upper) t(x)",
        &[("upper", ScalarValue::Int64(upper))],
    )?;
    let schema: Schema = stream.schema().clone();
    let mut batches = Vec::new();
    while let Some(batch) = stream.next_batch()? {
        batches.push(batch);
    }
    Ok((schema, batches, session.progress()))
}

#[test]
fn minimal_facade_is_self_contained_with_params_arrow_and_errors() {
    let db = Database::open(":memory:", DatabaseOptions::default()).unwrap();
    let session = db.session(SessionOptions::default()).unwrap();
    let (schema, batches, snapshot) = run_select_sum(&session, 11).unwrap();
    assert_eq!(schema.fields.len(), 1);
    assert_eq!(schema.fields[0].name, "total");
    assert_eq!(batches.iter().map(RowVector::active_rows).sum::<usize>(), 1);
    assert_eq!(snapshot.phase, "succeeded");

    let mut arrow_stream: ArrowArrayStream = session
        .query("SELECT 7 AS n", &[])
        .unwrap()
        .into_arrow_c_stream()
        .unwrap();
    if let Some(release) = arrow_stream.release {
        // SAFETY: `arrow_stream` was freshly exported by `into_arrow_c_stream` and is owned here.
        unsafe { release(&mut arrow_stream) };
    }

    let ro = db
        .session(SessionOptions {
            read_only: true,
            ..Default::default()
        })
        .unwrap();
    let err: Exn<Error> = ro
        .query("CREATE TEMP TABLE blocked AS SELECT 1 AS x", &[])
        .err()
        .expect("read-only session must reject writes");
    assert_eq!(err.code, ErrorCode::InvalidSql, "{err:?}");
    assert!(
        err.message.to_ascii_lowercase().contains("read-only"),
        "{err:?}"
    );
}
