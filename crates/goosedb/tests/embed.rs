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

    let arrow_stream: ArrowArrayStream = session
        .query("SELECT 7 AS n", &[])
        .unwrap()
        .into_arrow_c_stream()
        .unwrap();
    drop(arrow_stream);

    let ro = db
        .session(SessionOptions::new().with_read_only(true))
        .unwrap();
    let err: Exn<Error> = ro
        .query("CREATE TEMP TABLE blocked AS SELECT 1 AS x", &[])
        .err()
        .expect("read-only session must reject writes");
    assert_eq!(err.code, ErrorCode::AccessDenied, "{err:?}");
    assert_eq!(
        ro.query("SELECT (", &[]).err().unwrap().code,
        ErrorCode::InvalidSql
    );
    assert!(
        err.message.to_ascii_lowercase().contains("read-only"),
        "{err:?}"
    );
}

#[test]
fn batch_registration_is_atomic_budgeted_and_session_local() -> Result<()> {
    let db = Database::open(":memory:", Default::default())?;
    let s = db.session(Default::default())?;
    let batch = db
        .query("SELECT x FROM range(3) t(x)", &[])?
        .next_batch()?
        .unwrap();
    let other = db.query("SELECT 'a' AS x", &[])?.next_batch()?.unwrap();
    s.register(" nums ", [batch.clone(), batch.clone()])?;
    assert!(db.query("SELECT * FROM nums", &[]).is_err());
    assert!(s.register(" ", [batch.clone()]).is_err());
    assert!(s.register("nums", []).is_err());
    assert_eq!(
        s.register("nums", [batch.clone(), other]).unwrap_err().code,
        ErrorCode::TypeMismatch
    );
    let count = s
        .query("SELECT count(*) FROM nums", &[])?
        .next_batch()?
        .unwrap();
    assert_eq!(count.get_row(0), [ScalarValue::Int64(6)]);
    // Batches with identical layout but different ColumnIds (e.g. query-produced vs manual)
    // must be accepted by register.
    let mut unbound_fields = batch.schema.fields.clone();
    for field in &mut unbound_fields {
        field.id = None;
    }
    let unbound_batch = RowVector::new(
        std::sync::Arc::new(Schema::new(unbound_fields)),
        batch.columns.clone(),
    )
    .unwrap();
    assert_ne!(batch.schema, unbound_batch.schema);
    assert!(batch.schema.same_layout(&unbound_batch.schema));
    s.register("mixed_ids", [batch.clone(), unbound_batch])?;
    let mixed_count = s
        .query("SELECT count(*) FROM mixed_ids", &[])?
        .next_batch()?
        .unwrap();
    assert_eq!(mixed_count.get_row(0), [ScalarValue::Int64(6)]);
    let limited = db.session(SessionOptions::new().with_memory_limit_bytes(1))?;
    assert_eq!(
        limited
            .register("nums", std::iter::once(batch))
            .unwrap_err()
            .code,
        ErrorCode::MemoryLimitExceeded
    );
    Ok(())
}
