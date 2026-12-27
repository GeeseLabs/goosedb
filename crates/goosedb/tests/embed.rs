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
use goosedb::types::DataType;
use goosedb::types::ErrorCode;
use goosedb::types::Exn;
use goosedb::types::Field;
use goosedb::types::LocationPolicy;
use goosedb::types::RowVector;
use goosedb::types::ScalarValue;
use goosedb::types::Schema;
use goosedb::types::Vector;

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
        field.id = Default::default();
    }
    let unbound_batch = RowVector::new(
        std::sync::Arc::new(Schema::new(unbound_fields.into_vec())),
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

#[test]
fn non_exhaustive_public_types_and_schema_constructors_work_externally() -> Result<()> {
    let schema = Schema::from_fields([Field::non_null("id", DataType::Int64)])
        .with_field(Field::nullable("label", DataType::Utf8));
    assert_eq!(schema.len(), 2);
    assert_eq!(schema.field(0).name(), "id");
    assert_eq!(schema.field(0).data_type(), &DataType::Int64);
    assert!(!schema.field(0).is_nullable());
    assert!(schema.field(1).is_nullable());

    let ids = Vector::from_scalars(
        &DataType::Int64,
        &[ScalarValue::Int64(1), ScalarValue::Int64(2)],
    )
    .unwrap();
    let labels = Vector::from_scalars(
        &DataType::Utf8,
        &[
            ScalarValue::Utf8("a".into()),
            ScalarValue::Null(DataType::Utf8),
        ],
    )
    .unwrap();
    let batch = RowVector::new(std::sync::Arc::new(schema), vec![ids, labels]).unwrap();

    let policy = LocationPolicy::confined(Vec::new());
    let db = Database::open(
        ":memory:",
        DatabaseOptions::new().with_location_policy(policy),
    )?;
    let session = db.session(SessionOptions::default())?;
    session.register("items", [batch])?;
    let row = session
        .query("SELECT id, label FROM items ORDER BY id", &[])?
        .next_batch()?
        .unwrap()
        .get_row(0);

    // Exhaustive external matches require a wildcard arm for #[non_exhaustive] enums.
    let id_val = match &row[0] {
        ScalarValue::Int64(n) => *n,
        _ => panic!("unexpected scalar: {:?}", row[0]),
    };
    assert_eq!(id_val, 1);

    let type_tag = match row[1].data_type() {
        DataType::Utf8 => "utf8",
        _ => "other",
    };
    assert_eq!(type_tag, "utf8");

    let code_label = match ErrorCode::CommitUnknown {
        ErrorCode::CommitUnknown => "commit_unknown",
        _ => "other",
    };
    assert_eq!(code_label, "commit_unknown");
    assert!(!ErrorCode::CommitUnknown.is_retryable());
    Ok(())
}

#[test]
fn converged_workspace_methods_accept_toml_and_json_and_reject_yaml_or_engine_limits() -> Result<()>
{
    let db = Database::open(
        ":memory:",
        DatabaseOptions::new().with_workspace("[defaults]\ncatalog = \"sample.tpch\"\n"),
    )?;
    let session = db.session(SessionOptions::default())?;
    let count = session
        .query("SELECT COUNT(*) FROM region", &[])?
        .next_batch()?
        .unwrap();
    assert_eq!(count.get_row(0), [ScalarValue::Int64(5)]);

    // In-memory JSON object payload works via Session::set_workspace.
    session.set_workspace(
        r#"{"defaults":{"catalog":"sample.tpch","read_only":true},"limits":{"timeout":"10s"}}"#,
    )?;
    assert_eq!(session.current_catalog().as_deref(), Some("sample"));
    assert_eq!(session.current_namespace().as_deref(), Some("tpch"));

    // YAML and removed engine fields are rejected without disturbing active workspace state.
    for invalid in [
        "version: 1\ndefaults:\n  catalog: sample.tpch\n",
        "[defaults]\nstage_execution_mode = \"batch\"\n",
        "[defaults]\ntimezone = \"UTC\"\n",
        "[limits]\nmax_inflight_reads = 4\n",
        "[limits]\nmax_recursion_depth = 100\n",
        "[limits]\nmax_cell_input_rows = 100\n",
        "[limits]\nmax_cell_input = \"16 MiB\"\n",
    ] {
        assert!(
            session.set_workspace(invalid).is_err(),
            "expected error for: {invalid}"
        );
    }
    assert_eq!(
        session
            .query("SELECT COUNT(*) FROM region", &[])?
            .next_batch()?
            .unwrap()
            .get_row(0),
        [ScalarValue::Int64(5)]
    );
    Ok(())
}
