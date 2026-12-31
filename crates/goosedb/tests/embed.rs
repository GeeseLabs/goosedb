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

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::path::PathBuf;

use goosedb::Database;
use goosedb::DatabaseOptions;
use goosedb::Error;
use goosedb::ExecutionProgressSnapshot;
use goosedb::IntoParam;
use goosedb::Query;
use goosedb::QueryStream;
use goosedb::Result;
use goosedb::Row;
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
use goosedb::types::VariantValue;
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

struct TempDirGuard(PathBuf);

impl TempDirGuard {
    fn new(tag: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("goosedb-embed-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("create temp test dir");
        Self(dir)
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn in_memory_open_default_and_default_session_work_without_boilerplate() -> Result<()> {
    let mem = Database::in_memory()?;
    let answer: i64 = mem.sql("SELECT 40 + 2").scalar()?;
    assert_eq!(answer, 42);

    let sample = Database::open_default("sample://tpch")?;
    let regions: i64 = sample.sql("SELECT COUNT(*) FROM region").scalar()?;
    assert_eq!(regions, 5);

    let mem_by_uri = Database::open_default(":memory:")?;
    assert_eq!(mem_by_uri.sql("SELECT 7").scalar::<i64>()?, 7);

    let dir = TempDirGuard::new("open-default");
    std::fs::write(dir.0.join("items.csv"), "id,name\n1,alpha\n2,beta\n").expect("write csv");
    let local = Database::open_default(&dir.0)?;
    let rows = local
        .sql("SELECT id, name FROM items ORDER BY id")
        .collect_rows()?;
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].get::<i64>("id")?, 1);
    assert_eq!(rows[0].get::<String>("name")?, "alpha");
    assert_eq!(rows[1].get::<i64>(0)?, 2);
    assert_eq!(rows[1].get::<String>(1)?, "beta");

    let session = mem.default_session()?;
    session
        .sql("CREATE TEMP TABLE notes (id BIGINT, body VARCHAR)")
        .execute()?
        .collect_batches()?;
    session
        .sql("INSERT INTO notes VALUES ($id, $body)")
        .bind("id", 9_i64)
        .bind("body", "kept in session")
        .execute()?
        .collect_batches()?;
    assert_eq!(
        session
            .sql("SELECT body FROM notes WHERE id = $1")
            .param(9_i64)
            .scalar::<String>()?,
        "kept in session"
    );

    #[cfg(unix)]
    {
        use std::ffi::OsStr;
        use std::os::unix::ffi::OsStrExt;
        let bad_path = OsStr::from_bytes(b"/tmp/invalid-\xff-utf8");
        let err = Database::open_default(bad_path).err().expect("non-utf8");
        assert_eq!(err.code, ErrorCode::InvalidSql);
    }

    Ok(())
}

#[test]
fn native_into_param_binding_covers_primitives_strings_bytes_options_and_scalars() -> Result<()> {
    let db = Database::in_memory()?;
    let session = db.default_session()?;

    let owned_str = String::from("owned");
    let owned_bytes = vec![0x01_u8, 0x02, 0x03];
    let array_bytes = [0xaa_u8, 0xbb];
    let array_bytes_ref: &[u8; 2] = &array_bytes;
    let raw_scalar = ScalarValue::Int64(999);
    let variant: VariantValue = session
        .sql(r#"SELECT PARSE_JSON('{"ok":true,"n":7}')"#)
        .scalar()?;

    let q: Query<'_> = session
        .sql(
            "SELECT $b, $i8, $i16, $i32, $i64, $u8, $u16, $u32, $u64, $f32, $f64, \
             $str, $string, $string_ref, $cow_s, $bytes, $vec_b, $vec_ref, $arr_b, $arr_ref, \
             $cow_b, $opt_some, $scalar, $scalar_ref, $var, $var_ref",
        )
        .bind("b", true)
        .bind("i8", -8_i8)
        .bind("i16", -16_i16)
        .bind("i32", -32_i32)
        .bind("i64", -64_i64)
        .bind("u8", 8_u8)
        .bind("u16", 16_u16)
        .bind("u32", 32_u32)
        .bind("u64", u64::MAX)
        .bind("f32", -0.0_f32)
        .bind("f64", 1.25_f64)
        .bind("str", "slice")
        .bind("string", owned_str.clone())
        .bind("string_ref", &owned_str)
        .bind("cow_s", Cow::Borrowed("cow-str"))
        .bind("bytes", b"\xde\xad".as_slice())
        .bind("vec_b", owned_bytes.clone())
        .bind("vec_ref", &owned_bytes)
        .bind("arr_b", array_bytes)
        .bind("arr_ref", array_bytes_ref)
        .bind("cow_b", Cow::<[u8]>::Owned(vec![0xff_u8]))
        .bind("opt_some", Some(123_i64))
        .bind("scalar", raw_scalar.clone())
        .bind("scalar_ref", &raw_scalar)
        .bind("var", variant.clone())
        .bind("var_ref", &variant);

    let row = q.one()?;
    assert_eq!(row.len(), 26);
    assert!(!row.is_empty());
    assert!(row.get::<bool>(0)?);
    assert_eq!(row.get::<i8>(1)?, -8_i8);
    assert_eq!(row.get::<i16>(2)?, -16_i16);
    assert_eq!(row.get::<i32>(3)?, -32_i32);
    assert_eq!(row.get::<i64>(4)?, -64_i64);
    assert_eq!(row.get::<u8>(5)?, 8_u8);
    assert_eq!(row.get::<u16>(6)?, 16_u16);
    assert_eq!(row.get::<u32>(7)?, 32_u32);
    assert_eq!(row.get::<u64>(8)?, u64::MAX);
    assert_eq!(row.get::<f32>(9)?.to_bits(), (-0.0_f32).to_bits());
    assert_eq!(row.get::<f64>(10)?.to_bits(), 1.25_f64.to_bits());
    assert_eq!(row.get::<String>(11)?, "slice");
    assert_eq!(row.get::<String>(12)?, "owned");
    assert_eq!(row.get::<String>(13)?, "owned");
    assert_eq!(row.get::<String>(14)?, "cow-str");
    assert_eq!(row.get::<Vec<u8>>(15)?, vec![0xde, 0xad]);
    assert_eq!(row.get::<Vec<u8>>(16)?, vec![0x01, 0x02, 0x03]);
    assert_eq!(row.get::<Vec<u8>>(17)?, vec![0x01, 0x02, 0x03]);
    assert_eq!(row.get::<Vec<u8>>(18)?, vec![0xaa, 0xbb]);
    assert_eq!(row.get::<Vec<u8>>(19)?, vec![0xaa, 0xbb]);
    assert_eq!(row.get::<Vec<u8>>(20)?, vec![0xff]);
    assert_eq!(row.get::<Option<i64>>(21)?, Some(123));
    assert_eq!(row.get::<ScalarValue>(22)?, ScalarValue::Int64(999));
    assert_eq!(row.get::<i64>(23)?, 999);
    assert_eq!(row.get::<VariantValue>(24)?.as_bytes(), variant.as_bytes());
    assert_eq!(row.get::<VariantValue>(25)?.as_bytes(), variant.as_bytes());

    // Typed Option::None preserves the exact SQL DataType in the output schema.
    let null_stream = session
        .sql("SELECT $ni AS ni, $ns AS ns, $nb AS nb, $nf AS nf, $nu AS nu")
        .bind("ni", None::<i64>)
        .bind("ns", None::<&str>)
        .bind("nb", None::<Vec<u8>>)
        .bind("nf", None::<bool>)
        .bind("nu", None::<ScalarValue>)
        .execute()?;
    assert_eq!(null_stream.schema().field(0).data_type(), &DataType::Int64);
    assert_eq!(null_stream.schema().field(1).data_type(), &DataType::Utf8);
    assert_eq!(null_stream.schema().field(2).data_type(), &DataType::Binary);
    assert_eq!(
        null_stream.schema().field(3).data_type(),
        &DataType::Boolean
    );
    assert_eq!(null_stream.schema().field(4).data_type(), &DataType::Null);

    let null_row = null_stream.one()?;
    assert!(null_row.is_null("ni")?);
    assert_eq!(null_row.get::<Option<i64>>("ni")?, None);
    assert_eq!(null_row.get::<Option<String>>("ns")?, None);
    assert_eq!(null_row.get::<Option<Vec<u8>>>("nb")?, None);
    assert_eq!(null_row.get::<Option<bool>>("nf")?, None);
    assert_eq!(null_row.get::<Option<ScalarValue>>("nu")?, None);
    assert_eq!(
        null_row.get::<ScalarValue>("ni")?,
        ScalarValue::Null(DataType::Int64)
    );

    // IntoParam can also be invoked directly as a trait method.
    assert_eq!(42_i64.into_param(), ScalarValue::Int64(42));
    assert_eq!(
        None::<String>.into_param(),
        ScalarValue::Null(DataType::Utf8)
    );

    Ok(())
}

#[test]
fn mixed_tuple_slice_map_and_chained_parameter_bindings_work() -> Result<()> {
    let db = Database::in_memory()?;
    let session = db.default_session()?;

    // Unit empty params.
    assert_eq!(db.query_with("SELECT 11", ())?.scalar::<i64>()?, 11);

    // Single-element and mixed-type multi-element tuples.
    assert_eq!(
        db.query_with("SELECT $1 * 2", (21_i64,))?.scalar::<i64>()?,
        42
    );
    let mixed = session
        .query_with(
            "SELECT $1 AS id, $2 AS name, $3 AS active, $4 AS payload, $5 AS note",
            (7_i64, "alice", true, b"\x01\x02".as_slice(), None::<String>),
        )?
        .one()?;
    assert_eq!(mixed.get::<i64>("id")?, 7);
    assert_eq!(mixed.get::<String>("name")?, "alice");
    assert!(mixed.get::<bool>("active")?);
    assert_eq!(mixed.get::<Vec<u8>>("payload")?, vec![1, 2]);
    assert_eq!(mixed.get::<Option<String>>("note")?, None);

    // Positional arrays, slices, and vecs.
    assert_eq!(
        db.query_with("SELECT $1 + $2", [10_i64, 32_i64])?
            .scalar::<i64>()?,
        42
    );
    let slice_vals: &[i64] = &[5, 6, 7];
    assert_eq!(
        session
            .query_with("SELECT $1 + $2 + $3", slice_vals)?
            .scalar::<i64>()?,
        18
    );
    let vec_vals = vec![3_i64, 4_i64];
    assert_eq!(
        session
            .query_with("SELECT $1 * $2", &vec_vals)?
            .scalar::<i64>()?,
        12
    );

    // Named arrays, slices, vecs, BTreeMap, and HashMap.
    assert_eq!(
        db.query_with("SELECT $a + $b", [("a", 20_i64), ("b", 22_i64)])?
            .scalar::<i64>()?,
        42
    );
    let named_slice: &[(&str, i64)] = &[("x", 3), ("y", 9)];
    assert_eq!(
        session
            .query_with("SELECT $x * $y", named_slice)?
            .scalar::<i64>()?,
        27
    );
    let mut btree = BTreeMap::new();
    btree.insert("p", "hello");
    btree.insert("q", "world");
    assert_eq!(
        db.query_with("SELECT $p || ' ' || $q", btree)?
            .scalar::<String>()?,
        "hello world"
    );
    let mut hash = HashMap::new();
    hash.insert(String::from("k"), 100_i64);
    assert_eq!(
        session.query_with("SELECT $k - 1", hash)?.scalar::<i64>()?,
        99
    );

    // Mixed chained .param(...), .params(...), and .bind(...).
    let combined = session
        .sql("SELECT $1 AS a, $2 AS b, $3 AS c, $4 AS d, $tag AS tag")
        .param(1_i64)
        .params((2_i64, "three"))
        .param(true)
        .bind("tag", "done")
        .one()?;
    assert_eq!(combined.get::<i64>("a")?, 1);
    assert_eq!(combined.get::<i64>("b")?, 2);
    assert_eq!(combined.get::<String>("c")?, "three");
    assert!(combined.get::<bool>("d")?);
    assert_eq!(combined.get::<String>("tag")?, "done");

    Ok(())
}

#[test]
fn result_collection_handles_selection_vectors_multi_batch_and_row_accessors() -> Result<()> {
    let db = Database::in_memory()?;

    // Filtered multi-batch query exercises SelectivityVector active_indices.
    let rows: Vec<Row> = db
        .sql("SELECT x, x * 2 AS doubled FROM range(0, $n) t(x) WHERE x % 2 = 0 ORDER BY x")
        .bind("n", 5000_i64)
        .collect_rows()?;
    assert_eq!(rows.len(), 2500);
    assert_eq!(rows[0].get::<i64>("x")?, 0);
    assert_eq!(rows[0].get::<i64>("doubled")?, 0);
    assert_eq!(rows[2499].get::<i64>(0)?, 4998);
    assert_eq!(rows[2499].get::<i64>(1)?, 9996);

    // Empty result returns empty vec / None.
    assert!(
        db.sql("SELECT x FROM range(0, 10) t(x) WHERE x > 100")
            .collect_rows()?
            .is_empty()
    );
    assert!(
        db.sql("SELECT x FROM range(0, 10) t(x) WHERE x > 100")
            .first_row()?
            .is_none()
    );

    // first_row returns the first active row from multi-row / multi-batch output.
    let first = db
        .sql("SELECT x FROM range(0, 10000) t(x) WHERE x >= 7000 ORDER BY x")
        .first_row()?
        .expect("at least one matching row");
    assert_eq!(first.get::<i64>("x")?, 7000);

    // Row accessors: index, &str, &String, value(), Index<usize>, values(), into_values().
    let row = db
        .sql("SELECT 10::BIGINT AS id, 'goosedb' AS label")
        .one()?;
    let col_name = String::from("label");
    assert_eq!(row.schema().len(), 2);
    assert_eq!(row[0], ScalarValue::Int64(10));
    assert_eq!(row.value(0)?, &ScalarValue::Int64(10));
    assert_eq!(row.value("label")?, &ScalarValue::Utf8("goosedb".into()));
    assert_eq!(row.get::<String>(&col_name)?, "goosedb");
    assert!(!row.is_null("id")?);
    assert_eq!(row.values().len(), 2);
    assert_eq!(
        row.into_values(),
        vec![ScalarValue::Int64(10), ScalarValue::Utf8("goosedb".into())]
    );

    // collect_batches and into_arrow_c_stream work directly on Query.
    let batches = db.sql("SELECT x FROM range(0, 5) t(x)").collect_batches()?;
    assert_eq!(batches.iter().map(RowVector::active_rows).sum::<usize>(), 5);
    let arrow_stream: ArrowArrayStream = db
        .sql("SELECT $n AS n")
        .bind("n", 7_i64)
        .into_arrow_c_stream()?;
    drop(arrow_stream);

    Ok(())
}

#[test]
fn ergonomic_helpers_report_structured_errors_on_cardinality_type_column_and_param_mistakes()
-> Result<()> {
    let db = Database::in_memory()?;

    // Cardinality errors on one() and scalar().
    let zero_one = db.sql("SELECT 1 WHERE FALSE").one().expect_err("0 rows");
    assert_eq!(zero_one.code, ErrorCode::InvalidRequest);

    let many_one = db
        .sql("SELECT x FROM range(0, 3) t(x)")
        .one()
        .expect_err(">1 rows in single batch");
    assert_eq!(many_one.code, ErrorCode::InvalidRequest);

    let multi_batch_one = db
        .sql("SELECT x FROM range(0, 20000) t(x)")
        .one()
        .expect_err(">1 rows across batches");
    assert_eq!(multi_batch_one.code, ErrorCode::InvalidRequest);

    let zero_scalar = db
        .sql("SELECT 1 WHERE FALSE")
        .scalar::<i64>()
        .expect_err("0 rows");
    assert_eq!(zero_scalar.code, ErrorCode::InvalidRequest);

    let two_cols = db
        .sql("SELECT 1, 2")
        .scalar::<i64>()
        .expect_err("2 columns");
    assert_eq!(two_cols.code, ErrorCode::InvalidRequest);

    // Type mismatch and non-optional NULL errors.
    let null_err = db
        .sql("SELECT CAST(NULL AS BIGINT)")
        .scalar::<i64>()
        .expect_err("null into i64");
    assert_eq!(null_err.code, ErrorCode::TypeMismatch);
    assert!(null_err.message.contains("NULL"), "{null_err:?}");

    let type_err = db
        .sql("SELECT 'text'")
        .scalar::<i64>()
        .expect_err("utf8 into i64");
    assert_eq!(type_err.code, ErrorCode::TypeMismatch);

    let width_err = db
        .sql("SELECT 42::BIGINT")
        .scalar::<i32>()
        .expect_err("i64 into i32");
    assert_eq!(width_err.code, ErrorCode::TypeMismatch);

    // Column lookup errors on Row.
    let row = db.sql("SELECT 1 AS a").one()?;
    assert_eq!(
        row.get::<i64>(5).err().unwrap().code,
        ErrorCode::InvalidRequest
    );
    assert_eq!(
        row.get::<i64>("missing").err().unwrap().code,
        ErrorCode::InvalidRequest
    );
    assert_eq!(row.value(1).err().unwrap().code, ErrorCode::InvalidRequest);
    assert_eq!(
        row.is_null("missing").err().unwrap().code,
        ErrorCode::InvalidRequest
    );

    // Parameter validation errors.
    assert_eq!(
        db.sql("SELECT $x")
            .bind("x", 1_i64)
            .bind("x", 2_i64)
            .execute()
            .err()
            .unwrap()
            .code,
        ErrorCode::InvalidSql
    );
    assert_eq!(
        db.sql("SELECT $1")
            .bind("1", 1_i64)
            .param(2_i64)
            .execute()
            .err()
            .unwrap()
            .code,
        ErrorCode::InvalidSql
    );
    assert_eq!(
        db.sql("SELECT 1")
            .bind("", 1_i64)
            .execute()
            .err()
            .unwrap()
            .code,
        ErrorCode::InvalidSql
    );
    assert_eq!(
        db.sql("SELECT $missing").execute().err().unwrap().code,
        ErrorCode::InvalidSql
    );

    // Read-only session rejects writes through the fluent API too.
    let ro = db.session(SessionOptions::new().with_read_only(true))?;
    assert_eq!(
        ro.sql("CREATE TEMP TABLE blocked AS SELECT 1")
            .execute()
            .err()
            .unwrap()
            .code,
        ErrorCode::AccessDenied
    );

    Ok(())
}
