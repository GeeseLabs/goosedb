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

use std::sync::Arc;

use goose_dataframe::Database;
use goose_distributed::test_utils::ext::OperatorMetricsTestExt;
use goose_exec::ExecutionConfig;
use goose_exec::FastPath;
use goose_exec::FastPathSet;
use goose_exec::OperatorMetrics;
use goose_exec::test_utils::operators::hash_join::HashJoinTable;
use goose_exec::test_utils::operators::hash_join::JoinProbeScratch;
use goose_exec::test_utils::operators::hash_join::ProbeSpec;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::col_ref;
use goose_session::SessionContext;
use goose_test_utils::fixtures::row_batch;
use goose_vector::RowVector;

fn query_rows(db: &Arc<Database>, sql: &str) -> Vec<Vec<ScalarValue>> {
    let stream = db
        .query(sql, &[])
        .unwrap_or_else(|e| panic!("SQL failed ({sql}): {e}"));
    let (batches, _) = stream
        .collect_with_profile()
        .unwrap_or_else(|e| panic!("collect failed ({sql}): {e}"));
    let mut rows = Vec::new();
    for batch in &batches {
        let dense = batch.compact();
        for r in 0..dense.num_rows {
            rows.push(
                dense
                    .columns
                    .iter()
                    .map(|c| c.get_scalar(r))
                    .collect::<Vec<_>>(),
            );
        }
    }
    rows
}

fn make_db(num_drivers: usize, batch_size: usize, fused: bool) -> Arc<Database> {
    let disabled = if fused {
        FastPathSet::default()
    } else {
        FastPathSet::default().with(FastPath::JoinSetOpDedup)
    };
    let cfg = ExecutionConfig::default()
        .with_num_drivers(num_drivers)
        .with_batch_size(batch_size)
        .with_disabled_fast_paths(disabled);
    Database::from_context(SessionContext::with_config(cfg))
}

/// Checks the fused path on one and four drivers, and the generic semi/anti join plus hash
/// aggregate it replaces.
fn assert_sql_eq(sql: &str, expected: &[Vec<ScalarValue>]) {
    for (drivers, batch_size, fused) in [(1, 8, true), (4, 64, true), (4, 64, false)] {
        let db = make_db(drivers, batch_size, fused);
        let actual = query_rows(&db, sql);
        assert_eq!(
            actual, expected,
            "mismatch for drivers={drivers} batch_size={batch_size} fused={fused} sql={sql}"
        );
    }
}

#[test]
fn set_op_dense_int_and_duplicates() {
    assert_sql_eq(
        "SELECT COUNT(*) FROM (
            SELECT value FROM generate_series(1, 50000) t(value)
            INTERSECT
            SELECT value FROM generate_series(1, 100000, 2) t1(value)
        )",
        &[vec![ScalarValue::Int64(25_000)]],
    );
    assert_sql_eq(
        "SELECT COUNT(*) FROM (
            SELECT value FROM generate_series(1, 50000) t(value)
            EXCEPT
            SELECT value FROM generate_series(1, 100000, 2) t1(value)
        )",
        &[vec![ScalarValue::Int64(25_000)]],
    );
    // Duplicate-heavy left and right inputs.
    assert_sql_eq(
        "SELECT COUNT(*) FROM (
            SELECT value % 20000 AS v FROM generate_series(1, 80000) t(value)
            INTERSECT
            SELECT value % 25000 AS v FROM generate_series(1, 50000, 2) t1(value)
        )",
        &[vec![ScalarValue::Int64(10_000)]],
    );
    assert_sql_eq(
        "SELECT COUNT(*) FROM (
            SELECT value % 20000 AS v FROM generate_series(1, 80000) t(value)
            EXCEPT
            SELECT value FROM generate_series(1, 20000, 2) t1(value)
        )",
        &[vec![ScalarValue::Int64(10_000)]],
    );
}

#[test]
fn set_op_except_overflow_and_root_output() {
    // Left has duplicates both below right's min and above right's max.
    assert_sql_eq(
        "SELECT v FROM (
            VALUES (-10), (-10), (0), (1), (1), (2), (2), (3), (100), (100), (200)
        ) a(v)
        EXCEPT
        SELECT v FROM (VALUES (1), (3)) b(v)
        ORDER BY v",
        &[
            vec![ScalarValue::Int64(-10)],
            vec![ScalarValue::Int64(0)],
            vec![ScalarValue::Int64(2)],
            vec![ScalarValue::Int64(100)],
            vec![ScalarValue::Int64(200)],
        ],
    );
    // Larger overflow set with duplicates across parallel drivers.
    assert_sql_eq(
        "SELECT COUNT(*) FROM (
            SELECT (value % 5000) - 2500 AS v FROM generate_series(1, 20000) t(value)
            EXCEPT
            SELECT value FROM generate_series(-100, 100) t1(value)
        )",
        &[vec![ScalarValue::Int64(5_000 - 201)]],
    );
    // Root INTERSECT without outer COUNT(*) returns distinct rows directly.
    assert_sql_eq(
        "SELECT v FROM (VALUES (5), (5), (2), (2), (9)) a(v)
         INTERSECT
         SELECT v FROM (VALUES (2), (2), (9), (11)) b(v)
         ORDER BY v",
        &[vec![ScalarValue::Int64(2)], vec![ScalarValue::Int64(9)]],
    );
}

#[test]
fn set_op_null_semantics_and_null_only_build() {
    let null_i64 = ScalarValue::Null(DataType::Int64);
    // NULL on both sides: matches once in INTERSECT, removed in EXCEPT.
    assert_sql_eq(
        "SELECT v FROM (VALUES (1), (1), (2), (NULL), (NULL)) a(v)
         INTERSECT
         SELECT v FROM (VALUES (1), (NULL), (3)) b(v)
         ORDER BY v NULLS LAST",
        &[vec![ScalarValue::Int64(1)], vec![null_i64.clone()]],
    );
    assert_sql_eq(
        "SELECT v FROM (VALUES (1), (1), (2), (NULL), (NULL)) a(v)
         EXCEPT
         SELECT v FROM (VALUES (1), (NULL), (3)) b(v)
         ORDER BY v NULLS LAST",
        &[vec![ScalarValue::Int64(2)]],
    );
    // NULL on left only: emitted once in EXCEPT, dropped in INTERSECT.
    assert_sql_eq(
        "SELECT v FROM (VALUES (1), (1), (2), (NULL), (NULL)) a(v)
         EXCEPT
         SELECT v FROM (VALUES (1), (3)) b(v)
         ORDER BY v NULLS LAST",
        &[vec![ScalarValue::Int64(2)], vec![null_i64.clone()]],
    );
    assert_sql_eq(
        "SELECT v FROM (VALUES (1), (NULL), (NULL)) a(v)
         INTERSECT
         SELECT v FROM (VALUES (1), (3)) b(v)
         ORDER BY v NULLS LAST",
        &[vec![ScalarValue::Int64(1)]],
    );
    // Build side contains ONLY NULLs (Storage::NullOnly).
    assert_sql_eq(
        "SELECT v FROM (VALUES (1), (2), (NULL), (NULL)) a(v)
         INTERSECT
         SELECT v FROM (VALUES (NULL::BIGINT), (NULL::BIGINT)) b(v)
         ORDER BY v NULLS LAST",
        &[vec![null_i64.clone()]],
    );
    assert_sql_eq(
        "SELECT v FROM (VALUES (1), (1), (2), (NULL), (NULL)) a(v)
         EXCEPT
         SELECT v FROM (VALUES (NULL::BIGINT)) b(v)
         ORDER BY v NULLS LAST",
        &[vec![ScalarValue::Int64(1)], vec![ScalarValue::Int64(2)]],
    );
    assert_sql_eq(
        "SELECT v FROM (VALUES (1), (2)) a(v)
         INTERSECT
         SELECT v FROM (VALUES (NULL::BIGINT)) b(v)",
        &[],
    );
}

#[test]
fn set_op_empty_sparse_multicolumn_strings_and_all_semantics() {
    let null_i64 = ScalarValue::Null(DataType::Int64);
    let null_str = ScalarValue::Null(DataType::Utf8);

    // Empty right / empty left.
    assert_sql_eq(
        "SELECT v FROM (VALUES (1), (2)) a(v)
         INTERSECT
         SELECT v FROM (VALUES (1)) b(v) WHERE false",
        &[],
    );
    assert_sql_eq(
        "SELECT v FROM (VALUES (1), (1), (2), (NULL), (NULL)) a(v)
         EXCEPT
         SELECT v FROM (VALUES (1)) b(v) WHERE false
         ORDER BY v NULLS LAST",
        &[
            vec![ScalarValue::Int64(1)],
            vec![ScalarValue::Int64(2)],
            vec![null_i64.clone()],
        ],
    );
    assert_sql_eq(
        "SELECT v FROM (VALUES (1)) a(v) WHERE false
         EXCEPT
         SELECT v FROM (VALUES (1)) b(v)",
        &[],
    );

    // Sparse Int64 domain exceeding bitset span -> DomainU64 lookup path.
    assert_sql_eq(
        "SELECT COUNT(*) FROM (
            SELECT (value % 4000) * 1000000000 AS v FROM generate_series(1, 12000) t(value)
            INTERSECT
            SELECT value * 1000000000 AS v FROM generate_series(0, 8000, 2) t1(value)
        )",
        &[vec![ScalarValue::Int64(2_000)]],
    );
    assert_sql_eq(
        "SELECT COUNT(*) FROM (
            SELECT (value % 4000) * 1000000000 AS v FROM generate_series(1, 12000) t(value)
            EXCEPT
            SELECT value * 1000000000 AS v FROM generate_series(0, 8000, 2) t1(value)
        )",
        &[vec![ScalarValue::Int64(2_000)]],
    );

    // Multi-column with NULLs and duplicates.
    assert_sql_eq(
        "SELECT a, b FROM (
            VALUES (1, 'x'), (1, 'x'), (2, NULL), (2, NULL), (NULL, 'y'), (NULL, NULL), (NULL, NULL)
        ) l(a, b)
         INTERSECT
         SELECT a, b FROM (
            VALUES (1, 'x'), (2, NULL), (NULL, NULL), (3, 'z')
        ) r(a, b)
         ORDER BY a NULLS LAST, b NULLS LAST",
        &[
            vec![ScalarValue::Int64(1), ScalarValue::Utf8("x".into())],
            vec![ScalarValue::Int64(2), null_str.clone()],
            vec![null_i64.clone(), null_str.clone()],
        ],
    );
    assert_sql_eq(
        "SELECT a, b FROM (
            VALUES (1, 'x'), (1, 'x'), (2, NULL), (NULL, 'y'), (NULL, 'y'), (NULL, NULL)
        ) l(a, b)
         EXCEPT
         SELECT a, b FROM (
            VALUES (1, 'x'), (2, NULL), (NULL, NULL)
        ) r(a, b)
         ORDER BY a NULLS LAST, b NULLS LAST",
        &[vec![null_i64.clone(), ScalarValue::Utf8("y".into())]],
    );

    // Chained 3-way INTERSECT / EXCEPT and LIMIT.
    assert_sql_eq(
        "SELECT value FROM generate_series(1, 2000) t(value)
         INTERSECT
         SELECT value FROM generate_series(1, 4000, 2) t1(value)
         INTERSECT
         SELECT value FROM generate_series(1, 4000, 3) t2(value)
         ORDER BY value
         LIMIT 4",
        &[
            vec![ScalarValue::Int64(1)],
            vec![ScalarValue::Int64(7)],
            vec![ScalarValue::Int64(13)],
            vec![ScalarValue::Int64(19)],
        ],
    );

    // Bag semantics: INTERSECT ALL and EXCEPT ALL preserve multiplicities including NULLs.
    assert_sql_eq(
        "SELECT v FROM (VALUES (1), (1), (1), (2), (NULL), (NULL)) a(v)
         INTERSECT ALL
         SELECT v FROM (VALUES (1), (1), (NULL)) b(v)
         ORDER BY v NULLS LAST",
        &[
            vec![ScalarValue::Int64(1)],
            vec![ScalarValue::Int64(1)],
            vec![null_i64.clone()],
        ],
    );
    assert_sql_eq(
        "SELECT v FROM (VALUES (1), (1), (1), (2), (NULL), (NULL)) a(v)
         EXCEPT ALL
         SELECT v FROM (VALUES (1), (1), (NULL)) b(v)
         ORDER BY v NULLS LAST",
        &[
            vec![ScalarValue::Int64(1)],
            vec![ScalarValue::Int64(2)],
            vec![null_i64],
        ],
    );
}

#[test]
fn set_op_profile_uses_fused_dedup_step() {
    fn has_operator(node: &goose_exec::ExecutionProfileNode, needle: &str) -> bool {
        node.operator.contains(needle) || node.children.iter().any(|c| has_operator(c, needle))
    }

    let db = make_db(4, 64, true);
    for (sql, join_label) in [
        (
            "SELECT COUNT(*) FROM (
                SELECT value FROM generate_series(1, 2000) t(value)
                INTERSECT
                SELECT value FROM generate_series(1, 4000, 2) t1(value)
            )",
            "HashJoinExec (LeftSemi, dedup)",
        ),
        (
            "SELECT COUNT(*) FROM (
                SELECT value FROM generate_series(1, 2000) t(value)
                EXCEPT
                SELECT value FROM generate_series(1, 4000, 2) t1(value)
            )",
            "HashJoinExec (LeftAnti, dedup)",
        ),
    ] {
        let (_, profile) = db
            .query(sql, &[])
            .expect("query")
            .collect_with_profile()
            .expect("collect");
        let root = profile.root.as_ref().expect("profile root");
        assert!(
            has_operator(root, "fused set-op dedup"),
            "expected fused set-op dedup in profile for {sql}, got: {root:#?}"
        );
        assert!(
            has_operator(root, join_label),
            "expected {join_label} in profile for {sql}, got: {root:#?}"
        );
    }
}

#[test]
fn hash_join_null_safe_existence_bitset_uses_int_bitset_and_handles_nulls() {
    let field = Field::new("k", DataType::Int64, true);
    let schema = Arc::new(Schema::new(vec![field.clone()]));
    let key_expr = col_ref(&field);
    let build = row_batch(
        &schema,
        &[vec![
            ScalarValue::Int64(10),
            ScalarValue::Int64(20),
            ScalarValue::Null(DataType::Int64),
        ]],
    );
    let probe = row_batch(
        &schema,
        &[vec![
            ScalarValue::Int64(10),
            ScalarValue::Int64(15),
            ScalarValue::Null(DataType::Int64),
        ]],
    );

    for (join_type, expected) in [
        (
            JoinType::LeftSemi,
            vec![ScalarValue::Int64(10), ScalarValue::Null(DataType::Int64)],
        ),
        (JoinType::LeftAnti, vec![ScalarValue::Int64(15)]),
    ] {
        let fast_paths = goose_exec::FastPathSwitches::default();
        let table = HashJoinTable::build_with_spec(
            vec![build.clone()],
            goose_exec::test_utils::operators::hash_join::HashJoinBuildSpec {
                build_schema: Arc::clone(&schema),
                build_key_exprs: std::slice::from_ref(&key_expr),
                join_type,
                right_output_indices: Some(&[]),
                metrics: OperatorMetrics::new_join(),
                drivers: 2,
                memory_pool: None,
                null_equals_null: &[true],
                fast_paths: &fast_paths,
            },
            None,
        )
        .expect("build null-safe existence bitset");
        let index = table.index.as_ref().expect("index");
        assert!(
            index.int_bitset_info().is_some(),
            "null-safe LeftSemi/LeftAnti should use IntBitset fast path"
        );
        let mut scratch = JoinProbeScratch::default();
        let spec = ProbeSpec {
            probe_keys: std::slice::from_ref(&key_expr),
            residual_filter: None,
            output_schema: &schema,
            output_projection: None,
            batch_size: 1024,
        };
        let mut out: Vec<RowVector> = Vec::new();
        table
            .probe_with_scratch(&probe, &spec, &mut scratch, |b| {
                out.push(b);
                Ok(())
            })
            .expect("probe null-safe existence bitset");
        let got: Vec<ScalarValue> = out
            .iter()
            .flat_map(|b| {
                let d = b.compact();
                (0..d.num_rows).map(move |r| d.columns[0].get_scalar(r))
            })
            .collect();
        assert_eq!(got, expected, "mismatch for {join_type:?}");
    }
}
