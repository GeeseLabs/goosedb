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

use goose_exec::ExecutionConfig;
use goose_ir::ErrorCode;
use goose_ir::GlobalContext;
use goose_ir::runtime::SimRuntime;
use goose_optimizer::Optimizer;
use goose_optimizer::verify::Phase;
use goose_optimizer::verify::verify_plan;
use goose_session::SessionContext;
use goose_test_utils::run_slt_str;

#[test]
fn sql_3vl_decimal_lane_ir_iejoin_and_subquery_soundness_regressions() {
    let sim_ctx = GlobalContext::isolated()
        .env("GOOSE_VERIFY_EACH_RULE", "1")
        .simulation(SimRuntime::from_seed(42))
        .build();
    let _guard = sim_ctx.enter();
    let mut session = SessionContext::new_for_host(std::sync::Arc::clone(&sim_ctx));

    // Verify per-rule plan invariants (`verify_each = true`) on all optimizer/binder SQL cases.
    for sql in [
        "SELECT TYPEOF(NOT (NOT (CASE WHEN x > 0 THEN NULL END))) FROM (VALUES (1)) t(x)",
        "SELECT 1 WHERE NULL",
        "SELECT 1 FROM (SELECT 1 AS x WHERE FALSE) t HAVING TRUE",
        "SELECT (CASE WHEN RANDOM() < 0.5 THEN 1 ELSE 2 END, 0) NOT IN ((1, 0), (2, 0))",
        "SELECT a.id FROM (VALUES (1, 0), (2, 5)) a(id, denom) \
         LEFT JOIN (SELECT 1 AS y WHERE FALSE) b_empty ON 10 / a.denom < b_empty.y",
        "SELECT a.id FROM (VALUES (1, 10), (2, 20)) a(id, val) \
         LEFT JOIN (VALUES (1, 0), (2, 2)) b(id, denom) \
         ON EXISTS (SELECT 1 FROM (VALUES (1)) g(x) WHERE b.denom > 0) AND 10 / b.denom = a.val",
        "SELECT a.id, (SELECT COUNT(*) FROM (VALUES ('0'), ('10'), ('-5')) b(s) \
                       WHERE CAST(b.s AS INT) > 0 AND 100 / CAST(b.s AS INT) = a.target) \
         FROM (VALUES (1, 10), (2, 99)) a(id, target)",
        "SELECT a.id, (SELECT COUNT(*) FROM (VALUES (1, '0'), (1, '10')) b(id, s) \
                       INNER JOIN (VALUES (1)) c(id) \
                       ON b.id = c.id AND CAST(b.s AS INT) > 0 AND 100 / CAST(b.s AS INT) = a.target) \
         FROM (VALUES (1, 10), (2, 99)) a(id, target)",
        "SELECT (SELECT (sub.x = sub.y) AND (a.z = 0) \
                 FROM (SELECT u AS x, u AS y FROM (SELECT UUID() AS u) raw) sub) \
         FROM (VALUES (0)) a(z)",
    ] {
        let bound = (*session
            .query_logical_plan(sql)
            .unwrap_or_else(|e| panic!("{sql}: {e:?}")))
        .clone();
        verify_plan(&bound, Phase::Bound).unwrap_or_else(|e| panic!("bound {sql}: {e}"));
        let opt = Optimizer::new()
            .with_verify_each(true)
            .optimize(bound)
            .unwrap_or_else(|e| panic!("optimize {sql}: {e}"));
        verify_plan(&opt, Phase::Optimized).unwrap_or_else(|e| panic!("optimized {sql}: {e}"));
    }

    // 1. UnaryOp::Not & require_boolean DataType::Null coercion + ConstantFolding type invariant.
    // 2. CORR IEEE-754 NaN propagation vs finite zero-variance NULL.
    // 3(a). FusedAggPlan wide-decimal Mul128 (`0.5::DECIMAL(38,20) * 0.5::DECIMAL(38,20)`) and
    //       pre-addition Scale128 (`10^37 * 10` before opposite-sign cancellation).
    // 4. IEJoin fallible inequality guard & empty-side short-circuit.
    // 6. SubqueryDecorrelation lift_join_on, pull_filter, pull_inner_join, and volatile UUID().
    // 7. Volatile tuple NOT IN single-evaluation & HAVING without GROUP BY.
    run_slt_str(
        &mut session,
        r#"
query T
SELECT TYPEOF(NOT (NOT (CASE WHEN x > 0 THEN NULL END))) FROM (VALUES (1)) t(x)
----
Boolean

query I
SELECT COUNT(*) FROM (VALUES (1), (2)) t(x) WHERE NULL
----
0

query T
SELECT IS_NAN(CORR(x, y)) FROM (VALUES (1.0::DOUBLE, 2.0::DOUBLE), ('NaN'::DOUBLE, 3.0::DOUBLE)) t(x, y)
----
true

query R
SELECT CORR(x, y) FROM (VALUES (5.0::DOUBLE, 1.0::DOUBLE), (5.0::DOUBLE, 2.0::DOUBLE)) t(x, y)
----
NULL

query T
SELECT CAST(SUM(a * b) AS VARCHAR) = CAST(0.25::DECIMAL(38, 38) AS VARCHAR)
FROM (VALUES (0.5::DECIMAL(38, 20), 0.5::DECIMAL(38, 20))) t(a, b)
----
true

query T
SELECT SUM(x + y) = 5000000000000000000000000000000000000.0::DECIMAL(38, 1)
FROM (VALUES (
    10000000000000000000000000000000000000::DECIMAL(38, 0),
    -5000000000000000000000000000000000000.0::DECIMAL(38, 1)
)) t(x, y)
----
true

query T
SELECT SUM(x + y) = 9000000000000000000000000000000000000.0::DECIMAL(38, 1)
FROM (VALUES (
    18000000000000000000000000000000000000::DECIMAL(38, 0),
    -9000000000000000000000000000000000000.0::DECIMAL(38, 1)
)) t(x, y)
----
true

query I rowsort
SELECT a.id
FROM (VALUES (1, 0), (2, 5)) a(id, denom)
LEFT JOIN (SELECT 1 AS y WHERE FALSE) b_empty
ON 10 / a.denom < b_empty.y
----
1
2

query I rowsort
SELECT a.id
FROM (VALUES (1, 10, 0), (2, 20, 5)) a(id, x, denom)
LEFT JOIN (SELECT 1 AS y, 1 AS z WHERE FALSE) b_empty
ON a.x < b_empty.y AND 10 / a.denom = b_empty.z
----
1
2

query II rowsort
SELECT a.id, b.denom
FROM (VALUES (1, 5), (2, 99)) a(id, val)
LEFT JOIN (VALUES (1, 0), (1, 2)) b(id, denom)
ON EXISTS (SELECT 1 FROM (VALUES (1)) g(x) WHERE b.denom > 0) AND 10 / b.denom = a.val
----
1 2
2 NULL

query II rowsort
SELECT a.id,
       (SELECT COUNT(*) FROM (VALUES ('0'), ('10'), ('-5')) b(s)
        WHERE CAST(b.s AS INT) > 0 AND 100 / CAST(b.s AS INT) = a.target)
FROM (VALUES (1, 10), (2, 99)) a(id, target)
----
1 1
2 0

query II rowsort
SELECT a.id,
       (SELECT COUNT(*) FROM (VALUES (1, '0'), (1, '10')) b(id, s)
        INNER JOIN (VALUES (1)) c(id)
        ON b.id = c.id AND CAST(b.s AS INT) > 0 AND 100 / CAST(b.s AS INT) = a.target)
FROM (VALUES (1, 10), (2, 99)) a(id, target)
----
1 1
2 0

query T
SELECT (SELECT (sub.x = sub.y) AND (a.z = 0)
        FROM (SELECT u AS x, u AS y FROM (SELECT UUID() AS u) raw) sub)
FROM (VALUES (0)) a(z)
----
true

query I
SELECT COUNT(*)
FROM generate_series(1, 64) g(i)
WHERE (CASE WHEN RANDOM() < 0.5 THEN 1 ELSE 2 END, 0) NOT IN ((1, 0), (2, 0))
----
0

query I
SELECT 1 FROM (SELECT 1 AS x WHERE FALSE) t HAVING TRUE
----
1

query I
SELECT 1 FROM (SELECT 1 AS x WHERE FALSE) t HAVING FALSE
----

query I
SELECT COUNT(*)
FROM (
    SELECT a.k, COUNT(*) AS cnt
    FROM (SELECT i AS k FROM generate_series(1, 32) s(i)
          WHERE EXISTS (SELECT 1 FROM (VALUES (1)) b(v) WHERE b.v = 1 AND RANDOM() < 0.5)) a
    INNER JOIN (SELECT a_k, j FROM generate_series(1, 32) s1(a_k), generate_series(1, 8) s2(j)) dim
    ON a.k = dim.a_k
    GROUP BY a.k
) grouped
WHERE cnt <> 8
----
0
"#,
        "ssot_regressions",
    )
    .unwrap();

    // 3(b). FusedAggPlan Cast64 out-of-range / NaN / Inf casts must map to ErrorCode::Overflow.
    for bad_cast_sql in [
        "SELECT SUM(CAST(x AS BIGINT)) FROM (VALUES ('NaN'::DOUBLE)) t(x)",
        "SELECT SUM(CAST(x AS BIGINT)) FROM (VALUES ('Infinity'::DOUBLE)) t(x)",
        "SELECT SUM(CAST(x AS BIGINT)) FROM (VALUES (1e30::DOUBLE)) t(x)",
        "SELECT SUM(CAST(x AS UBIGINT)) FROM (VALUES (-1::BIGINT)) t(x)",
        "SELECT SUM(CAST(x AS BIGINT)) FROM (VALUES (18446744073709551615::UBIGINT)) t(x)",
    ] {
        let err = session
            .execute_etl_sql(bad_cast_sql)
            .expect_err(&format!("expected overflow for {bad_cast_sql}"));
        assert_eq!(
            err.code,
            ErrorCode::Overflow,
            "expected ErrorCode::Overflow for {bad_cast_sql}, got {err:?}"
        );
    }
}

#[test]
fn nested_iceberg_and_parquet_sql_null_grouping_and_dml_roundtrip() {
    use goose_ir::DataType;
    use goose_ir::ScalarValue;
    use goose_lakehouse::IcebergTableSource;
    use goose_lakehouse::iceberg::metadata::IcebergField;
    use goose_lakehouse::iceberg::metadata::IcebergSchema;
    use goose_lakehouse::iceberg::metadata::path_to_file_uri;
    use goose_session::SessionContext;
    use goose_session::SqlOutput;

    let dir = tempfile::tempdir().unwrap();
    let table_dir = dir.path().join("nested_tbl");
    std::fs::create_dir_all(table_dir.join("metadata")).unwrap();

    let ice_schema = IcebergSchema {
        schema_type: "struct".into(),
        schema_id: 0,
        identifier_field_ids: Vec::new(),
        fields: vec![
            IcebergField {
                id: 1,
                name: "id".into(),
                required: true,
                ty: "long".into(),
                doc: None,
                initial_default: serde_json::Value::Null,
                write_default: serde_json::Value::Null,
            },
            IcebergField {
                id: 2,
                name: "s".into(),
                required: false,
                ty: serde_json::from_value(serde_json::json!({
                    "type": "struct",
                    "fields": [
                        {"id": 3, "name": "b", "required": false, "type": "int"},
                        {"id": 4, "name": "a", "required": false, "type": "string"}
                    ]
                }))
                .unwrap(),
                doc: None,
                initial_default: serde_json::Value::Null,
                write_default: serde_json::Value::Null,
            },
            IcebergField {
                id: 5,
                name: "m".into(),
                required: false,
                ty: serde_json::from_value(serde_json::json!({
                    "type": "map",
                    "key-id": 6,
                    "key": "int",
                    "value-id": 7,
                    "value": "string",
                    "value-required": false
                }))
                .unwrap(),
                doc: None,
                initial_default: serde_json::Value::Null,
                write_default: serde_json::Value::Null,
            },
            IcebergField {
                id: 8,
                name: "l".into(),
                required: false,
                ty: serde_json::from_value(serde_json::json!({
                    "type": "list",
                    "element-id": 9,
                    "element": "int",
                    "element-required": false
                }))
                .unwrap(),
                doc: None,
                initial_default: serde_json::Value::Null,
                write_default: serde_json::Value::Null,
            },
        ],
    };
    let meta_json = serde_json::json!({
        "format-version": 3,
        "table-uuid": "00000000-0000-0000-0000-000000001010",
        "location": path_to_file_uri(&table_dir).unwrap(),
        "last-sequence-number": 0,
        "last-updated-ms": 1,
        "last-column-id": 9,
        "current-schema-id": 0,
        "schemas": [ice_schema],
        "default-spec-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": []}],
        "last-partition-id": 999,
        "default-sort-order-id": 0,
        "sort-orders": [{"order-id": 0, "fields": []}],
        "properties": {},
        "next-row-id": 0
    });
    std::fs::write(
        table_dir.join("metadata").join("v1.metadata.json"),
        serde_json::to_vec_pretty(&meta_json).unwrap(),
    )
    .unwrap();
    std::fs::write(table_dir.join("metadata").join("version-hint.text"), "1").unwrap();

    let mut ctx = SessionContext::new();
    ctx.register_iceberg("nested_tbl", &table_dir, None)
        .unwrap();
    let run_rows = |ctx: &mut SessionContext, sql: &str| -> Vec<Vec<ScalarValue>> {
        let SqlOutput::Rows { batches, .. } = ctx.execute_etl_sql(sql).unwrap() else {
            panic!("expected rows for {sql}");
        };
        batches
            .iter()
            .flat_map(|b| {
                let c = b.compact();
                (0..c.num_rows).map(move |r| c.get_row(r))
            })
            .collect()
    };

    // 1. SQL INSERT writes typed nested Parquet columns matching the target IcebergSchema.
    ctx.execute_etl_sql(
        "INSERT INTO nested_tbl VALUES \
         (1, PARSE_JSON('{\"b\":1,\"a\":\"x\"}'), PARSE_JSON('{\"1\":\"one\"}'), PARSE_JSON('[1,2,3]')), \
         (2, PARSE_JSON('{\"b\":null,\"a\":\"y\"}'), PARSE_JSON('{\"10\":\"ten\"}'), PARSE_JSON('[]')), \
         (3, NULL, NULL, NULL)",
    )
    .unwrap();

    // 2. Pillar 1: GROUP BY s['b'] collapses {"b": null} and s IS NULL into one NULL group on BOTH
    //    read_iceberg and direct read_parquet of the written file!
    let expected_groups = vec![
        vec![ScalarValue::Int32(1), ScalarValue::Int64(1)],
        vec![ScalarValue::Null(DataType::Int32), ScalarValue::Int64(2)],
    ];
    let ice_grouped = run_rows(
        &mut ctx,
        "SELECT s['b']::INT AS k, COUNT(*) AS n FROM nested_tbl GROUP BY s['b'] ORDER BY k NULLS LAST",
    );
    assert_eq!(ice_grouped, expected_groups);

    let src = IcebergTableSource::open("nested_check", &table_dir, None).unwrap();
    let pq_glob = format!("{}/data/**/*.parquet", table_dir.to_str().unwrap());
    let pq_grouped = run_rows(
        &mut ctx,
        &format!(
            "SELECT s['b']::INT AS k, COUNT(*) AS n FROM read_parquet('{pq_glob}') GROUP BY s['b'] ORDER BY k NULLS LAST"
        ),
    );
    assert_eq!(
        pq_grouped,
        expected_groups,
        "data_files={:?}",
        src.data_files()
            .iter()
            .map(|f| (&f.file_path, f.record_count))
            .collect::<Vec<_>>()
    );

    // Single-element array subscript normalizes JSON null to SQL NULL while slices preserve it.
    let sub_check = run_rows(
        &mut ctx,
        "SELECT PARSE_JSON('[null, 1]')[1] IS NULL, TO_JSON(PARSE_JSON('[null, 1]')[1:2])",
    );
    assert_eq!(
        sub_check,
        vec![vec![
            ScalarValue::Boolean(true),
            ScalarValue::Utf8("[null,1]".into()),
        ]]
    );

    // 3. Full SQL UPDATE, DELETE, MERGE INTO, and OPTIMIZE on the typed nested Iceberg table.
    ctx.execute_etl_sql(
        "UPDATE nested_tbl SET s = PARSE_JSON('{\"b\":20,\"a\":\"y2\"}'), m = PARSE_JSON('{\"20\":\"twenty\"}') WHERE id = 2",
    )
    .unwrap();
    ctx.execute_etl_sql("DELETE FROM nested_tbl WHERE id = 3")
        .unwrap();
    ctx.execute_etl_sql(
        "MERGE INTO nested_tbl t USING (SELECT 1 AS id UNION ALL SELECT 4) src ON t.id = src.id \
         WHEN MATCHED THEN UPDATE SET l = PARSE_JSON('[10,20]') \
         WHEN NOT MATCHED THEN INSERT (id, s, m, l) VALUES (src.id, PARSE_JSON('{\"b\":40,\"a\":\"w\"}'), PARSE_JSON('{\"4\":\"four\"}'), PARSE_JSON('[4,5]'))",
    )
    .unwrap();
    ctx.execute_etl_sql("OPTIMIZE TABLE nested_tbl WITH (DATA, FORCE)")
        .unwrap();

    let final_rows = run_rows(
        &mut ctx,
        "SELECT id, s['b']::INT, s['a']::VARCHAR, m['1']::VARCHAR, m['20']::VARCHAR, l[1]::INT \
         FROM nested_tbl ORDER BY id",
    );
    assert_eq!(
        final_rows,
        vec![
            vec![
                ScalarValue::Int64(1),
                ScalarValue::Int32(1),
                ScalarValue::Utf8("x".into()),
                ScalarValue::Utf8("one".into()),
                ScalarValue::Null(DataType::Utf8),
                ScalarValue::Int32(10),
            ],
            vec![
                ScalarValue::Int64(2),
                ScalarValue::Int32(20),
                ScalarValue::Utf8("y2".into()),
                ScalarValue::Null(DataType::Utf8),
                ScalarValue::Utf8("twenty".into()),
                ScalarValue::Null(DataType::Int32),
            ],
            vec![
                ScalarValue::Int64(4),
                ScalarValue::Int32(40),
                ScalarValue::Utf8("w".into()),
                ScalarValue::Null(DataType::Utf8),
                ScalarValue::Null(DataType::Utf8),
                ScalarValue::Int32(4),
            ],
        ]
    );
}

#[test]
fn fallible_uncorrelated_subquery_guards_empty_outer_relations() {
    let mut ctx = SessionContext::new();
    ctx.execute_etl_sql(
        "CREATE TEMP TABLE t0 (id BIGINT NOT NULL, nn_k BIGINT NOT NULL, v BIGINT)",
    )
    .unwrap();
    ctx.execute_etl_sql(
        "CREATE TEMP TABLE t_empty (id BIGINT NOT NULL, nn_k BIGINT NOT NULL, v BIGINT)",
    )
    .unwrap();
    ctx.execute_etl_sql("INSERT INTO t0 VALUES (1, 1, 10), (2, 1, 0)")
        .unwrap();

    // Shrunk reproducers (sql_metamorphic_fuzzer seed=264): fallible uncorrelated EXISTS, NOT
    // EXISTS, IN, and multi-row scalar subqueries as the leading (or sole) WHERE conjunct over an
    // empty outer relation must short-circuit and return 0 rows instead of eagerly evaluating the
    // right side of a Semi/Anti/Single join.
    for empty_sql in [
        "SELECT a.nn_k, COUNT(*) AS cnt \
         FROM t0 AS a, t_empty AS b, t_empty AS c \
         WHERE EXISTS (SELECT 1 FROM t0 AS s WHERE 100 / s.v = 999999) \
           AND a.nn_k = b.nn_k AND b.nn_k = c.nn_k \
         GROUP BY a.nn_k",
        "SELECT id FROM t_empty WHERE EXISTS (SELECT 1 FROM t0 AS s WHERE 100 / s.v = 999999)",
        "SELECT id FROM t_empty WHERE NOT EXISTS (SELECT 1 FROM t0 AS s WHERE 100 / s.v = 999999)",
        "SELECT id FROM t_empty WHERE nn_k IN (SELECT s.nn_k FROM t0 AS s WHERE 100 / s.v = 999999)",
        "SELECT id FROM t_empty WHERE nn_k = (SELECT s.nn_k FROM t0 AS s)",
    ] {
        let bound = (*ctx
            .query_logical_plan(empty_sql)
            .unwrap_or_else(|e| panic!("bind {empty_sql}: {e:?}")))
        .clone();
        let opt = Optimizer::new()
            .with_verify_each(true)
            .optimize(bound)
            .unwrap_or_else(|e| panic!("optimize {empty_sql}: {e}"));
        verify_plan(&opt, Phase::Optimized).unwrap_or_else(|e| panic!("verify {empty_sql}: {e}"));
        let goose_session::SqlOutput::Rows { batches, .. } =
            ctx.execute_etl_sql(empty_sql).unwrap_or_else(|e| {
                panic!(
                    "empty outer relation must not evaluate fallible subquery `{empty_sql}`: {e:?}"
                )
            })
        else {
            panic!("expected rows for {empty_sql}");
        };
        let row_count: usize = batches.iter().map(|b| b.active_rows()).sum();
        assert_eq!(row_count, 0, "expected 0 rows for `{empty_sql}`");
    }

    // When outer rows DO survive, the same fallible subqueries must still raise the expected error.
    let div_err = ctx
        .execute_etl_sql(
            "SELECT id FROM t0 WHERE EXISTS (SELECT 1 FROM t0 AS s WHERE 100 / s.v = 999999)",
        )
        .expect_err("non-empty outer relation must evaluate fallible EXISTS");
    assert_eq!(div_err.code, ErrorCode::DivisionByZero);

    let card_err = ctx
        .execute_etl_sql("SELECT id FROM t0 WHERE nn_k = (SELECT s.nn_k FROM t0 AS s)")
        .expect_err("non-empty outer relation must evaluate multi-row scalar subquery");
    assert_eq!(card_err.code, ErrorCode::InvalidSql);
}

#[test]
fn composable_pipeline_pivot_unpivot_lateral_unnest_and_correlated_execution() {
    let sim_ctx = GlobalContext::isolated()
        .env("GOOSE_VERIFY_EACH_RULE", "1")
        .simulation(SimRuntime::from_seed(77))
        .build();
    let _guard = sim_ctx.enter();

    let setup_sql = [
        "CREATE TEMP TABLE tenants (id BIGINT NOT NULL, tier VARCHAR NOT NULL, bonus_tags VARIANT)",
        "INSERT INTO tenants VALUES \
            (1, 'pro', PARSE_JSON('[100, 9007199254740993]')), \
            (2, 'free', PARSE_JSON('[]')), \
            (3, 'pro', PARSE_JSON('[null, -5]')), \
            (4, 'enterprise', NULL)",
        "CREATE TEMP TABLE telemetry (tenant_id BIGINT NOT NULL, metric VARCHAR, val BIGINT)",
        "INSERT INTO telemetry VALUES \
            (1, 'cpu', 10), (1, 'cpu', 20), (1, 'mem', 40), \
            (2, 'cpu', 7), \
            (3, 'mem', NULL), (3, 'disk', 99)",
        "CREATE TEMP TABLE quotas (tier VARCHAR NOT NULL, min_val BIGINT NOT NULL)",
        "INSERT INTO quotas VALUES ('pro', 15), ('free', 5)",
    ];

    let composed_queries = [
        // 1. Deep composable FROM pipeline: PIVOT -> UNPIVOT -> LEFT JOIN LATERAL UNNEST WITH
        //    ORDINALITY -> correlated EXISTS + correlated scalar pipeline subquery -> AGGREGATE.
        "FROM (
            FROM (FROM telemetry WHERE tenant_id > 0)
            PIVOT (SUM(val) FOR metric IN ('cpu' AS cpu, 'mem' AS mem))
        )
        UNPIVOT INCLUDE NULLS (m_val FOR m_name IN (cpu, mem)) AS up
        INNER JOIN tenants AS tn ON tn.id = up.tenant_id
        LEFT JOIN LATERAL UNNEST(tn.bonus_tags) WITH ORDINALITY AS u(tag, ord) ON TRUE
        WHERE EXISTS (
            FROM quotas AS q
            WHERE q.tier = tn.tier AND COALESCE(up.m_val, q.min_val) >= q.min_val
        )
        SELECT
            up.tenant_id,
            up.m_name,
            up.m_val,
            TRY_CAST(u.tag AS BIGINT) AS tag,
            u.ord,
            (FROM quotas AS q2 WHERE q2.tier = tn.tier AGGREGATE max(min_val) AS cap) AS tier_cap
        GROUP BY tenant_id, m_name
        AGGREGATE
            max(m_val) AS metric_total,
            count(tag) AS non_null_tags,
            max(tag) AS max_tag,
            max(ord) AS max_ord,
            min(tier_cap) AS cap
        ORDER BY tenant_id, m_name",
        // 2. LATERAL derived pipeline wrapped directly by postfix PIVOT and UNPIVOT.
        "FROM tenants AS tn
        LEFT JOIN LATERAL (
            FROM telemetry AS tm
            WHERE tm.tenant_id = tn.id
            SELECT metric, val
        ) PIVOT (SUM(val) FOR metric IN ('cpu' AS cpu, 'mem' AS mem)) AS lp ON TRUE
        LEFT JOIN LATERAL (
            FROM (SELECT lp.cpu AS c_slot, lp.mem AS m_slot)
            UNPIVOT EXCLUDE NULLS (u_val FOR u_slot IN (c_slot, m_slot))
        ) AS lu ON TRUE
        GROUP BY tn.id
        AGGREGATE
            max(lp.cpu) AS cpu_sum,
            max(lp.mem) AS mem_sum,
            count(lu.u_val) AS non_null_slots,
            sum(lu.u_val) AS slot_total
        ORDER BY id",
    ];

    for threads in [1usize, 4usize] {
        let mut session = SessionContext::with_config_for_host(
            ExecutionConfig::default().with_num_drivers(threads),
            std::sync::Arc::clone(&sim_ctx),
        );
        for ddl in setup_sql {
            session.execute_etl_sql(ddl).unwrap();
        }
        for sql in composed_queries {
            let bound = (*session
                .query_logical_plan(sql)
                .unwrap_or_else(|e| panic!("bind ({threads} threads) `{sql}`: {e:?}")))
            .clone();
            verify_plan(&bound, Phase::Bound)
                .unwrap_or_else(|e| panic!("verify bound ({threads}) `{sql}`: {e}"));
            let optimized = Optimizer::new()
                .with_verify_each(true)
                .optimize(bound)
                .unwrap_or_else(|e| panic!("optimize ({threads}) `{sql}`: {e}"));
            verify_plan(&optimized, Phase::Optimized)
                .unwrap_or_else(|e| panic!("verify optimized ({threads}) `{sql}`: {e}"));
        }

        run_slt_str(
            &mut session,
            r#"
query ITIIIII nosort
FROM (
    FROM (FROM telemetry WHERE tenant_id > 0)
    PIVOT (SUM(val) FOR metric IN ('cpu' AS cpu, 'mem' AS mem))
)
UNPIVOT INCLUDE NULLS (m_val FOR m_name IN (cpu, mem)) AS up
INNER JOIN tenants AS tn ON tn.id = up.tenant_id
LEFT JOIN LATERAL UNNEST(tn.bonus_tags) WITH ORDINALITY AS u(tag, ord) ON TRUE
WHERE EXISTS (
    FROM quotas AS q
    WHERE q.tier = tn.tier AND COALESCE(up.m_val, q.min_val) >= q.min_val
)
SELECT
    up.tenant_id,
    up.m_name,
    up.m_val,
    TRY_CAST(u.tag AS BIGINT) AS tag,
    u.ord,
    (FROM quotas AS q2 WHERE q2.tier = tn.tier AGGREGATE max(min_val) AS cap) AS tier_cap
GROUP BY tenant_id, m_name
AGGREGATE
    max(m_val) AS metric_total,
    count(tag) AS non_null_tags,
    max(tag) AS max_tag,
    max(ord) AS max_ord,
    min(tier_cap) AS cap
ORDER BY tenant_id, m_name
----
1 cpu 30 2 9007199254740993 2 15
1 mem 40 2 9007199254740993 2 15
2 cpu 7 0 NULL NULL 5
2 mem NULL 0 NULL NULL 5
3 cpu NULL 1 -5 2 15
3 mem NULL 1 -5 2 15

query IIIII nosort
FROM tenants AS tn
LEFT JOIN LATERAL (
    FROM telemetry AS tm
    WHERE tm.tenant_id = tn.id
    SELECT metric, val
) PIVOT (SUM(val) FOR metric IN ('cpu' AS cpu, 'mem' AS mem)) AS lp ON TRUE
LEFT JOIN LATERAL (
    FROM (SELECT lp.cpu AS c_slot, lp.mem AS m_slot)
    UNPIVOT EXCLUDE NULLS (u_val FOR u_slot IN (c_slot, m_slot))
) AS lu ON TRUE
GROUP BY tn.id
AGGREGATE
    max(lp.cpu) AS cpu_sum,
    max(lp.mem) AS mem_sum,
    count(lu.u_val) AS non_null_slots,
    sum(lu.u_val) AS slot_total
ORDER BY id
----
1 30 40 2 70
2 7 NULL 1 7
3 NULL NULL 0 NULL
4 NULL NULL 0 NULL
"#,
            "composable_pipeline",
        )
        .unwrap();
    }
}
