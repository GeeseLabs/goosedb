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

use goose_exec::ExecutionConfig;
use goose_exec::ExecutionMode;
use goose_io::write_parquet_file;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_lakehouse::IcebergTableWriter;
use goose_session::SessionContext;
use goose_test_utils::eval_oracle;
use goose_test_utils::fixtures::*;
use goose_test_utils::sql_fixture::SqlFixture;
use goose_vector::RowVector;
use goose_vector::Vector;

fn register_i32_columns<const N: usize>(
    ctx: &mut SessionContext,
    name: &str,
    columns: &[(&str, [i32; N])],
) {
    let schema = Schema::new(
        columns
            .iter()
            .map(|(column, _)| Field::new(*column, DataType::Int32, false))
            .collect(),
    );
    let data: Vec<_> = columns
        .iter()
        .map(|(_, values)| values.map(ScalarValue::Int32).to_vec())
        .collect();
    let batch = row_batch(&schema, &data);
    ctx.register_memory(name, schema, vec![batch]);
}

#[test]
fn ordered_offset_feeds_the_same_rows_into_parallel_aggregation() {
    let config = ExecutionConfig {
        batch_size: 64,
        ..ExecutionConfig::default().with_num_drivers(4)
    };
    let ctx = SessionContext::with_config(config);
    let sql = "SELECT SUM(i) FROM (SELECT i FROM generate_series(0, 8191) t(i)
               ORDER BY i DESC LIMIT 3 OFFSET 8189) q";
    assert_eq!(collect_formatted(&ctx, sql), vec![vec!["3".to_owned()]]);
}

#[test]
fn qualify_reuses_the_projected_window_and_pushes_partition_limit() {
    let ctx = SessionContext::new();
    let df = ctx
        .fixture_query(
            "SELECT k, ROW_NUMBER() OVER (PARTITION BY p ORDER BY k) AS rn
             FROM (VALUES (3,1), (1,1), (2,1), (4,2)) t(k,p)
             QUALIFY rn <= 2",
        )
        .unwrap();
    let mut windows = Vec::new();
    let optimized = df.optimized_plan().unwrap();
    let mut pending = vec![&*optimized];
    while let Some(plan) = pending.pop() {
        if let LogicalPlan::Window {
            window_exprs,
            partition_limit,
            ..
        } = plan
        {
            windows.push((window_exprs.len(), *partition_limit));
        }
        pending.extend(plan.children());
    }
    assert_eq!(windows, [(1, Some(2))]);
}

#[test]
fn scalar_subquery_preserves_direct_aggregate_output_after_adding_correlation_keys() {
    use goose_ir::Expr;
    use goose_ir::LogicalPlan;
    use goose_ir::col_ref;
    use goose_ir::count_star;
    use goose_ir::lit;
    use goose_ir::next_column_id;
    let ctx = SessionContext::new();
    let input = |name: &str, values: &[i64]| {
        let field = Field::new(name, DataType::Int64, false).with_id(next_column_id());
        let plan = LogicalPlan::Values {
            schema: Schema::new(vec![field.clone()]),
            rows: values
                .iter()
                .map(|v| vec![ScalarValue::Int64(*v)])
                .collect(),
        };
        (field, plan)
    };
    let (x_field, outer) = input("x", &[2, 3]);
    let (k_field, inner) = input("k", &[2, 2]);
    let count = count_star();
    let sub = LogicalPlan::Aggregate {
        default_groups: vec![],
        input: Box::new(LogicalPlan::Filter {
            input: Box::new(inner),
            predicate: col_ref(&k_field).eq(Expr::OuterColumn {
                id: x_field.id,
                qualifier: None,
                name: "x".into(),
                data_type: DataType::Int64,
                nullable: false,
                depth: 1,
            }),
        }),
        group_exprs: vec![],
        grouping_sets: vec![],
        schema: Schema::new(vec![
            Field::new(count.output_name(), DataType::Int64, false).with_id(next_column_id()),
        ]),
        aggr_exprs: vec![count],
    };
    let scalar = Expr::ScalarSubquery(Box::new(sub));
    let plan = LogicalPlan::Project {
        input: Box::new(outer.clone()),
        exprs: vec![scalar],
        schema: Schema::new(vec![
            Field::new("result", DataType::Int64, true).with_id(next_column_id()),
        ]),
    };
    let actual = ctx
        .execute_logical_plan(goose_session::context::StatementPlan::standalone(plan))
        .map(|(batches, _)| batches)
        .unwrap();
    let mut vals = actual
        .iter()
        .flat_map(|b| (0..b.num_rows).map(|i| b.get_row(i)[0].clone()))
        .collect::<Vec<_>>();
    vals.sort();
    assert_eq!(vals, vec![ScalarValue::Int64(0), ScalarValue::Int64(2)]);
    let two = LogicalPlan::Project {
        input: Box::new(outer.clone()),
        exprs: vec![col_ref(&x_field), lit(1i64)],
        schema: Schema::new(vec![
            x_field,
            Field::new("y", DataType::Int64, false).with_id(next_column_id()),
        ]),
    };
    let invalid = LogicalPlan::Project {
        input: Box::new(outer),
        exprs: vec![Expr::ScalarSubquery(Box::new(two))],
        schema: Schema::new(vec![
            Field::new("v", DataType::Int64, true).with_id(next_column_id()),
        ]),
    };
    assert!(
        ctx.execute_logical_plan(goose_session::context::StatementPlan::standalone(invalid))
            .map(|(batches, _)| batches)
            .unwrap_err()
            .message
            .contains("exactly one")
    );
}

#[test]
fn scalar_cross_join_respects_the_aggregate_evaluation_domain() {
    let mut ctx = SessionContext::new();
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("txt", DataType::Utf8, false),
    ]));
    let batch = RowVector::new(
        schema.clone(),
        vec![
            Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(1)]).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8("bad".into())]).unwrap(),
        ],
    )
    .unwrap();
    ctx.register_memory("m", (*schema).clone(), vec![batch]);
    let empty = "SELECT k, SUM(CAST(txt AS BIGINT)) FROM m CROSS JOIN (SELECT 1 WHERE false LIMIT 1) AS s GROUP BY k";
    assert!(collect_formatted(&ctx, empty).is_empty());
    let scalar = "SELECT k, SUM(CAST(txt AS BIGINT)), MIN(x) FROM m CROSS JOIN (SELECT AVG(k) AS x FROM m) AS s GROUP BY k";
    let plan = ctx.fixture_query(scalar).unwrap().optimized_plan().unwrap();
    fn cross_above_aggregate(plan: &goose_ir::LogicalPlan) -> bool {
        matches!(plan, goose_ir::LogicalPlan::Join {kind: goose_ir::JoinKind::Regular(goose_ir::JoinType::Cross), left, ..} if matches!(&**left, goose_ir::LogicalPlan::Aggregate {..}))
            || plan.children().into_iter().any(cross_above_aggregate)
    }
    assert!(cross_above_aggregate(&plan), "{}", plan.display_tree());
}

#[test]
fn grouped_probe_filters_dimension_and_checks_duplicate_keys_before_skipping_final() {
    let dir = TestDir::new("grouped_probe_filter");
    let mut ctx = SessionContext::with_config(ExecutionConfig::default().with_num_drivers(2));
    let fact_schema = Schema::new(vec![
        Field::new("fk", DataType::Int32, true),
        Field::new("seq", DataType::Int32, false),
    ]);
    let fact_keys = (0..32_770)
        .map(|i| match i % 5 {
            4 => ScalarValue::Null(DataType::Int32),
            key => ScalarValue::Int32(key),
        })
        .collect();
    let fact = dir.join("fact.parquet");
    write_parquet_file(
        &fact,
        &fact_schema,
        &[row_batch(
            &fact_schema,
            &[fact_keys, (0..32_770).map(ScalarValue::Int32).collect()],
        )],
        4096,
    )
    .unwrap();
    ctx.register_parquet("fact", vec![fact.clone()]).unwrap();

    let dim_schema = Schema::new(vec![
        Field::new("dk", DataType::Int32, false),
        Field::new("label", DataType::Utf8, false),
    ]);
    for (table, size) in [("unique_dim", 4096), ("duplicate_dim", 4097)] {
        // Widen the key range with an unmatched value. Min/max statistics
        // must not be mistaken for proof that the last row is distinct.
        let keys = (0..size)
            .map(|i| ScalarValue::Int32(if i == 4095 { 8192 } else { i % 4096 }))
            .collect();
        let labels = (0..size)
            .map(|i| ScalarValue::Utf8(format!("label-{}", i % 4096)))
            .collect();
        let dim = dir.join(format!("{table}.parquet"));
        write_parquet_file(
            &dim,
            &dim_schema,
            &[row_batch(&dim_schema, &[keys, labels])],
            4096,
        )
        .unwrap();
        ctx.register_parquet(table, vec![dim.clone()]).unwrap();
        let sql = format!(
            "SELECT dk, label, COUNT(fk) FROM fact JOIN {table} ON fk = dk GROUP BY dk, label ORDER BY dk"
        );
        let (rows, profile) = ctx
            .fixture_query(&sql)
            .unwrap()
            .collect_with_profile()
            .unwrap();
        let counts: Vec<_> = rows
            .iter()
            .flat_map(|b| b.active_indices().map(|i| b.get_row(i)[2].clone()))
            .collect();
        let unique = size == 4096;
        let first = if unique { 6554 } else { 13108 };
        assert_eq!(counts, [first, 6554, 6554, 6554].map(ScalarValue::Int64));
        let tree = profile.format_tree();
        assert!(tree.contains("build scan filtered=true"), "{tree}");
        assert_eq!(tree.contains("unique-passthrough"), unique, "{tree}");

        // A selective fact predicate puts the partial on the build side, where only
        // final grouping merges the last duplicate.
        for spill in [false, true] {
            let config = ExecutionConfig::default()
                .with_num_drivers(2)
                .with_memory_limit_bytes(Some(64 << 20));
            let mut local = SessionContext::with_config(config);
            if spill {
                local = local.with_spill_dir(dir.path());
            }
            local.register_parquet("fact", vec![fact.clone()]).unwrap();
            local.register_parquet(table, vec![dim.clone()]).unwrap();
            let sql = format!(
                "SELECT dk, label, COUNT(fk) FROM {table} JOIN fact ON dk = fk WHERE seq < 2000 GROUP BY dk, label ORDER BY dk"
            );
            let (rows, _) = local
                .fixture_query(&sql)
                .unwrap()
                .collect_with_profile()
                .unwrap();
            let counts: Vec<_> = rows
                .iter()
                .flat_map(|b| b.active_indices().map(|i| b.get_row(i)[2].clone()))
                .collect();
            let first = if unique { 400 } else { 800 };
            assert_eq!(counts, [first, 400, 400, 400].map(ScalarValue::Int64));
        }
    }
}

#[test]
fn eager_grouping_uses_parquet_key_domains() {
    let dir = TestDir::new("eager_domains");
    let mut ctx = SessionContext::new();
    for (name, fields, n) in [
        ("fact", ["fk", "row_id", "bucket"], 4095),
        ("dim", ["dk", "label", "unused"], 64),
    ] {
        let schema = Schema::new(
            fields
                .iter()
                .map(|s| Field::new(*s, DataType::Int32, false))
                .collect(),
        );
        let columns = (0..3)
            .map(|col| {
                let values = (0..n)
                    .map(|i| {
                        ScalarValue::Int32(match col {
                            0 => i % 64,
                            1 => i,
                            _ => i % 2,
                        })
                    })
                    .collect::<Vec<_>>();
                Vector::from_scalars(&DataType::Int32, &values).unwrap()
            })
            .collect();
        let batch = RowVector::new(Arc::new(schema.clone()), columns).unwrap();
        let path = dir.join(format!("{name}.parquet"));
        write_parquet_file(&path, &schema, &[batch], 256).unwrap();
        ctx.register_parquet(name, vec![path]).unwrap();
    }
    let grouped =
        "SELECT d.dk,(SELECT AVG(row_id) FROM fact WHERE fk=d.dk) a FROM dim d WHERE d.label=17";
    assert_eq!(collect_formatted(&ctx, grouped), [["17", "2033"]]);
    let profile = ctx
        .fixture_query(grouped)
        .unwrap()
        .collect_with_profile()
        .unwrap()
        .1
        .format_tree();
    assert!(profile.contains("runtime filters: fk "), "{profile}");
    let schema = Schema::new(vec![Field::new("mk", DataType::Int32, true)]);
    let mult = row_batch(
        &schema,
        &[vec![
            ScalarValue::Int32(1),
            ScalarValue::Int32(1),
            ScalarValue::Null(DataType::Int32),
        ]],
    );
    ctx.register_memory("mult", schema, vec![mult]);
    let grouped_join = "SELECT d.dk,(SELECT COUNT(*) FROM fact f JOIN mult m ON f.bucket=m.mk WHERE f.fk=d.dk) FROM dim d WHERE d.label IN (16,17) ORDER BY d.dk";
    assert_eq!(
        collect_formatted(&ctx, grouped_join),
        [["16", "0"], ["17", "128"]]
    );
    let profile = ctx
        .fixture_query(grouped_join)
        .unwrap()
        .collect_with_profile()
        .unwrap()
        .1
        .format_tree();
    assert!(
        profile.contains("runtime filters: fk ") || profile.contains(", fk "),
        "{profile}"
    );
    let fallible_join = "SELECT g.n FROM (SELECT f.fk,COUNT(*) n FROM fact f JOIN mult m ON CAST(CASE WHEN f.fk=43 THEN 'bad' ELSE '1' END AS INT)=m.mk GROUP BY f.fk) g JOIN dim d ON g.fk=d.dk WHERE d.label=17";
    assert!(ctx.fixture_query(fallible_join).unwrap().collect().is_err());
    let fallible = "SELECT g.total FROM (SELECT fk,SUM(CAST(CASE WHEN fk=43 THEN 'bad' ELSE '0' END AS BIGINT)) total FROM fact GROUP BY fk) g JOIN dim d ON g.fk=d.dk WHERE d.label=17";
    assert!(ctx.fixture_query(fallible).unwrap().collect().is_err());
    // A base-table row bound does not limit rows after a duplicating join.
    // Even the group rejected by the dimension must report its aggregate overflow.
    let schema = Schema::new(vec![
        Field::new("g", DataType::Int32, false),
        Field::new("k", DataType::Int32, false),
        Field::new("v", DataType::Decimal(36, 0), false),
    ]);
    let wide = row_batch(
        &schema,
        &[
            (0..64)
                .map(|i| ScalarValue::Int32(if i < 16 { 43 } else { 17 }))
                .collect(),
            vec![ScalarValue::Int32(1); 64],
            (0..64)
                .map(|i| {
                    ScalarValue::Decimal128(if i < 16 { 10_i128.pow(36) - 1 } else { 0 }, 36, 0)
                })
                .collect(),
        ],
    );
    ctx.register_memory("wide", schema, vec![wide]);
    let schema = Schema::new(vec![Field::new("k", DataType::Int32, false)]);
    let repeats = row_batch(&schema, &[vec![ScalarValue::Int32(1); 32]]);
    ctx.register_memory("repeats", schema, vec![repeats]);
    let overflow_join = "SELECT g.total FROM (SELECT w.g,SUM(w.v) total FROM wide w JOIN repeats r ON w.k=r.k GROUP BY w.g) g JOIN dim d ON g.g=d.dk WHERE d.label=17";
    assert!(ctx.fixture_query(overflow_join).unwrap().collect().is_err());
    for (key, expected) in [("row_id", false), ("bucket", true)] {
        let sql =
            format!("SELECT label,{key},COUNT(*) FROM fact JOIN dim ON fk=dk GROUP BY label,{key}");
        let frame = ctx.fixture_query(&sql).unwrap();
        assert_eq!(
            frame.explain().unwrap().contains("HashAggExec (Partial)"),
            expected,
            "{sql}"
        );
        compare_with_oracle(&ctx, &[&ctx], &sql).unwrap();
    }
    let sql = "SELECT alias_c FROM (SELECT DISTINCT dim.label AS alias_c FROM fact JOIN dim ON fk=dk) AS d ORDER BY alias_c";
    let plan = ctx
        .fixture_query(sql)
        .unwrap()
        .physical_plan()
        .unwrap()
        .display_tree();
    // Unifying `SELECT DISTINCT` into `Aggregate` lets `semi_unprojected_join_side`
    // rewrite single-side distinct inner joins into `RightSemi` (avoiding join fanout
    // and probing the small dimension build table directly without hashing `fact`).
    assert!(plan.contains("HashJoinExec (RightSemi)"), "{plan}");
    assert_eq!(
        collect_formatted(&ctx, sql),
        (0..64).map(|id| vec![id.to_string()]).collect::<Vec<_>>()
    );
    let duplicates = "SELECT DISTINCT dim.label AS x, fact.bucket AS x FROM fact JOIN dim ON fk=dk AND fact.bucket=dim.unused";
    let frame = ctx.fixture_query(duplicates).unwrap();
    let physical = frame.physical_plan().unwrap();
    assert_eq!(
        physical.schema().fields[0].name,
        physical.schema().fields[1].name
    );
    assert_ne!(
        physical.schema().fields[0].column_id(),
        physical.schema().fields[1].column_id()
    );
    let plan = physical.display_tree();
    assert!(
        plan.split_once("HashJoinExec")
            .unwrap()
            .1
            .contains("HashAggExec"),
        "{plan}"
    );
    compare_with_oracle(&ctx, &[&ctx], duplicates).unwrap();
}

#[test]
fn integer_minimum_and_ordering_are_preserved_in_logical_plans() {
    let ctx = SessionContext::new();
    let minimum = ctx
        .fixture_query("SELECT -9223372036854775808 AS v")
        .unwrap();
    assert_eq!(minimum.schema().field(0).data_type, DataType::Int64);
    let ordered = ctx
        .fixture_query("SELECT a FROM (VALUES (10, 0), (20, 4)) t(a,b) ORDER BY b DESC")
        .unwrap();
    assert!(plan_is_ordered(ordered.logical_plan()));
}

#[test]
fn stacksafe_2000_deep_sql_and_range_pruning() {
    let mut ctx = SessionContext::new();
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("price", DataType::Int64, false),
        Field::new("shipdate", DataType::Date32, false),
    ]);
    let batch = row_batch(
        &schema,
        &[
            vec![ScalarValue::Int64(1), ScalarValue::Int64(2)],
            vec![ScalarValue::Int64(50), ScalarValue::Int64(150)],
            vec![
                ScalarValue::Date32(goose_ir::parse_date32("2024-06-15").unwrap()),
                ScalarValue::Date32(goose_ir::parse_date32("2025-03-10").unwrap()),
            ],
        ],
    );
    ctx.register_memory("orders_4b", schema.clone(), vec![batch]);

    // 1. 2,000-deep nested AND/OR SQL expression executes end-to-end without stack overflow.
    let mut deep_pred = String::from("id > 0");
    for i in 0..2000 {
        if i % 2 == 0 {
            deep_pred.push_str(" AND id >= 1");
        } else {
            deep_pred.push_str(" OR id < 0");
        }
    }
    let deep_sql = format!("SELECT id FROM orders_4b WHERE {deep_pred} ORDER BY id");
    let rows = collect_formatted(&ctx, &deep_sql);
    assert_eq!(rows, vec![vec!["1".to_string()], vec!["2".to_string()]]);

    // 2. Co-located range evaluator prunes Parquet row groups for EXTRACT(YEAR FROM shipdate) =
    //    2025 and price + 10 > 100.
    let dir = TestDir::new("range_pruning_depth");
    let rg1 = row_batch(
        &schema,
        &[
            vec![ScalarValue::Int64(1)],
            vec![ScalarValue::Int64(50)],
            vec![ScalarValue::Date32(
                goose_ir::parse_date32("2024-06-15").unwrap(),
            )],
        ],
    );
    let rg2 = row_batch(
        &schema,
        &[
            vec![ScalarValue::Int64(2)],
            vec![ScalarValue::Int64(150)],
            vec![ScalarValue::Date32(
                goose_ir::parse_date32("2025-03-10").unwrap(),
            )],
        ],
    );
    let path = dir.join("orders.parquet");
    write_parquet_file(&path, &schema, &[rg1, rg2], 1).unwrap();
    let mut pq_ctx = SessionContext::new();
    pq_ctx.register_parquet("orders_pq", vec![path]).unwrap();

    for (sql, expected) in [
        (
            "SELECT id FROM orders_pq WHERE EXTRACT(YEAR FROM shipdate) = 2025",
            vec![vec!["2".to_string()]],
        ),
        (
            "SELECT id FROM orders_pq WHERE price + 10 > 100",
            vec![vec!["2".to_string()]],
        ),
    ] {
        let frame = pq_ctx.fixture_query(sql).unwrap();
        assert_eq!(collect_formatted(&pq_ctx, sql), expected, "{sql}");
        let oracle_rows = normalize_rows(eval_oracle(frame.logical_plan(), &pq_ctx).unwrap());
        assert_eq!(oracle_rows, expected, "oracle mismatch for {sql}");
    }
}

#[test]
fn column_id_self_join_without_renames_and_sum_collision() {
    let mut ctx = SessionContext::new();
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Int64, false),
    ]);
    let batch = row_batch(
        &schema,
        &[
            vec![
                ScalarValue::Int64(1),
                ScalarValue::Int64(1),
                ScalarValue::Int64(2),
            ],
            vec![
                ScalarValue::Int64(10),
                ScalarValue::Int64(20),
                ScalarValue::Int64(30),
            ],
        ],
    );
    ctx.register_memory("items", schema, vec![batch]);

    // 1. Self-join with duplicate column names emits ZERO synthetic `__col_` rename wrappers.
    let self_join_sql = "SELECT a.id, b.id, a.val, b.val FROM items a JOIN items b ON a.id = b.id AND a.val < b.val";
    let frame = ctx.fixture_query(self_join_sql).unwrap();
    let logical_tree = frame.logical_plan().display_tree();
    assert!(
        !logical_tree.contains("__col_"),
        "Self-join must not synthesize __col_ rename Projects:\n{logical_tree}"
    );
    let opt_tree = frame.optimized_plan().unwrap().display_tree();
    assert!(
        !opt_tree.contains("__col_"),
        "Optimized self-join must not synthesize __col_ rename Projects:\n{opt_tree}"
    );
    let expected = normalize_rows(eval_oracle(frame.logical_plan(), &ctx).unwrap());
    assert_eq!(collect_formatted(&ctx, self_join_sql), expected);
    assert_eq!(expected, vec![vec!["1", "1", "10", "20"]]);

    // 2. Predicate pushdown works across duplicate display names when ColumnIds are distinct.
    let dup_filter_sql = "SELECT x, y FROM (SELECT a.id AS x, b.id AS y, a.val FROM items a JOIN items b ON a.id = b.id) q WHERE x = 2";
    let df_dup = ctx.fixture_query(dup_filter_sql).unwrap();
    let opt_dup = df_dup.optimized_plan().unwrap();
    assert!(
        opt_dup.display_tree().contains("filters=[(id = 2)]"),
        "Expected predicate pushdown into scan:\n{}",
        opt_dup.display_tree()
    );
    assert_eq!(
        collect_formatted(&ctx, dup_filter_sql),
        vec![vec!["2".to_string(), "2".to_string()]]
    );

    // 3. SELECT SUM(1), SUM(1e0) succeeds without output_name() collision.
    let sum_sql = "SELECT SUM(1), SUM(1e0) FROM items";
    let df_sum = ctx.fixture_query(sum_sql).unwrap();
    let sum_schema = df_sum.schema();
    assert_eq!(sum_schema.len(), 2);
    assert_ne!(sum_schema.field(0).id, sum_schema.field(1).id);
    assert_eq!(sum_schema.field(0).data_type, DataType::Int64);
    assert_eq!(sum_schema.field(1).data_type, DataType::Float64);
    assert_eq!(
        collect_formatted(&ctx, sum_sql),
        vec![vec!["3".to_string(), "3".to_string()]]
    );
}

#[test]
fn unused_ctes_do_not_read_files_and_used_ctes_bind_in_their_declaring_scope() {
    let dir = TestDir::new("unused-cte");
    let path = dir.path().join("corrupt.parquet");
    std::fs::write(&path, b"deliberately invalid parquet footer").unwrap();
    let bad = format!("SELECT * FROM read_parquet('{}')", path.display());
    let ctx = SessionContext::new();
    for sql in [
        format!("WITH bad AS ({bad}), dep AS (SELECT * FROM bad) SELECT 1"),
        format!("WITH bad AS ({bad}) SELECT (WITH bad AS (SELECT 1 AS n) SELECT n FROM bad)"),
        format!(
            "WITH good AS (SELECT 1 AS n), live AS (SELECT n FROM good)
                 SELECT (WITH good AS ({bad}) SELECT n FROM live)"
        ),
    ] {
        assert_eq!(
            collect_formatted(&ctx, &sql),
            vec![vec!["1".to_owned()]],
            "{sql}"
        );
    }
    assert!(
        ctx.fixture_query(&format!(
            "WITH bad AS ({bad}), live AS (SELECT * FROM bad)
                                        SELECT (SELECT COUNT(*) FROM live)"
        ))
        .is_err()
    );
}

#[test]
fn repeated_scan_ctes_reach_each_consumer_and_keep_complex_definitions_shared() {
    let mut ctx = SessionContext::new();
    register_i32_columns(&mut ctx, "items", &[("id", [1, 2, 2]), ("v", [10, 20, 30])]);
    let sql = "WITH c AS (SELECT id, v AS n FROM items WHERE v >= 10)
               SELECT a.n, b.n FROM c a JOIN c b ON a.id = b.id
               WHERE a.n < b.n ORDER BY a.n, b.n";
    let plan = ctx.fixture_query(sql).unwrap().optimized_plan().unwrap();
    assert!(
        !matches!(*plan, LogicalPlan::WithCtes { .. }),
        "{}",
        plan.display_tree()
    );
    assert_eq!(
        collect_formatted(&ctx, sql),
        vec![vec!["20".to_owned(), "30".to_owned()]]
    );

    let forced = sql.replace("c AS (", "c AS MATERIALIZED (");
    let shared = ctx
        .fixture_query(&forced)
        .unwrap()
        .optimized_plan()
        .unwrap();
    assert!(matches!(*shared, LogicalPlan::WithCtes { .. }));
    assert_eq!(
        collect_formatted(&ctx, &forced),
        collect_formatted(&ctx, sql)
    );

    for definition in [
        "SELECT id, MAX(v) AS n FROM items GROUP BY id",
        "SELECT id, v AS n FROM items LIMIT 1",
        "SELECT id, 100 / (v - 10) AS n FROM items",
    ] {
        let sql = format!("WITH c AS ({definition}) SELECT n FROM c UNION ALL SELECT n FROM c");
        let plan = ctx.fixture_query(&sql).unwrap().optimized_plan().unwrap();
        assert!(
            matches!(*plan, LogicalPlan::WithCtes { .. }),
            "{}",
            plan.display_tree()
        );
    }
}

#[test]
fn chained_ctes_o_of_k_and_single_pass_order_by() {
    use goose_ir::LogicalPlan;

    let mut ctx = SessionContext::new();
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Int64, false),
    ]);
    let batch = row_batch(
        &schema,
        &[
            vec![
                ScalarValue::Int64(1),
                ScalarValue::Int64(2),
                ScalarValue::Int64(3),
            ],
            vec![
                ScalarValue::Int64(30),
                ScalarValue::Int64(10),
                ScalarValue::Int64(20),
            ],
        ],
    );
    ctx.register_memory("items", schema, vec![batch]);

    // 1. 12-level chained double-referenced CTEs: O(k) plan-root CTE table (not O(2^k)).
    let mut parts = vec!["w1 AS (SELECT id FROM items WHERE id = 1)".to_string()];
    for i in 2..=12 {
        parts.push(format!(
            "w{i} AS (SELECT id FROM w{p} UNION ALL SELECT id FROM w{p})",
            p = i - 1
        ));
    }
    let cte_sql = format!("WITH {} SELECT COUNT(*) FROM w12", parts.join(", "));
    let df = ctx.fixture_query(&cte_sql).unwrap();
    let logical = df.logical_plan();

    fn count_nodes(plan: &LogicalPlan) -> usize {
        1 + plan.children().into_iter().map(count_nodes).sum::<usize>()
    }
    assert!(
        matches!(logical, LogicalPlan::WithCtes { ctes, .. } if ctes.len() == 12),
        "Expected plan-root WithCtes with 12 definitions:\n{}",
        logical.display_tree()
    );
    // Catch a rule expanding the shared definitions even if a later rule
    // shrinks the plan again. Keep the same size bound at each step.
    let check_size = |stage: &str, plan: &LogicalPlan| {
        let nodes = count_nodes(plan);
        assert!(
            nodes < 120,
            "{stage} expanded the CTE plan to {nodes} nodes"
        );
    };
    check_size("binder", logical);
    let optimized = ctx
        .optimizer()
        .optimize_with_observer(logical.clone(), Some(&ctx), |_, rule, _, plan| {
            check_size(rule, plan);
        })
        .unwrap();
    check_size("optimizer", &optimized);

    // Execute locally and on 2 in-process workers; 2^11 = 2048 rows.
    assert_eq!(
        collect_formatted(&ctx, &cte_sql),
        vec![vec!["2048".to_string()]]
    );
    let mut dist_ctx = SessionContext::with_config(
        ExecutionConfig::default()
            .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 2 }),
    );
    dist_ctx.import_session_table("items", &ctx);
    assert_eq!(
        collect_formatted(&dist_ctx, &cte_sql),
        vec![vec!["2048".to_string()]]
    );

    // 2. Single-pass ORDER BY (duplicate display labels by ordinal, hidden aggregate, unprojected
    //    column).
    for sql in [
        "SELECT id AS dup, val AS dup FROM items ORDER BY 2 DESC",
        "SELECT id FROM items ORDER BY val ASC",
        "SELECT id % 2 AS bucket FROM items GROUP BY id % 2 ORDER BY SUM(val) DESC",
    ] {
        let frame = ctx.fixture_query(sql).unwrap();
        let expected = eval_oracle(frame.logical_plan(), &ctx).unwrap();
        let expected_fmt: Vec<Vec<String>> = expected
            .iter()
            .map(|r| r.iter().map(ToString::to_string).collect())
            .collect();
        assert_eq!(collect_formatted(&ctx, sql), expected_fmt, "SQL: {sql}");
    }
}

#[test]
fn nan_zone_map_and_zero_row_const_guards() {
    let dir = TestDir::new("nan_zone_map_guards");
    let mut ctx = SessionContext::new();

    // 1. Parquet chunk [0.0, 100.0, NaN] must NOT be pruned on WHERE ABS(x) = 100.0 or -x = -100.0.
    let f_schema = Schema::new(vec![Field::new("x", DataType::Float64, true)]);
    let f_batch = row_batch(
        &f_schema,
        &[vec![
            ScalarValue::Float64(0.0),
            ScalarValue::Float64(100.0),
            ScalarValue::Float64(f64::NAN),
        ]],
    );
    let pq = dir.join("nan_vals.parquet");
    write_parquet_file(&pq, &f_schema, &[f_batch], 64).unwrap();
    ctx.register_parquet("nan_vals", vec![pq]).unwrap();
    assert_eq!(
        collect_formatted(&ctx, "SELECT x FROM nan_vals WHERE ABS(x) = 100.0"),
        vec![vec!["100".to_string()]]
    );
    assert_eq!(
        collect_formatted(&ctx, "SELECT x FROM nan_vals WHERE -x = -100.0"),
        vec![vec!["100".to_string()]]
    );

    // 2. Empty 0-row table must not trigger fallible constant evaluation errors.
    let empty_schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
    let empty_batch = RowVector::new(
        Arc::new(empty_schema.clone()),
        vec![Vector::new_null(DataType::Int64, 0)],
    )
    .unwrap();
    ctx.register_memory("empty_tbl", empty_schema, vec![empty_batch]);
    for sql in [
        "SELECT CAST('bad' AS INT) FROM empty_tbl",
        "SELECT 1.5 % 0.0 FROM empty_tbl",
        "SELECT DATE '2020-01-01' + 999999999999 FROM empty_tbl",
        "SELECT 'abc' LIKE 'a%' ESCAPE 'xx' FROM empty_tbl",
        "SELECT NULLIF('bad', DATE '2020-01-01') FROM empty_tbl",
        "SELECT COALESCE(CAST('bad' AS INT), 1) FROM empty_tbl",
        "SELECT ROUND(1.5, -999999999999) FROM empty_tbl",
    ] {
        let rows = collect_formatted(&ctx, sql);
        assert!(rows.is_empty(), "expected 0 rows for {sql}, got {rows:?}");
    }
}

#[test]
fn exact_coercion_validation_iterative_drop_and_oracle_case() {
    use goose_ir::BinaryOp;
    use goose_ir::Expr;
    use goose_ir::LogicalPlan;
    use goose_ir::ScalarFunc;
    use goose_ir::UntypedExpr;

    let mut ctx = SessionContext::new();
    let schema = Schema::new(vec![
        Field::new("f", DataType::Float64, false),
        Field::new("d", DataType::Decimal(38, 0), false),
    ]);
    let batch = RowVector::new(
        Arc::new(schema.clone()),
        vec![
            Vector::from_scalars(
                &DataType::Float64,
                &[ScalarValue::Float64(9_007_199_254_740_992.0)],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Decimal(38, 0),
                &[ScalarValue::Decimal128(1_000_000_000_000_000_001, 38, 0)],
            )
            .unwrap(),
        ],
    )
    .unwrap();
    ctx.register_memory("nums", schema, vec![batch]);

    // 1. Exact comparisons and literal coercions at the Float64 integer boundary.
    assert_eq!(
        collect_formatted(
            &ctx,
            "SELECT 9007199254740992.0 BETWEEN 9007199254740993 AND 9007199254740995"
        ),
        vec![vec!["false".to_string()]]
    );
    assert!(
        collect_formatted(
            &ctx,
            "SELECT f FROM nums WHERE f BETWEEN 9007199254740993 AND 9007199254740995"
        )
        .is_empty()
    );
    assert_eq!(
        collect_formatted(
            &ctx,
            "SELECT 9007199254740992.0 IN (9007199254740993, 9007199254740995)"
        ),
        vec![vec!["false".to_string()]]
    );
    assert!(
        collect_formatted(
            &ctx,
            "SELECT f FROM nums WHERE f IN (9007199254740994, 9007199254740996)"
        )
        .is_empty()
    );
    assert_eq!(
        collect_formatted(
            &ctx,
            "SELECT CASE d WHEN 1000000000000000000 THEN 'eq' ELSE 'ne' END FROM nums"
        ),
        vec![vec!["ne".to_string()]]
    );
    assert_eq!(
        collect_formatted(
            &ctx,
            "SELECT CASE f WHEN 9007199254740994 THEN 'eq' ELSE 'ne' END FROM nums"
        ),
        vec![vec!["ne".to_string()]]
    );

    // 2^53 + 1 cannot be represented in a Float64 column's type.
    for sql in [
        "SELECT f FROM nums WHERE f IN (9007199254740993, 9007199254740995)",
        "SELECT CASE f WHEN 9007199254740993 THEN 'eq' ELSE 'ne' END FROM nums",
    ] {
        let error = ctx.query_logical_plan(sql).expect_err("inexact literal");
        let diagnostic = error.sql_error.as_ref().expect("SQL diagnostic");
        assert_eq!(
            diagnostic.diagnostic,
            Some(goose_ir::TypeDiagnostic::NoCommonType)
        );
        let span = diagnostic.span.expect("inexact integer literal");
        assert_eq!(&sql[span.start..span.end], "9007199254740993");
    }

    // 2. Missing type validation & commutative INT + DATE & fallible NULLIF.
    for bad in [
        "SELECT NOT NOT 42",
        "SELECT 'bad' AND FALSE",
        "SELECT 'abc' + NULL",
    ] {
        assert!(
            ctx.fixture_query(bad).is_err(),
            "expected type-check error for `{bad}`"
        );
    }
    assert_eq!(
        collect_formatted(&ctx, "SELECT 1 + DATE '2020-01-01'"),
        vec![vec!["2020-01-02".to_string()]]
    );
    assert!(
        ctx.fixture_query("SELECT NULLIF('not_a_date', DATE '2020-01-01')")
            .and_then(|df| df.collect())
            .is_err(),
        "NULLIF with uncastable string vs DATE must error"
    );

    // 3. Oracle CASE without ELSE returns typed Null(Int64/Int32), not Null(Null).
    let case_df = ctx
        .fixture_query("SELECT CASE WHEN FALSE THEN 1 END")
        .unwrap();
    let oracle_rows = eval_oracle(case_df.logical_plan(), &ctx).unwrap();
    assert_eq!(oracle_rows.len(), 1);
    assert!(oracle_rows[0][0].is_null());
    assert_ne!(oracle_rows[0][0].data_type(), DataType::Null);

    // 4. Unified iterative worklist Drop on deep Expr, UntypedExpr, LogicalPlan, and alternating
    //    Expr <-> LogicalPlan chains on a 512 KiB thread stack.
    let handle = std::thread::Builder::new()
        .stack_size(512 * 1024)
        .spawn(|| {
            let mut e = Expr::Literal(ScalarValue::Int64(1));
            for _ in 0..8_000 {
                e = Expr::BinaryExpr {
                    left: Box::new(e),
                    op: BinaryOp::Add,
                    right: Box::new(Expr::Literal(ScalarValue::Int64(1))),
                    data_type: DataType::Int64,
                };
            }
            for _ in 0..2_000 {
                e = Expr::ScalarFunction {
                    func: ScalarFunc::Coalesce,
                    args: vec![e],
                    data_type: DataType::Int64,
                };
            }
            drop(e);

            let mut untyped = UntypedExpr::Literal(ScalarValue::Int64(1));
            for _ in 0..8_000 {
                untyped = UntypedExpr::BinaryExpr {
                    left: Box::new(untyped),
                    op: BinaryOp::Add,
                    right: Box::new(UntypedExpr::Literal(ScalarValue::Int64(1))),
                };
            }
            drop(untyped);

            let mut deep_typed = Expr::Literal(ScalarValue::Int64(1));
            for _ in 0..6_000 {
                deep_typed = Expr::BinaryExpr {
                    left: Box::new(deep_typed),
                    op: BinaryOp::Add,
                    right: Box::new(Expr::Literal(ScalarValue::Int64(1))),
                    data_type: DataType::Int64,
                };
            }
            let untyped_typed = UntypedExpr::Typed(deep_typed);
            drop(untyped_typed);

            let mut deep_subquery = LogicalPlan::one_row();
            for _ in 0..4_000 {
                deep_subquery = LogicalPlan::Filter {
                    input: Box::new(deep_subquery),
                    predicate: Expr::Literal(ScalarValue::Boolean(true)),
                };
            }
            let untyped_subquery = UntypedExpr::ScalarSubquery(Box::new(deep_subquery));
            drop(untyped_subquery);

            let empty = LogicalPlan::one_row();
            let mut p = empty;
            for _ in 0..4_000 {
                p = LogicalPlan::Filter {
                    input: Box::new(p),
                    predicate: Expr::ScalarSubquery(Box::new(LogicalPlan::one_row())),
                };
            }
            drop(p);
        })
        .unwrap();
    handle.join().unwrap();
}

#[test]
fn column_id_flip_join_agg_subquery_orderby_insert_dataframe() {
    use goose_sql::SchemaProvider;

    let dir = TestDir::new("column_id_flip_join");
    let config = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 2 });
    let mut dist = SessionContext::with_config(config);
    let mut local = SessionContext::new();

    // Small vs Big Parquet tables sharing column name `val` + extra unprojected column `extra`.
    let small_schema = Schema::new(vec![
        Field::new("k", DataType::Int32, false),
        Field::new("val", DataType::Int32, false),
        Field::new("extra", DataType::Int32, false),
    ]);
    let small_batch = row_batch(
        &small_schema,
        &[
            vec![ScalarValue::Int32(1), ScalarValue::Int32(2)],
            vec![ScalarValue::Int32(101), ScalarValue::Int32(202)],
            vec![ScalarValue::Int32(9), ScalarValue::Int32(9)],
        ],
    );
    let small_pq = dir.join("small.parquet");
    write_parquet_file(&small_pq, &small_schema, &[small_batch], 64).unwrap();

    let big_schema = Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("val", DataType::Int32, false),
        Field::new("extra", DataType::Int32, false),
    ]);
    let big_n = 2_000i32;
    let big_batch = row_batch(
        &big_schema,
        &[
            (0..big_n).map(|i| ScalarValue::Int32(i % 5 + 1)).collect(),
            (0..big_n).map(|i| ScalarValue::Int32(9000 + i)).collect(),
            vec![ScalarValue::Int32(7); big_n as usize],
        ],
    );
    let big_pq = dir.join("big.parquet");
    write_parquet_file(&big_pq, &big_schema, &[big_batch], 256).unwrap();

    for c in [&mut local, &mut dist] {
        c.register_parquet("small_pq", vec![small_pq.clone()])
            .unwrap();
        c.register_parquet("big_pq", vec![big_pq.clone()]).unwrap();
    }

    // 1. Distributed flip_join returns small_pq.val (101/202), never big_pq.val (9000+), and does
    //    not widen Parquet scan projections.
    let flip_sql = "SELECT a.val FROM small_pq a JOIN big_pq b ON a.k = b.id";
    let expected_flip = normalize_rows(
        eval_oracle(
            local.fixture_query(flip_sql).unwrap().logical_plan(),
            &local,
        )
        .unwrap(),
    );
    assert_eq!(collect_formatted(&dist, flip_sql), expected_flip);
    assert!(expected_flip.iter().all(|r| r[0] == "101" || r[0] == "202"));

    // 2. Distributed two-phase & eager HashAgg on duplicate group column names.
    let fact_schema = Schema::new(vec![
        Field::new("k1", DataType::Int32, false),
        Field::new("k2", DataType::Int32, false),
    ]);
    let fact_batch = row_batch(
        &fact_schema,
        &[
            vec![
                ScalarValue::Int32(1),
                ScalarValue::Int32(1),
                ScalarValue::Int32(2),
            ],
            vec![
                ScalarValue::Int32(2),
                ScalarValue::Int32(1),
                ScalarValue::Int32(2),
            ],
        ],
    );
    let dim_schema = Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("name", DataType::Utf8, false),
    ]);
    let dim_batch = row_batch(
        &dim_schema,
        &[
            vec![ScalarValue::Int32(1), ScalarValue::Int32(2)],
            vec![
                ScalarValue::Utf8("alpha".into()),
                ScalarValue::Utf8("beta".into()),
            ],
        ],
    );
    for c in [&mut local, &mut dist] {
        c.register_memory("fact", fact_schema.clone(), vec![fact_batch.clone()]);
        c.register_memory("dim", dim_schema.clone(), vec![dim_batch.clone()]);
    }
    let agg_sql = "SELECT d1.name, d2.name, COUNT(*) FROM fact JOIN dim d1 ON fact.k1 = d1.id JOIN dim d2 ON fact.k2 = d2.id GROUP BY d1.name, d2.name";
    compare_with_oracle(&local, &[&local, &dist], agg_sql).unwrap();

    // 3. Correlated EXISTS over a join with duplicate inner column names.
    register_i32_columns(&mut local, "t1", &[("id", [1, 2]), ("x", [10, 20])]);
    register_i32_columns(&mut local, "t2", &[("id", [1, 2]), ("x", [99, 88])]);
    let exists_sql = "SELECT o.id FROM t1 o WHERE EXISTS (SELECT 1 FROM t1 JOIN t2 ON t1.id = t2.id WHERE t1.x = o.x)";
    let expected_exists = normalize_rows(
        eval_oracle(
            local.fixture_query(exists_sql).unwrap().logical_plan(),
            &local,
        )
        .unwrap(),
    );
    assert_eq!(collect_formatted(&local, exists_sql), expected_exists);
    assert_eq!(expected_exists.len(), 2);

    // 4. ORDER BY output alias takes precedence over pre-alias expression.
    let ord_sql = "SELECT id AS x, -id AS id FROM t1 ORDER BY id ASC";
    let ord_rows = collect_formatted(&local, ord_sql);
    assert_eq!(
        ord_rows,
        vec![
            vec!["2".to_string(), "-2".to_string()],
            vec!["1".to_string(), "-1".to_string()],
        ]
    );

    // 5. INSERT INTO with duplicate source column names & case-insensitive sink_target.
    let tgt_dir = dir.join("tgt_tbl");
    std::fs::create_dir_all(&tgt_dir).unwrap();
    let tgt_schema = Schema::new(vec![
        Field::new("c1", DataType::Int32, false),
        Field::new("c2", DataType::Int32, false),
    ]);
    let tgt_seed = RowVector::new(
        Arc::new(tgt_schema.clone()),
        vec![
            Vector::new_null(DataType::Int32, 0),
            Vector::new_null(DataType::Int32, 0),
        ],
    )
    .unwrap();
    write_parquet_file(&tgt_dir.join("seed.parquet"), &tgt_schema, &[tgt_seed], 64).unwrap();
    local.register_parquet_dir("tgt_tbl", &tgt_dir).unwrap();
    assert!(local.sink_target("tgt_tbl").is_some());
    assert!(local.sink_target("TGT_TBL").is_none());
    local
        .fixture_query("INSERT INTO TGT_TBL SELECT a.x, b.x FROM t1 a JOIN t2 b ON a.id = b.id")
        .unwrap()
        .collect()
        .unwrap();
    // Re-register dir to inspect all written rows.
    local
        .register_parquet_dir("tgt_tbl_read", &tgt_dir)
        .unwrap();
    assert_eq!(
        collect_formatted(&local, "SELECT c1, c2 FROM tgt_tbl_read ORDER BY c1"),
        vec![
            vec!["10".to_string(), "99".to_string()],
            vec!["20".to_string(), "88".to_string()],
        ]
    );

    let joined = local
        .fixture_query("SELECT * FROM t1 a INNER JOIN t1 b ON a.id = b.id")
        .unwrap();
    let j_schema = joined.schema();
    assert_ne!(j_schema.field(0).id, j_schema.field(2).id);
    let j_batches = joined.collect().unwrap();
    assert_eq!(j_batches.iter().map(|b| b.num_rows).sum::<usize>(), 2);

    let u = local
        .fixture_query("SELECT * FROM t1 UNION ALL SELECT * FROM t2")
        .unwrap();
    assert!(u.schema().field(0).id.is_bound());
    assert_eq!(
        u.collect()
            .unwrap()
            .iter()
            .map(|b| b.num_rows)
            .sum::<usize>(),
        4
    );
}

#[test]
fn column_id_eq_union_flatten_join_reorder_cte_window_wire_and_pinned_iceberg() {
    use std::collections::hash_map::DefaultHasher;
    use std::hash::Hash;
    use std::hash::Hasher;

    use goose_distributed::protocol::BufReader;
    use goose_distributed::protocol::BufWriter;
    use goose_distributed::protocol::decode_physical_plan;
    use goose_distributed::protocol::encode_physical_plan;
    use goose_exec::planner::PhysicalPlan;
    use goose_exec::planner::PhysicalPlanner;
    use goose_ir::ColumnId;
    use goose_ir::Expr;
    use goose_ir::LogicalPlan;
    use goose_lakehouse::iceberg::metadata::IcebergTableMetadata;
    use goose_sql::SchemaProvider;

    // 1. Expr::Column & OuterColumn PartialEq/Hash compare by bound ColumnId only.
    let id = ColumnId(42);
    let c1 = Expr::Column {
        id,
        qualifier: Some("a".into()),
        name: "x".into(),
        data_type: DataType::Int64,
    };
    let c2 = Expr::Column {
        id,
        qualifier: Some("b".into()),
        name: "renamed_x".into(),
        data_type: DataType::Int64,
    };
    assert_eq!(c1, c2);
    let hash_of = |e: &Expr| {
        let mut h = DefaultHasher::new();
        e.hash(&mut h);
        h.finish()
    };
    assert_eq!(hash_of(&c1), hash_of(&c2));

    let o1 = Expr::OuterColumn {
        id,
        qualifier: Some("o1".into()),
        name: "k".into(),
        data_type: DataType::Int64,
        nullable: false,
        depth: 1,
    };
    let o2 = Expr::OuterColumn {
        id,
        qualifier: None,
        name: "other".into(),
        data_type: DataType::Int64,
        nullable: true,
        depth: 1,
    };
    assert_eq!(o1, o2);
    assert_eq!(hash_of(&o1), hash_of(&o2));

    // 2. 3-way UNION ALL flattens to a single 3-input Union.
    let mut ctx = SessionContext::new();
    let schema = Schema::new(vec![Field::new("id", DataType::Int32, false)]);
    let mk_batch = |n: i32| {
        RowVector::new(
            Arc::new(schema.clone()),
            vec![
                Vector::from_scalars(
                    &DataType::Int32,
                    &(0..n).map(ScalarValue::Int32).collect::<Vec<_>>(),
                )
                .unwrap(),
            ],
        )
        .unwrap()
    };
    ctx.register_memory("small_t", schema.clone(), vec![mk_batch(2)]);
    ctx.register_memory("med_t", schema.clone(), vec![mk_batch(50)]);
    ctx.register_memory("big_t", schema.clone(), vec![mk_batch(5_000)]);

    let u3 = ctx
        .fixture_query(
            "SELECT id FROM small_t UNION ALL SELECT id FROM med_t UNION ALL SELECT id FROM big_t",
        )
        .unwrap()
        .optimized_plan()
        .unwrap();
    assert!(
        matches!(&*u3, LogicalPlan::Union { inputs, .. } if inputs.len() == 3),
        "expected 3-way flattened Union, got:\n{}",
        u3.display_tree()
    );

    // 3. JoinReorder uses real CTE cardinality estimates (small CTE is build side, not 10,000.0).
    let cte_join_sql = "WITH c_small AS (SELECT id FROM small_t UNION ALL SELECT id FROM small_t), c_big AS (SELECT id FROM big_t UNION ALL SELECT id FROM big_t) SELECT COUNT(*) FROM c_small JOIN c_big ON c_small.id = c_big.id";
    let opt_cte_join = ctx
        .fixture_query(cte_join_sql)
        .unwrap()
        .optimized_plan()
        .unwrap();
    let est = goose_ir::stats::cardinality::estimate_cardinality(&opt_cte_join, Some(&ctx));
    assert!(est.est_rows.is_finite());
    assert_eq!(
        collect_formatted(&ctx, cte_join_sql),
        vec![vec!["8".to_string()]]
    );

    // 4. PhysicalPlan::Window preserves schema ColumnIds across wire encode/decode.
    let win_opt = ctx
        .fixture_query("SELECT id, SUM(id) OVER (ORDER BY id) AS s FROM small_t")
        .unwrap()
        .optimized_plan()
        .unwrap();
    let exec_cfg = ExecutionConfig::default();
    let cat = ctx.effective_catalog();
    let planner = PhysicalPlanner::new(&exec_cfg, &cat);
    let phys = planner.plan(&win_opt).unwrap();
    let find_window_ids = |p: &PhysicalPlan| -> Option<Vec<ColumnId>> {
        fn walk(p: &PhysicalPlan) -> Option<Vec<ColumnId>> {
            match p {
                PhysicalPlan::Window { schema, .. } => {
                    Some(schema.fields.iter().map(|f| f.id).collect())
                }
                PhysicalPlan::Project { input, .. }
                | PhysicalPlan::Filter { input, .. }
                | PhysicalPlan::Sort { input, .. }
                | PhysicalPlan::Limit { input, .. } => walk(input),
                _ => None,
            }
        }
        walk(p)
    };
    let orig_window_ids = find_window_ids(&phys).expect("expected PhysicalPlan::Window");
    assert!(orig_window_ids.iter().all(|id| id.is_bound()));
    let mut w = BufWriter::new();
    encode_physical_plan(&mut w, &phys);
    let mut r = BufReader::new(&w.buf);
    let decoded = decode_physical_plan(&mut r).unwrap();
    let decoded_window_ids =
        find_window_ids(&decoded).expect("expected decoded PhysicalPlan::Window");
    assert_eq!(decoded_window_ids, orig_window_ids);

    // 5. Pinned Iceberg time-travel table returns None from sink_target and rejects INSERT INTO.
    let dir = TestDir::new("pinned_iceberg_wire");
    let ice_dir = dir.join("ice_tbl");
    IcebergTableWriter::write_table(&ice_dir, &schema, &[mk_batch(2)], None, 64, &[]).unwrap();
    let meta = IcebergTableMetadata::load_from_table_dir(&ice_dir).unwrap();
    let snap_id = meta.current_snapshot_id.expect("expected snapshot id");
    ctx.register_iceberg("ice_pinned", &ice_dir, Some(snap_id))
        .unwrap();
    assert!(ctx.sink_target("ice_pinned").is_none());
    ctx.register_iceberg("ice_current", &ice_dir, None).unwrap();
    ctx.fixture_output("INSERT INTO ice_current SELECT id FROM small_t")
        .unwrap();
    ctx.register_iceberg("ice_current", &ice_dir, None).unwrap();
    assert_ne!(
        ctx.fixture_query("SELECT count(*) FROM ice_current")
            .unwrap()
            .collect()
            .unwrap()[0]
            .get_row(0),
        [ScalarValue::Int64(2)]
    );
    for relation in [
        format!("read_iceberg('{}')", ice_dir.display()),
        format!("'{}'", ice_dir.display()),
        "ice_pinned".to_owned(),
        "ice_current".to_owned(),
    ] {
        let sql = format!("SELECT count(*) FROM {relation} AT (VERSION => {snap_id})");
        assert_eq!(
            ctx.fixture_query(&sql).unwrap().collect().unwrap()[0].get_row(0),
            [ScalarValue::Int64(2)]
        );
        let missing = format!("SELECT * FROM {relation} AT (VERSION => {})", i64::MAX);
        assert!(ctx.fixture_query(&missing).is_err());
    }
    assert!(
        ctx.fixture_query("INSERT INTO ice_pinned SELECT id FROM small_t")
            .is_err()
    );
}

#[test]
fn lifted_cte_topo_and_elided_join_projection_keys() {
    let mut ctx = SessionContext::new();

    // 1. SubqueryDecorrelation::attach_lifted_ctes must topologically sort merged CTEs when an
    //    outer CTE contains EXISTS (WITH z AS (...), inner_cte AS (... z ...) SELECT ...).
    register_i32_columns(
        &mut ctx,
        "base_t",
        &[("id", [1, 2, 3]), ("v", [10, 20, 30])],
    );

    let nested_exists_cte_sql = "WITH outer_cte AS ( \
        SELECT id FROM base_t o WHERE EXISTS ( \
            WITH z AS (SELECT id FROM base_t WHERE v >= 20), \
                 inner_cte AS (SELECT id FROM z UNION ALL SELECT id FROM z) \
            SELECT 1 FROM inner_cte WHERE inner_cte.id = o.id \
        ) \
    ) SELECT id FROM outer_cte UNION ALL SELECT id FROM outer_cte";
    let expected = normalize_rows(
        eval_oracle(
            ctx.fixture_query(nested_exists_cte_sql)
                .unwrap()
                .logical_plan(),
            &ctx,
        )
        .unwrap(),
    );
    assert_eq!(collect_formatted(&ctx, nested_exists_cte_sql), expected);
    assert_eq!(
        expected,
        vec![
            vec!["2".to_string()],
            vec!["2".to_string()],
            vec!["3".to_string()],
            vec!["3".to_string()],
        ]
    );

    // 2. fold_elided_join_projections must resolve probe keys by ColumnId (not bare name) in a
    //    3-join pipeline with duplicate "k" column names across fact & dim1.
    register_i32_columns(
        &mut ctx,
        "fact",
        &[("id", [1, 2]), ("k", [999, 999]), ("fk3", [10, 20])],
    );
    register_i32_columns(&mut ctx, "dim1", &[("id", [1, 2]), ("k", [100, 200])]);
    register_i32_columns(&mut ctx, "dim2", &[("k", [100, 200]), ("v", [7, 8])]);
    register_i32_columns(&mut ctx, "dim3", &[("id", [10, 20])]);

    let join3_sql = "SELECT dim2.v \
        FROM fact \
        JOIN dim1 ON fact.id = dim1.id \
        JOIN dim2 ON dim1.k = dim2.k \
        JOIN dim3 ON fact.fk3 = dim3.id";
    let expected_join3 = normalize_rows(
        eval_oracle(ctx.fixture_query(join3_sql).unwrap().logical_plan(), &ctx).unwrap(),
    );
    assert_eq!(collect_formatted(&ctx, join3_sql), expected_join3);
    assert_eq!(
        expected_join3,
        vec![vec!["7".to_string()], vec!["8".to_string()]]
    );

    let joined = ctx.fixture_query("SELECT * FROM base_t a JOIN (SELECT id, v + 1 AS v_plus_1 FROM base_t) b ON a.id = b.id AND b.v_plus_1 > 15").unwrap();
    assert_eq!(
        joined
            .collect()
            .unwrap()
            .iter()
            .map(|b| b.num_rows)
            .sum::<usize>(),
        2
    );
}

#[test]
fn required_aggregate_slots_and_unique_join_properties() {
    let ctx = SessionContext::new();
    let query = "SELECT k,n FROM (SELECT k,COUNT(*) n,ARRAY_AGG(v ORDER BY v) unused FROM (VALUES (1,'x'),(1,'z'),(2,'y')) t(k,v) GROUP BY k) s ORDER BY k";
    assert!(
        !ctx.fixture_query(query)
            .unwrap()
            .optimized_plan()
            .unwrap()
            .display_tree()
            .contains("ARRAY_AGG")
    );
    assert_eq!(collect_formatted(&ctx, query), [["1", "2"], ["2", "1"]]);
    let left = "(VALUES(1),(2),(2)) l(j)";
    let right = "(SELECT k,COUNT(*) n FROM (VALUES(1),(1),(NULL)) i(k) GROUP BY k) r";
    let query = format!("SELECT COUNT(*) FROM {left} LEFT JOIN {right} ON l.j=r.k");
    assert_eq!(collect_formatted(&ctx, &query), [["3"]]);
    assert!(
        !ctx.fixture_query(&query)
            .unwrap()
            .optimized_plan()
            .unwrap()
            .display_tree()
            .contains("Join (Left)")
    );
    let multiplied =
        format!("SELECT COUNT(*) FROM {left} LEFT JOIN (VALUES(1),(1)) r(k) ON l.j=r.k");
    assert_eq!(collect_formatted(&ctx, &multiplied), [["4"]]);
    assert_eq!(
        collect_formatted(
            &ctx,
            "SELECT COUNT(*) FROM (SELECT SUM(v) FROM (VALUES(1)) t(v) WHERE FALSE) q"
        ),
        [["1"]]
    );
}

#[test]
fn folded_case_controls_subquery_cardinality_and_null_safe_correlated_groups() {
    let ctx = SessionContext::new();
    for expr in [
        "CASE WHEN 1=0 THEN (SELECT 1 UNION ALL SELECT 2) ELSE 7 END",
        "CASE 1 WHEN 2 THEN (SELECT 1 UNION ALL SELECT 2) ELSE 7 END",
        "CASE WHEN TRUE THEN 7 WHEN (SELECT 1 UNION ALL SELECT 2)>0 THEN 8 END",
    ] {
        assert_eq!(collect_formatted(&ctx, &format!("SELECT {expr}")), [["7"]]);
    }
    let q = "SELECT id,(SELECT COUNT(*) FROM (VALUES(1),(1),(NULL)) r(j) WHERE r.j IS NOT DISTINCT FROM l.k) FROM (VALUES(1,1),(2,2),(3,NULL)) l(id,k) ORDER BY id";
    assert_eq!(
        collect_formatted(&ctx, q),
        [["1", "2"], ["2", "0"], ["3", "1"]]
    );
}

#[test]
fn redundant_sort_preserves_required_direction_and_limit_boundaries() {
    let ctx = SessionContext::new();
    let q =
        "SELECT k FROM (SELECT k FROM (VALUES(4),(1),(3)) t(k) ORDER BY k) s ORDER BY k LIMIT 2";
    let query = ctx.fixture_query(q).unwrap();
    let plan = query.optimized_plan().unwrap().display_tree();
    assert_eq!(plan.matches("Sort:").count(), 1, "{plan}");
    let physical = query.physical_plan().unwrap().display_tree();
    assert!(
        physical.contains("TopNExec:") && !physical.contains("SortExec:"),
        "{physical}"
    );
    assert_eq!(collect_formatted(&ctx, q), [["1"], ["3"]]);
    let reversed = "SELECT k FROM (SELECT k FROM (VALUES(4),(1),(3)) t(k) ORDER BY k DESC LIMIT 2) s ORDER BY k LIMIT 1";
    assert_eq!(collect_formatted(&ctx, reversed), [["3"]]);
}

#[test]
fn row_dependent_case_masks_lifted_cardinality_and_scalar_payload_errors() {
    let ctx = SessionContext::new();
    let inactive = "SELECT CASE WHEN k=0 THEN (SELECT 1 UNION ALL SELECT 2) ELSE 7 END AS x FROM (VALUES(1),(2),(NULL)) t(k)";
    assert_eq!(collect_formatted(&ctx, inactive), [["7"], ["7"], ["7"]]);
    let mixed = "SELECT k, CASE k WHEN 1 THEN (SELECT v FROM (VALUES(1,9),(2,30),(2,40)) i(g,v) WHERE i.g=o.k) ELSE 7 END s FROM (VALUES(1),(2)) o(k) ORDER BY k";
    assert_eq!(collect_formatted(&ctx, mixed), [["1", "9"], ["2", "7"]]);
    let bad_payload = "SELECT k, CASE WHEN k=1 THEN (SELECT CAST(v AS BIGINT) FROM (VALUES(1,'9'),(2,'bad')) i(g,v) WHERE i.g=o.k) ELSE 7 END s FROM (VALUES(1),(2)) o(k) ORDER BY k";
    assert_eq!(
        collect_formatted(&ctx, bad_payload),
        [["1", "9"], ["2", "7"]]
    );
    let active = "SELECT CASE WHEN k=2 THEN (SELECT 1 UNION ALL SELECT 2) ELSE 7 END s FROM (VALUES(1),(2)) t(k)";
    assert!(ctx.fixture_query(active).unwrap().collect().is_err());
}

#[test]
fn range_correlated_aggregate_preserves_duplicates_and_empty_groups() {
    let ctx = SessionContext::new();
    let q = "SELECT id,(SELECT COUNT(*) FROM (VALUES(1),(1),(3),(NULL)) r(j) WHERE r.j<l.k) n FROM (VALUES(1,1),(2,2),(3,NULL),(4,2)) l(id,k) ORDER BY id";
    assert_eq!(
        collect_formatted(&ctx, q),
        [["1", "0"], ["2", "2"], ["3", "0"], ["4", "2"]]
    );
}

#[test]
fn inactive_dynamic_subquery_avoids_fallible_filters_and_aggregate_inputs() {
    let ctx = SessionContext::new();
    for sub in [
        "SELECT SUM(CAST(v AS BIGINT)) FROM (VALUES('invalid')) t(v)",
        "SELECT 1 FROM (VALUES('bad')) s(y) WHERE CAST(y AS INTEGER)>0",
        "SELECT (SELECT v FROM (VALUES(1),(2)) i(v))",
        "SELECT MAX(CAST(v AS BIGINT)) OVER () FROM (VALUES('bad')) i(v)",
        "SELECT 1 FROM (VALUES('bad')) l(v) JOIN (VALUES('bad')) r(j) ON CAST(l.v AS INT)=CAST(r.j AS INT)",
    ] {
        let q = format!("SELECT CASE WHEN k=0 THEN ({sub}) ELSE 7 END x FROM (VALUES(1),(2)) t(k)");
        assert_eq!(collect_formatted(&ctx, &q), [["7"], ["7"]]);
        let q = q.replace("k=0", "k=1");
        assert!(ctx.fixture_query(&q).unwrap().collect().is_err());
    }
    let mixed = "SELECT CASE WHEN k=1 THEN (SELECT SUM(CAST(v AS BIGINT)) FROM (VALUES(1,'9'),(2,'bad')) i(g,v) WHERE g=o.k) ELSE 7 END s FROM (VALUES(1),(2)) o(k) ORDER BY k";
    assert_eq!(collect_formatted(&ctx, mixed), [["9"], ["7"]]);
    let filter = "SELECT CASE WHEN k IS NULL THEN (SELECT COUNT(*) FROM (VALUES(CAST(NULL AS BIGINT),'9'),(2,'bad')) i(g,v) WHERE g IS NOT DISTINCT FROM o.k AND CAST(v AS BIGINT)>0) ELSE 7 END s FROM (VALUES(CAST(NULL AS BIGINT)),(2)) o(k) ORDER BY k NULLS FIRST";
    assert_eq!(collect_formatted(&ctx, filter), [["1"], ["7"]]);
}

#[test]
fn one_sided_on_predicates_filter_only_nonpreserved_rows() {
    let ctx = SessionContext::new();
    let left = "(VALUES(1),(2),(3)) l(k)";
    let right = "(VALUES(1,'keep'),(1,'bad'),(2,NULL),(4,'keep')) r(j,note)";
    let on = "l.k=r.j AND r.note NOT LIKE '%bad%'";
    let sql = format!("SELECT l.k,r.j FROM {left} LEFT JOIN {right} ON {on} ORDER BY l.k,r.j");
    assert_eq!(
        collect_formatted(&ctx, &sql),
        [["1", "1"], ["2", "NULL"], ["3", "NULL"]]
    );
    let p = ctx
        .fixture_query(&sql)
        .unwrap()
        .optimized_plan()
        .unwrap()
        .display_tree();
    assert!(
        p.contains("Filter:")
            && !p
                .lines()
                .any(|l| l.contains("Join (Left)") && l.contains("LIKE")),
        "{p}"
    );
    let sql = format!("SELECT l.k,r.j FROM {right} RIGHT JOIN {left} ON {on} ORDER BY l.k,r.j");
    assert_eq!(
        collect_formatted(&ctx, &sql),
        [["1", "1"], ["2", "NULL"], ["3", "NULL"]]
    );
    let sql = format!("SELECT COUNT(*) FROM {left} FULL JOIN {right} ON {on}");
    assert_eq!(collect_formatted(&ctx, &sql), [["6"]]);
    let sql = format!("SELECT COUNT(*) FROM {left} LEFT JOIN {right} ON l.k=r.j AND l.k=99");
    assert_eq!(collect_formatted(&ctx, &sql), [["3"]]);
    let sql = "SELECT l.k,r.j FROM (VALUES(1)) l(k) LEFT JOIN (VALUES(2,'bad')) r(j,s) ON l.k=r.j AND CAST(s AS BIGINT)>0";
    assert_eq!(collect_formatted(&ctx, sql), [["1", "NULL"]]);
    // Under one-way refinement, pushing an infallible non-preserved ON predicate may skip failing
    // rows that do not satisfy it; rows that pass the predicate still raise the cast error.
    let sql = "SELECT COUNT(*) FROM (VALUES(1)) l(k) LEFT JOIN (VALUES('bad',0)) r(j,keep) ON l.k=CAST(r.j AS BIGINT) AND r.keep=1";
    assert_eq!(collect_formatted(&ctx, sql), [["1"]]);
    let sql = "SELECT COUNT(*) FROM (VALUES('bad')) l(k) LEFT JOIN (VALUES(1,0)) r(j,keep) ON CAST(l.k AS BIGINT)=r.j AND r.keep=1";
    assert_eq!(collect_formatted(&ctx, sql), [["1"]]);
    let sql = "SELECT l.k, r.j FROM (VALUES(1)) l(k) LEFT JOIN (VALUES('bad',1)) r(j,keep) ON l.k=CAST(r.j AS BIGINT) AND r.keep=1";
    assert!(ctx.fixture_query(sql).unwrap().collect().is_err());
    let sql = "SELECT l.k, r.j FROM (VALUES('bad')) l(k) LEFT JOIN (VALUES(1,1)) r(j,keep) ON CAST(l.k AS BIGINT)=r.j AND r.keep=1";
    assert!(ctx.fixture_query(sql).unwrap().collect().is_err());
}

#[test]
fn every_applied_rewrite_preserves_typed_rows_and_proven_bounds() {
    use std::collections::HashSet;

    use goose_ir::properties::LogicalProperties;

    let mut ctx = SessionContext::new();
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("k", DataType::Int64, true),
    ]);
    let keys = [Some(4), None, Some(1), Some(4), None, Some(-2), Some(1)];
    let rows = row_batch(
        &schema,
        &[
            (0..keys.len() as i64).map(ScalarValue::Int64).collect(),
            keys.iter()
                .map(|k| k.map_or(ScalarValue::Null(DataType::Int64), ScalarValue::Int64))
                .collect(),
        ],
    );
    ctx.register_memory("t", schema, vec![rows]);
    let mut rules_seen = HashSet::new();
    for sql in [
        "SELECT id FROM t WHERE k IN (1, 4) AND id >= 2 ORDER BY id",
        "SELECT k FROM t WHERE k IS NULL UNION ALL SELECT k FROM t WHERE k IS NULL",
        "SELECT DISTINCT k FROM t WHERE id >= 1 ORDER BY k NULLS FIRST",
        "SELECT g, n FROM (SELECT k AS g, COUNT(*) AS n, SUM(id) AS unused FROM t GROUP BY k) s ORDER BY g NULLS LAST",
        "SELECT a.id, b.id FROM t a LEFT JOIN t b ON a.k=b.k WHERE a.id < 5 ORDER BY a.id, b.id",
        "WITH a AS (SELECT k, id FROM t WHERE id > 1) SELECT k FROM a WHERE k IS NOT NULL ORDER BY k, id LIMIT 3 OFFSET 1",
        "SELECT COUNT(*) FROM t WHERE id < 0",
        "SELECT id, CASE WHEN k IS NULL THEN 0 ELSE 7 / (id+1) END FROM t ORDER BY id",
        "SELECT CAST('invalid' AS BIGINT) FROM t WHERE id < 6",
    ] {
        let plan = ctx.query_logical_plan(sql).unwrap();
        let ordered = plan_is_ordered(&plan);
        let evaluate = |p: &LogicalPlan| {
            eval_oracle(p, &ctx)
                .map(|mut rows| {
                    if !ordered {
                        rows.sort();
                    }
                    rows
                })
                .map_err(|e| e.code)
        };
        let expected = evaluate(&plan);
        let schema = plan.schema();
        let check = |rule: &str, p: &LogicalPlan| {
            let observed = p.schema();
            let fields = |s: Schema| {
                s.fields
                    .into_iter()
                    .map(|f| (f.name, f.data_type, f.nullable))
                    .collect::<Vec<_>>()
            };
            assert_eq!(
                fields(observed),
                fields(schema.clone()),
                "{rule} changed schema: {sql}"
            );
            let actual = evaluate(p);
            assert_eq!(actual, expected, "{rule} changed rows or error: {sql}");
            if let Ok(rows) = actual {
                let facts = LogicalProperties::derive(p);
                assert!(
                    rows.len() >= facts.min_rows
                        && facts.max_rows.is_none_or(|max| rows.len() <= max),
                    "{rule} derived invalid cardinality {facts:?}: {sql}"
                );
                for key in facts.candidate_keys() {
                    let mut seen = HashSet::new();
                    for row in &rows {
                        assert!(
                            seen.insert(key.iter().map(|&i| &row[i]).collect::<Vec<_>>()),
                            "{rule} derived a duplicate key {key:?}: {sql}"
                        );
                    }
                }
            }
        };
        let optimized = plan.try_map_plan(|plan| {
            ctx.optimizer()
                .optimize_with_observer(plan, None, |_, rule, changed, p| {
                    if changed {
                        rules_seen.insert(rule);
                        check(rule, p);
                    }
                })
        });
        match optimized {
            Ok(p) => check("final", &p),
            Err(e) => assert_eq!(expected.unwrap_err(), e.code(), "{sql}"),
        }
    }
    for rule in ["PredicatePushdown", "ProjectionPruning"] {
        assert!(rules_seen.contains(rule), "missing coverage for {rule}");
    }
}

#[test]
fn distributed_join_subset_witnesses_reuse_partitions_for_equivalent_sql_orders() {
    let cfg = ExecutionConfig {
        broadcast_threshold_bytes: 0,
        ..ExecutionConfig::default()
            .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 3 })
    };
    let mut broadcast = SessionContext::with_config(
        ExecutionConfig::default()
            .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 3 }),
    );
    let mut ctx = SessionContext::with_config(cfg);
    for (name, columns, n) in [
        ("f", vec!["x", "y"], 60),
        ("a", vec!["ax"], 31),
        ("b", vec!["by"], 35),
        ("c", vec!["cx"], 38),
    ] {
        let schema = Schema::new(
            columns
                .iter()
                .map(|k| Field::new(*k, DataType::Int64, true))
                .collect(),
        );
        let data = columns
            .iter()
            .enumerate()
            .map(|(j, _)| {
                (0..n)
                    .map(|i| {
                        if i % 13 == 0 {
                            ScalarValue::Null(DataType::Int64)
                        } else {
                            ScalarValue::Int64(i * (j + 1) as i64 % 17)
                        }
                    })
                    .collect()
            })
            .collect::<Vec<_>>();
        let batch = row_batch(&schema, &data);
        broadcast.register_memory(name, schema.clone(), vec![batch.clone()]);
        ctx.register_memory(name, schema, vec![batch]);
    }
    for (from, hash_exchanges, expected) in [
        (
            "f JOIN a ON f.x=a.ax JOIN b ON f.y=b.by JOIN c ON f.x=c.cx",
            5,
            "404",
        ),
        (
            "f JOIN b ON f.y=b.by JOIN a ON f.x=a.ax JOIN c ON f.x=c.cx",
            5,
            "404",
        ),
        ("f JOIN a ON f.x=a.ax JOIN c ON f.x=c.cx", 3, "206"),
        ("f JOIN a ON f.x=a.ax JOIN b ON f.y=b.by", 4, "183"),
    ] {
        let sql = format!("SELECT COUNT(*) FROM {from}");
        let query = ctx.fixture_query(&sql).unwrap();
        let plan = query.physical_plan().unwrap().display_tree();
        assert_eq!(
            plan.matches("ShuffleExchangeExec: Hash").count(),
            hash_exchanges,
            "{plan}"
        );
        assert_eq!(collect_formatted(&ctx, &sql), vec![vec![expected]]);
        // A coordinator can learn the TCP pool only after it optimized the local
        // plan, including provisioned workers that have yet to register.
        let local = SessionContext::new();
        let prepared = local
            .optimizer()
            .optimize_pre_routing(query.logical_plan().clone(), Some(&ctx), false)
            .unwrap();
        let remote = ExecutionConfig {
            broadcast_threshold_bytes: 0,
            ..ExecutionConfig::default().with_execution_mode(ExecutionMode::DistributedTcp {
                worker_addrs: Vec::new(),
            })
        };
        let routed = local
            .optimizer()
            .finalize_for_topology(
                prepared,
                remote.planning_workers(3),
                remote.broadcast_threshold_bytes,
                Some(&ctx),
            )
            .unwrap()
            .plan;
        let sources = ctx.effective_catalog();
        let physical = goose_exec::PhysicalPlanner::new_with_stats(&remote, &sources, Some(&ctx))
            .plan_for_workers(&routed, 3)
            .unwrap();
        assert_eq!(
            physical
                .display_tree()
                .matches("ShuffleExchangeExec: Hash")
                .count(),
            hash_exchanges,
            "{sql}\n{}",
            physical.display_tree()
        );
    }
    let sql = "SELECT COUNT(*) FROM f JOIN a ON f.x=a.ax JOIN b ON f.y=b.by JOIN c ON f.x=c.cx";
    assert!(
        broadcast
            .fixture_query(sql)
            .unwrap()
            .physical_plan()
            .unwrap()
            .display_tree()
            .contains("Broadcast")
    );
    assert_eq!(collect_formatted(&broadcast, sql), vec![vec!["404"]]);
}

#[test]
fn semi_and_anti_preserve_candidate_multiplicity_with_unequal_witnesses() {
    let values = |xs: &[Option<i64>]| {
        xs.iter()
            .map(|x| x.map_or(ScalarValue::Null(DataType::Int64), ScalarValue::Int64))
            .collect::<Vec<_>>()
    };
    for drivers in [1, 4] {
        let mut ctx =
            SessionContext::with_config(ExecutionConfig::default().with_num_drivers(drivers));
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("k", DataType::Int64, true),
            Field::new("x", DataType::Int64, true),
        ]);
        let candidates = row_batch(
            &schema,
            &[
                values(&[
                    Some(1),
                    Some(1),
                    Some(3),
                    Some(4),
                    Some(4),
                    Some(5),
                    Some(6),
                    Some(7),
                    Some(8),
                    Some(9),
                    Some(10),
                ]),
                values(&[
                    Some(1),
                    Some(1),
                    Some(1),
                    Some(2),
                    Some(2),
                    Some(3),
                    None,
                    Some(4),
                    Some(2),
                    Some(5),
                    Some(6),
                ]),
                values(&[
                    Some(10),
                    Some(10),
                    Some(20),
                    Some(5),
                    Some(5),
                    None,
                    Some(5),
                    Some(99),
                    Some(6),
                    Some(i64::MIN),
                    Some(9),
                ]),
            ],
        );
        ctx.register_memory("candidates", schema, vec![candidates]);
        let schema = Schema::new(vec![
            Field::new("k", DataType::Int64, true),
            Field::new("x", DataType::Int64, true),
        ]);
        let first = row_batch(
            &schema,
            &[
                values(&[
                    Some(1),
                    Some(1),
                    Some(1),
                    Some(2),
                    Some(3),
                    None,
                    Some(5),
                    Some(6),
                ]),
                values(&[
                    Some(10),
                    Some(10),
                    None,
                    Some(5),
                    Some(6),
                    Some(20),
                    Some(i64::MAX),
                    None,
                ]),
            ],
        );
        // The interior witness alone changes this key's maximum across batches.
        let mut run_values = [Some(5); 32];
        run_values[1] = None;
        run_values[2] = Some(6);
        let last = row_batch(&schema, &[values(&[Some(2); 32]), values(&run_values)]);
        let mut batches = vec![first; 512];
        batches.push(last);
        ctx.register_memory("witnesses", schema, batches);
        let probe = "SELECT c.id FROM candidates c WHERE EXISTS (SELECT 1 FROM witnesses w WHERE c.k = w.k AND c.x <> w.x)";
        let dir = TestDir::new("semi-candidate-plan");
        let ctx = ctx.with_spill_dir(dir.path());
        let profile = ctx.fixture_query(probe).unwrap().explain_analyze().unwrap();
        assert!(profile.contains("candidate extrema"), "{profile}");
        // Both predicates see the same candidate row, even when duplicates survive.
        // The anti join rejects a candidate only if that key has a smaller witness.
        let both = "SELECT c.id FROM candidates c
            WHERE EXISTS (SELECT 1 FROM witnesses a WHERE a.k=c.k AND a.x<>c.x)
            AND NOT EXISTS (SELECT 1 FROM witnesses b WHERE b.k=c.k AND b.x<c.x)
            ORDER BY c.id";
        let expected = [4, 4, 9].map(|id| vec![id.to_string()]);
        assert_eq!(collect_formatted(&ctx, both), expected);
        // This disjunction can match NULL witnesses, so an extrema summary cannot represent it.
        let general = "SELECT c.id FROM candidates c WHERE EXISTS (SELECT 1 FROM witnesses w WHERE c.k=w.k AND (c.x<>w.x OR w.x IS NULL)) ORDER BY c.id";
        let expected = [1, 1, 3, 4, 4, 8, 9, 10].map(|id| vec![id.to_string()]);
        assert_eq!(collect_formatted(&ctx, general), expected);
        assert!(
            !ctx.fixture_query(general)
                .unwrap()
                .explain_analyze()
                .unwrap()
                .contains("candidate extrema")
        );
        for (operator, flipped, matching) in [
            ("<>", "<>", vec![3, 4, 8, 9]),
            ("<", ">", vec![4, 9]),
            ("<=", ">=", vec![1, 4, 8, 9]),
            (">", "<", vec![3, 8]),
            (">=", "<=", vec![1, 3, 4, 8]),
        ] {
            for (quantifier, keep_match) in [("EXISTS", true), ("NOT EXISTS", false)] {
                let expected = [1, 1, 3, 4, 4, 5, 6, 7, 8, 9, 10]
                    .into_iter()
                    .filter(|id| matching.contains(id) == keep_match)
                    .map(|id| vec![id.to_string()])
                    .collect::<Vec<_>>();
                for residual in [format!("c.x {operator} w.x"), format!("w.x {flipped} c.x")] {
                    let sql = format!(
                        "SELECT c.id FROM candidates c WHERE {quantifier} (SELECT 1 FROM witnesses w WHERE c.k = w.k AND {residual}) ORDER BY c.id"
                    );
                    assert_eq!(
                        collect_formatted(&ctx, &sql),
                        expected,
                        "{drivers} drivers, {sql}"
                    );
                }
            }
        }
    }
}

#[test]
fn candidate_witness_prefilter_preserves_errors_and_limits() {
    let dir = TestDir::new("candidate-witness-filter");
    let mut ctx = SessionContext::with_config(ExecutionConfig::default().with_num_drivers(1))
        .with_spill_dir(dir.path());
    let schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
        Field::new("s", DataType::Utf8, false),
    ]);
    let make = |key, text: &str, n| {
        row_batch(
            &schema,
            &[
                vec![ScalarValue::Int64(key); n],
                vec![ScalarValue::Int64(1); n],
                vec![ScalarValue::Utf8(text.to_owned()); n],
            ],
        )
    };
    ctx.register_memory("c", schema.clone(), vec![make(1, "1", 2)]);
    let mut batches = vec![make(100, "invalid", 256); 128];
    batches.extend(vec![make(1, "1", 256); 128]);
    ctx.register_memory("w", schema.clone(), batches);
    let query = |source: &str| {
        format!(
            "SELECT count(*) FROM c WHERE EXISTS (
        SELECT 1 FROM ({source}) q WHERE c.k=q.id AND c.v<=q.x)"
        )
    };
    let plain = query("SELECT k AS id, v AS x FROM w");
    assert_eq!(collect_formatted(&ctx, &plain), vec![vec!["2"]]);
    let profile = ctx
        .fixture_query(&plain)
        .unwrap()
        .explain_analyze()
        .unwrap();
    assert!(
        profile.contains("candidate extrema") && profile.contains("k exact"),
        "{profile}"
    );
    // The only matching key is after the limit. Pushing membership below the limit
    // would expose this match, or hide the cast failure on the unmatchable key.
    let limited = query("SELECT k AS id, v AS x FROM w LIMIT 4096");
    assert_eq!(collect_formatted(&ctx, &limited), vec![vec!["0"]]);
    for source in [
        "SELECT k AS id, CAST(s AS BIGINT) AS x FROM w",
        "SELECT k AS id, v AS x FROM w WHERE CAST(s AS BIGINT) > 0",
    ] {
        let query = ctx.fixture_query(&query(source)).unwrap();
        assert!(query.collect().is_err(), "{source}");
    }
    ctx.register_memory(
        "c",
        schema.clone(),
        vec![make(1, "1", 2), make(i64::MAX, "1", 1)],
    );
    assert_eq!(collect_formatted(&ctx, &plain), vec![vec!["2"]]);
    let wide = ctx
        .fixture_query(&plain)
        .unwrap()
        .explain_analyze()
        .unwrap();
    assert!(
        wide.contains("candidate extrema") && wide.contains("k bloom"),
        "{wide}"
    );
}

#[test]
fn candidate_join_respects_observed_rows_and_no_scratch_headroom() {
    let dir = TestDir::new("candidate-headroom");
    let register = |ctx: &mut SessionContext, name: &str, rows: i64| {
        let schema = Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("v", DataType::Int64, false),
        ]);
        let batches = (0..rows)
            .step_by(256)
            .map(|start| {
                let range = start..(start + 256).min(rows);
                row_batch(
                    &schema,
                    &[
                        range.clone().map(ScalarValue::Int64).collect(),
                        range
                            .map(|i| ScalarValue::Int64(i + i64::from(name == "witness")))
                            .collect(),
                    ],
                )
            })
            .collect();
        ctx.register_memory(name, schema, batches);
    };
    for scratch in [false, true] {
        let config = ExecutionConfig::default()
            .with_num_drivers(2)
            .with_memory_limit_bytes(Some(2 << 20));
        let mut ctx = SessionContext::with_config(config);
        if scratch {
            ctx = ctx.with_spill_dir(dir.path());
        }
        register(&mut ctx, "probe", 3000);
        register(&mut ctx, "witness", 8192);
        // A data-dependent filter keeps every probe. Its estimate makes the
        // candidate orientation attractive, but the observed row count exceeds 1/4.
        let sql = "SELECT count(*) FROM probe p WHERE p.v >= p.k AND EXISTS (SELECT 1 FROM witness w WHERE p.k=w.k AND p.v<w.v)";
        assert_eq!(collect_formatted(&ctx, sql), vec![vec!["3000"]]);
        let profile = ctx.fixture_query(sql).unwrap().explain_analyze().unwrap();
        assert!(!profile.contains("candidate extrema"), "{profile}");

        assert!(profile.contains("CandidateReplay"), "{profile}");

        // A small candidate set fits in the pool with either scratch setting.
        register(&mut ctx, "tiny", 1);
        let sql = "SELECT count(*) FROM tiny p WHERE EXISTS (SELECT 1 FROM witness w WHERE p.k=w.k AND p.v<w.v)";
        assert_eq!(collect_formatted(&ctx, sql), vec![vec!["1"]]);
        let profile = ctx.fixture_query(sql).unwrap().explain_analyze().unwrap();
        assert!(profile.contains("candidate extrema"), "{profile}");
    }
    // A 3,000-row index (~96 KiB) fits comfortably inside a 448 KiB pool alongside streaming
    // witness scan and Bloom headroom without needlessly falling back to Grace spill.
    let config = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_batch_size(256)
        .with_memory_limit_bytes(Some(448 << 10));
    let mut ctx = SessionContext::with_config(config).with_spill_dir(dir.path());
    register(&mut ctx, "probe", 3000);
    register(&mut ctx, "witness", 32_768);
    let sql = "SELECT count(*) FROM probe p WHERE NOT EXISTS (SELECT 1 FROM witness w WHERE p.k=w.k AND p.v<w.v)";
    assert_eq!(collect_formatted(&ctx, sql), vec![vec!["0"]]);
    let profile = ctx.fixture_query(sql).unwrap().explain_analyze().unwrap();
    assert!(profile.contains("candidate extrema"), "{profile}");

    // Even when the actual row ratio is favorable, a high-NDV index can still exhaust
    // headroom. The ordinary Grace build then reuses the captured candidates on disk.
    let config = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_batch_size(256)
        .with_memory_limit_bytes(Some(448 << 10));
    let mut ctx = SessionContext::with_config(config).with_spill_dir(dir.path());
    register(&mut ctx, "probe", 8000);
    register(&mut ctx, "witness", 65_536);
    let sql = "SELECT count(*) FROM probe p WHERE NOT EXISTS (SELECT 1 FROM witness w WHERE p.k=w.k AND p.v<w.v)";
    assert_eq!(collect_formatted(&ctx, sql), vec![vec!["0"]]);
    let profile = ctx.fixture_query(sql).unwrap().explain_analyze().unwrap();
    assert!(
        profile.contains("CandidateReplay") && profile.contains("grace-spill"),
        "{profile}"
    );
}

#[test]
fn larger_integer_candidates_filter_the_witness_scan_within_budget() {
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("k", DataType::Int64, true),
    ]);
    let rows = 2048;
    let ids = (0..rows).map(ScalarValue::Int64).collect::<Vec<_>>();
    let candidates = row_batch(
        &schema,
        &[
            ids.clone(),
            (0..rows)
                .map(|id| match id % 4 {
                    0 => ScalarValue::Null(DataType::Int64),
                    1 | 2 => ScalarValue::Int64(4),
                    _ => ScalarValue::Int64(-7),
                })
                .collect(),
        ],
    );
    let witnesses = row_batch(
        &schema,
        &[
            ids,
            (0..rows)
                .map(|id| match id {
                    0 => ScalarValue::Null(DataType::Int64),
                    1 => ScalarValue::Int64(4),
                    _ => ScalarValue::Int64(99),
                })
                .collect(),
        ],
    );
    for mib in [64, 256] {
        let config = ExecutionConfig::default()
            .with_num_drivers(4)
            .with_memory_limit_bytes(Some(mib << 20));
        let mut ctx = SessionContext::with_config(config);
        ctx.register_memory("candidates", schema.clone(), vec![candidates.clone(); 50]);
        ctx.register_memory("witnesses", schema.clone(), vec![witnesses.clone(); 420]);
        for (op, expected) in [("EXISTS", "51200"), ("NOT EXISTS", "51150")] {
            let sql = format!(
                "SELECT count(*) FROM candidates p WHERE p.id <> 0 AND
                {op} (SELECT 1 FROM witnesses w WHERE p.k=w.k)"
            );
            let profile = ctx.fixture_query(&sql).unwrap().explain_analyze().unwrap();
            // EXISTS builds the smaller candidate side and streams the witnesses.
            let filtered = if op == "EXISTS" {
                "HashJoinExec (RightSemi"
            } else {
                "build scan filtered=true"
            };
            assert!(profile.contains(filtered), "{profile}");
            assert_eq!(collect_formatted(&ctx, &sql), vec![vec![expected]]);
        }
    }
}

#[test]
fn range_grouping_joins_cross_file_endpoints_and_declines_null_statistics() {
    let dir = TestDir::new("complete-key-domains");
    let mut ctx = SessionContext::with_config(ExecutionConfig::default().with_num_drivers(2))
        .with_spill_dir(dir.path());
    let schema = Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("v", DataType::Int64, false),
    ]);
    let mut paths = Vec::new();
    for (i, keys) in [
        vec![Some(2), Some(0), Some(2)],
        vec![Some(2), Some(3), Some(2)],
        vec![Some(7)],
        vec![Some(8)],
        vec![Some(11)],
        vec![Some(13)],
        vec![None, None, None, None],
    ]
    .into_iter()
    .enumerate()
    {
        let batch = row_batch(
            &schema,
            &[
                keys.iter()
                    .map(|k| k.map_or(ScalarValue::Null(DataType::Int64), ScalarValue::Int64))
                    .collect(),
                vec![ScalarValue::Int64(1); keys.len()],
            ],
        );
        // Each boundary key appears in both files, across fragmented row groups.
        let path = dir.join(format!("{i}.parquet"));
        write_parquet_file(&path, &schema, &[batch], 2).unwrap();
        paths.push(path);
    }
    paths.reverse();
    let cache = Arc::new({
        let cache_dir = dir.join("cache");
        goose_io::run_io(async move {
            goose_io::CachingObjectStore::open(
                &cache_dir,
                &goose_io::CacheSettings::default(),
                Arc::new(goose_io::LocalFileStore::default()),
            )
            .await
        })
        .unwrap()
    });
    let open_stored = |name: &str, files, store| {
        Arc::new(
            goose_io::ParquetTableSource::open_with_object_store(
                name,
                files,
                store,
                Default::default(),
            )
            .unwrap(),
        )
    };
    ctx.register_table(
        "cached",
        open_stored("cached", paths[1..].to_vec(), cache.clone()),
    );
    let remote = Arc::new(goose_io::SimulatedObjectStore::new(Default::default()));
    ctx.register_table("remote", open_stored("remote", paths[1..].to_vec(), remote));
    ctx.register_parquet("nonnull", paths[1..].to_vec())
        .unwrap();
    ctx.register_parquet("nullable", paths).unwrap();
    for (table, expected) in [
        ("nonnull", vec![vec!["2", "4"]]),
        ("cached", vec![vec!["2", "4"]]),
        ("remote", vec![vec!["2", "4"]]),
        ("nullable", vec![vec!["2", "4"], vec!["NULL", "4"]]),
    ] {
        let sql = format!(
            "SELECT k, sum(v) AS s FROM {table} GROUP BY k HAVING sum(v) > 3 ORDER BY k NULLS LAST"
        );
        assert_eq!(collect_formatted(&ctx, &sql), expected);
    }
    // Keep the immutable data pages intact but give one split a contradictory
    // signed INT64 footer interval. Both copies must still combine before HAVING.
    let actual = 0x1234_5678_7654_3210_i64;
    let claimed = actual + 20;
    let repeated = row_batch(
        &schema,
        &[
            vec![ScalarValue::Int64(actual); 2],
            vec![ScalarValue::Int64(1); 2],
        ],
    );
    let mut forged_paths = vec![
        dir.join("3.parquet"),
        dir.join("4.parquet"),
        dir.join("5.parquet"),
    ];
    for i in 0..2 {
        let path = dir.join(format!("forged-{i}.parquet"));
        write_parquet_file(&path, &schema, std::slice::from_ref(&repeated), 20).unwrap();
        if i == 0 {
            let mut file = std::fs::read(&path).unwrap();
            let end = file.len() - 8;
            let len = u32::from_le_bytes(file[end..end + 4].try_into().unwrap()) as usize;
            let footer = &mut file[end - len..end];
            let mut replaced = 0;
            for pos in 0..=footer.len() - 8 {
                if footer[pos..pos + 8] == actual.to_le_bytes() {
                    footer[pos..pos + 8].copy_from_slice(&claimed.to_le_bytes());
                    replaced += 1;
                }
            }
            assert!(replaced >= 2);
            std::fs::write(&path, file).unwrap();
        }
        forged_paths.push(path);
    }
    ctx.register_table("forged", open_stored("forged", forged_paths, cache));
    let sql = "SELECT k,sum(v) FROM forged GROUP BY k HAVING sum(v)>3";
    assert_eq!(
        collect_formatted(&ctx, sql),
        vec![vec![actual.to_string(), "4".into()]]
    );
}

#[test]
fn range_grouping_preserves_complete_groups_during_spill() {
    let dir = TestDir::new("range-group-spill");
    let schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]);
    // One range exceeds the quota on its own. The small neighbours allow
    // concurrent work without two large spill merges competing for the quota.
    let wide_keys = 32_768;
    let mut paths = Vec::new();
    for run in 0..8 {
        let keys = if run == 0 { wide_keys } else { 256 };
        let values = (0..keys * 2)
            .map(|i| ScalarValue::Int64(run * wide_keys + (i * 7919) % keys))
            .collect();
        let batch = row_batch(
            &schema,
            &[
                values,
                (0..keys * 2)
                    .map(|i| ScalarValue::Int64(if i % keys == 0 { 2 } else { 1 }))
                    .collect(),
            ],
        );
        let path = dir.join(format!("{run}.parquet"));
        write_parquet_file(&path, &schema, &[batch], 8192).unwrap();
        paths.push(path);
    }
    for drivers in [1, 2] {
        let mut ctx = SessionContext::with_config(
            ExecutionConfig::default()
                .with_num_drivers(drivers)
                .with_memory_limit_bytes(Some(768 << 10)),
        )
        .with_spill_dir(dir.path());
        ctx.register_parquet("items", paths.clone()).unwrap();
        let sql = "SELECT COUNT(*) FROM (SELECT k FROM items GROUP BY k HAVING SUM(v)=4) q";
        let query = ctx.fixture_query(sql).unwrap();
        let (batches, profile) = query.collect_with_profile().unwrap();
        let tree = profile.format_tree();
        assert!(
            profile.aggregate_spilled_bytes() > 0,
            "{drivers} driver(s): {tree}"
        );
        let rows = concat_batches_to_rows(Arc::new(query.schema()), &batches).unwrap();
        assert_eq!(format_rows(rows), [["8"]]);
    }
}

#[test]
fn outer_count_reduces_fact_rows_before_the_distributed_join_exchange() {
    let config = ExecutionConfig {
        broadcast_threshold_bytes: 0,
        ..ExecutionConfig::default().with_execution_mode(ExecutionMode::DistributedTcp {
            worker_addrs: Vec::new(),
        })
    };
    let mut ctx = SessionContext::with_config(config.clone());
    register_i32_columns(&mut ctx, "d", &[("dk", [0, 1, 2, 3])]);
    register_i32_columns(&mut ctx, "f", &[("fk", [1; 128]), ("v", [2; 128])]);
    let query = ctx
        .fixture_query("SELECT dk, COUNT(v) FROM d LEFT JOIN f ON dk=fk GROUP BY dk")
        .unwrap();
    let logical = ctx
        .optimizer()
        .optimize_pre_routing(query.logical_plan().clone(), Some(&ctx), false)
        .unwrap();
    let routed = ctx
        .optimizer()
        .finalize_for_topology(
            logical,
            config.planning_workers(3),
            config.broadcast_threshold_bytes,
            Some(&ctx),
        )
        .unwrap()
        .plan;
    let sources = ctx.effective_catalog();
    let physical = goose_exec::PhysicalPlanner::new_with_stats(&config, &sources, Some(&ctx))
        .plan_for_workers(&routed, 3)
        .unwrap();
    let tree = physical.display_tree();
    let scan = tree
        .lines()
        .position(|l| l.contains("MorselScanExec: f"))
        .unwrap();
    // Follow only this scan's ancestors. A sibling exchange cannot prove placement.
    let lines: Vec<_> = tree.lines().take(scan + 1).collect();
    let mut nesting = usize::MAX;
    let mut partial = false;
    let mut exchange = false;
    for line in lines.into_iter().rev() {
        let depth = line
            .chars()
            .take_while(|c| matches!(c, ' ' | '│' | '├' | '└' | '─'))
            .count()
            / 3;
        if depth >= nesting {
            continue;
        }
        nesting = depth;
        partial |= line.contains("HashAggExec") && line.contains("COUNT(v)");
        if partial && line.contains("ShuffleExchangeExec: Hash") {
            exchange = true;
        }
        if line.contains("HashJoinExec") {
            break;
        }
    }
    assert!(exchange, "{tree}");
}

#[test]
fn independent_quantified_comparison_avoids_all_probe_value_pairs() {
    let ctx = SessionContext::new();
    let frame = ctx
        .fixture_query("SELECT p > ANY (SELECT v FROM range(256) r(v)) FROM range(128) probes(p)")
        .unwrap();
    let (batches, profile) = frame.collect_with_profile().unwrap();
    let rows = concat_batches_to_rows(Arc::new(frame.schema()), &batches).unwrap();
    assert_eq!(rows.len(), 128);
    assert_eq!(
        rows.iter()
            .filter(|row| row[0] == ScalarValue::Boolean(true))
            .count(),
        127
    );
    let mut pending = vec![profile.root.as_ref().unwrap()];
    while let Some(node) = pending.pop() {
        assert!(
            node.metrics.rows_out <= 256,
            "{} produced {} rows",
            node.operator,
            node.metrics.rows_out
        );
        pending.extend(&node.children);
    }
}

#[test]
fn offset_equality_uses_only_certified_domains_for_early_evaluation() {
    let dir = TestDir::new("checked_join_offset");
    let mut ctx = SessionContext::new();
    let schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]);
    for (name, values) in [("bounded", [2, 3]), ("extreme", [2, i64::MAX])] {
        let file = dir.join(format!("{name}.parquet"));
        let batch = row_batch(
            &schema,
            &[
                vec![ScalarValue::Int64(1), ScalarValue::Int64(1)],
                values.map(ScalarValue::Int64).to_vec(),
            ],
        );
        write_parquet_file(&file, &schema, &[batch], 1).unwrap();
        ctx.register_parquet(name, vec![file]).unwrap();
    }
    fn has_pair(plan: &LogicalPlan) -> bool {
        matches!(
            plan,
            LogicalPlan::Join {
                left,
                right,
                condition: Some(cond),
                ..
            } if goose_ir::split_join_condition_with(
                Some(cond),
                &left.schema_ref(),
                &right.schema_ref(),
                |_| true,
            )
            .0
            .len() >= 2
        ) || plan.children().into_iter().any(has_pair)
    }
    let sql = |source| format!("SELECT a.v FROM bounded a, {source} b WHERE a.k=b.k AND a.v=b.v+1");
    let safe = ctx
        .fixture_query(&sql("bounded"))
        .unwrap()
        .optimized_plan()
        .unwrap();
    assert!(has_pair(&safe), "{}", safe.display_tree());
    assert_eq!(
        collect_formatted(&ctx, &sql("bounded")),
        vec![vec!["3".to_owned()]]
    );
    let unsafe_query = ctx.fixture_query(&sql("extreme")).unwrap();
    let fallback = unsafe_query.optimized_plan().unwrap();
    fn has_offset_filter(plan: &LogicalPlan) -> bool {
        matches!(plan, LogicalPlan::Filter { predicate, .. } if predicate.to_string().contains(" + "))
            || plan.children().into_iter().any(has_offset_filter)
    }
    assert!(
        !has_pair(&fallback) && has_offset_filter(&fallback),
        "{}",
        fallback.display_tree()
    );
    let error = unsafe_query.collect().unwrap_err();
    assert!(
        format!("{error:?}").to_lowercase().contains("overflow"),
        "{error:?}"
    );
    assert!(
        collect_formatted(
            &ctx,
            "SELECT a.v FROM (VALUES (9, 1)) a(k,v), extreme b
         WHERE a.k=b.k AND a.v=b.v+1",
        )
        .is_empty()
    );
    let ranks = "WITH r AS (SELECT k, RANK() OVER (PARTITION BY k ORDER BY v) AS rn FROM bounded)
        SELECT a.rn FROM r a, r b WHERE a.k=b.k AND a.rn=b.rn+1";
    let plan = ctx.fixture_query(ranks).unwrap().optimized_plan().unwrap();
    assert!(has_pair(&plan), "{}", plan.display_tree());
    assert_eq!(collect_formatted(&ctx, ranks), vec![vec!["2".to_owned()]]);

    struct PointOnly;
    impl goose_ir::StatisticsProvider for PointOnly {
        fn table_stats(&self, _: &str) -> Option<goose_ir::TableStatistics> {
            Some(goose_ir::TableStatistics {
                num_rows: Some(goose_ir::stats::Estimate::Point {
                    value: 1,
                    source: goose_ir::stats::Provenance::Catalog,
                }),
                total_byte_size: None,
            })
        }
    }
    // A point estimate of one would make this addition appear safe, but the
    // actual second rank overflows. Neither missing stats nor a point is a cap.
    let near_max = ranks.replace("b.rn+1", "b.rn+9223372036854775806");
    let query = ctx.fixture_query(&near_max).unwrap();
    for stats in [None, Some(&PointOnly as &dyn goose_ir::StatisticsProvider)] {
        let plan = goose_optimizer::Optimizer::new()
            .optimize_with_stats(query.logical_plan().clone(), stats)
            .unwrap();
        assert!(
            !has_pair(&plan) && has_offset_filter(&plan),
            "{}",
            plan.display_tree()
        );
    }
    assert!(query.collect().is_err());
}

#[test]
fn fact_partial_preserves_conditional_sum_and_count_states() {
    let dir = TestDir::new("dimension_case");
    let mut ctx = SessionContext::new();
    let fact = Schema::new(vec![
        Field::new("fk", DataType::Int64, false),
        Field::new("v", DataType::Int64, true),
        Field::new("large", DataType::Int64, false),
    ]);
    let dim = Schema::new(vec![
        Field::new("dk", DataType::Int64, false),
        Field::new("week", DataType::Int64, false),
        Field::new("day", DataType::Int64, false),
    ]);
    let vals = |values: &[i64]| values.iter().copied().map(ScalarValue::Int64).collect();
    let fb = row_batch(
        &fact,
        &[
            (0..1024).map(|i| ScalarValue::Int64(i % 2)).collect(),
            (0..1024)
                .map(|i| {
                    if i % 2 == 0 {
                        ScalarValue::Null(DataType::Int64)
                    } else {
                        ScalarValue::Int64(7)
                    }
                })
                .collect(),
            (0..1024)
                .map(|i| {
                    ScalarValue::Int64(match i {
                        n if n % 2 == 0 => i64::MAX,
                        1 | 3 => i64::MAX,
                        5 | 7 => -i64::MAX,
                        _ => 7,
                    })
                })
                .collect(),
        ],
    );
    // Duplicate a dimension match in week two; week three has no day two.
    let db = row_batch(
        &dim,
        &[
            vals(&[0, 1, 1, 0]),
            vals(&[1, 2, 2, 3]),
            vals(&[2, 2, 2, 1]),
        ],
    );
    for (name, schema, batch) in [("f", fact, fb), ("d", dim, db)] {
        let path = dir.join(format!("{name}.parquet"));
        write_parquet_file(&path, &schema, &[batch], 128).unwrap();
        ctx.register_parquet(name, vec![path]).unwrap();
    }
    let sql = "SELECT week, SUM(CASE WHEN day=2 THEN v END), SUM(CASE WHEN day=2 THEN v ELSE CAST(0 AS BIGINT) END), COUNT(CASE WHEN day=2 THEN v END), COUNT(CASE WHEN day=2 THEN v ELSE CAST(0 AS BIGINT) END) FROM f JOIN d ON fk=dk GROUP BY week ORDER BY week";
    let profile = ctx
        .fixture_query(sql)
        .unwrap()
        .collect_with_profile()
        .unwrap()
        .1
        .format_tree();
    assert!(profile.contains("(Partial)"), "{profile}");
    assert_eq!(
        collect_formatted(&ctx, sql),
        [
            ["1", "NULL", "NULL", "0", "0"],
            ["2", "7168", "7168", "1024", "1024"],
            ["3", "NULL", "0", "0", "512"]
        ]
    );

    // Key 0's partial exceeds i64 before either dimension match tests week = 2.
    let masked = "SELECT week, SUM(CASE WHEN week=2 THEN large END),
                         SUM(CASE WHEN week=2 THEN large ELSE CAST(0 AS BIGINT) END)
                  FROM f JOIN d ON fk=dk GROUP BY week ORDER BY week";
    let profile = ctx
        .fixture_query(masked)
        .unwrap()
        .collect_with_profile()
        .unwrap()
        .1
        .format_tree();
    assert!(profile.contains("(Partial)"), "{profile}");
    assert_eq!(
        collect_formatted(&ctx, masked),
        [
            ["1", "NULL", "0"],
            ["2", "7112", "7112"],
            ["3", "NULL", "0"]
        ]
    );
    let selected = masked.replace("week=2", "week=1");
    let err = ctx.fixture_query(&selected).unwrap().collect().unwrap_err();
    assert!(
        format!("{err:?}").to_lowercase().contains("overflow"),
        "{err:?}"
    );

    // Mixed plain + conditional aggregates share the same fact-side partial aggregation.
    let mixed = "SELECT week, SUM(v), SUM(CASE WHEN day=2 THEN v END), COUNT(*)
                 FROM f JOIN d ON fk=dk GROUP BY week ORDER BY week";
    let profile = ctx
        .fixture_query(mixed)
        .unwrap()
        .collect_with_profile()
        .unwrap()
        .1
        .format_tree();
    assert!(profile.contains("(Partial)"), "{profile}");
    assert_eq!(
        collect_formatted(&ctx, mixed),
        [
            ["1", "NULL", "NULL", "512"],
            ["2", "7168", "7168", "1024"],
            ["3", "NULL", "NULL", "512"]
        ]
    );
}

#[test]
fn eager_case_subtraction_preserves_overflow_on_matched_and_unmatched_rows() {
    let dir = TestDir::new("bounded_subtraction");
    let mut ctx = SessionContext::new();
    let dims = Schema::new(vec![
        Field::new("dk", DataType::Int64, false),
        Field::new("label", DataType::Int64, false),
    ]);
    let dim = row_batch(
        &dims,
        &[vec![ScalarValue::Int64(1)], vec![ScalarValue::Int64(8)]],
    );
    let dp = dir.join("d.parquet");
    write_parquet_file(&dp, &dims, &[dim], 64).unwrap();
    ctx.register_parquet("d", vec![dp]).unwrap();
    for (name, risky) in [("safe", false), ("unmatched", true), ("matched", true)] {
        let schema = Schema::new(
            ["fk", "a", "b"]
                .map(|c| Field::new(c, DataType::Int64, false))
                .to_vec(),
        );
        let rows = row_batch(
            &schema,
            &[
                (0..1024)
                    .map(|i| ScalarValue::Int64(if i == 0 && name == "unmatched" { 2 } else { 1 }))
                    .collect(),
                (0..1024)
                    .map(|i| ScalarValue::Int64(if risky && i == 0 { i64::MAX } else { 2 }))
                    .collect(),
                vec![ScalarValue::Int64(-1); 1024],
            ],
        );
        let p = dir.join(format!("{name}.parquet"));
        write_parquet_file(&p, &schema, &[rows], 64).unwrap();
        ctx.register_parquet(name, vec![p]).unwrap();
        let sql = format!(
            "SELECT label,SUM(CASE WHEN a-b>1 THEN 1 ELSE 0 END) FROM {name} JOIN d ON fk=dk GROUP BY label"
        );
        let df = ctx.fixture_query(&sql).unwrap();
        if name == "matched" {
            assert!(df.collect().is_err());
            continue;
        }
        let (_, profile) = df.collect_with_profile().unwrap();
        assert_eq!(
            profile.format_tree().contains("(Partial)"),
            !risky,
            "{}",
            profile.format_tree()
        );
        assert_eq!(
            collect_formatted(&ctx, &sql),
            [["8", if risky { "1023" } else { "1024" }]]
        );
    }
}

#[test]
fn group_dictionary_decodes_labels_and_keeps_text_used_by_an_aggregate() {
    let mut ctx = SessionContext::with_config(ExecutionConfig::default().with_num_drivers(2));
    let fact = Schema::new(vec![
        Field::new("fk", DataType::Int32, false),
        Field::new("bucket", DataType::Int32, false),
        Field::new("units", DataType::Int32, false),
    ]);
    let dim = Schema::new(vec![
        Field::new("dk", DataType::Int32, false),
        Field::new("label", DataType::Utf8, true),
        Field::new("price", DataType::Int32, false),
    ]);
    let labels = [
        None,
        Some("long label zulu"),
        Some("long label alpha"),
        Some(""),
    ];
    let fact_rows = row_batch(
        &fact,
        &[
            (0..4096).map(|r| ScalarValue::Int32(r % 32)).collect(),
            (0..4096).map(|r| ScalarValue::Int32(r % 3)).collect(),
            (0..4096).map(|r| ScalarValue::Int32(r % 7)).collect(),
        ],
    );
    let dim_rows = row_batch(
        &dim,
        &[
            (0..32).map(ScalarValue::Int32).collect(),
            (0..32)
                .map(|i| {
                    labels[i % 4].map_or(ScalarValue::Null(DataType::Utf8), |s| {
                        ScalarValue::Utf8(s.into())
                    })
                })
                .collect(),
            (0..32).map(|r| ScalarValue::Int32(r % 5 + 1)).collect(),
        ],
    );
    let sql = "SELECT label, bucket, SUM(units*price) FROM f JOIN d ON fk=dk
               GROUP BY label, bucket ORDER BY label ASC NULLS LAST, bucket LIMIT 4";
    // Increasing the number of groups forces disk spill in the constrained session.
    let dir = TestDir::new("dictionary-topn-spill");
    let config = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_batch_size(128)
        .with_memory_limit_bytes(Some(256 << 10));
    let mut tight = SessionContext::with_config(config).with_spill_dir(dir.path());
    let mut many_groups = fact_rows.clone();
    let buckets: Vec<_> = (0..4096).map(ScalarValue::Int32).collect();
    many_groups.columns[1] = Vector::from_scalars(&DataType::Int32, &buckets).unwrap();
    tight.register_memory(
        "f",
        fact.clone(),
        (0..4096)
            .step_by(128)
            .map(|i| many_groups.slice(i, 128))
            .collect(),
    );
    tight.register_memory("d", dim.clone(), vec![dim_rows.clone()]);
    let (ranked, profile) = tight
        .fixture_query(sql)
        .unwrap()
        .collect_with_profile()
        .unwrap();
    let tree = profile.format_tree();
    assert!(
        tree.contains("dictionary group key=label") && profile.aggregate_spilled_bytes() > 0,
        "{tree}"
    );
    let rows: Vec<_> = ranked
        .iter()
        .flat_map(|batch| batch.active_indices().map(|i| batch.get_row(i)))
        .collect();
    let expected_rows = [3, 7, 11, 15].map(|i| {
        vec![
            ScalarValue::Utf8(String::new()),
            ScalarValue::Int32(i),
            ScalarValue::Int64(i64::from((i % 7) * (i % 5 + 1))),
        ]
    });
    assert_eq!(rows, expected_rows);
    ctx.register_memory("f", fact, vec![fact_rows]);
    ctx.register_memory("d", dim, vec![dim_rows]);
    let mut expected = std::collections::BTreeMap::new();
    for i in 0..4096 {
        *expected
            .entry((labels[i % 4].map(str::to_owned), (i % 3) as i32))
            .or_insert(0_i64) += ((i % 7) * ((i % 32) % 5 + 1)) as i64;
    }
    // The first non-null label gets code zero and sorts last. LIMIT crosses
    // a label boundary so sorting the internal codes would select other groups.
    let (ranked, profile) = ctx
        .fixture_query(sql)
        .unwrap()
        .collect_with_profile()
        .unwrap();
    assert!(profile.format_tree().contains("dictionary group key=label"));
    let actual: Vec<_> = ranked
        .iter()
        .flat_map(|batch| batch.active_indices().map(|i| batch.get_row(i)))
        .collect();
    let first_four: Vec<_> = expected
        .iter()
        .filter_map(|((label, bucket), sum)| {
            Some(vec![
                ScalarValue::Utf8(label.as_ref()?.clone()),
                ScalarValue::Int32(*bucket),
                ScalarValue::Int64(*sum),
            ])
        })
        .take(4)
        .collect();
    assert_eq!(actual, first_four);
    for (extra, should_encode) in [("", true), (", min(label)", false)] {
        let sql = format!(
            "SELECT label, bucket, SUM(units*price){extra} FROM f JOIN d ON fk=dk GROUP BY label, bucket"
        );
        let (batches, profile) = ctx
            .fixture_query(&sql)
            .unwrap()
            .collect_with_profile()
            .unwrap();
        let profile = profile.format_tree();
        assert_eq!(
            profile.contains("dictionary group key=label"),
            should_encode,
            "{profile}"
        );
        let mut actual = std::collections::BTreeMap::new();
        for batch in batches {
            for i in batch.active_indices() {
                let row = batch.get_row(i);
                let label = match &row[0] {
                    ScalarValue::Null(_) => None,
                    ScalarValue::Utf8(s) => Some(s.to_string()),
                    v => panic!("expected text label, got {v:?}"),
                };
                let ScalarValue::Int32(bucket) = row[1] else {
                    panic!("expected group bucket")
                };
                let ScalarValue::Int64(sum) = row[2] else {
                    panic!("expected SUM")
                };
                if !should_encode {
                    assert_eq!(row[0], row[3]);
                }
                assert!(actual.insert((label, bucket), sum).is_none());
            }
        }
        assert_eq!(actual, expected);
    }
}

#[test]
fn multi_column_build_dictionaries_preserve_groups_and_spill() {
    let fact = Schema::new(vec![
        Field::new("item_fk", DataType::Int32, false),
        Field::new("cc_fk", DataType::Int32, false),
        Field::new("yr", DataType::Int32, false),
        Field::new("moy", DataType::Int32, false),
        Field::new("amt", DataType::Int64, false),
    ]);
    let item = Schema::new(vec![
        Field::new("i_pk", DataType::Int32, false),
        Field::new("cat", DataType::Utf8, true),
        Field::new("brand", DataType::Utf8, true),
    ]);
    let cc = Schema::new(vec![
        Field::new("cc_pk", DataType::Int32, false),
        Field::new("cc_name", DataType::Utf8, true),
    ]);
    let cats = [Some("Electronics"), Some("Books"), None, Some("Sports")];
    let brands = [
        Some("exportibrand #1001"),
        Some("amalgamalg #2002"),
        None,
        Some("univamalg #3003"),
    ];
    let centers = [
        Some("North Midwest"),
        Some("Pacific Northwest"),
        None,
        Some("Mid Atlantic"),
    ];
    let item_rows = row_batch(
        &item,
        &[
            (0..64).map(ScalarValue::Int32).collect(),
            (0..64)
                .map(|i| {
                    cats[i % 4].map_or(ScalarValue::Null(DataType::Utf8), |s| {
                        ScalarValue::Utf8(s.into())
                    })
                })
                .collect(),
            (0..64)
                .map(|i| {
                    brands[(i / 2) % 4].map_or(ScalarValue::Null(DataType::Utf8), |s| {
                        ScalarValue::Utf8(s.into())
                    })
                })
                .collect(),
        ],
    );
    let cc_rows = row_batch(
        &cc,
        &[
            (0..6).map(ScalarValue::Int32).collect(),
            (0..6)
                .map(|i| {
                    centers[i % 4].map_or(ScalarValue::Null(DataType::Utf8), |s| {
                        ScalarValue::Utf8(s.into())
                    })
                })
                .collect(),
        ],
    );
    let n = 4096usize;
    let fact_rows = row_batch(
        &fact,
        &[
            (0..n)
                .map(|i| ScalarValue::Int32((i % 64) as i32))
                .collect(),
            (0..n).map(|i| ScalarValue::Int32((i % 6) as i32)).collect(),
            (0..n)
                .map(|i| ScalarValue::Int32(1998 + (i % 3) as i32))
                .collect(),
            (0..n)
                .map(|i| ScalarValue::Int32(1 + (i % 12) as i32))
                .collect(),
            (0..n)
                .map(|i| ScalarValue::Int64((i % 19) as i64))
                .collect(),
        ],
    );
    let mut expected = std::collections::BTreeMap::new();
    for i in 0..n {
        let cat = cats[(i % 64) % 4].map(str::to_owned);
        let brand = brands[((i % 64) / 2) % 4].map(str::to_owned);
        let center = centers[(i % 6) % 4].map(str::to_owned);
        let yr = 1998 + (i % 3) as i32;
        let moy = 1 + (i % 12) as i32;
        *expected
            .entry((cat, brand, center, yr, moy))
            .or_insert(0_i64) += (i % 19) as i64;
    }
    let sql = "SELECT cat, brand, cc_name, yr, moy, SUM(amt)
               FROM f JOIN item ON item_fk = i_pk JOIN cc ON cc_fk = cc_pk
               GROUP BY cat, brand, cc_name, yr, moy";

    let mut ctx = SessionContext::new();
    ctx.register_memory("f", fact.clone(), vec![fact_rows.clone()]);
    ctx.register_memory("item", item.clone(), vec![item_rows.clone()]);
    ctx.register_memory("cc", cc.clone(), vec![cc_rows.clone()]);
    let (batches, profile) = ctx
        .fixture_query(sql)
        .unwrap()
        .collect_with_profile()
        .unwrap();
    let tree = profile.format_tree();
    assert!(
        tree.contains("dictionary group key=cat")
            && tree.contains("dictionary group key=brand")
            && tree.contains("dictionary group key=cc_name"),
        "{tree}"
    );
    let extract = |batches: Vec<RowVector>| {
        let mut got = std::collections::BTreeMap::new();
        for batch in batches {
            for i in batch.active_indices() {
                let r = batch.get_row(i);
                let text = |v: &ScalarValue| match v {
                    ScalarValue::Null(_) => None,
                    ScalarValue::Utf8(s) => Some(s.to_string()),
                    other => panic!("expected text, got {other:?}"),
                };
                let ScalarValue::Int32(yr) = r[3] else {
                    panic!("expected yr")
                };
                let ScalarValue::Int32(moy) = r[4] else {
                    panic!("expected moy")
                };
                let ScalarValue::Int64(sum) = r[5] else {
                    panic!("expected sum")
                };
                assert!(
                    got.insert((text(&r[0]), text(&r[1]), text(&r[2]), yr, moy), sum)
                        .is_none()
                );
            }
        }
        got
    };
    assert_eq!(extract(batches), expected);

    // Tight memory with high group cardinality forces disk spill on the multi-dictionary +
    // static-packed-hash path.
    let dir = TestDir::new("multi-dict-spill");
    let config = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_batch_size(128)
        .with_memory_limit_bytes(Some(192 << 10));
    let mut tight = SessionContext::with_config(config).with_spill_dir(dir.path());
    let mut many_groups = fact_rows.clone();
    let many_moy: Vec<_> = (0..n).map(|i| ScalarValue::Int32(i as i32)).collect();
    many_groups.columns[3] = Vector::from_scalars(&DataType::Int32, &many_moy).unwrap();
    let mut expected_spilled = std::collections::BTreeMap::new();
    for i in 0..n {
        let cat = cats[(i % 64) % 4].map(str::to_owned);
        let brand = brands[((i % 64) / 2) % 4].map(str::to_owned);
        let center = centers[(i % 6) % 4].map(str::to_owned);
        let yr = 1998 + (i % 3) as i32;
        let moy = i as i32;
        *expected_spilled
            .entry((cat, brand, center, yr, moy))
            .or_insert(0_i64) += (i % 19) as i64;
    }
    tight.register_memory(
        "f",
        fact,
        (0..n)
            .step_by(128)
            .map(|i| many_groups.slice(i, 128))
            .collect(),
    );
    tight.register_memory("item", item, vec![item_rows]);
    tight.register_memory("cc", cc, vec![cc_rows]);
    let mut spilled_stream = tight.fixture_query(sql).unwrap().execute_stream().unwrap();
    let mut spilled_got = std::collections::BTreeMap::new();
    for batch in spilled_stream.by_ref() {
        spilled_got.extend(extract(vec![batch.unwrap()]));
    }
    let spilled_profile = spilled_stream.profile().unwrap();
    let spilled_tree = spilled_profile.format_tree();
    assert!(
        spilled_tree.contains("dictionary group key=cat")
            && spilled_tree.contains("dictionary group key=brand")
            && spilled_tree.contains("dictionary group key=cc_name")
            && spilled_profile.aggregate_spilled_bytes() > 0,
        "{spilled_tree}"
    );
    assert_eq!(spilled_got, expected_spilled);
}

#[test]
fn union_fact_partial_preserves_conditional_sum_and_count_states() {
    let dir = TestDir::new("eager_union_pivot");
    let mut ctx = SessionContext::new();
    let f1 = Schema::new(vec![
        Field::new("a_fk", DataType::Int64, false),
        Field::new("a_val", DataType::Int64, true),
    ]);
    let f2 = Schema::new(vec![
        Field::new("b_fk", DataType::Int64, false),
        Field::new("b_val", DataType::Int64, true),
    ]);
    let dim = Schema::new(vec![
        Field::new("dk", DataType::Int64, false),
        Field::new("week", DataType::Int64, false),
        Field::new("day", DataType::Int64, false),
    ]);
    let vals = |xs: &[i64]| xs.iter().copied().map(ScalarValue::Int64).collect();
    let f1b = row_batch(
        &f1,
        &[
            (0..512).map(|i| ScalarValue::Int64(i % 2)).collect(),
            (0..512)
                .map(|i| {
                    if i % 2 == 0 {
                        ScalarValue::Null(DataType::Int64)
                    } else {
                        ScalarValue::Int64(5)
                    }
                })
                .collect(),
        ],
    );
    let f2b = row_batch(
        &f2,
        &[
            (0..512).map(|i| ScalarValue::Int64(i % 2)).collect(),
            (0..512)
                .map(|i| {
                    if i % 2 == 0 {
                        ScalarValue::Null(DataType::Int64)
                    } else {
                        ScalarValue::Int64(9)
                    }
                })
                .collect(),
        ],
    );
    let db = row_batch(
        &dim,
        &[
            vals(&[0, 1, 1, 0]),
            vals(&[1, 2, 2, 3]),
            vals(&[2, 2, 2, 1]),
        ],
    );
    for (name, schema, batch) in [("f1", f1, f1b), ("f2", f2, f2b), ("d", dim, db)] {
        let path = dir.join(format!("{name}.parquet"));
        write_parquet_file(&path, &schema, &[batch], 128).unwrap();
        ctx.register_parquet(name, vec![path]).unwrap();
    }
    let sql = "WITH u AS (
                   SELECT a_fk AS fk, a_val AS v FROM f1
                   UNION ALL
                   SELECT b_fk AS fk, b_val AS v FROM f2
               )
               SELECT week,
                      SUM(CASE WHEN day=2 THEN v END),
                      SUM(CASE WHEN day=2 THEN v ELSE CAST(0 AS BIGINT) END),
                      COUNT(CASE WHEN day=2 THEN v END),
                      COUNT(CASE WHEN day=2 THEN v ELSE CAST(0 AS BIGINT) END)
               FROM u JOIN d ON fk=dk GROUP BY week ORDER BY week";
    let profile = ctx
        .fixture_query(sql)
        .unwrap()
        .collect_with_profile()
        .unwrap()
        .1
        .format_tree();
    assert!(profile.contains("(Partial)"), "{profile}");
    assert_eq!(
        collect_formatted(&ctx, sql),
        [
            ["1", "NULL", "NULL", "0", "0"],
            ["2", "7168", "7168", "1024", "1024"],
            ["3", "NULL", "0", "0", "512"]
        ]
    );

    // Blocking branch inside UNION ALL is not treated as a raw fact input.
    let blocking = "WITH u AS (
                        SELECT a_fk AS fk, SUM(a_val) AS v FROM f1 GROUP BY a_fk
                        UNION ALL
                        SELECT b_fk AS fk, b_val AS v FROM f2
                    )
                    SELECT week, SUM(CASE WHEN day=2 THEN v END)
                    FROM u JOIN d ON fk=dk GROUP BY week ORDER BY week";
    let profile = ctx
        .fixture_query(blocking)
        .unwrap()
        .collect_with_profile()
        .unwrap()
        .1
        .format_tree();
    assert!(!profile.contains("(Partial)"), "{profile}");
    assert_eq!(
        collect_formatted(&ctx, blocking),
        [["1", "NULL"], ["2", "7168"], ["3", "NULL"]]
    );
}

#[test]
fn outer_disjunctive_semi_preserves_null_keys_and_matches_unoptimized() {
    let mut ctx = SessionContext::new();
    let mk_schema = |k: &str, v: &str| {
        Schema::new(vec![
            Field::new(k, DataType::Int64, true),
            Field::new(v, DataType::Int64, true),
        ])
    };
    let opt = |x: Option<i64>| x.map_or(ScalarValue::Null(DataType::Int64), ScalarValue::Int64);
    let ss_schema = mk_schema("sk", "sq");
    let ws_schema = mk_schema("wk", "wq");
    let cs_schema = mk_schema("ck", "cq");
    // Include NULL join keys on all three sides, unmatched left keys (5),
    // R1-only match with 0 vs >0 vs NULL sum (1, 2, 6), R2-only match (3),
    // and both-side match (4).
    let ss_batch = row_batch(
        &ss_schema,
        &[
            vec![
                opt(None),
                opt(Some(1)),
                opt(Some(1)),
                opt(Some(2)),
                opt(Some(3)),
                opt(Some(4)),
                opt(Some(5)),
                opt(Some(6)),
            ],
            vec![
                opt(Some(99)),
                opt(Some(10)),
                opt(Some(5)),
                opt(Some(20)),
                opt(Some(30)),
                opt(Some(40)),
                opt(Some(50)),
                opt(Some(60)),
            ],
        ],
    );
    let ws_batch = row_batch(
        &ws_schema,
        &[
            vec![
                opt(None),
                opt(Some(1)),
                opt(Some(2)),
                opt(Some(4)),
                opt(Some(6)),
            ],
            vec![
                opt(Some(7)),
                opt(Some(3)),
                opt(Some(0)),
                opt(Some(8)),
                opt(None),
            ],
        ],
    );
    let cs_batch = row_batch(
        &cs_schema,
        &[
            vec![opt(None), opt(Some(3)), opt(Some(4))],
            vec![opt(Some(9)), opt(Some(6)), opt(Some(2))],
        ],
    );
    ctx.register_memory("ss", ss_schema, vec![ss_batch]);
    ctx.register_memory("ws", ws_schema, vec![ws_batch]);
    ctx.register_memory("cs", cs_schema, vec![cs_batch]);

    let sql = "WITH
        l AS (SELECT sk, SUM(sq) AS ss_qty FROM ss GROUP BY sk),
        r1 AS (SELECT wk, SUM(wq) AS ws_qty FROM ws GROUP BY wk),
        r2 AS (SELECT ck, SUM(cq) AS cs_qty FROM cs GROUP BY ck)
        SELECT l.sk, l.ss_qty, COALESCE(r1.ws_qty, 0) + COALESCE(r2.cs_qty, 0) AS other_qty
        FROM l
        LEFT JOIN r1 ON l.sk = r1.wk
        LEFT JOIN r2 ON l.sk = r2.ck
        WHERE COALESCE(r1.ws_qty, 0) > 0 OR COALESCE(r2.cs_qty, 0) > 0
        ORDER BY l.sk";
    let profile = ctx
        .fixture_query(sql)
        .unwrap()
        .collect_with_profile()
        .unwrap()
        .1
        .format_tree();
    assert!(
        profile.contains("MaterializeCte")
            && profile.contains("CteScan")
            && profile.contains("LeftSemi"),
        "expected CTE-shared LeftSemi filter pushed below left HashAgg:\n{profile}"
    );
    // Keys 1 (ws=3), 3 (cs=6), 4 (ws=8, cs=2) survive; NULL, 2 (ws=0), 5 (unmatched), 6 (ws=NULL)
    // drop.
    assert_eq!(
        collect_formatted(&ctx, sql),
        [["1", "15", "3"], ["3", "30", "6"], ["4", "40", "10"]]
    );

    // Left-side disjunct allows NULL/unmatched rows to survive: must NOT rewrite and must keep
    // them.
    let neg_sql = "WITH
        l AS (SELECT sk, SUM(sq) AS ss_qty FROM ss GROUP BY sk),
        r1 AS (SELECT wk, SUM(wq) AS ws_qty FROM ws GROUP BY wk),
        r2 AS (SELECT ck, SUM(cq) AS cs_qty FROM cs GROUP BY ck)
        SELECT l.sk, l.ss_qty
        FROM l
        LEFT JOIN r1 ON l.sk = r1.wk
        LEFT JOIN r2 ON l.sk = r2.ck
        WHERE l.ss_qty > 55 OR COALESCE(r1.ws_qty, 0) > 0 OR COALESCE(r2.cs_qty, 0) > 0
        ORDER BY l.sk ASC NULLS LAST";
    let neg_profile = ctx
        .fixture_query(neg_sql)
        .unwrap()
        .collect_with_profile()
        .unwrap()
        .1
        .format_tree();
    assert!(
        !neg_profile.contains("LeftSemi"),
        "left-side disjunct must not derive LeftSemi:\n{neg_profile}"
    );
    assert_eq!(
        collect_formatted(&ctx, neg_sql),
        [
            ["1", "15"],
            ["3", "30"],
            ["4", "40"],
            ["6", "60"],
            ["NULL", "99"]
        ]
    );
}

#[test]
fn outer_disjunctive_semi_project_below_innermost_join_and_sibling_union_branches() {
    let mut ctx = SessionContext::new();
    let i64_vals = |xs: &[i64]| xs.iter().copied().map(ScalarValue::Int64).collect();

    // 1. Reordered / pruned projections below innermost LEFT JOIN (both bare scan & Aggregate).
    let base_schema = Schema::new(vec![
        Field::new("a", DataType::Int64, false),
        Field::new("unused_x", DataType::Int64, false),
        Field::new("k", DataType::Int64, false),
    ]);
    let right_schema = Schema::new(vec![
        Field::new("rk", DataType::Int64, false),
        Field::new("rv", DataType::Int64, true),
    ]);
    // Column `a` (900..903) is disjoint from `k` (1..4); swapping them would drop all rows.
    ctx.register_memory(
        "l_wide",
        base_schema.clone(),
        vec![row_batch(
            &base_schema,
            &[
                i64_vals(&[901, 902, 903, 904]),
                i64_vals(&[10, 20, 30, 40]),
                i64_vals(&[1, 2, 3, 4]),
            ],
        )],
    );
    ctx.register_memory(
        "r1_a",
        right_schema.clone(),
        vec![row_batch(
            &right_schema,
            &[i64_vals(&[1, 3]), i64_vals(&[5, 0])],
        )],
    );
    ctx.register_memory(
        "r2_a",
        right_schema.clone(),
        vec![row_batch(
            &right_schema,
            &[i64_vals(&[2, 3]), i64_vals(&[7, 9])],
        )],
    );
    let reordered_sql = "SELECT l.k, l.a, COALESCE(r1.rv, 0) + COALESCE(r2.rv, 0) AS total
        FROM (SELECT k, a FROM l_wide) l
        LEFT JOIN r1_a r1 ON l.k = r1.rk
        LEFT JOIN r2_a r2 ON l.k = r2.rk
        WHERE COALESCE(r1.rv, 0) > 0 OR COALESCE(r2.rv, 0) > 0
        ORDER BY l.k";
    assert_eq!(
        collect_formatted(&ctx, reordered_sql),
        [["1", "901", "5"], ["2", "902", "7"], ["3", "903", "9"]]
    );

    let pruned_agg_sql = "SELECT l.k, l.sa, COALESCE(r1.sv, 0) + COALESCE(r2.sv, 0) AS total
        FROM (SELECT SUM(a) AS sa, k FROM l_wide GROUP BY k) l
        LEFT JOIN (SELECT rk, SUM(rv) AS sv FROM r1_a GROUP BY rk) r1 ON l.k = r1.rk
        LEFT JOIN (SELECT rk, SUM(rv) AS sv FROM r2_a GROUP BY rk) r2 ON l.k = r2.rk
        WHERE COALESCE(r1.sv, 0) > 0 OR COALESCE(r2.sv, 0) > 0
        ORDER BY l.k";
    assert_eq!(
        collect_formatted(&ctx, pruned_agg_sql),
        [["1", "901", "5"], ["2", "902", "7"], ["3", "903", "9"]]
    );

    // 2. Sibling UNION ALL branches: Branch A uses scan-only right arms (inlinable by InlineCte),
    //    Branch B uses aggregated right arms (materialized in CteResults), alongside a SQL WITH
    //    CTE. Disjoint keys (1..3 vs 201..203) catch any CTE ID collision in InlineCte or
    //    CteResults.
    let l_b_schema = Schema::new(vec![
        Field::new("bk", DataType::Int64, false),
        Field::new("bv", DataType::Int64, false),
    ]);
    ctx.register_memory(
        "l_b",
        l_b_schema.clone(),
        vec![row_batch(
            &l_b_schema,
            &[i64_vals(&[201, 202, 203, 204]), i64_vals(&[11, 22, 33, 44])],
        )],
    );
    ctx.register_memory(
        "r1_b",
        right_schema.clone(),
        vec![row_batch(
            &right_schema,
            &[i64_vals(&[201, 203]), i64_vals(&[100, 300])],
        )],
    );
    ctx.register_memory(
        "r2_b",
        right_schema.clone(),
        vec![row_batch(
            &right_schema,
            &[i64_vals(&[202, 203]), i64_vals(&[200, 400])],
        )],
    );
    let sibling_union_sql = "WITH
        bias AS (SELECT CAST(1000 AS BIGINT) AS delta),
        agg_l AS (SELECT bk, SUM(bv) AS sbv FROM l_b GROUP BY bk),
        agg_r1 AS (SELECT rk, SUM(rv) AS srv1 FROM r1_b GROUP BY rk),
        agg_r2 AS (SELECT rk, SUM(rv) AS srv2 FROM r2_b GROUP BY rk)
        SELECT tag, k, v FROM (
            SELECT 'scan_branch' AS tag, l.k AS k, COALESCE(r1.rv, 0) + COALESCE(r2.rv, 0) AS v
            FROM (SELECT k FROM l_wide) l
            LEFT JOIN r1_a r1 ON l.k = r1.rk
            LEFT JOIN r2_a r2 ON l.k = r2.rk
            WHERE COALESCE(r1.rv, 0) > 0 OR COALESCE(r2.rv, 0) > 0
            UNION ALL
            SELECT 'agg_branch' AS tag, l.bk AS k,
                   l.sbv + COALESCE(r1.srv1, 0) + COALESCE(r2.srv2, 0) + (SELECT delta FROM bias) AS v
            FROM agg_l l
            LEFT JOIN agg_r1 r1 ON l.bk = r1.rk
            LEFT JOIN agg_r2 r2 ON l.bk = r2.rk
            WHERE COALESCE(r1.srv1, 0) > 0 OR COALESCE(r2.srv2, 0) > 0
        ) u
        ORDER BY tag, k";
    assert_eq!(
        collect_formatted(&ctx, sibling_union_sql),
        [
            ["agg_branch", "201", "1111"],
            ["agg_branch", "202", "1222"],
            ["agg_branch", "203", "1733"],
            ["scan_branch", "1", "5"],
            ["scan_branch", "2", "7"],
            ["scan_branch", "3", "9"],
        ]
    );
}
