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
use goose_exec::PhysicalPlanner;
use goose_io::MemoryTableSource;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::binary;
use goose_ir::col_ref;
use goose_ir::lit;
use goose_lakehouse::IcebergTableWriter;
use goose_session::SessionContext;
use goose_test_utils::eval_oracle;
use goose_test_utils::fixtures::collect_formatted;
use goose_test_utils::fixtures::concat_batches_to_rows;
use goose_test_utils::fixtures::normalize_rows;
use goose_test_utils::sql_fixture::SqlFixture;

const Q09: &str = "SELECT n_name, EXTRACT(YEAR FROM o_entry_d) AS l_year, SUM(ol_amount)
FROM item, stock, supplier, order_line, orders, nation
WHERE ol_i_id = s_i_id AND ol_supply_w_id = s_w_id
  AND ((s_w_id * s_i_id) % 500) + 1 = su_suppkey
  AND ol_w_id = o_w_id AND ol_d_id = o_d_id AND ol_o_id = o_id
  AND ol_i_id = i_id
  AND su_nationkey = n_nationkey AND i_data LIKE '%PR'
GROUP BY n_name, EXTRACT(YEAR FROM o_entry_d)";

fn tables() -> SessionContext {
    let mut ctx = SessionContext::new();
    ctx.execute_etl_sql(
        "
        CREATE TEMP TABLE item AS SELECT * FROM (VALUES
            (2, 'aPR'), (3, 'bPR'), (4, 'other')) t(i_id, i_data);
        CREATE TEMP TABLE stock AS SELECT * FROM (VALUES
            (2, 1), (3, 200), (4, 1), (2, 200)) t(s_i_id, s_w_id);
        CREATE TEMP TABLE supplier AS SELECT * FROM (VALUES
            (3, 8), (101, 9), (5, 8)) t(su_suppkey, su_nationkey);
        CREATE TEMP TABLE order_line AS SELECT * FROM (VALUES
            (2, 1, 1, 1, 7, 10), (2, 1, 1, 1, 7, 20), (3, 200, 1, 2, 7, 40),
            (4, 1, 1, 1, 7, 50), (2, 1, 2, 1, 7, 90))
            t(ol_i_id, ol_supply_w_id, ol_w_id, ol_d_id, ol_o_id, ol_amount);
        CREATE TEMP TABLE orders AS SELECT * FROM (VALUES
            (1, 1, 7, DATE '2024-01-01', 11), (1, 2, 7, DATE '2025-03-01', 12))
            t(o_w_id, o_d_id, o_id, o_entry_d, o_c_id);
        CREATE TEMP TABLE nation AS SELECT * FROM (VALUES
            (8, 'A', 1), (9, 'B', 2)) t(n_nationkey, n_name, n_regionkey);
    ",
    )
    .unwrap();
    ctx
}

fn connected(ctx: &SessionContext, sql: &str, expected: &[&[&str]]) {
    let query = ctx.fixture_query(sql).unwrap();
    let plan = query.explain().unwrap();
    let (logical, physical) = plan.split_once("== Physical Plan ==").unwrap();
    for section in [logical, physical] {
        assert!(
            section.lines().any(|line| line.contains("(Inner): on=")
                && line.contains("s_i_id * s_w_id")
                && line.contains("su_suppkey")),
            "{plan}"
        );
    }
    assert!(!plan.contains("Cross"), "{plan}");
    let mut rows = collect_formatted(ctx, sql);
    rows.sort();
    assert_eq!(rows, expected, "{plan}");
    assert_eq!(
        rows,
        normalize_rows(eval_oracle(query.logical_plan(), ctx).unwrap())
    );
}

#[test]
fn q09_temp_tables() {
    let ctx = tables();
    connected(&ctx, Q09, &[&["A", "2024", "30"], &["B", "2025", "40"]]);
}

fn iceberg_copy(memory: &SessionContext, dir: &tempfile::TempDir) -> SessionContext {
    let mut iceberg = SessionContext::new();
    for (name, source) in memory.catalog() {
        let path = dir.path().join(name);
        let table = source.as_any().downcast_ref::<MemoryTableSource>().unwrap();
        IcebergTableWriter::write_table(&path, source.schema(), table.batches(), None, 2, &[])
            .unwrap();
        iceberg.register_iceberg(name, &path, None).unwrap();
    }
    iceberg
}

#[test]
fn q09_iceberg_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let iceberg = iceberg_copy(&tables(), &dir);
    connected(&iceberg, Q09, &[&["A", "2024", "30"], &["B", "2025", "40"]]);
}

#[test]
fn q05_and_q07_comma_joins() {
    let mut ctx = tables();
    ctx.execute_etl_sql(
        "
        CREATE TEMP TABLE customer AS SELECT * FROM (VALUES (11, 8), (12, 8)) t(c_id, c_nationkey);
        CREATE TEMP TABLE region AS SELECT 1 AS r_regionkey, 'west' AS r_name;
    ",
    )
    .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let iceberg = iceberg_copy(&ctx, &dir);
    for source in [&ctx, &iceberg] {
        connected(
            source,
            "SELECT n_name, SUM(ol_amount)
        FROM customer, orders, order_line, stock, supplier, nation, region
        WHERE c_id = o_c_id AND ol_w_id = o_w_id AND ol_d_id = o_d_id AND ol_o_id = o_id
          AND ol_i_id = s_i_id AND ol_supply_w_id = s_w_id
          AND ((s_w_id * s_i_id) % 500) + 1 = su_suppkey
          AND c_nationkey = su_nationkey AND su_nationkey = n_nationkey
          AND n_regionkey = r_regionkey AND r_name = 'west'
        GROUP BY n_name",
            &[&["A", "80"]],
        );
        connected(
            source,
            "SELECT s.n_name, c.n_name, EXTRACT(YEAR FROM o_entry_d), SUM(ol_amount)
        FROM supplier, stock, order_line, orders, customer, nation s, nation c
        WHERE ((s_w_id * s_i_id) % 500) + 1 = su_suppkey
          AND ol_i_id = s_i_id AND ol_supply_w_id = s_w_id
          AND ol_w_id = o_w_id AND ol_d_id = o_d_id AND ol_o_id = o_id
          AND c_id = o_c_id AND su_nationkey = s.n_nationkey AND c_nationkey = c.n_nationkey
          AND s.n_name <> c.n_name
        GROUP BY s.n_name, c.n_name, EXTRACT(YEAR FROM o_entry_d)",
            &[&["B", "A", "2025", "40"]],
        );
    }
}

#[test]
fn fallible_bridge_keeps_connected_joins() {
    let ctx = tables();
    let sql = Q09.replace(
        "((s_w_id * s_i_id) % 500) + 1 = su_suppkey",
        "1 / (s_i_id - su_suppkey) = 1",
    );
    let query = ctx.fixture_query(&sql).unwrap();
    let plan = query.explain().unwrap();
    let (logical, _) = plan.split_once("== Physical Plan ==").unwrap();
    assert_eq!(logical.matches("Join (Cross)").count(), 1, "{plan}");
    assert_eq!(logical.matches("Join (Inner)").count(), 4, "{plan}");
    assert_eq!(query.collect().unwrap_err().code, ErrorCode::DivisionByZero);
}

#[test]
fn fallible_keys_are_never_evaluated_on_an_empty_product() {
    for (a, c, code) in [
        (i64::MAX, 500, ErrorCode::Overflow),
        (3, 0, ErrorCode::DivisionByZero),
    ] {
        let mut ctx = SessionContext::new();
        ctx.execute_etl_sql(&format!(
            "CREATE TEMP TABLE stock (a BIGINT, b BIGINT, c BIGINT);
             INSERT INTO stock VALUES ({a}, 2, {c});
             CREATE TEMP TABLE supplier (d BIGINT)"
        ))
        .unwrap();
        let sql = "SELECT d FROM stock, supplier WHERE ((a * b) % c) + 1 = d";
        assert!(collect_formatted(&ctx, sql).is_empty());
        ctx.execute_etl_sql("INSERT INTO supplier VALUES (1)")
            .unwrap();
        let query = ctx.fixture_query(sql).unwrap();
        assert_eq!(query.collect().unwrap_err().code, code);
    }
}

#[test]
fn overflow_requires_a_matching_order_line() {
    let mut ctx = SessionContext::new();
    ctx.execute_etl_sql(
        "
        CREATE TEMP TABLE item (i_id BIGINT);
        INSERT INTO item VALUES (2), (3), (4), (5);
        CREATE TEMP TABLE stock (s_i_id BIGINT, s_w_id BIGINT);
        INSERT INTO stock VALUES (2, 9223372036854775807);
        CREATE TEMP TABLE supplier (su_suppkey BIGINT);
        INSERT INTO supplier VALUES (3), (4), (5), (6), (7);
        CREATE TEMP TABLE order_line (ol_i_id BIGINT, ol_o_id BIGINT);
        INSERT INTO order_line VALUES (1, 7);
        CREATE TEMP TABLE orders AS SELECT 7 AS o_id;
    ",
    )
    .unwrap();
    let sql = "SELECT i_id FROM item, stock, supplier, order_line, orders
        WHERE ol_i_id = s_i_id AND ol_i_id = i_id AND ol_o_id = o_id
          AND ((s_w_id * s_i_id) % 500) + 1 = su_suppkey";
    let plan = ctx.fixture_query(sql).unwrap().explain().unwrap();
    assert_eq!(plan.matches("Join (Cross)").count(), 1, "{plan}");
    assert_eq!(plan.matches("Join (Inner)").count(), 3, "{plan}");
    assert!(collect_formatted(&ctx, sql).is_empty());
    ctx.execute_etl_sql("INSERT INTO order_line VALUES (2, 7)")
        .unwrap();
    let err = ctx.fixture_query(sql).unwrap().collect().unwrap_err();
    assert_eq!(err.code, ErrorCode::Overflow);
}

fn execute(
    ctx: &SessionContext,
    plan: &LogicalPlan,
    workers: usize,
) -> Result<Vec<Vec<ScalarValue>>, ErrorCode> {
    let catalog = ctx.effective_catalog();
    let physical = PhysicalPlanner::new(ctx.config(), &catalog)
        .plan_for_workers(plan, workers)
        .unwrap();
    let (batches, _) = ctx
        .execute_physical(goose_session::context::StatementPlan::standalone(&physical))
        .map_err(|e| e.code)?;
    let mut rows = concat_batches_to_rows(Arc::new(plan.schema()), &batches).unwrap();
    rows.sort();
    Ok(rows)
}

#[test]
fn four_workers_preserve_aliases_and_disconnected_multisets() {
    let config = ExecutionConfig::default()
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 4 });
    let mut ctx = SessionContext::with_config(config);
    ctx.execute_etl_sql(
        "
        CREATE TEMP TABLE t AS SELECT * FROM (VALUES (1,1),(1,2),(1,2),(2,5)) t(k,x);
        CREATE TEMP TABLE s AS SELECT * FROM (VALUES (2),(3),(7)) s(x);
        CREATE TEMP TABLE u AS SELECT * FROM (VALUES (4),(6)) u(x);
    ",
    )
    .unwrap();
    for (sql, leaves) in [
        (
            "SELECT l.x, r.x, s.x FROM t l, s, t r WHERE l.k=r.k AND r.x<s.x",
            2,
        ),
        (
            "SELECT u.x, l.k, r.k, s.x, l.x, r.x FROM t l, s, u, t r
         WHERE l.k=r.k AND r.x<s.x AND r.x<u.x",
            2,
        ),
        // Reusing m.k across edges makes the hash layout relevant to the
        // three-leaf search. The fourth input remains a singleton.
        (
            "SELECT l.x, m.x, r.x, s.x FROM t l, s, t m, t r
         WHERE l.k=m.k AND m.k=r.k AND r.x<s.x",
            3,
        ),
    ] {
        let original = (*ctx.query_logical_plan(sql).unwrap()).clone();
        let result = ctx
            .optimizer()
            .optimize_with_trace_and_stats(original.clone(), Some(&ctx))
            .unwrap();
        if leaves == 3 {
            assert!(
                result
                    .join_trace
                    .contains("path=dynamic-programming leaves=3")
                    && result
                        .join_trace
                        .contains("join layout-aware workers=4 leaves=3")
                    && result.join_trace.contains("path=cross components=2"),
                "{}",
                result.join_trace
            );
        }
        let optimized = result.plan;
        assert_eq!(optimized.schema(), original.schema());
        let tree = optimized.display_tree();
        assert!(
            tree.contains("Join (Inner)") && tree.contains("Join (Cross)"),
            "{tree}"
        );
        let rows = execute(&ctx, &original, 4).unwrap();
        assert!(rows.windows(2).any(|p| p[0] == p[1]));
        assert_eq!(execute(&ctx, &optimized, 4).unwrap(), rows, "{tree}");
    }
}

#[test]
fn only_root_residuals_can_follow_the_rebuilt_product() {
    use goose_optimizer::Optimizer;

    let mut ctx = SessionContext::new();
    ctx.execute_etl_sql(
        "
        CREATE TEMP TABLE a AS SELECT * FROM (VALUES (1),(2)) a(ak);
        CREATE TEMP TABLE b AS SELECT * FROM (VALUES (1),(3)) b(bk);
        CREATE TEMP TABLE c AS SELECT 2 AS ck;
        CREATE TEMP TABLE unmatched AS SELECT 4 AS ck;
    ",
    )
    .unwrap();
    // Supply the precise join inputs at the search boundary. Normalization can
    // otherwise fold the alias projection or relocate the lower predicate.
    let optimizer = Optimizer::new();
    for lower in [true, false] {
        let mut ab = (*ctx
            .query_logical_plan("SELECT bk AS y, ak AS x FROM a, b")
            .unwrap())
        .clone();
        let c = (*ctx
            .query_logical_plan(if lower {
                "SELECT ck FROM unmatched"
            } else {
                "SELECT ck FROM c"
            })
            .unwrap())
        .clone();
        let LogicalPlan::Project { input, .. } = &mut ab else {
            panic!()
        };
        let LogicalPlan::Join {
            condition, schema, ..
        } = input.as_mut()
        else {
            panic!()
        };
        if lower {
            let a = col_ref(schema.field(0));
            let b = col_ref(schema.field(1));
            let fallible = binary(lit(1_i64), BinaryOp::IntDiv, a - b).eq(lit(1_i64));
            *condition = Some(match condition.take() {
                Some(prev) => prev.and(fallible),
                None => fallible,
            });
        }
        let product = input.as_ref().clone();
        let x = col_ref(ab.schema_ref().field(1));
        let y = col_ref(ab.schema_ref().field(0));
        let ck = col_ref(c.schema_ref().field(0));
        let predicate = if lower {
            y.lt(ck.clone())
        } else {
            binary(lit(1_i64), BinaryOp::IntDiv, x.clone() - y).eq(lit(1_i64))
        };
        let schema = ab.schema().merge(&c.schema_ref());
        let original = LogicalPlan::Join {
            left: Box::new(ab),
            right: Box::new(c),
            kind: goose_ir::JoinKind::Regular(JoinType::Inner),
            condition: Some(x.eq(ck).and(predicate)),
            schema,
        };
        let mut prepared = optimizer
            .optimize_pre_routing(original.clone(), None, true)
            .unwrap();
        prepared.plan = original.clone();
        let result = optimizer
            .finalize_for_topology(prepared, 1, 0, None)
            .unwrap();
        assert_eq!(original.schema(), result.plan.schema());
        let expected = execute(&ctx, &original, 1);
        if lower {
            let mut preserved = false;
            result
                .plan
                .try_visit(&mut |node| {
                    preserved |= node == &product;
                    Ok::<_, ()>(())
                })
                .unwrap();
            assert!(preserved, "{}", result.plan.display_tree());
            assert_eq!(expected, Err(ErrorCode::DivisionByZero));
        } else {
            assert!(
                result.join_trace.contains("path=cross components=2"),
                "{}",
                result.join_trace
            );
            assert_eq!(expected.as_ref().unwrap().len(), 1);
        }
        assert_eq!(
            execute(&ctx, &result.plan, 1),
            expected,
            "{}",
            result.plan.display_tree()
        );
    }
}

#[test]
fn alias_and_sibling_keep_distinct_values_by_column_id() {
    use goose_ir::col_ref;
    use goose_ir::next_column_id;
    let field = |name: &str| Field::new(name, DataType::Int64, false).with_id(next_column_id());
    let values = |fields: Vec<Field>, row: &[i64]| LogicalPlan::Values {
        schema: Schema::new(fields),
        rows: vec![row.iter().copied().map(ScalarValue::Int64).collect()],
    };
    let join = |left: LogicalPlan, right: LogicalPlan, join_type, on| LogicalPlan::Join {
        schema: left.schema().merge(&right.schema_ref()),
        left: Box::new(left),
        right: Box::new(right),
        kind: goose_ir::JoinKind::Regular(join_type),
        condition: goose_ir::join_condition(on, None),
    };
    let a = field("a");
    let d = field("d");
    let left_x = field("x");
    let b = field("b");
    let right_x = field("x");
    let ad = join(
        values(vec![a.clone()], &[1]),
        values(vec![d.clone()], &[10]),
        JoinType::Cross,
        vec![],
    );
    let left = LogicalPlan::Project {
        input: Box::new(ad),
        exprs: vec![col_ref(&a), col_ref(&d)],
        schema: Schema::new(vec![a.clone(), left_x]),
    };
    let root = join(
        left,
        values(vec![b.clone(), right_x], &[1, 20]),
        JoinType::Inner,
        vec![(col_ref(&a), col_ref(&b))],
    );
    let ctx = SessionContext::new();
    let expected = vec![
        vec![1, 10, 1, 20]
            .into_iter()
            .map(ScalarValue::Int64)
            .collect::<Vec<_>>(),
    ];
    assert_eq!(execute(&ctx, &root, 1).unwrap(), expected);
    let optimized = ctx
        .optimize_logical(goose_session::context::StatementPlan::standalone(&root))
        .unwrap();
    assert_eq!(optimized.schema(), root.schema());
    assert_eq!(
        execute(&ctx, &optimized, 1).unwrap(),
        expected,
        "{}",
        optimized.display_tree()
    );
}
