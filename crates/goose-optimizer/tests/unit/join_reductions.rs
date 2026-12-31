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

use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_ir::col;
use goose_ir::col_ref;
use goose_ir::lit;
use goose_optimizer::OptimizerRule;
use goose_optimizer::test_utils::join_reductions::*;
#[test]
fn anti_requires_a_null_rejecting_key_and_restores_the_original_schema() {
    let scan = |fields: &[&str]| {
        LogicalPlan::TableScan(TableScanSpec::new(
            fields[0],
            Schema::new(
                fields
                    .iter()
                    .map(|n| Field::new(*n, DataType::Int64, true))
                    .collect(),
            ),
        ))
    };
    let left = scan(&["lk"]);
    let right = scan(&["rk", "rv"]);
    let schema = left.schema().merge(&right.schema());
    let join = goose_ir::test_support::bind_test_plan(LogicalPlan::Join {
        left: Box::new(left),
        right: Box::new(right),
        condition: Some(col("lk").eq(col("rk"))),
        kind: goose_ir::JoinKind::Regular(JoinType::Left),
        schema,
    });
    let schema = join.schema();
    assert!(reduce(&join, &Expr::IsNull(Box::new(col_ref(schema.field(2))))).is_none());
    let anti = reduce(&join, &Expr::IsNull(Box::new(col_ref(schema.field(1))))).unwrap();
    assert_eq!(anti.schema(), schema);
    let LogicalPlan::Project { input, exprs, .. } = &anti else {
        panic!("expected null-extension projection")
    };
    assert!(matches!(
        input.as_ref(),
        LogicalPlan::Join {
            kind: goose_ir::JoinKind::Regular(JoinType::LeftAnti),
            ..
        }
    ));
    assert!(
        exprs[1..]
            .iter()
            .all(|v| matches!(v, Expr::Literal(ScalarValue::Null(DataType::Int64))))
    );
}

#[test]
fn pulls_single_row_global_aggregate_cross_join_above_grouped_aggregate() {
    let fact = LogicalPlan::TableScan(TableScanSpec::new(
        "sales",
        Schema::new(vec![
            Field::new("cust_sk", DataType::Int32, false),
            Field::new("amt", DataType::Int64, false),
        ]),
    ));
    let scalar = LogicalPlan::Aggregate {
        input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
            "limits",
            Schema::new(vec![Field::new("v", DataType::Int64, true)]),
        ))),
        group_exprs: vec![],
        grouping_sets: vec![],
        aggr_exprs: vec![goose_ir::max(col("v"))],
        default_groups: vec![],
        schema: Schema::new(vec![Field::new("cmax", DataType::Int64, true)]),
    };
    let cross = LogicalPlan::Join {
        schema: fact.schema().merge(&scalar.schema()),
        left: Box::new(fact),
        right: Box::new(scalar),
        kind: goose_ir::JoinKind::Regular(JoinType::Cross),
        condition: None,
    };
    let agg = goose_ir::test_support::bind_test_plan(LogicalPlan::Aggregate {
        input: Box::new(cross),
        group_exprs: vec![col("cust_sk")],
        grouping_sets: vec![],
        aggr_exprs: vec![goose_ir::sum(col("amt")), goose_ir::max(col("cmax"))],
        default_groups: vec![],
        schema: Schema::new(vec![
            Field::new("cust_sk", DataType::Int32, false),
            Field::new("SUM(amt)", DataType::Int64, true),
            Field::new("MAX(cmax)", DataType::Int64, true),
        ]),
    });
    let (out, changed) = JoinReductions.optimize(agg).unwrap();
    assert!(changed);
    let LogicalPlan::Project { input, .. } = &out else {
        panic!("expected restoring Project above lifted CrossJoin");
    };
    let LogicalPlan::Join {
        left,
        kind: goose_ir::JoinKind::Regular(JoinType::Cross),
        ..
    } = input.as_ref()
    else {
        panic!("expected lifted CrossJoin above Aggregate");
    };
    assert!(matches!(left.as_ref(), LogicalPlan::Aggregate { .. }));
}

#[test]
fn anti_join_requires_a_non_null_match_even_inside_an_outer_join() {
    let scan = |name: &str| {
        LogicalPlan::TableScan(TableScanSpec::new(
            name,
            Schema::new(vec![Field::new(name, DataType::Int64, false)]),
        ))
    };
    let left_join = |left: LogicalPlan, right: LogicalPlan, key: &str, other: &str| {
        let schema = Schema::new(JoinType::Left.output_columns(
            left.schema().fields,
            right.schema().fields,
            |f| f.nullable = true,
        ));
        LogicalPlan::Join {
            schema,
            left: Box::new(left),
            right: Box::new(right),
            kind: goose_ir::JoinKind::Regular(JoinType::Left),
            condition: Some(col(key).eq(col(other))),
        }
    };
    let right = left_join(scan("r"), scan("payload"), "r", "payload");
    let mut join = goose_ir::test_support::bind_test_plan(left_join(scan("l"), right, "l", "r"));
    let r_col = col_ref(join.schema().field(1));
    let payload_col = col_ref(join.schema().field(2));
    let check = Expr::IsNull(Box::new(payload_col));
    assert!(reduce(&join, &check).is_none());
    assert!(reduce(&join, &Expr::IsNull(Box::new(r_col.clone()))).is_some());
    if let LogicalPlan::Join { condition, .. } = &mut join {
        *condition = None;
    }
    assert!(reduce(&join, &Expr::IsNull(Box::new(r_col))).is_none());
}

#[test]
fn one_traversal_propagates_through_deep_chain() {
    let scan = |i| {
        let name = format!("k{i}");
        LogicalPlan::TableScan(TableScanSpec::new(
            &name,
            Schema::new(vec![Field::new(&name, DataType::Int64, true)]),
        ))
    };
    let mut node = scan(0);
    for i in 1..=16 {
        let next = scan(i);
        node = LogicalPlan::Join {
            schema: node.schema().merge(&next.schema()),
            left: Box::new(node),
            right: Box::new(next),
            kind: goose_ir::JoinKind::Regular(JoinType::Left),
            condition: Some(col(format!("k{}", i - 1)).eq(col(format!("k{i}")))),
        };
    }
    let (out, changed) = JoinReductions
        .optimize(goose_ir::test_support::bind_test_plan(
            LogicalPlan::Filter {
                input: Box::new(node),
                predicate: col("k16").gt(lit(0i64)),
            },
        ))
        .unwrap();
    assert!(changed);
    out.try_visit(&mut |p| {
        if let LogicalPlan::Join {
            kind: goose_ir::JoinKind::Regular(join_type),
            ..
        } = p
        {
            assert_eq!(*join_type, JoinType::Inner);
        }
        Ok::<_, ()>(())
    })
    .unwrap();
}
