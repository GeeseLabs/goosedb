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
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_ir::col;
use goose_optimizer::OptimizerRule;
use goose_optimizer::rules::existential::ExistentialSelfJoin;
use goose_optimizer::test_utils::MockStats;
use goose_optimizer::test_utils::count_nodes;

#[test]
fn deduplicates_large_unprojected_join_side_under_intersect() {
    let sales = LogicalPlan::TableScan(TableScanSpec::new(
        "sales",
        Schema::new(vec![Field::new("s_item_sk", DataType::Int32, false)]),
    ));
    let item = LogicalPlan::TableScan(TableScanSpec::new(
        "item",
        Schema::new(vec![
            Field::new("i_item_sk", DataType::Int32, false),
            Field::new("i_brand_id", DataType::Int32, true),
        ]),
    ));
    let branch = || {
        let join = LogicalPlan::Join {
            schema: sales.schema().merge(&item.schema()),
            left: Box::new(sales.clone()),
            right: Box::new(item.clone()),
            kind: goose_ir::JoinKind::Regular(JoinType::Inner),
            condition: Some(col("s_item_sk").eq(col("i_item_sk"))),
        };
        LogicalPlan::Project {
            input: Box::new(join),
            exprs: vec![col("i_brand_id")],
            schema: Schema::new(vec![Field::new("i_brand_id", DataType::Int32, true)]),
        }
    };
    let left = branch();
    let right = branch();
    let ls = left.schema();
    let rs = right.schema();
    let intersect =
        goose_ir::test_support::bind_test_plan(LogicalPlan::distinct(LogicalPlan::Join {
            left: Box::new(left),
            right: Box::new(right),
            kind: goose_ir::JoinKind::Regular(JoinType::LeftSemi),
            condition: Some(goose_ir::binary(
                goose_ir::col_ref(ls.field(0)),
                goose_ir::BinaryOp::IsNotDistinctFrom,
                goose_ir::col_ref(rs.field(0)),
            )),
            schema: ls,
        }));
    let stats = MockStats::rows([("sales", 50_000_000), ("item", 200_000)]);
    let unique = MockStats::rows([("sales", 50_000_000), ("item", 200_000)]).with_ndvs([(
        "sales",
        "s_item_sk",
        50_000_000,
    )]);
    for (provider, expected) in [(stats, 3), (unique, 1)] {
        let (plan, changed) = ExistentialSelfJoin
            .optimize_with_stats(intersect.clone(), Some(&provider))
            .unwrap();
        assert!(expected == 1 || changed);
        assert_eq!(
            count_nodes(&plan, LogicalPlan::is_distinct_aggregate),
            expected
        );
    }
}

#[test]
fn rewrites_grouped_unprojected_inner_join_to_left_semi() {
    let item = LogicalPlan::TableScan(TableScanSpec::new(
        "item",
        Schema::new(vec![
            Field::new("i_item_sk", DataType::Int32, false),
            Field::new("i_item_id", DataType::Utf8, false),
        ]),
    ));
    let inv = LogicalPlan::TableScan(TableScanSpec::new(
        "inventory",
        Schema::new(vec![Field::new("inv_item_sk", DataType::Int32, false)]),
    ));
    let sales = LogicalPlan::TableScan(TableScanSpec::new(
        "store_sales",
        Schema::new(vec![Field::new("ss_item_sk", DataType::Int32, false)]),
    ));
    let dim = LogicalPlan::Join {
        schema: item.schema().merge(&inv.schema()),
        left: Box::new(item.clone()),
        right: Box::new(inv),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(col("i_item_sk").eq(col("inv_item_sk"))),
    };
    let agg_schema = Schema::new(vec![Field::new("i_item_id", DataType::Utf8, false)]);

    // Direct `Aggregate -> Join(Inner)` with unprojected `store_sales` on right.
    let direct_plan = goose_ir::test_support::bind_test_plan(LogicalPlan::Aggregate {
        input: Box::new(LogicalPlan::Join {
            schema: dim.schema().merge(&sales.schema()),
            left: Box::new(dim.clone()),
            right: Box::new(sales.clone()),
            kind: goose_ir::JoinKind::Regular(JoinType::Inner),
            condition: Some(col("i_item_sk").eq(col("ss_item_sk"))),
        }),
        group_exprs: vec![col("i_item_id")],
        grouping_sets: vec![],
        aggr_exprs: vec![],
        default_groups: vec![],
        schema: agg_schema.clone(),
    });
    let stats = MockStats::rows([
        ("item", 500),
        ("inventory", 1_000),
        ("store_sales", 50_000_000),
    ]);
    let (out, changed) = ExistentialSelfJoin
        .optimize_with_stats(direct_plan.clone(), Some(&stats))
        .unwrap();
    assert!(changed);
    let LogicalPlan::Aggregate { ref input, .. } = out else {
        panic!("expected Aggregate");
    };
    let LogicalPlan::Join {
        kind: goose_ir::JoinKind::Regular(join_type),
        left,
        right,
        condition,
        ..
    } = input.as_ref()
    else {
        panic!("expected Join");
    };
    assert_eq!(*join_type, JoinType::LeftSemi);
    assert!(matches!(left.as_ref(), LogicalPlan::Join { .. }));
    assert!(matches!(right.as_ref(), LogicalPlan::TableScan(_)));
    let (on, _) = goose_optimizer::test_utils::bindings::split_join_condition_infallible(
        condition.as_ref(),
        &left.schema_ref(),
        &right.schema_ref(),
    );
    assert_eq!(on.len(), 1);
    assert_eq!(on[0].0.to_string(), "i_item_sk");
    assert_eq!(on[0].1.to_string(), "ss_item_sk");

    // Post-`JoinReorder` shape: `Aggregate -> Project -> Join(Inner, left=sales, right=dim)`
    // where `Project` still carries unused `ss_item_sk` before `FinalProjectionPruning`.
    let proj_schema = Schema::new(vec![
        Field::new("i_item_id", DataType::Utf8, false),
        Field::new("ss_item_sk", DataType::Int32, false),
    ]);
    let flipped_plan = goose_ir::test_support::bind_test_plan(LogicalPlan::Aggregate {
        input: Box::new(LogicalPlan::Project {
            input: Box::new(LogicalPlan::Join {
                schema: sales.schema().merge(&dim.schema()),
                left: Box::new(sales.clone()),
                right: Box::new(dim.clone()),
                kind: goose_ir::JoinKind::Regular(JoinType::Inner),
                condition: Some(col("ss_item_sk").eq(col("i_item_sk"))),
            }),
            exprs: vec![col("i_item_id"), col("ss_item_sk")],
            schema: proj_schema,
        }),
        group_exprs: vec![col("i_item_id")],
        grouping_sets: vec![],
        aggr_exprs: vec![],
        default_groups: vec![],
        schema: agg_schema.clone(),
    });
    let (out, changed) = ExistentialSelfJoin
        .optimize_with_stats(flipped_plan, Some(&stats))
        .unwrap();
    assert!(changed);
    assert_eq!(
        count_nodes(&out, |p| matches!(
            p,
            LogicalPlan::Join {
                kind: goose_ir::JoinKind::Regular(JoinType::LeftSemi),
                ..
            }
        )),
        1
    );

    // Do not pull a tiny selective `fact` out of a multi-table `dim` join component.
    let small_fact = MockStats::rows([
        ("item", 500_000),
        ("inventory", 500_000),
        ("store_sales", 10),
    ]);
    let (_, changed) = ExistentialSelfJoin
        .optimize_with_stats(direct_plan, Some(&small_fact))
        .unwrap();
    assert!(!changed);

    // Non-empty aggregate expressions are duplicate-sensitive and must not rewrite.
    let with_agg = LogicalPlan::Aggregate {
        input: Box::new(LogicalPlan::Join {
            schema: item.schema().merge(&sales.schema()),
            left: Box::new(item),
            right: Box::new(sales),
            kind: goose_ir::JoinKind::Regular(JoinType::Inner),
            condition: Some(col("i_item_sk").eq(col("ss_item_sk"))),
        }),
        group_exprs: vec![col("i_item_id")],
        grouping_sets: vec![],
        aggr_exprs: vec![Expr::Aggregate {
            func: goose_ir::AggFunc::Count,
            args: vec![col("i_item_id")],
            distinct: false,
            filter: None,
            order_by: vec![],
            data_type: DataType::Int64,
            ignore_nulls: false,
            limit: None,
        }],
        default_groups: vec![],
        schema: Schema::new(vec![
            Field::new("i_item_id", DataType::Utf8, false),
            Field::new("cnt", DataType::Int64, false),
        ]),
    };
    let (_, changed) = ExistentialSelfJoin
        .optimize_with_stats(with_agg, Some(&stats))
        .unwrap();
    assert!(!changed);
}
