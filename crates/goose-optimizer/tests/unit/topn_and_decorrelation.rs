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

use goose_ir::BinaryOp;
use goose_ir::ColumnId;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::LogicalPlan;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::TableScanSpec;
use goose_ir::binary;
use goose_ir::col_ref;
use goose_ir::lit;
use goose_ir::next_column_id;
use goose_ir::scalar_fn;
use goose_ir::sum;
use goose_optimizer::Optimizer;
use goose_optimizer::TraceOptions;
use goose_optimizer::rules::LimitPushdown;
use goose_optimizer::rules::SubqueryDecorrelation;

fn union_trace(volatile: bool) -> String {
    let field = Field::new("x", DataType::Int64, false).with_id(ColumnId(3));
    let key = if volatile {
        scalar_fn(ScalarFunc::Random, vec![])
    } else {
        col_ref(&field)
    };
    let input = LogicalPlan::Union {
        inputs: ["l", "r"]
            .into_iter()
            .enumerate()
            .map(|(i, name)| {
                let field = Field::new("x", DataType::Int64, false).with_id(ColumnId(i as u32 + 1));
                LogicalPlan::TableScan(TableScanSpec::new(name, Schema::new(vec![field])))
            })
            .collect(),
        schema: Schema::new(vec![field]),
    };
    let plan = LogicalPlan::Limit {
        input: Box::new(LogicalPlan::Sort {
            input: Box::new(input),
            exprs: vec![SortExpr::new(key, true, false)],
        }),
        skip: 0,
        fetch: Some(1),
    };
    let options = TraceOptions::default()
        .with_facts(true)
        .with_verify(true)
        .with_all_passes(true)
        .with_why_not("LimitPushdown");
    let result = Optimizer::with_rules(vec![Box::new(LimitPushdown)], 1)
        .optimize_with_trace_options(plan, None, &options)
        .unwrap();
    assert!(!result.has_verify_errors());
    let pass = result
        .trace
        .iter()
        .find(|p| p.rule_name == "LimitPushdown")
        .unwrap();
    let detail = pass.why_not.as_ref().unwrap_or(&pass.root_facts);
    format!(
        "{}{} changed={} {detail}\n{}",
        result.initial_plan_tree, pass.rule_name, pass.changed, result.final_plan_tree
    )
}

#[test]
fn top_n_only_repeats_deterministic_keys() {
    insta::assert_snapshot!(union_trace(false), @r"
    Limit: skip=0, fetch=Some(1)
    └─ Sort: [x ASC NULLS LAST]
       └─ UnionAll
          ├─ TableScan: l projection=[*]
          └─ TableScan: r projection=[*]
    LimitPushdown changed=true rows=0..=1, order=[x ASC NULLS LAST]
    Limit: skip=0, fetch=Some(1)
    └─ Sort: [x ASC NULLS LAST]
       └─ UnionAll
          ├─ Limit: skip=0, fetch=Some(1)
          │  └─ Sort: [x ASC NULLS LAST]
          │     └─ TableScan: l projection=[*]
          └─ Limit: skip=0, fetch=Some(1)
             └─ Sort: [x ASC NULLS LAST]
                └─ TableScan: r projection=[*]
    ");
    insta::assert_snapshot!(union_trace(true), @r"
    Limit: skip=0, fetch=Some(1)
    └─ Sort: [RANDOM() ASC NULLS LAST]
       └─ UnionAll
          ├─ TableScan: l projection=[*]
          └─ TableScan: r projection=[*]
    LimitPushdown changed=false 1 Limit node(s) already at lowest valid pushdown boundary
    Limit: skip=0, fetch=Some(1)
    └─ Sort: [RANDOM() ASC NULLS LAST]
       └─ UnionAll
          ├─ TableScan: l projection=[*]
          └─ TableScan: r projection=[*]
    ");
}

fn correlated_sum_subquery_plan(inner_source: LogicalPlan, divide_sum: bool) -> LogicalPlan {
    let outer_id = Field::new("id", DataType::Int64, false).with_id(next_column_id());
    let outer = LogicalPlan::TableScan(TableScanSpec::new(
        "dim",
        Schema::new(vec![outer_id.clone()]),
    ));

    let inner_schema = inner_source.schema();
    let k_field = inner_schema.field(0).clone();
    let v_field = inner_schema.field(1).clone();

    let filtered = LogicalPlan::Filter {
        input: Box::new(inner_source),
        predicate: binary(
            col_ref(&k_field),
            BinaryOp::Eq,
            Expr::OuterColumn {
                id: outer_id.column_id(),
                qualifier: None,
                name: outer_id.name.clone(),
                data_type: DataType::Int64,
                nullable: false,
                depth: 1,
            },
        ),
    };
    let sum_expr = sum(col_ref(&v_field));
    let sum_field = Field::new("s", sum_expr.get_type(), true).with_id(next_column_id());
    let agg = LogicalPlan::Aggregate {
        input: Box::new(filtered),
        group_exprs: vec![],
        aggr_exprs: vec![sum_expr],
        grouping_sets: vec![],
        default_groups: vec![],
        schema: Schema::new(vec![sum_field.clone()]),
    };
    let sub_plan = if divide_sum {
        let div_field = Field::new("q", DataType::Float64, true).with_id(next_column_id());
        LogicalPlan::Project {
            input: Box::new(agg),
            exprs: vec![binary(lit(10.0_f64), BinaryOp::Div, col_ref(&sum_field))],
            schema: Schema::new(vec![div_field]),
        }
    } else {
        agg
    };
    let out_sub_field = Field::new("res", sub_plan.schema().field(0).data_type.clone(), true)
        .with_id(next_column_id());
    LogicalPlan::Project {
        input: Box::new(outer),
        exprs: vec![col_ref(&outer_id), Expr::ScalarSubquery(Box::new(sub_plan))],
        schema: Schema::new(vec![outer_id, out_sub_field]),
    }
}

fn decorrelate(plan: LogicalPlan) -> LogicalPlan {
    Optimizer::with_rules(vec![Box::new(SubqueryDecorrelation)], 1)
        .optimize(plan)
        .unwrap()
}

#[test]
fn table_scan_overflowable_sum_guards_domain_while_bounded_or_float_skips_guard() {
    for (label, qty_ty, expect_guarded) in [
        ("Int64", DataType::Int64, true),
        ("Int32", DataType::Int32, true),
        ("Decimal(38,2)", DataType::Decimal(38, 2), true),
        ("Decimal(12,2)", DataType::Decimal(12, 2), false),
        ("Float64", DataType::Float64, false),
    ] {
        let fact = LogicalPlan::TableScan(TableScanSpec::new(
            "fact",
            Schema::new(vec![
                Field::new("k", DataType::Int64, false).with_id(next_column_id()),
                Field::new("qty", qty_ty, false).with_id(next_column_id()),
            ]),
        ));
        let optimized = decorrelate(correlated_sum_subquery_plan(fact, false));
        let tree = optimized.display_tree();
        assert_eq!(
            tree.contains("WithCtes"),
            expect_guarded,
            "TableScan SUM({label}) guarded-domain mismatch (expected {expect_guarded}):\n{tree}"
        );
    }
}

#[test]
fn table_scan_post_agg_fallible_keeps_guarded_domain() {
    let fact = LogicalPlan::TableScan(TableScanSpec::new(
        "fact",
        Schema::new(vec![
            Field::new("k", DataType::Int64, false).with_id(next_column_id()),
            Field::new("qty", DataType::Int64, false).with_id(next_column_id()),
        ]),
    ));
    let optimized = decorrelate(correlated_sum_subquery_plan(fact, true));
    let tree = optimized.display_tree();
    assert!(
        tree.contains("WithCtes"),
        "post-aggregate fallible expression `10 / SUM(qty)` must keep guarded domain CTE:\n{tree}"
    );
}

#[test]
fn values_sum_overflow_guards_domain_while_infallible_sum_skips_guard() {
    let make_values = |qty_ty: DataType, rows: Vec<Vec<ScalarValue>>| LogicalPlan::Values {
        schema: Schema::new(vec![
            Field::new("k", DataType::Int64, false).with_id(next_column_id()),
            Field::new("v", qty_ty, false).with_id(next_column_id()),
        ]),
        rows,
    };

    let overflowing = make_values(
        DataType::Int64,
        vec![
            vec![ScalarValue::Int64(1), ScalarValue::Int64(1)],
            vec![ScalarValue::Int64(2), ScalarValue::Int64(i64::MAX)],
            vec![ScalarValue::Int64(2), ScalarValue::Int64(1)],
        ],
    );
    let overflow_tree =
        decorrelate(correlated_sum_subquery_plan(overflowing, false)).display_tree();
    assert!(
        overflow_tree.contains("WithCtes"),
        "Values SUM(Int64) must route through DependentJoin domain CTE:\n{overflow_tree}"
    );

    let float_values = make_values(
        DataType::Float64,
        vec![
            vec![ScalarValue::Int64(1), ScalarValue::Float64(1.0)],
            vec![ScalarValue::Int64(2), ScalarValue::Float64(2.0)],
        ],
    );
    let float_tree = decorrelate(correlated_sum_subquery_plan(float_values, false)).display_tree();
    assert!(
        !float_tree.contains("WithCtes"),
        "Values SUM(Float64) is infallible and must skip DependentJoin domain CTE:\n{float_tree}"
    );

    let bounded_decimal = make_values(
        DataType::Decimal(12, 2),
        vec![
            vec![ScalarValue::Int64(1), ScalarValue::Decimal128(100, 12, 2)],
            vec![ScalarValue::Int64(2), ScalarValue::Decimal128(200, 12, 2)],
        ],
    );
    let dec_tree = decorrelate(correlated_sum_subquery_plan(bounded_decimal, false)).display_tree();
    assert!(
        !dec_tree.contains("WithCtes"),
        "Values SUM(Decimal(12,2)) is infallible and must skip DependentJoin domain CTE:\n{dec_tree}"
    );

    let bounded_i64 = make_values(
        DataType::Int64,
        vec![
            vec![ScalarValue::Int64(1), ScalarValue::Int64(100)],
            vec![ScalarValue::Int64(2), ScalarValue::Int64(200)],
        ],
    );
    let bounded_i64_tree =
        decorrelate(correlated_sum_subquery_plan(bounded_i64, false)).display_tree();
    assert!(
        !bounded_i64_tree.contains("WithCtes"),
        "bounded Values SUM(Int64) certified by sum_bounds must skip DependentJoin domain CTE:\n{bounded_i64_tree}"
    );

    let limited_i32_scan = LogicalPlan::Limit {
        input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
            "fact",
            Schema::new(vec![
                Field::new("k", DataType::Int64, false).with_id(next_column_id()),
                Field::new("v", DataType::Int32, false).with_id(next_column_id()),
            ]),
        ))),
        skip: 0,
        fetch: Some(100),
    };
    let limited_i32_tree =
        decorrelate(correlated_sum_subquery_plan(limited_i32_scan, false)).display_tree();
    assert!(
        !limited_i32_tree.contains("WithCtes"),
        "Limit(100) TableScan SUM(Int32) certified by sum_bounds must skip DependentJoin domain CTE:\n{limited_i32_tree}"
    );
}
