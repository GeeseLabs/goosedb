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

//! Regression tests for the row-by-row reference oracle.

use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::col_ref;
use goose_ir::next_column_id;
use goose_session::SessionContext;
use goose_test_utils::eval_oracle;

#[test]
fn distinct_two_arg_aggregate_filters_values_and_extras_in_lockstep() {
    let ctx = SessionContext::new();
    // Duplicate ('a', '-') precedes ('b', '|'); without lockstep filtering, `extras[1]`
    // would stay '-' instead of '|', producing "a-b" instead of "a|b".
    let schema = Schema::new(vec![
        Field::new("v", DataType::Utf8, false),
        Field::new("sep", DataType::Utf8, false),
    ])
    .with_global_ids();
    let values = LogicalPlan::Values {
        schema: schema.clone(),
        rows: vec![
            vec![ScalarValue::Utf8("a".into()), ScalarValue::Utf8("-".into())],
            vec![ScalarValue::Utf8("a".into()), ScalarValue::Utf8("-".into())],
            vec![ScalarValue::Utf8("b".into()), ScalarValue::Utf8("|".into())],
        ],
    };
    let agg = Expr::Aggregate {
        func: AggFunc::StringAgg,
        args: vec![col_ref(schema.field(0)), col_ref(schema.field(1))],
        distinct: true,
        ignore_nulls: false,
        limit: None,
        order_by: vec![
            SortExpr::new(col_ref(schema.field(0)), true, false),
            SortExpr::new(col_ref(schema.field(1)), true, false),
        ],
        filter: None,
        data_type: DataType::Utf8,
    };
    let plan = LogicalPlan::Aggregate {
        default_groups: Vec::new(),
        input: Box::new(values),
        group_exprs: Vec::new(),
        grouping_sets: Vec::new(),
        aggr_exprs: vec![agg],
        schema: Schema::new(vec![
            Field::new("out", DataType::Utf8, true).with_id(next_column_id()),
        ]),
    };
    let rows = eval_oracle(&plan, &ctx).unwrap();
    assert_eq!(rows, vec![vec![ScalarValue::Utf8("a|b".into())]]);
}

#[test]
fn ordered_aggregate_uses_sql_numeric_ordering_for_mixed_types() {
    let ctx = SessionContext::new();
    // Int32(10) > Int64(2) numerically, whereas ScalarValue::cmp orders enum variants
    // (Int32 before Int64), which would misorder Int32(10) before Int64(2).
    let schema = Schema::new(vec![
        Field::new("tag", DataType::Utf8, false),
        Field::new("k", DataType::Int64, false),
    ])
    .with_global_ids();
    let values = LogicalPlan::Values {
        schema: schema.clone(),
        rows: vec![
            vec![ScalarValue::Utf8("ten".into()), ScalarValue::Int32(10)],
            vec![ScalarValue::Utf8("two".into()), ScalarValue::Int64(2)],
        ],
    };
    let agg = Expr::Aggregate {
        func: AggFunc::StringAgg,
        args: vec![col_ref(schema.field(0))],
        distinct: false,
        ignore_nulls: false,
        limit: None,
        order_by: vec![SortExpr::new(col_ref(schema.field(1)), true, false)],
        filter: None,
        data_type: DataType::Utf8,
    };
    let plan = LogicalPlan::Aggregate {
        default_groups: Vec::new(),
        input: Box::new(values),
        group_exprs: Vec::new(),
        grouping_sets: Vec::new(),
        aggr_exprs: vec![agg],
        schema: Schema::new(vec![
            Field::new("out", DataType::Utf8, true).with_id(next_column_id()),
        ]),
    };
    let rows = eval_oracle(&plan, &ctx).unwrap();
    assert_eq!(rows, vec![vec![ScalarValue::Utf8("two,ten".into())]]);
}

#[test]
fn with_ctes_scopes_lexically_across_subqueries_shadowing_and_errors() {
    use goose_ir::BinaryOp;
    use goose_ir::CteDef;
    use goose_ir::binary;
    use goose_ir::lit;

    let ctx = SessionContext::new();
    let int_schema = Schema::new(vec![Field::new("x", DataType::Int64, false)]).with_global_ids();
    let x_col = col_ref(int_schema.field(0));
    let val_plan = |v: i64| LogicalPlan::Values {
        schema: int_schema.clone(),
        rows: vec![vec![ScalarValue::Int64(v)]],
    };
    let cte_ref = |id: u64| LogicalPlan::CteRef {
        id,
        schema: int_schema.clone(),
    };

    // Inner WithCtes shadows CTE 1 (100 vs 7), while a ScalarSubquery inside Project
    // resolves enclosing CTE 2 (which itself read outer CTE 1 = 7, yielding 8).
    let inner_shadow = LogicalPlan::WithCtes {
        ctes: vec![CteDef {
            materialized: false,
            id: 1,
            plan: val_plan(100),
        }],
        body: Box::new(cte_ref(1)),
    };
    let body = LogicalPlan::Union {
        inputs: vec![
            inner_shadow,
            LogicalPlan::Project {
                input: Box::new(cte_ref(1)),
                exprs: vec![binary(
                    x_col.clone(),
                    BinaryOp::Add,
                    Expr::ScalarSubquery(Box::new(cte_ref(2))),
                )],
                schema: int_schema.clone(),
            },
        ],
        schema: int_schema.clone(),
    };
    let plan = LogicalPlan::WithCtes {
        ctes: vec![
            CteDef {
                materialized: false,
                id: 1,
                plan: val_plan(7),
            },
            CteDef {
                materialized: false,
                id: 2,
                plan: LogicalPlan::Project {
                    input: Box::new(cte_ref(1)),
                    exprs: vec![binary(x_col, BinaryOp::Add, lit(1_i64))],
                    schema: int_schema.clone(),
                },
            },
        ],
        body: Box::new(body),
    };
    let rows = eval_oracle(&plan, &ctx).unwrap();
    assert_eq!(
        rows,
        vec![vec![ScalarValue::Int64(100)], vec![ScalarValue::Int64(15)]]
    );

    // An error inside WithCtes must leave zero residual CTE bindings on the thread.
    let failing = LogicalPlan::WithCtes {
        ctes: vec![CteDef {
            materialized: false,
            id: 1,
            plan: val_plan(42),
        }],
        body: Box::new(cte_ref(999)),
    };
    assert!(eval_oracle(&failing, &ctx).is_err());
    assert!(eval_oracle(&cte_ref(1), &ctx).is_err());
}
