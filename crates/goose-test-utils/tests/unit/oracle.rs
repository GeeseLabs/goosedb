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

use goose_dataframe::SessionContext;
use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::col;
use goose_test_utils::eval_oracle;

#[test]
fn distinct_two_arg_aggregate_filters_values_and_extras_in_lockstep() {
    let ctx = SessionContext::new();
    // Duplicate ('a', '-') precedes ('b', '|'); without lockstep filtering, `extras[1]`
    // would stay '-' instead of '|', producing "a-b" instead of "a|b".
    let schema = Schema::new(vec![
        Field::new("v", DataType::Utf8, false),
        Field::new("sep", DataType::Utf8, false),
    ]);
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
        args: vec![col("v"), col("sep")],
        distinct: true,
        ignore_nulls: false,
        limit: None,
        order_by: vec![
            SortExpr::new(col("v"), true, false),
            SortExpr::new(col("sep"), true, false),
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
        schema: Schema::new(vec![Field::new("out", DataType::Utf8, true)]),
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
    ]);
    let values = LogicalPlan::Values {
        schema: schema.clone(),
        rows: vec![
            vec![ScalarValue::Utf8("ten".into()), ScalarValue::Int32(10)],
            vec![ScalarValue::Utf8("two".into()), ScalarValue::Int64(2)],
        ],
    };
    let agg = Expr::Aggregate {
        func: AggFunc::StringAgg,
        args: vec![col("tag")],
        distinct: false,
        ignore_nulls: false,
        limit: None,
        order_by: vec![SortExpr::new(col("k"), true, false)],
        filter: None,
        data_type: DataType::Utf8,
    };
    let plan = LogicalPlan::Aggregate {
        default_groups: Vec::new(),
        input: Box::new(values),
        group_exprs: Vec::new(),
        grouping_sets: Vec::new(),
        aggr_exprs: vec![agg],
        schema: Schema::new(vec![Field::new("out", DataType::Utf8, true)]),
    };
    let rows = eval_oracle(&plan, &ctx).unwrap();
    assert_eq!(rows, vec![vec![ScalarValue::Utf8("two,ten".into())]]);
}
