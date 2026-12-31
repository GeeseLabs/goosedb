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

use goose_ir::ColumnId;
use goose_ir::CteDef;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::col_ref;
use goose_ir::lit;
use goose_optimizer::OptimizerRule;
use goose_optimizer::rules::PredicatePushdown;

fn filtered_scalar_join(rows: usize) -> LogicalPlan {
    let left = LogicalPlan::Values {
        schema: Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("m", DataType::Boolean, false),
        ])
        .with_global_ids(),
        rows: vec![vec![ScalarValue::Int64(1), ScalarValue::Boolean(false)]],
    };
    let right = LogicalPlan::Values {
        schema: Schema::new(vec![Field::new("v", DataType::Boolean, false)]).with_global_ids(),
        rows: vec![vec![ScalarValue::Boolean(true)]; rows],
    };
    let result = Field::new("m", DataType::Boolean, true).with_id(ColumnId(17));
    let mut schema = left.schema();
    schema.fields.push(result.clone());
    let left_k = col_ref(left.schema().field(0));
    let join = LogicalPlan::Join {
        left: Box::new(left),
        right: Box::new(LogicalPlan::CteRef {
            id: 1,
            schema: right.schema(),
        }),
        kind: goose_ir::JoinKind::Regular(JoinType::Single),
        condition: None,
        schema,
    };
    LogicalPlan::WithCtes {
        ctes: vec![CteDef {
            id: 1,
            materialized: true,
            plan: right,
        }],
        body: Box::new(LogicalPlan::Filter {
            input: Box::new(join),
            predicate: left_k.eq(lit(1i64)).and(col_ref(&result)),
        }),
    }
}

#[test]
fn one_row_cte_allows_only_the_probe_filter_below_a_scalar_join() {
    let (out, changed) = PredicatePushdown.optimize(filtered_scalar_join(1)).unwrap();
    assert!(changed);
    let LogicalPlan::WithCtes { body, .. } = &out else {
        panic!()
    };
    let LogicalPlan::Filter { predicate, input } = body.as_ref() else {
        panic!()
    };
    assert_eq!(predicate, &col_ref(input.schema().field(2)));
    let LogicalPlan::Join { left, .. } = input.as_ref() else {
        panic!()
    };
    assert!(
        matches!(left.as_ref(), LogicalPlan::Filter { predicate, .. }
        if *predicate == col_ref(left.schema().field(0)).eq(lit(1i64)))
    );
}

#[test]
fn multiple_cte_rows_keep_the_scalar_cardinality_check_before_filtering() {
    let plan = filtered_scalar_join(2);
    assert_eq!(
        PredicatePushdown.optimize(plan.clone()).unwrap(),
        (plan, false)
    );
}
