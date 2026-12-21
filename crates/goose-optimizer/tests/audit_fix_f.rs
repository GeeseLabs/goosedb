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
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::LogicalPlan;
use goose_ir::ScalarFunc;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::TableScanSpec;
use goose_ir::col_ref;
use goose_ir::scalar_fn;
use goose_optimizer::Optimizer;
use goose_optimizer::TraceOptions;
use goose_optimizer::rules::LimitPushdown;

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
