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

//! Admission gates that choose a grouping strategy.

use std::collections::HashMap;

use goose_exec::*;
use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::col_ref;
use goose_ir::count;
use goose_ir::count_star;

fn streams(node: &ExecutionProfileNode) -> bool {
    node.operator.starts_with("OrderedAggExec") || node.children.iter().any(streams)
}

#[test]
fn ordered_aggregation_needs_bounded_state_under_a_memory_budget() {
    let schema = Schema::new(vec![Field::new("k", DataType::Int64, false)]).with_global_ids();
    let group = col_ref(schema.field(0));
    let mut variance = count(group.clone());
    let Expr::Aggregate {
        func, data_type, ..
    } = &mut variance
    else {
        unreachable!()
    };
    *func = AggFunc::VarPop;
    *data_type = DataType::Float64;
    // A variance state grows with its group, so under a budget it keeps the spillable path.
    for (aggregate, output, extended) in [
        (count_star(), DataType::Int64, false),
        (variance, DataType::Float64, true),
    ] {
        let plan = PhysicalPlan::HashAgg {
            input: Box::new(PhysicalPlan::Sort {
                input: Box::new(PhysicalPlan::Values {
                    schema: schema.clone(),
                    rows: vec![vec![ScalarValue::Int64(1)]; 2],
                }),
                exprs: vec![SortExpr::new(group.clone(), true, false)],
            }),
            group_exprs: vec![group.clone()],
            aggr_exprs: vec![aggregate],
            mode: HashAggMode::Single,
            schema: Schema::new(vec![
                schema.field(0).clone(),
                Field::new("n", output, false),
            ]),
            default_groups: vec![],
            default_key_positions: vec![],
        };
        let catalog = HashMap::new();
        // Pools are also clamped to container memory, so only a budgeted run is host independent.
        let cfg = ExecutionConfig::default().with_memory_limit_bytes(Some(8 << 20));
        let ctx = ExecutionContext::local(&cfg, &catalog);
        let (batches, profile) = execute_physical_plan(&plan, &ctx).unwrap();
        assert_eq!(batches.iter().map(|b| b.num_rows).sum::<usize>(), 1);
        let streamed = streams(profile.root.as_ref().unwrap());
        assert_eq!(streamed, !extended, "extended={extended}");
    }
}
