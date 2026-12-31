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

use goose_exec::ExecutionMode;

use super::*;
use crate::distributed::verify_plan_layouts;

#[test]
fn bounded_union_inputs_preserve_local_and_distributed_layouts() {
    let schema = Schema::new(vec![Field::new("k", DataType::Int64, false)]).with_global_ids();
    let k = goose_ir::col_ref(schema.field(0));
    let top = |input| LogicalPlan::Limit {
        input: Box::new(LogicalPlan::Sort {
            input: Box::new(input),
            exprs: vec![SortExpr::new(k.clone(), true, false)],
        }),
        skip: 0,
        fetch: Some(5),
    };
    let branch = |name| {
        top(LogicalPlan::TableScan(TableScanSpec::new(
            name,
            schema.clone(),
        )))
    };
    let logical = top(LogicalPlan::Union {
        inputs: vec![branch("a"), branch("b")],
        schema,
    });
    let catalog = HashMap::new();
    for workers in [1, 4] {
        for limit in [None, Some(64 << 20)] {
            let mut config = ExecutionConfig::default().with_memory_limit_bytes(limit);
            if workers > 1 {
                config = config.with_execution_mode(ExecutionMode::DistributedInProcess {
                    num_workers: workers,
                });
            }
            let plan = PhysicalPlanner::new(&config, &catalog)
                .plan_for_workers(&logical, workers)
                .unwrap();
            verify_plan_layouts(&plan, workers, &catalog).unwrap();
            let mut unions = 0;
            plan.visit(&mut |p| {
                if let PhysicalPlan::Union { inputs, .. } = p {
                    unions += 1;
                    assert_eq!(inputs.len(), 2);
                }
                if let PhysicalPlan::TopN { input, .. } = p {
                    assert!(!matches!(input.as_ref(), PhysicalPlan::TopN { .. }));
                }
            });
            assert_eq!(unions, 1);
        }
    }
}
