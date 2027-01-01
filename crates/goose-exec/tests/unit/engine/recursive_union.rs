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

use goose_exec::ExecutionConfig;
use goose_exec::ExecutionContext;
use goose_exec::PhysicalPlan;
use goose_exec::execute_physical_plan;
use goose_exec::planner::PhysicalCteDef;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::GlobalContext;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::binary;
use goose_ir::col_ref;
use goose_ir::lit;
use goose_ir::recursion::recursive_cte_id;
use goose_vector::ContainerMemory;

#[test]
fn recursive_union_retains_only_matching_output_without_scratch() {
    // WITH RECURSIVE r(s,n) AS (VALUES ... UNION ALL
    // SELECT s || 'x', n+1 FROM r WHERE n<100) SELECT * FROM r WHERE n=100
    let id = recursive_cte_id(1);
    let layout = || {
        Schema::new(vec![
            Field::new("s", DataType::Utf8, false),
            Field::new("n", DataType::Int64, false),
        ])
        .with_global_ids()
    };
    let schema = layout();
    let scan = |fields: &Schema, op| PhysicalPlan::Filter {
        input: Box::new(PhysicalPlan::CteRef {
            id,
            schema: fields.clone(),
            partitioning: None,
        }),
        predicate: binary(col_ref(fields.field(1)), op, lit(100i64)),
    };
    let working = layout();
    let plan = PhysicalPlan::WithCtes {
        ctes: vec![PhysicalCteDef {
            id,
            plan: PhysicalPlan::RecursiveUnion {
                id,
                base: Box::new(PhysicalPlan::Values {
                    schema: schema.clone(),
                    rows: (0..512)
                        .map(|i| vec![ScalarValue::Utf8(format!("{i:081}")), ScalarValue::Int64(0)])
                        .collect(),
                }),
                step: Box::new(PhysicalPlan::Project {
                    input: Box::new(scan(&working, BinaryOp::Lt)),
                    exprs: vec![
                        Expr::ScalarFunction {
                            func: ScalarFunc::ConcatStrict,
                            args: vec![col_ref(working.field(0)), lit("x")],
                            data_type: DataType::Utf8,
                        },
                        binary(col_ref(working.field(1)), BinaryOp::Add, lit(1i64)),
                    ],
                    schema: schema.clone(),
                }),
                distinct: false,
                max_iterations: 101,
                schema,
            },
        }],
        body: Box::new(scan(&layout(), BinaryOp::Eq)),
    };

    // The string payload alone exceeds 6 MiB across all 101 generations.
    let host = GlobalContext::isolated()
        .cgroup_memory_limit_bytes(Some(4 << 20))
        .build();
    let _guard = host.enter();
    let container = ContainerMemory::current_for_host(&host).unwrap();
    let config = ExecutionConfig::default().with_num_drivers(1);
    let catalog = Default::default();
    let ctx = ExecutionContext::local(&config, &catalog);
    let (batches, profile) = execute_physical_plan(&plan, &ctx).unwrap();
    assert_eq!(profile.spilled_bytes, 0);
    assert_eq!(container.data_active(), 0);
    assert!(
        (1..=2 << 20).contains(&profile.peak_memory_bytes),
        "peak {} bytes",
        profile.peak_memory_bytes
    );
    assert_eq!(batches.iter().map(|b| b.active_rows()).sum::<usize>(), 512);
    assert_eq!(
        batches[0].columns[0].get_scalar(0),
        ScalarValue::Utf8(format!("{:081}{}", 0, "x".repeat(100)))
    );
}
