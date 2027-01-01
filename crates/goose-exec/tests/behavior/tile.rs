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

//! Differential tests use real physical stage boundaries, including the
//! ordered source, shared counters, and the one-step diagnostic setting.

use goose_exec::ExecutionConfig;
use goose_exec::ExecutionContext;
use goose_exec::MemoryPool;
use goose_exec::PhysicalPlan;
use goose_exec::ProfileOperatorKind;
use goose_exec::execute_physical_plan;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::ScalarValue::Int64;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::WindowExpr;
use goose_ir::WindowFunc;
use goose_ir::binary;
use goose_ir::col_ref;
use goose_ir::lit;
use goose_test_kit::fixtures::batches_to_rows;

#[test]
fn sparse_limit_and_row_number_preserve_survivor_order_and_faults() {
    let source = Schema::from_fields([
        Field::new("x", DataType::Int64, false),
        Field::nullable("keep", DataType::Boolean),
    ])
    .with_global_ids();
    let x = col_ref(source.field(0));
    // Alternate nearly empty tiles and dense tiles. Every tail, including the
    // last one, has to be drained before a subsequent dense bypass.
    let keep = |i: i64| i % 11 == 0 || (i / 64) % 5 == 3;
    let selected: Vec<_> = (0..777).filter(|&i| keep(i)).collect();
    let input = PhysicalPlan::Sort {
        input: Box::new(PhysicalPlan::Values {
            schema: source.clone(),
            rows: (0..777)
                .rev()
                .map(|i| {
                    vec![
                        Int64(i),
                        if keep(i) {
                            ScalarValue::Boolean(true)
                        } else if i % 3 == 0 {
                            ScalarValue::Null(DataType::Boolean)
                        } else {
                            ScalarValue::Boolean(false)
                        },
                    ]
                })
                .collect(),
        }),
        exprs: vec![SortExpr::new(x.clone(), true, false)],
    };
    let filtered = PhysicalPlan::Filter {
        input: Box::new(input),
        predicate: col_ref(source.field(1)),
    };
    let numbered = Schema::from_fields([
        source.field(0).clone(),
        source.field(1).clone(),
        Field::new("rn", DataType::Int64, false),
    ])
    .with_global_ids();
    let tables = Default::default();
    for (skip, fetch) in [(0, 1), (3, 63), (31, 64), (65, 65), (129, 7)] {
        let hazard = selected[skip + fetch];
        let limited = |n| PhysicalPlan::Limit {
            input: Box::new(filtered.clone()),
            skip,
            fetch: Some(n),
        };
        let make_plan = |n| PhysicalPlan::Project {
            input: Box::new(PhysicalPlan::Window {
                input: Box::new(limited(n)),
                window_exprs: vec![WindowExpr {
                    func: WindowFunc::RowNumber,
                    args: vec![],
                    partition_by: vec![],
                    order_by: vec![],
                    frame: None,
                    filter: None,
                    ignore_nulls: false,
                    data_type: DataType::Int64,
                }],
                partition_limit: None,
                partial: false,
                schema: numbered.clone(),
            }),
            exprs: vec![
                col_ref(numbered.field(0)),
                col_ref(numbered.field(2)),
                binary(
                    lit(1234_i64),
                    BinaryOp::IntDiv,
                    lit(hazard) - col_ref(numbered.field(0)),
                ),
            ],
            schema: Schema::from_fields([
                numbered.field(0).clone(),
                numbered.field(2).clone(),
                Field::new("q", DataType::Int64, false),
            ])
            .with_global_ids(),
        };
        let expected: Vec<_> = selected[skip..skip + fetch]
            .iter()
            .enumerate()
            .map(|(i, &x)| vec![Int64(x), Int64(i as i64 + 1), Int64(1234 / (hazard - x))])
            .collect();
        for batch_size in [63, 65, 777] {
            for max_fused_steps in [1, usize::MAX] {
                let mut cfg = ExecutionConfig::default()
                    .with_num_drivers(1)
                    .with_batch_size(batch_size);
                cfg.max_fused_steps = max_fused_steps;
                let pool = MemoryPool::new(8 << 20);
                let ctx = ExecutionContext::local(&cfg, &tables).with_memory_pool(pool.clone());
                let (batches, profile) = execute_physical_plan(&make_plan(fetch), &ctx).unwrap();
                assert_eq!(batches_to_rows(&batches), expected);
                let root = profile.root.unwrap();
                for kind in [
                    ProfileOperatorKind::Limit,
                    ProfileOperatorKind::Window,
                    ProfileOperatorKind::Project,
                ] {
                    assert_eq!(
                        root.sum_metric(|n| if n.kind == kind {
                            n.metrics.rows_out
                        } else {
                            0
                        }),
                        fetch as u64
                    );
                }
                let err = execute_physical_plan(&make_plan(fetch + 1), &ctx).unwrap_err();
                assert_eq!(err.code, ErrorCode::DivisionByZero);
                assert_eq!(pool.reserved_bytes(), 0);
            }
        }
    }
}
