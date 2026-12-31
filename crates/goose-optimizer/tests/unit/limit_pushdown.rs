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
use goose_ir::Field;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::TableScanSpec;
use goose_ir::cast;
use goose_ir::col;
use goose_ir::col_ref;
use goose_ir::lit;
use goose_optimizer::OptimizerRule;
use goose_optimizer::rules::LimitPushdown;

fn scan(name: &str) -> LogicalPlan {
    LogicalPlan::TableScan(TableScanSpec::new(
        name,
        Schema::new(vec![
            Field::new(name, DataType::Utf8, true).with_id(goose_ir::next_column_id()),
        ]),
    ))
}

fn page(input: LogicalPlan, skip: usize) -> LogicalPlan {
    LogicalPlan::Limit {
        input: Box::new(input),
        skip,
        fetch: Some(3),
    }
}

#[test]
fn filtered_scans_and_fallible_outputs_block_hints() {
    let mut input = scan("v");
    if let LogicalPlan::TableScan(spec) = &mut input {
        spec.filters.push(lit(true));
    }
    assert!(!LimitPushdown.optimize(page(input, 0)).unwrap().1);
    let project = LogicalPlan::Project {
        input: Box::new(scan("v")),
        exprs: vec![cast(col("v"), DataType::Int64)],
        schema: Schema::new(vec![Field::new("n", DataType::Int64, true)]),
    };
    assert!(!LimitPushdown.optimize(page(project, 0)).unwrap().1);
}

#[test]
fn union_order_is_positional_saturating_and_stable() {
    let union = LogicalPlan::Union {
        inputs: vec![scan("a"), scan("b")],
        schema: scan("v").schema(),
    };
    let sort = LogicalPlan::Sort {
        input: Box::new(union.clone()),
        exprs: vec![SortExpr::new(col_ref(union.schema().field(0)), false, true)],
    };
    let (plan, changed) = LimitPushdown.optimize(page(sort, usize::MAX)).unwrap();
    assert!(changed);
    let LogicalPlan::Limit {
        input,
        skip: usize::MAX,
        fetch: Some(3),
    } = &plan
    else {
        panic!()
    };
    let LogicalPlan::Sort { input, .. } = input.as_ref() else {
        panic!()
    };
    let LogicalPlan::Union { inputs, .. } = input.as_ref() else {
        panic!()
    };
    for branch in inputs {
        let LogicalPlan::Limit {
            input,
            skip: 0,
            fetch: Some(usize::MAX),
        } = branch
        else {
            panic!()
        };
        let LogicalPlan::Sort { input, exprs } = input.as_ref() else {
            panic!()
        };
        assert_eq!(
            exprs,
            &[SortExpr::new(col_ref(input.schema().field(0)), false, true)]
        );
    }
    assert!(!LimitPushdown.optimize(plan).unwrap().1);
}

#[test]
fn distinct_unions_and_unresolved_sort_keys_stay_global() {
    for (all, key) in [(false, "v"), (true, "absent")] {
        let base = LogicalPlan::Union {
            inputs: vec![scan("a"), scan("b")],
            schema: scan("v").schema(),
        };
        let union = if all {
            base
        } else {
            LogicalPlan::distinct(base)
        };
        if !all {
            assert!(!LimitPushdown.optimize(page(union.clone(), 0)).unwrap().1);
        }
        let key_expr = if key == "v" {
            col_ref(union.schema().field(0))
        } else {
            col(key)
        };
        let plan = page(
            LogicalPlan::Sort {
                input: Box::new(union),
                exprs: vec![SortExpr::new(key_expr, true, false)],
            },
            0,
        );
        assert!(!LimitPushdown.optimize(plan).unwrap().1);
    }
}

#[test]
fn nested_union_bounds_reach_every_leaf_in_one_pass() {
    const DEPTH: usize = 12;
    let mut tree = LogicalPlan::Union {
        inputs: vec![scan("a"), scan("b")],
        schema: scan("v").schema(),
    };
    for i in 1..DEPTH {
        let schema = tree.schema();
        let project = LogicalPlan::Project {
            exprs: vec![col_ref(schema.field(0))],
            input: Box::new(tree),
            schema: schema.clone(),
        };
        tree = LogicalPlan::Union {
            inputs: vec![project, scan(&format!("leaf{i}"))],
            schema,
        };
    }
    for ordered in [false, true] {
        let input = if ordered {
            LogicalPlan::Sort {
                exprs: vec![SortExpr::new(col_ref(tree.schema().field(0)), true, false)],
                input: Box::new(tree.clone()),
            }
        } else {
            tree.clone()
        };
        let root = page(input, 0);
        let (once, changed) = LimitPushdown.optimize(root.clone()).unwrap();
        assert!(changed);
        let mut leaves = 0;
        once.try_visit(&mut |p| {
            match p {
                LogicalPlan::Limit {
                    input,
                    skip: 0,
                    fetch: Some(3),
                } if ordered
                    && matches!(
                        input.as_ref(),
                        LogicalPlan::Sort { input, .. }
                            if matches!(input.as_ref(), LogicalPlan::TableScan(_))
                    ) =>
                {
                    leaves += 1
                }
                LogicalPlan::TableScan(s) if !ordered && s.limit == Some(3) => leaves += 1,
                _ => {}
            }
            Ok::<_, ()>(())
        })
        .unwrap();
        assert_eq!(leaves, DEPTH + 1, "{}", once.display_tree());
        assert!(!LimitPushdown.optimize(once).unwrap().1);
        let optimizer = goose_optimizer::Optimizer::new();
        let optimized = optimizer
            .optimize(goose_ir::test_support::bind_test_plan(root))
            .unwrap();
        assert_eq!(optimizer.optimize(optimized.clone()).unwrap(), optimized);
    }
}

#[test]
fn a_tighter_branch_limit_survives_offset_pushdown() {
    let union = LogicalPlan::Union {
        inputs: vec![page(scan("a"), 0), scan("b")],
        schema: scan("v").schema(),
    };
    let (plan, _) = LimitPushdown.optimize(page(union, 2)).unwrap();
    let LogicalPlan::Limit { input, .. } = &plan else {
        panic!()
    };
    let LogicalPlan::Union { inputs, .. } = input.as_ref() else {
        panic!()
    };
    for (branch, expected) in inputs.iter().zip([3, 5]) {
        assert!(
            matches!(branch, LogicalPlan::Limit {input,skip:0, fetch: Some(n)}
            if *n == expected && matches!(input.as_ref(),LogicalPlan::TableScan(s) if s.limit == Some(expected)))
        );
    }
    assert!(!LimitPushdown.optimize(plan).unwrap().1);
}
