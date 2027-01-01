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
            grouping_plan: Default::default(),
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

/// Runs `plan` with every path on, then with only `path` off. Returns the sorted rows of both.
fn rows_with_and_without(plan: &PhysicalPlan, path: FastPath) -> [Vec<Vec<ScalarValue>>; 2] {
    [FastPathSet::default(), FastPathSet::default().with(path)].map(|disabled| {
        let cfg = ExecutionConfig::default()
            .with_num_drivers(2)
            .with_disabled_fast_paths(disabled);
        let catalog = HashMap::new();
        let ctx = ExecutionContext::local(&cfg, &catalog);
        let (batches, _) = execute_physical_plan(plan, &ctx).unwrap();
        let selected = cfg.fast_paths.selections().count(path) > 0;
        assert_eq!(selected, disabled.is_empty(), "{}", path.id());
        let mut rows: Vec<Vec<_>> = batches
            .iter()
            .flat_map(|batch| {
                let columns = &batch.columns;
                batch
                    .active_indices()
                    .map(move |row| columns.iter().map(|c| c.get_scalar(row)).collect())
            })
            .collect();
        rows.sort();
        rows
    })
}

#[test]
fn grouping_specializations_match_hash_grouping_when_switched_off() {
    let schema = Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("flag", DataType::Boolean, true),
        Field::new("small", DataType::Int8, true),
        Field::new("v", DataType::Int64, true),
    ])
    .with_global_ids();
    // Runs of eight equal keys, a NULL run, and NULL values in every column.
    let rows = (0..512i64)
        .map(|i| {
            let run = i / 8;
            vec![
                if run == 5 {
                    ScalarValue::Null(DataType::Int64)
                } else {
                    ScalarValue::Int64(run)
                },
                if i % 7 == 0 {
                    ScalarValue::Null(DataType::Boolean)
                } else {
                    ScalarValue::Boolean(i % 2 == 0)
                },
                if i % 11 == 0 {
                    ScalarValue::Null(DataType::Int8)
                } else {
                    ScalarValue::Int8((i % 5) as i8 - 2)
                },
                if i % 13 == 0 {
                    ScalarValue::Null(DataType::Int64)
                } else {
                    ScalarValue::Int64(i)
                },
            ]
        })
        .collect();
    let values = PhysicalPlan::Values {
        schema: schema.clone(),
        rows,
    };
    let key = col_ref(schema.field(0));
    let grouped = |input: PhysicalPlan, keys: &[usize]| {
        let mut fields: Vec<_> = keys.iter().map(|&k| schema.field(k).clone()).collect();
        fields.push(Field::new("total", DataType::Int64, true));
        PhysicalPlan::HashAgg {
            grouping_plan: Default::default(),
            input: Box::new(input),
            group_exprs: keys.iter().map(|&k| col_ref(schema.field(k))).collect(),
            aggr_exprs: vec![goose_ir::sum(col_ref(schema.field(3)))],
            mode: HashAggMode::Single,
            schema: Schema::new(fields),
            default_groups: vec![],
            default_key_positions: vec![],
        }
    };
    let sorted = PhysicalPlan::Sort {
        input: Box::new(values.clone()),
        exprs: vec![SortExpr::new(key, true, false)],
    };
    for (path, plan, groups) in [
        (
            FastPath::AggPerfectHash,
            grouped(values.clone(), &[1, 2]),
            18,
        ),
        (FastPath::AggRunCollapse, grouped(values, &[0]), 64),
        (FastPath::AggOrderedStream, grouped(sorted, &[0]), 64),
    ] {
        let [on, off] = rows_with_and_without(&plan, path);
        assert_eq!(on.len(), groups, "{}", path.id());
        assert_eq!(on, off, "{}", path.id());
    }
}
