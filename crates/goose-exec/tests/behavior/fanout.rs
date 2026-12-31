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
use goose_exec::ExecutionProfile;
use goose_exec::MemoryPool;
use goose_exec::PhysicalPlan;
use goose_exec::ProfileOperatorKind;
use goose_exec::execute_physical_plan;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::UnnestMode;
use goose_ir::binary;
use goose_ir::col_ref;
use goose_ir::lit;
use goose_ir::variant::parse_json;

fn limited(
    input: PhysicalPlan,
    skip: usize,
    fetch: usize,
) -> Result<(Vec<Vec<ScalarValue>>, ExecutionProfile), ErrorCode> {
    let config = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_batch_size(4);
    let tables = Default::default();
    let pool = MemoryPool::new(1 << 20);
    let ctx = ExecutionContext::local(&config, &tables).with_memory_pool(pool.clone());
    let plan = PhysicalPlan::Limit {
        input: Box::new(input),
        skip,
        fetch: Some(fetch),
    };
    let result = execute_physical_plan(&plan, &ctx)
        .map(|(out, profile)| {
            let rows = out
                .iter()
                .flat_map(|b| (0..b.num_rows).map(move |i| b.get_row(i)))
                .collect();
            (rows, profile)
        })
        .map_err(|err| err.code);
    assert_eq!(pool.reserved_bytes(), 0);
    result
}

fn check_output(profile: &ExecutionProfile, kind: ProfileOperatorKind, rows: u64, batches: u64) {
    let root = profile.root.as_ref().unwrap();
    assert_eq!(
        root.sum_metric(|n| if n.kind == kind {
            n.metrics.rows_out
        } else {
            0
        }),
        rows,
        "{}",
        profile.format_tree()
    );
    assert_eq!(
        root.sum_metric(|n| if n.kind == kind {
            n.metrics.batches_out
        } else {
            0
        }),
        batches
    );
}

#[test]
fn expand_limit_stops_before_the_next_alternative() {
    use ScalarValue::Int64;
    let schema = Schema::from_fields([Field::new("x", DataType::Int64, false)]).with_global_ids();
    let x = col_ref(schema.field(0));
    let filtered = PhysicalPlan::Filter {
        input: Box::new(PhysicalPlan::Values {
            schema: schema.clone(),
            rows: [4, 0, 2, 0].into_iter().map(|n| vec![Int64(n)]).collect(),
        }),
        predicate: x.clone().gte(lit(1_i64)),
    };
    let expand = PhysicalPlan::Expand {
        input: Box::new(filtered.clone()),
        projections: vec![
            vec![x.clone()],
            vec![x.clone() + lit(10_i64)],
            vec![binary(lit(1_i64), BinaryOp::IntDiv, x - lit(2_i64))],
        ],
        schema,
    };
    assert_eq!(
        limited(expand.clone(), 1, 4).unwrap_err(),
        ErrorCode::DivisionByZero
    );
    let union = PhysicalPlan::Union {
        schema: expand.schema(),
        inputs: vec![expand.clone(), expand.clone()],
    };
    for input in [expand, union] {
        let (rows, profile) = limited(input, 1, 2).unwrap();
        assert_eq!(rows, [vec![Int64(2)], vec![Int64(14)]]);
        check_output(&profile, ProfileOperatorKind::Expand, 4, 2);
    }

    let empty = PhysicalPlan::Expand {
        // The upstream limit is full. Both surviving rows still need expanding.
        input: Box::new(PhysicalPlan::Limit {
            input: Box::new(filtered),
            skip: 0,
            fetch: Some(2),
        }),
        projections: vec![vec![], vec![], vec![]],
        schema: Schema::empty(),
    };
    let (rows, profile) = limited(empty, 1, 2).unwrap();
    assert_eq!(rows, vec![Vec::<ScalarValue>::new(); 2]);
    check_output(&profile, ProfileOperatorKind::Expand, 4, 2);
}

#[test]
fn unnest_limit_stops_at_the_last_requested_chunk() {
    let variant = |s: &str| ScalarValue::Variant(parse_json(s).unwrap());
    let schema = Schema::from_fields([Field::new("a", DataType::Variant, false)]).with_global_ids();
    for mode in [UnnestMode::Unnest, UnnestMode::Flatten] {
        let mut fields = vec![];
        if mode == UnnestMode::Flatten {
            fields.push(Field::nullable("key", DataType::Utf8));
            fields.push(Field::nullable("index", DataType::Int64));
        }
        fields.push(Field::nullable("v", DataType::Variant));
        let plan = PhysicalPlan::Unnest {
            mode,
            input: Box::new(PhysicalPlan::Values {
                schema: schema.clone(),
                rows: vec![vec![variant("[0,1,2,3,4,5,6,7,8]")]],
            }),
            exprs: vec![col_ref(schema.field(0))],
            fields,
            outer_on: None,
        };
        for (skip, fetch, produced, batches) in
            [(0, 1, 4, 1), (1, 3, 4, 1), (3, 2, 8, 2), (8, 4, 9, 3)]
        {
            let (rows, profile) = limited(plan.clone(), skip, fetch).unwrap();
            let values: Vec<_> = rows.iter().map(|row| row.last().unwrap().clone()).collect();
            let expected: Vec<_> = (skip..(skip + fetch).min(9))
                .map(|n| variant(&n.to_string()))
                .collect();
            assert_eq!(values, expected);
            check_output(&profile, ProfileOperatorKind::Unnest, produced, batches);
        }
    }
}
