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
use goose_exec::MemoryPool;
use goose_exec::PhysicalPlan;
use goose_exec::execute_physical_plan;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::ScalarValue;
use goose_ir::ScalarValue::Int64;
use goose_ir::Schema;
use goose_ir::WindowExpr;
use goose_ir::WindowFunc;
use goose_ir::binary;
use goose_ir::cast;
use goose_ir::col_ref;
use goose_ir::lit;
use goose_test_kit::fixtures::batches_to_rows;

fn values(schema: &Schema, rows: impl IntoIterator<Item = Vec<ScalarValue>>) -> Box<PhysicalPlan> {
    Box::new(PhysicalPlan::Values {
        schema: schema.clone(),
        rows: rows.into_iter().collect(),
    })
}

fn sorted(rows: Vec<Vec<ScalarValue>>) -> Vec<String> {
    let mut values = rows
        .into_iter()
        .map(|row| format!("{row:?}"))
        .collect::<Vec<_>>();
    values.sort_unstable();
    values
}

fn check(plan: &PhysicalPlan, expected: Vec<Vec<ScalarValue>>, sizes: &[usize], drivers: usize) {
    let tables = Default::default();
    let expected = sorted(expected);
    for &size in sizes {
        for max in [1, usize::MAX] {
            let mut cfg = ExecutionConfig::default()
                .with_num_drivers(drivers)
                .with_batch_size(size);
            cfg.max_fused_steps = max;
            let pool = MemoryPool::new(32 << 20);
            let ctx = ExecutionContext::local(&cfg, &tables).with_memory_pool(pool.clone());
            let (batches, _) = execute_physical_plan(plan, &ctx).unwrap();
            // The collecting sink may coalesce small neighboring
            // outputs. Check the exact chunk bound at the probe callback.
            let rows = sorted(batches_to_rows(&batches));
            assert_eq!(rows.len(), expected.len(), "batch={size}, steps={max}");
            for (a, b) in rows.iter().zip(&expected) {
                assert_eq!(a, b, "batch={size}, steps={max}");
            }
            drop(batches);
            assert_eq!(pool.reserved_bytes(), 0);
        }
    }
}

#[test]
fn nested_fanout_keeps_source_registers_and_previous_build_handles() {
    let src = Schema::from_fields([Field::new("id", DataType::Int64, false)]).with_global_ids();
    let numbered = Schema::from_fields([
        src.field(0).clone(),
        Field::new("rn", DataType::Int64, false),
    ])
    .with_global_ids();
    let id = col_ref(numbered.field(0));
    let base = PhysicalPlan::Window {
        input: values(&src, (1..=7).map(|i| vec![Int64(i)])),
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
    };
    let wide = DataType::Decimal(35, 22);
    let cols = Schema::from_fields([
        src.field(0).clone(),
        numbered.field(1).clone(),
        Field::new("ok", DataType::Boolean, false),
        Field::new("amount", wide.clone(), false),
        Field::new("text", DataType::Utf8, false),
    ])
    .with_global_ids();
    let projected = PhysicalPlan::Project {
        input: Box::new(base),
        schema: cols.clone(),
        exprs: vec![
            id.clone(),
            col_ref(numbered.field(1)),
            id.clone().gt(lit(4_i64)),
            cast(id.clone(), wide),
            cast(id.clone() + lit(100_i64), DataType::Utf8),
        ],
    };
    let a = Schema::from_fields([Field::new("a", DataType::Int64, false)]).with_global_ids();
    let b = Schema::from_fields([
        Field::new("b", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ])
    .with_global_ids();
    let j = col_ref(a.field(0));
    let first = PhysicalPlan::HashJoin {
        left: Box::new(projected),
        right: values(&a, (0..131).map(|i| vec![Int64(i)])),
        join_type: JoinType::Cross,
        build_side: Default::default(),
        on: vec![],
        null_equals_null: vec![],
        filter: Some(j.clone().lt(col_ref(cols.field(0)) + lit(65_i64))),
        schema: cols.merge(&a),
        output_projection: None,
    };
    let plan = PhysicalPlan::HashJoin {
        schema: Schema::new(JoinType::Left.output_columns(
            first.schema().fields.to_vec(),
            b.fields.iter().cloned(),
            |f| f.nullable = true,
        )),
        left: Box::new(first),
        right: values(
            &b,
            (0..67).flat_map(|i| (0..3).map(move |v| vec![Int64(i), Int64(v)])),
        ),
        join_type: JoinType::Left,
        build_side: Default::default(),
        on: vec![(j, col_ref(b.field(0)))],
        null_equals_null: vec![false],
        filter: Some(col_ref(b.field(1)).gt(lit(0_i64))),
        output_projection: None,
    };
    let mut expected = Vec::new();
    for i in 1..=7 {
        for j in 0..i + 65 {
            let mut row = vec![
                Int64(i),
                Int64(i),
                ScalarValue::Boolean(i > 4),
                ScalarValue::Decimal128(i128::from(i) * 10_i128.pow(22), 35, 22),
                ScalarValue::Utf8((i + 100).to_string()),
                Int64(j),
            ];
            if j < 67 {
                for v in 1..=2 {
                    let mut pair = row.clone();
                    pair.extend([Int64(j), Int64(v)]);
                    expected.push(pair);
                }
            } else {
                row.extend([
                    ScalarValue::Null(DataType::Int64),
                    ScalarValue::Null(DataType::Int64),
                ]);
                expected.push(row);
            }
        }
    }
    check(&plan, expected, &[1, 2, 63, 64, 65, 129], 1);
}

#[test]
fn residual_exhaustion_and_first_visit_survive_many_output_suspensions() {
    let a = Schema::from_fields([Field::new("k", DataType::Int64, false)]).with_global_ids();
    let b = Schema::from_fields([
        Field::new("bk", DataType::Int64, false),
        Field::new("t", DataType::Int64, false),
    ])
    .with_global_ids();
    let null = || ScalarValue::Null(DataType::Int64);
    for kind in [
        JoinType::Left,
        JoinType::Full,
        JoinType::Right,
        JoinType::LeftSemi,
        JoinType::LeftAnti,
        JoinType::RightSemi,
    ] {
        let k = col_ref(a.field(0));
        let t = col_ref(b.field(1));
        let plan = PhysicalPlan::HashJoin {
            schema: Schema::new(kind.output_columns(
                a.fields.to_vec(),
                b.fields.iter().cloned(),
                |f| f.nullable = true,
            )),
            left: values(&a, [0, 1, 2, 2, 2].into_iter().map(|i| vec![Int64(i)])),
            right: values(
                &b,
                (1..=3).flat_map(|k| (0..137).map(move |v| vec![Int64(k), Int64(v)])),
            ),
            join_type: kind,
            build_side: Default::default(),
            on: vec![(k.clone(), col_ref(b.field(0)))],
            null_equals_null: vec![false],
            // Key 1 rejects the entire bucket. Key 2 has witnesses in
            // separate 64-lane chunks. Key 3 is never probed.
            filter: Some(binary(
                k.gt(lit(1_i64)),
                BinaryOp::And,
                binary(t, BinaryOp::Mod, lit(67_i64)).eq(lit(0_i64)),
            )),
            output_projection: (kind == JoinType::RightSemi).then(|| (vec![], vec![0, 1])),
        };
        let mut expected = Vec::new();
        if matches!(kind, JoinType::Left | JoinType::Full) {
            for k in [0, 1] {
                expected.push(vec![Int64(k), null(), null()]);
            }
        }
        if kind == JoinType::LeftAnti {
            expected.extend([vec![Int64(0)], vec![Int64(1)]]);
        }
        if kind == JoinType::LeftSemi {
            expected.extend(vec![vec![Int64(2)]; 3]);
        }
        for k in 1..=3 {
            for v in 0..137 {
                if k == 2 && v % 67 == 0 {
                    if kind == JoinType::RightSemi {
                        expected.push(vec![Int64(2), Int64(v)]);
                    }
                    if matches!(kind, JoinType::Left | JoinType::Right | JoinType::Full) {
                        expected.extend(vec![vec![Int64(2), Int64(2), Int64(v)]; 3]);
                    }
                } else if matches!(kind, JoinType::Full | JoinType::Right) {
                    expected.push(vec![null(), Int64(k), Int64(v)]);
                }
            }
        }
        check(&plan, expected, &[2, 63, 64, 65], 3);
    }
}

#[test]
fn a_fault_in_a_resumed_bucket_keeps_the_operation_and_row() {
    let a = Schema::from_fields([Field::new("only", DataType::Int64, false)]).with_global_ids();
    let b = Schema::from_fields([Field::new("offset", DataType::Int64, false)]).with_global_ids();
    let plan = PhysicalPlan::HashJoin {
        schema: a.merge(&b),
        left: values(&a, [vec![Int64(1)]]),
        right: values(&b, (0..140).map(|i| vec![Int64(i)])),
        join_type: JoinType::Cross,
        build_side: Default::default(),
        on: vec![],
        null_equals_null: vec![],
        filter: None,
        output_projection: None,
    };
    let project = |n| PhysicalPlan::Project {
        input: Box::new(PhysicalPlan::Limit {
            input: Box::new(plan.clone()),
            skip: 64,
            fetch: Some(n),
        }),
        exprs: vec![binary(
            lit(18_i64),
            BinaryOp::Mod,
            lit(129_i64) - col_ref(b.field(0)),
        )],
        schema: Schema::from_fields([Field::new("result", DataType::Int64, false)])
            .with_global_ids(),
    };
    let tables = Default::default();
    for max in [1, usize::MAX] {
        let mut cfg = ExecutionConfig::default()
            .with_num_drivers(1)
            .with_batch_size(65);
        cfg.max_fused_steps = max;
        let ctx = ExecutionContext::local(&cfg, &tables);
        let (out, _) = execute_physical_plan(&project(65), &ctx).unwrap();
        assert_eq!(
            batches_to_rows(&out),
            (64..129)
                .map(|n| vec![Int64(18 % (129 - n))])
                .collect::<Vec<_>>()
        );
        let err = execute_physical_plan(&project(66), &ctx).unwrap_err();
        assert_eq!(err.code, ErrorCode::DivisionByZero);
        assert!(err.to_string().contains("Modulo by zero"), "{err}");
    }
}

#[test]
fn exhausted_input_limit_keeps_all_matches_of_the_last_accepted_row() {
    let a = Schema::from_fields([Field::non_null("k", DataType::Int64)]).with_global_ids();
    let b = Schema::from_fields([
        Field::non_null("bk", DataType::Int64),
        Field::non_null("payload", DataType::Int64),
    ])
    .with_global_ids();
    let plan = PhysicalPlan::HashJoin {
        schema: a.merge(&b),
        left: Box::new(PhysicalPlan::Limit {
            input: values(&a, [1, 2, 3].into_iter().map(|k| vec![Int64(k)])),
            skip: 1,
            fetch: Some(1),
        }),
        right: values(&b, (0..197).map(|i| vec![Int64(2), Int64(i)])),
        join_type: JoinType::Inner,
        build_side: Default::default(),
        on: vec![(col_ref(a.field(0)), col_ref(b.field(0)))],
        null_equals_null: vec![false],
        filter: None,
        output_projection: None,
    };
    let expected = (0..197)
        .map(|i| vec![Int64(2), Int64(2), Int64(i)])
        .collect();
    check(&plan, expected, &[1, 63, 65, 127], 1);
}
