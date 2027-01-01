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

#[test]
fn probe_visits_are_after_the_residual_and_before_downstream_filters() {
    use goose_ir::JoinType;
    let ls = Schema::from_fields([Field::new("probe", DataType::Int64, false)]).with_global_ids();
    let rs = Schema::from_fields([
        Field::new("key", DataType::Int64, false),
        Field::new("value", DataType::Int64, false),
        Field::new("label", DataType::Utf8, false),
    ])
    .with_global_ids();
    let probe = col_ref(ls.field(0));
    let key = col_ref(rs.field(0));
    let value = col_ref(rs.field(1));
    let label = |k| ScalarValue::Utf8(format!("long variable payload for {k}"));
    let null = || ScalarValue::Null(DataType::Int64);
    let catalog = Default::default();
    for kind in [
        JoinType::Right,
        JoinType::Full,
        JoinType::Left,
        JoinType::Inner,
        JoinType::RightSemi,
    ] {
        let schema = Schema::new(kind.output_columns(
            ls.fields.to_vec(),
            rs.fields.iter().cloned(),
            |field| field.nullable = true,
        ));
        let join = PhysicalPlan::HashJoin {
            left: Box::new(PhysicalPlan::Values {
                schema: ls.clone(),
                rows: (0..321).map(|i| vec![Int64(i % 4)]).collect(),
            }),
            right: Box::new(PhysicalPlan::Values {
                schema: rs.clone(),
                rows: (1..=4)
                    .map(|k| vec![Int64(k), Int64(k * 10), label(k)])
                    .collect(),
            }),
            build_side: Default::default(),
            join_type: kind,
            on: vec![(probe.clone(), key.clone())],
            null_equals_null: vec![false],
            filter: Some(value.clone().gt(lit(10_i64))),
            schema,
            output_projection: (kind == JoinType::RightSemi).then(|| (vec![], vec![0, 1, 2])),
        };
        // Key 1 fails this join's residual. Key 2 matches but is filtered
        // downstream, so it must not return as an unmatched build row.
        let allowed = if kind == JoinType::RightSemi {
            key.clone()
        } else {
            probe.clone()
        };
        let plan = PhysicalPlan::Filter {
            input: Box::new(join),
            predicate: binary(
                goose_ir::is_null(allowed.clone()),
                BinaryOp::Or,
                binary(allowed, BinaryOp::NotEq, lit(2_i64)),
            ),
        };
        let mut expected = Vec::new();
        if kind == JoinType::RightSemi {
            expected.push(vec![Int64(3), Int64(30), label(3)]);
        } else {
            for i in 0..321 {
                let k = i % 4;
                if k == 3 {
                    expected.push(vec![Int64(k), Int64(k), Int64(k * 10), label(k)]);
                } else if k < 2 && matches!(kind, JoinType::Left | JoinType::Full) {
                    expected.push(vec![
                        Int64(k),
                        null(),
                        null(),
                        ScalarValue::Null(DataType::Utf8),
                    ]);
                }
            }
            if matches!(kind, JoinType::Right | JoinType::Full) {
                for k in [1, 4] {
                    expected.push(vec![null(), Int64(k), Int64(k * 10), label(k)]);
                }
            }
        }
        let sorted = |rows: Vec<Vec<ScalarValue>>| {
            let mut rows = rows
                .into_iter()
                .map(|r| format!("{r:?}"))
                .collect::<Vec<_>>();
            rows.sort_unstable();
            rows
        };
        let expected = sorted(expected);
        for max in [1, usize::MAX] {
            let mut cfg = ExecutionConfig::default()
                .with_num_drivers(3)
                .with_batch_size(65);
            cfg.max_fused_steps = max;
            let pool = MemoryPool::new(16 << 20);
            let ctx = ExecutionContext::local(&cfg, &catalog).with_memory_pool(pool.clone());
            let (out, _) = execute_physical_plan(&plan, &ctx).unwrap();
            assert_eq!(
                sorted(batches_to_rows(&out)),
                expected,
                "{kind:?} max={max}"
            );
            drop(out);
            assert_eq!(pool.reserved_bytes(), 0);
        }
    }
}

#[test]
fn chained_probe_reads_build_keys_and_payloads_only_on_surviving_lanes() {
    use goose_ir::JoinType;
    let probe = Schema::from_fields([Field::new("fk", DataType::Int64, false)]).with_global_ids();
    let dim = Schema::from_fields([
        Field::new("id", DataType::Int64, false),
        Field::new("link", DataType::Int64, false),
        Field::new("tag", DataType::Utf8, false),
    ])
    .with_global_ids();
    let payload = Schema::from_fields([
        Field::new("sk", DataType::Int64, false),
        Field::new("divisor", DataType::Int64, false),
        Field::new("amount", DataType::Decimal(30, 2), false),
    ])
    .with_global_ids();
    let link = |i: i64| i * 7_000_000_000;
    let tag = |i| if i == 2 { "exclude this row" } else { "ok" };
    let amount = |i: i64| ScalarValue::Decimal128(i128::from(i) * 10_i128.pow(23), 30, 2);
    let first = probe.merge(&dim);
    let step = PhysicalPlan::HashJoin {
        left: Box::new(PhysicalPlan::Values {
            schema: probe.clone(),
            rows: (0..521).map(|i| vec![Int64(i % 13)]).collect(),
        }),
        right: Box::new(PhysicalPlan::Values {
            schema: dim.clone(),
            rows: (1..=9)
                .map(|i| vec![Int64(i), Int64(link(i)), ScalarValue::Utf8(tag(i).into())])
                .collect(),
        }),
        build_side: Default::default(),
        join_type: JoinType::Inner,
        on: vec![(col_ref(probe.field(0)), col_ref(dim.field(0)))],
        null_equals_null: vec![false],
        filter: None,
        schema: first.clone(),
        output_projection: None,
    };
    let step = PhysicalPlan::HashJoin {
        left: Box::new(step),
        right: Box::new(PhysicalPlan::Values {
            schema: payload.clone(),
            rows: (1..=8)
                .map(|i| vec![Int64(link(i)), Int64(i - 2), amount(i)])
                .collect(),
        }),
        build_side: Default::default(),
        join_type: JoinType::Left,
        on: vec![(col_ref(dim.field(1)), col_ref(payload.field(0)))],
        null_equals_null: vec![false],
        filter: Some(col_ref(payload.field(2)).gt(lit(amount(1)))),
        schema: Schema::new(JoinType::Left.output_columns(
            first.fields.to_vec(),
            payload.fields.iter().cloned(),
            |f| f.nullable = true,
        )),
        output_projection: None,
    };
    let project = |input| PhysicalPlan::Project {
        input: Box::new(input),
        exprs: vec![
            col_ref(probe.field(0)),
            col_ref(dim.field(2)),
            col_ref(payload.field(2)),
            binary(lit(37_i64), BinaryOp::IntDiv, col_ref(payload.field(1))),
        ],
        schema: Schema::from_fields([
            probe.field(0).clone(),
            dim.field(2).clone(),
            Field::nullable("amount", DataType::Decimal(30, 2)),
            Field::nullable("quotient", DataType::Int64),
        ])
        .with_global_ids(),
    };
    let filtered = project(PhysicalPlan::Filter {
        input: Box::new(step.clone()),
        predicate: col_ref(dim.field(2)).eq(lit("ok")),
    });
    let expected: Vec<_> = (0..521)
        .map(|i| i % 13)
        .filter(|&i| (1..=9).contains(&i) && i != 2)
        .map(|i| {
            let missing = i == 1 || i == 9;
            vec![
                Int64(i),
                ScalarValue::Utf8("ok".into()),
                if missing {
                    ScalarValue::Null(DataType::Decimal(30, 2))
                } else {
                    amount(i)
                },
                if missing {
                    ScalarValue::Null(DataType::Int64)
                } else {
                    Int64(37 / (i - 2))
                },
            ]
        })
        .collect();
    let tables = Default::default();
    for max in [1, 2, usize::MAX] {
        let mut cfg = ExecutionConfig::default()
            .with_num_drivers(1)
            .with_batch_size(67);
        cfg.max_fused_steps = max;
        let pool = MemoryPool::new(16 << 20);
        let ctx = ExecutionContext::local(&cfg, &tables).with_memory_pool(pool.clone());
        let (out, _) = execute_physical_plan(&filtered, &ctx).unwrap();
        assert_eq!(batches_to_rows(&out), expected, "max={max}");
        drop(out);
        let err = execute_physical_plan(&project(step.clone()), &ctx).unwrap_err();
        assert_eq!(err.code, ErrorCode::DivisionByZero);
        assert_eq!(pool.reserved_bytes(), 0);
    }
}

#[test]
fn single_match_probe_respects_batch_size_for_oversized_values() {
    use goose_ir::JoinType;
    let probe = Schema::from_fields([Field::non_null("fk", DataType::Int64)]).with_global_ids();
    let dim = Schema::from_fields([Field::non_null("k", DataType::Int64)]).with_global_ids();
    let catalog = Default::default();
    for max in [1, usize::MAX] {
        let mut cfg = ExecutionConfig::default()
            .with_num_drivers(1)
            .with_batch_size(2);
        cfg.max_fused_steps = max;
        let ctx = ExecutionContext::local(&cfg, &catalog);
        for keys in [vec![], vec![Int64(1), Int64(3)]] {
            let plan = PhysicalPlan::HashJoin {
                left: Box::new(PhysicalPlan::Values {
                    schema: probe.clone(),
                    rows: (0..7).map(|k| vec![Int64(k)]).collect(),
                }),
                right: Box::new(PhysicalPlan::Values {
                    schema: dim.clone(),
                    rows: keys.iter().cloned().map(|k| vec![k]).collect(),
                }),
                build_side: Default::default(),
                join_type: JoinType::Left,
                on: vec![(col_ref(probe.field(0)), col_ref(dim.field(0)))],
                null_equals_null: vec![false],
                filter: None,
                schema: Schema::new(JoinType::Left.output_columns(
                    probe.fields.to_vec(),
                    dim.fields.iter().cloned(),
                    |field| field.nullable = true,
                )),
                output_projection: None,
            };
            let (batches, _) = execute_physical_plan(&plan, &ctx).unwrap();
            assert!(
                batches.iter().all(|b| b.active_rows() <= cfg.batch_size),
                "{keys:?} max={max}"
            );
            let expected = (0..7)
                .map(|k| {
                    let value = Int64(k);
                    let matched = if keys.contains(&value) {
                        value.clone()
                    } else {
                        ScalarValue::Null(DataType::Int64)
                    };
                    vec![value, matched]
                })
                .collect::<Vec<_>>();
            assert_eq!(batches_to_rows(&batches), expected);
        }
    }
}
