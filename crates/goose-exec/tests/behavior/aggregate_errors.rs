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

use std::collections::HashMap;
use std::sync::Arc;

use goose_exec::ExecutionConfig;
use goose_exec::ExecutionContext;
use goose_exec::HashAggMode;
use goose_exec::PhysicalPlan;
use goose_exec::execute_physical_plan;
use goose_exec::test_utils::primitives::lane_ir::TILE_LANES;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::GlobalContext;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_ir::binary;
use goose_ir::col_ref;
use goose_ir::count_distinct;
use goose_ir::count_star;
use goose_ir::lit;
use goose_ir::runtime::EntropyDomain;
use goose_ir::runtime::SimRuntime;
use goose_ir::scalar_fn;
use goose_ir::sum;
use goose_vector::MemoryTableSource;
use goose_vector::TableSource;

use crate::rows::make_batch;

#[test]
fn fused_aggregate_reports_live_errors_in_tile_order() {
    let schema = Schema::from_fields([
        Field::new("x", DataType::Int64, false),
        Field::nullable("keep", DataType::Boolean),
    ]);
    let x = col_ref(schema.field(0));
    let quotient = sum(binary(x.clone() + lit(1_i64), BinaryOp::IntDiv, x.clone()));

    let check_plan = |aggs: &[Expr],
                      zero: usize,
                      max: usize,
                      batch_size,
                      filter: Option<Expr>,
                      expected: Result<ScalarValue, ErrorCode>| {
        let mut values = vec![ScalarValue::Int64(1); zero.max(max) + 1];
        values[zero] = ScalarValue::Int64(0);
        values[max] = ScalarValue::Int64(i64::MAX);
        let mut keep = vec![ScalarValue::Boolean(true); values.len()];
        keep[zero] = ScalarValue::Null(DataType::Boolean);
        keep[max] = ScalarValue::Boolean(false);
        let batch = make_batch(&schema, vec![values, keep]);
        let source = MemoryTableSource::new("t", schema.clone(), vec![batch]);
        let tables = HashMap::from([("t".to_owned(), Arc::new(source) as Arc<dyn TableSource>)]);
        let mut input = PhysicalPlan::Scan {
            spec: TableScanSpec::new("t", schema.clone()),
        };
        if let Some(predicate) = filter {
            input = PhysicalPlan::Filter {
                input: Box::new(input),
                predicate,
            };
        }
        let output = Schema::from_fields(
            aggs.iter()
                .enumerate()
                .map(|(i, agg)| Field::nullable(format!("s{i}"), agg.get_type())),
        );
        let plan = PhysicalPlan::HashAgg {
            grouping_plan: Default::default(),
            input: Box::new(input),
            group_exprs: vec![],
            aggr_exprs: aggs.to_vec(),
            default_groups: vec![],
            default_key_positions: vec![],
            mode: HashAggMode::Single,
            schema: output,
        };
        let run = |size| {
            let config = ExecutionConfig::default()
                .with_num_drivers(1)
                .with_batch_size(size);
            let ctx = ExecutionContext::local(&config, &tables);
            execute_physical_plan(&plan, &ctx)
                .map(|(batches, _)| batches[0].get_row(0)[0].clone())
                .map_err(|err| err.code)
        };
        // On tiled execution, an earlier tile's fault wins before a later tile's fault.
        // Feed a single tile at a time as an independent witness when `batch_size > TILE_LANES`.
        let reference = if expected.is_err() && batch_size > TILE_LANES {
            let tiled = run(TILE_LANES);
            assert!(tiled.is_err());
            tiled
        } else {
            expected
        };
        assert_eq!(
            run(batch_size),
            reference,
            "zero={zero} max={max} batch_size={batch_size}"
        );
    };

    let check = |agg: &Expr, zero, max, batch_size, filter, expected| {
        check_plan(
            std::slice::from_ref(agg),
            zero,
            max,
            batch_size,
            filter,
            expected,
        );
    };

    // The ordinary batch evaluates the addition before division. On
    // separate tiles division on row 0 can win before a later overflow.
    check(&quotient, 0, 63, 129, None, Err(ErrorCode::Overflow));
    check(&quotient, 0, 64, 64, None, Err(ErrorCode::DivisionByZero));
    check(&quotient, 0, 64, 129, None, Err(ErrorCode::Overflow));
    check(&quotient, 64, 128, 129, None, Err(ErrorCode::Overflow));

    // A filter runs before the aggregate and excludes both hazards when it keeps only ones.
    let predicate = binary(lit(1_i64), BinaryOp::IntDiv, x.clone()).gte(lit(0_i64));
    check(
        &quotient,
        64,
        0,
        129,
        Some(predicate.clone()),
        Err(ErrorCode::DivisionByZero),
    );
    // The accumulated prefix would overflow UInt64 on migration. The remaining
    // filter must report division by zero before that state is serialized.
    check(
        &sum(lit(ScalarValue::UInt64(u64::MAX))),
        64,
        0,
        129,
        Some(predicate),
        Err(ErrorCode::DivisionByZero),
    );
    check(
        &quotient,
        0,
        64,
        129,
        Some(x.clone().eq(lit(1_i64))),
        Ok(ScalarValue::Int64(126)),
    );

    // Two guarded arguments fail on different tiles. Whole-batch evaluation
    // visits the first argument first, even when the second fails on row 0.
    let on = |mut agg: Expr, selected: i64| {
        let Expr::Aggregate { filter, .. } = &mut agg else {
            unreachable!()
        };
        *filter = Some(Box::new(x.clone().eq(lit(selected))));
        agg
    };
    let mut pair = [
        on(sum(x.clone() + lit(1_i64)), i64::MAX),
        on(sum(binary(lit(1_i64), BinaryOp::IntDiv, x.clone())), 0),
    ];
    check_plan(&pair, 0, 64, 129, None, Err(ErrorCode::Overflow));
    check_plan(&pair, 0, 64, 64, None, Err(ErrorCode::DivisionByZero));
    pair.reverse();
    check_plan(&pair, 0, 64, 129, None, Err(ErrorCode::DivisionByZero));

    // A conditional aggregate runs WHEN as a filter. Even a non-simple
    // condition must not divide by zero on a NULL left conjunct.
    let conditional = |guard: Expr| {
        sum(Expr::Case {
            operand: None,
            when_then: vec![(
                guard.and(binary(lit(1_i64), BinaryOp::IntDiv, x.clone()).gt(lit(0_i64))),
                lit(1_i64),
            )],
            else_expr: Some(Box::new(lit(0_i64))),
            data_type: DataType::Int64,
        })
    };
    // With two failures on row zero the first live aggregate must win.
    // An unknown WHEN guard skips the division. A true guard evaluates it.
    let overflow = on(sum(binary(x.clone(), BinaryOp::Sub, lit(i64::MIN))), 0);
    for (guard, first) in [
        (col_ref(schema.field(1)), ErrorCode::Overflow),
        (x.clone().eq(lit(0_i64)), ErrorCode::DivisionByZero),
    ] {
        let mut pair = [conditional(guard), overflow.clone()];
        check_plan(&pair, 0, 1, 64, None, Err(first));
        pair.reverse();
        check_plan(&pair, 0, 1, 64, None, Err(ErrorCode::Overflow));
    }
    let conditional = conditional(col_ref(schema.field(1)));
    check(&conditional, 0, 1, 129, None, Ok(ScalarValue::Int64(0)));
    check(&conditional, 0, 64, 129, None, Ok(ScalarValue::Int64(63)));

    // When the last upstream filter shares a span with the aggregate
    // arguments, a failed conditional must retain every filter survivor.
    // The NULL guard suppresses the zero divisor even on a later tile.
    for zero in [0, 31, 63, 64, 99] {
        check(
            &conditional,
            zero,
            129,
            257,
            Some(x.clone().lt(lit(2_i64))),
            Ok(ScalarValue::Int64(128)),
        );
    }

    // Aggregate FILTER must hide both faults, including a NULL predicate at zero.
    for (mut agg, expected) in [(sum(x), 63), (quotient, 126)] {
        let Expr::Aggregate { filter, .. } = &mut agg else {
            unreachable!()
        };
        *filter = Some(Box::new(col_ref(schema.field(1))));
        check(&agg, 0, 64, 129, None, Ok(ScalarValue::Int64(expected)));
        check(
            &agg,
            0,
            1,
            129,
            None,
            Ok(ScalarValue::Null(DataType::Int64)),
        );
    }
}

#[test]
fn inline_key_fallback_checks_arguments_before_serializing_partial_sums() {
    let schema = Schema::from_fields([
        Field::new("k", DataType::Utf8, false),
        Field::new("x", DataType::Int64, false),
    ]);
    let quotient = binary(lit(1i64), BinaryOp::IntDiv, col_ref(schema.field(1)));
    let sums = vec![sum(lit(ScalarValue::UInt64(u64::MAX))), sum(quotient)];
    let output = Schema::from_fields([
        schema.field(0).clone(),
        Field::nullable("s", sums[0].get_type()),
        Field::nullable("q", sums[1].get_type()),
    ]);
    let config = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_batch_size(256);
    let tables = HashMap::new();
    let ctx = ExecutionContext::local(&config, &tables);

    // The fourth byte forces a grouped handoff before the failing argument.
    for key in ["abc", "abcd"] {
        let mut rows = vec![vec![ScalarValue::Utf8("a".into()), ScalarValue::Int64(1)]; 64];
        rows.push(vec![ScalarValue::Utf8(key.into()), ScalarValue::Int64(0)]);
        let plan = PhysicalPlan::HashAgg {
            grouping_plan: Default::default(),
            input: Box::new(PhysicalPlan::Values {
                schema: schema.clone(),
                rows,
            }),
            group_exprs: vec![col_ref(schema.field(0))],
            aggr_exprs: sums.clone(),
            default_groups: vec![],
            default_key_positions: vec![],
            mode: HashAggMode::Single,
            schema: output.clone(),
        };
        let err = execute_physical_plan(&plan, &ctx).unwrap_err();
        assert_eq!(err.code, ErrorCode::DivisionByZero, "key={key}");
    }
}

#[test]
fn raw_aggregate_inputs_keep_the_filter_evaluation_domain() {
    use ScalarValue::Boolean;
    use ScalarValue::Int64;
    use ScalarValue::Null;

    let schema = Schema::from_fields([
        Field::new("x", DataType::Int64, false),
        Field::nullable("p", DataType::Boolean),
    ])
    .with_global_ids();
    let x = col_ref(schema.field(0));
    let predicate = binary(
        col_ref(schema.field(1)),
        BinaryOp::And,
        (x.clone() + lit(1_i64)).gte(lit(0_i64)),
    );
    let filtered = |mut agg: Expr| {
        let Expr::Aggregate { filter, .. } = &mut agg else {
            unreachable!()
        };
        *filter = Some(Box::new(predicate.clone()));
        agg
    };
    let aggregates = [
        count_distinct(x.clone()),
        filtered(count_star()),
        filtered(sum(binary(lit(10_i64), BinaryOp::IntDiv, x.clone()))),
    ];
    let tables = HashMap::new();
    let config = ExecutionConfig::default().with_num_drivers(1);
    let dir = tempfile::tempdir().unwrap();
    let spill = Arc::new(goose_io::DiskSpillRuntime::new(dir.path()));
    let check = |aggs: &[Expr], max, zero, expected: Result<Vec<ScalarValue>, ErrorCode>| {
        let plan = PhysicalPlan::HashAgg {
            grouping_plan: Default::default(),
            input: Box::new(PhysicalPlan::Values {
                schema: schema.clone(),
                rows: vec![
                    vec![Int64(2), Boolean(true)],
                    vec![Int64(i64::MAX), max],
                    vec![Int64(0), Boolean(zero)],
                    vec![Int64(2), Boolean(true)],
                ],
            }),
            group_exprs: vec![],
            aggr_exprs: aggs.to_vec(),
            default_groups: vec![],
            default_key_positions: vec![],
            mode: HashAggMode::Single,
            schema: Schema::from_fields(
                aggs.iter()
                    .enumerate()
                    .map(|(i, e)| Field::nullable(format!("a{i}"), e.get_type())),
            ),
        };
        for limit in [None, Some(1 << 20), Some(1)] {
            if limit == Some(1) && expected.is_err() {
                continue;
            }
            let mut ctx = ExecutionContext::local(&config, &tables);
            let pool = goose_exec::MemoryPool::new(limit.unwrap_or(usize::MAX));
            if limit.is_some() {
                ctx = ctx
                    .with_memory_pool(pool.clone())
                    .with_spill_runtime(spill.clone());
            }
            let result = execute_physical_plan(&plan, &ctx)
                .map(|(batches, _)| batches[0].get_row(0))
                .map_err(|e| e.code);
            if limit == Some(1) {
                assert_eq!(result, Err(ErrorCode::MemoryLimitExceeded));
            } else {
                assert_eq!(result, expected, "limit={limit:?}");
            }
            assert_eq!(pool.reserved_bytes(), 0);
        }
    };
    // An unknown left conjunct must skip the addition. A false predicate skips DIV.
    check(
        &aggregates,
        Null(DataType::Boolean),
        false,
        Ok(vec![Int64(3), Int64(2), Int64(10)]),
    );
    check(&aggregates, Boolean(true), false, Err(ErrorCode::Overflow));
    check(
        &aggregates,
        Boolean(false),
        true,
        Err(ErrorCode::DivisionByZero),
    );

    // A single WHEN uses the aggregate predicate rules unless an outer
    // FILTER selects the rows on which to evaluate the whole CASE.
    let conditional = |key: i64, other: Option<Expr>| {
        sum(Expr::Case {
            operand: None,
            when_then: vec![(
                predicate.clone().and(x.clone().eq(lit(key))),
                binary(lit(10_i64), BinaryOp::IntDiv, x.clone()),
            )],
            else_expr: other.map(Box::new),
            data_type: DataType::Int64,
        })
    };
    let cases = |key| {
        [
            aggregates[0].clone(),
            conditional(key, None),
            conditional(key, Some(lit(0_i64))),
        ]
    };
    for (key, total, with_zero) in [(0, Null(DataType::Int64), 0), (2, Int64(10), 10)] {
        check(
            &cases(key),
            Null(DataType::Boolean),
            false,
            Ok(vec![Int64(3), total, Int64(with_zero)]),
        );
    }
    check(
        &cases(0),
        Boolean(false),
        true,
        Err(ErrorCode::DivisionByZero),
    );
    let mut outer = conditional(0, None);
    let Expr::Aggregate { filter, .. } = &mut outer else {
        unreachable!()
    };
    *filter = Some(Box::new(x.clone().eq(lit(i64::MAX))));
    check(
        &[aggregates[0].clone(), outer],
        Null(DataType::Boolean),
        false,
        Err(ErrorCode::Overflow),
    );

    // A second argument runs before the order key, even with both faults in one batch.
    let ordered = Expr::Aggregate {
        func: goose_ir::AggFunc::StringAgg,
        args: vec![
            lit(ScalarValue::Utf8("v".into())),
            goose_ir::cast(
                binary(lit(1_i64), BinaryOp::IntDiv, x.clone()),
                DataType::Utf8,
            ),
        ],
        distinct: false,
        order_by: vec![goose_ir::SortExpr::new(x + lit(1_i64), true, false)],
        filter: Some(Box::new(col_ref(schema.field(1)))),
        data_type: DataType::Utf8,
        ignore_nulls: false,
        limit: None,
    };
    check(
        &[aggregates[0].clone(), ordered],
        Boolean(true),
        true,
        Err(ErrorCode::DivisionByZero),
    );
}

#[test]
fn distinct_aggregate_evaluates_its_volatile_filter_once() {
    const SEED: u64 = 7;
    let schema = Schema::from_fields([Field::new("x", DataType::Int64, false)]).with_global_ids();
    let mut count = count_distinct(col_ref(schema.field(0)));
    let Expr::Aggregate { filter, .. } = &mut count else {
        unreachable!()
    };
    *filter = Some(Box::new(
        scalar_fn(ScalarFunc::Random, vec![]).gte(lit(0.0_f64)),
    ));
    let plan = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        input: Box::new(PhysicalPlan::Values {
            schema,
            rows: vec![vec![ScalarValue::Int64(42)]],
        }),
        group_exprs: vec![],
        aggr_exprs: vec![count],
        default_groups: vec![],
        default_key_positions: vec![],
        mode: HashAggMode::Single,
        schema: Schema::from_fields([Field::new("n", DataType::Int64, false)]),
    };

    // RANDOM() seeds one generator per nonempty batch. The row always passes,
    // so the next seed exposes a second evaluation even when the count agrees.
    let domain = EntropyDomain::Named("sql_random");
    let reference = SimRuntime::from_seed(SEED);
    reference.next_u64(domain);
    let expected_next = reference.next_u64(domain);
    let tables = HashMap::new();
    let dir = tempfile::tempdir().unwrap();
    for raw in [false, true] {
        let runtime = SimRuntime::from_seed(SEED);
        let host = GlobalContext::isolated()
            .simulation(runtime.clone())
            .build();
        let _guard = host.enter();
        let _driver = goose_exec::pool::enter_driver_host(Arc::clone(&host));
        let config = ExecutionConfig::default().with_num_drivers(1);
        let pool = goose_exec::MemoryPool::for_host(1 << 20, host);
        let mut ctx = ExecutionContext::local(&config, &tables).with_memory_pool(pool.clone());
        if raw {
            ctx = ctx.with_spill_runtime(Arc::new(goose_io::DiskSpillRuntime::new(dir.path())));
        }
        let (batches, _) = execute_physical_plan(&plan, &ctx).unwrap();
        assert_eq!(batches[0].get_row(0), [ScalarValue::Int64(1)], "raw={raw}");
        assert_eq!(runtime.next_u64(domain), expected_next, "raw={raw}");
        drop(batches);
        assert_eq!(pool.reserved_bytes(), 0);
    }
}
