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

use goose_distributed::Coordinator;
use goose_distributed::WorkerNode;
use goose_exec::*;
use goose_io::MemoryTableSource;
use goose_io::TableSource;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::TableScanSpec;
use goose_ir::col;
use goose_ir::count_star;
use goose_ir::sum;
use goose_test_kit::comparison::Comparison;
use goose_test_kit::comparison::FloatIdentity;
use goose_test_kit::comparison::compare_values;
use goose_vector::RowVector;
use goose_vector::Vector;

use crate::common::make_batch;

fn memory_catalog(
    name: &str,
    schema: &Schema,
    batches: Vec<RowVector>,
) -> HashMap<String, Arc<dyn TableSource>> {
    let source = MemoryTableSource::new(name, schema.clone(), batches);
    HashMap::from([(name.to_owned(), Arc::new(source) as Arc<dyn TableSource>)])
}

#[test]
fn test_adaptive_hash_agg_low_card_and_high_card_spill() {
    // 10,000 distinct groups across 4 drivers -> forces adaptive promotion Local* ->
    // Partitioned* plus NULL group and both inline (<=12B) and out-of-line (>12B) Utf8
    // keys!
    let schema = Schema::new(vec![
        Field::new("k_i32", DataType::Int32, true),
        Field::new("k_str", DataType::Utf8, true),
        Field::new("v_i64", DataType::Int64, true),
    ])
    .with_global_ids();
    let num_groups = 6_000usize;
    let mut batches = Vec::new();
    for chunk_id in 0..4usize {
        let mut k_i32s = Vec::with_capacity(num_groups / 2 + 2);
        let mut k_strs = Vec::with_capacity(num_groups / 2 + 2);
        let mut vals = Vec::with_capacity(num_groups / 2 + 2);
        // Each batch contributes to all 6,000 groups (so drivers see >4,096 groups and spill!)
        // except batch 3 only contributes to first 500 groups (tests mixed Local + Partitioned
        // merge!).
        let limit = if chunk_id == 3 { 500 } else { num_groups };
        for g in 0..limit {
            k_i32s.push(ScalarValue::Int32(g as i32));
            let s = if g % 2 == 0 {
                format!("s{g:04}") // inline (<= 12 bytes)
            } else {
                format!("long_group_key_{g:05}") // out-of-line (> 12 bytes)
            };
            k_strs.push(ScalarValue::Utf8(s));
            vals.push(ScalarValue::Int64((g as i64) + 1));
        }
        // Add NULL group row in every batch
        k_i32s.push(ScalarValue::Null(DataType::Int32));
        k_strs.push(ScalarValue::Null(DataType::Utf8));
        vals.push(ScalarValue::Int64(100));

        batches.push(make_batch(&schema, vec![k_i32s, k_strs, vals]));
    }

    let cat = memory_catalog("hi", &schema, batches);

    let cfg = ExecutionConfig::default()
        .with_num_drivers(4)
        .with_morsel_size(2048);

    // 1. Single-key I64 spill + NULL group routing consistency
    let out_i32 = Schema::new(vec![
        schema.field(0).clone(),
        Field::new("SUM(v_i64)", DataType::Int64, true).with_id(goose_ir::next_column_id()),
        Field::new("COUNT(*)", DataType::Int64, false).with_id(goose_ir::next_column_id()),
    ]);
    let plan_i32 = LogicalPlan::Aggregate {
        grouping_sets: vec![],
        default_groups: vec![],
        input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
            "hi",
            schema.clone(),
        ))),
        group_exprs: vec![goose_ir::col_ref(schema.field(0))],
        aggr_exprs: vec![sum(goose_ir::col_ref(schema.field(2))), count_star()],
        schema: out_i32.clone(),
    };
    let phys_i32 = PhysicalPlanner::new(&cfg, &cat).plan(&plan_i32).unwrap();
    let (bs, _) = execute_physical_plan(&phys_i32, &ExecutionContext::local(&cfg, &cat)).unwrap();
    let comb = RowVector::concat(Arc::new(out_i32), &bs).unwrap();
    assert_eq!(comb.num_rows, num_groups + 1);
    let mut null_rows = 0usize;
    for r in 0..comb.num_rows {
        let row = comb.get_row(r);
        match &row[0] {
            ScalarValue::Null(_) => {
                null_rows += 1;
                assert_eq!(row[1], ScalarValue::Int64(400));
                assert_eq!(row[2], ScalarValue::Int64(4));
            }
            ScalarValue::Int32(g) => {
                let mult = if (*g as usize) < 500 { 4 } else { 3 };
                assert_eq!(row[1], ScalarValue::Int64((*g as i64 + 1) * mult));
                assert_eq!(row[2], ScalarValue::Int64(mult));
            }
            other => panic!("Unexpected key {other:?}"),
        }
    }
    assert_eq!(null_rows, 1);

    // 2. Single-key Utf8 spill (inline + out-of-line + NULL)
    let out_str = Schema::new(vec![
        schema.field(1).clone(),
        Field::new("SUM(v_i64)", DataType::Int64, true).with_id(goose_ir::next_column_id()),
    ]);
    let plan_str = LogicalPlan::Aggregate {
        grouping_sets: vec![],
        default_groups: vec![],
        input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
            "hi",
            schema.clone(),
        ))),
        group_exprs: vec![goose_ir::col_ref(schema.field(1))],
        aggr_exprs: vec![sum(goose_ir::col_ref(schema.field(2)))],
        schema: out_str.clone(),
    };
    let phys_str = PhysicalPlanner::new(&cfg, &cat).plan(&plan_str).unwrap();
    let (bs_s, _) = execute_physical_plan(&phys_str, &ExecutionContext::local(&cfg, &cat)).unwrap();
    let comb_s = RowVector::concat(Arc::new(out_str), &bs_s).unwrap();
    assert_eq!(comb_s.num_rows, num_groups + 1);

    // 3. Multi-column (i32, Utf8) spill (LocalGeneric -> PartitionedGeneric + mixed merge)
    let out_multi = Schema::new(vec![
        schema.field(0).clone(),
        schema.field(1).clone(),
        Field::new("SUM(v_i64)", DataType::Int64, true).with_id(goose_ir::next_column_id()),
        Field::new("COUNT(*)", DataType::Int64, false).with_id(goose_ir::next_column_id()),
    ]);
    let plan_multi = LogicalPlan::Aggregate {
        grouping_sets: vec![],
        default_groups: vec![],
        input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
            "hi",
            schema.clone(),
        ))),
        group_exprs: vec![
            goose_ir::col_ref(schema.field(0)),
            goose_ir::col_ref(schema.field(1)),
        ],
        aggr_exprs: vec![sum(goose_ir::col_ref(schema.field(2))), count_star()],
        schema: out_multi.clone(),
    };
    let phys_multi = PhysicalPlanner::new(&cfg, &cat).plan(&plan_multi).unwrap();
    let (bs_m, _) =
        execute_physical_plan(&phys_multi, &ExecutionContext::local(&cfg, &cat)).unwrap();
    let comb_m = RowVector::concat(Arc::new(out_multi), &bs_m).unwrap();
    assert_eq!(comb_m.num_rows, num_groups + 1);
    for r in 0..comb_m.num_rows {
        let row = comb_m.get_row(r);
        if row[0].is_null() {
            assert!(row[1].is_null());
            assert_eq!(row[2], ScalarValue::Int64(400));
            assert_eq!(row[3], ScalarValue::Int64(4));
        } else if let ScalarValue::Int32(g) = row[0] {
            let mult = if (g as usize) < 500 { 4 } else { 3 };
            assert_eq!(row[2], ScalarValue::Int64((g as i64 + 1) * mult));
            assert_eq!(row[3], ScalarValue::Int64(mult));
        }
    }
}

#[test]
fn scan_charges_wide_callback_batch_until_handoff() {
    let schema = Schema::new(vec![Field::new("s", DataType::Utf8, false)]);
    let values = [
        ScalarValue::Utf8("a".repeat(1536)),
        ScalarValue::Utf8("b".repeat(1536)),
    ];
    let batch = make_batch(&schema, vec![values.into()]);
    let bytes = batch.decoded_bytes();
    let catalog = memory_catalog("t", &schema, vec![batch]);
    let config = ExecutionConfig::default().with_num_drivers(1);
    let plan = PhysicalPlanner::new(&config, &catalog)
        .plan(&LogicalPlan::TableScan(TableScanSpec::new("t", schema)))
        .unwrap();
    let pool = MemoryPool::new(4096);
    let ctx = ExecutionContext::local(&config, &catalog).with_memory_pool(pool.clone());
    let (out, _) = execute_physical_plan(&plan, &ctx).unwrap();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].num_rows, 2);
    assert!(pool.peak_bytes() >= bytes);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn collected_result_holds_its_memory_across_input_batches() {
    let schema = Schema::new(vec![Field::new("s", DataType::Utf8, false)]);
    let batches = (0..4)
        .map(|i| {
            let value = ScalarValue::Utf8(format!("{i}{}", "x".repeat(1535)));
            make_batch(&schema, vec![vec![value]])
        })
        .collect();
    let catalog = memory_catalog("t", &schema, batches);
    let config = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_batch_size(1)
        .with_morsel_size(1);
    let plan = PhysicalPlanner::new(&config, &catalog)
        .plan(&LogicalPlan::TableScan(TableScanSpec::new("t", schema)))
        .unwrap();
    let pool = MemoryPool::new(4096);
    let ctx = ExecutionContext::local(&config, &catalog).with_memory_pool(pool.clone());
    let err = execute_physical_plan(&plan, &ctx).unwrap_err();
    assert_eq!(err.code, goose_ir::ErrorCode::MemoryLimitExceeded);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn subquery_join_charges_build_and_probe_while_both_inputs_are_live() {
    let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    let mut scan = |table: &str| {
        let schema = Schema::new(vec![Field::new(table, DataType::Utf8, false)]).with_global_ids();
        let key =
            Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8("k".repeat(48 * 1024))])
                .unwrap();
        let batch = RowVector::new(Arc::new(schema.clone()), vec![key]).unwrap();
        catalog.insert(
            table.into(),
            Arc::new(MemoryTableSource::new(table, schema.clone(), vec![batch])),
        );
        LogicalPlan::TableScan(TableScanSpec::new(table, schema))
    };
    let left_scan = scan("needle");
    let right_scan = scan("member");
    let needle_field = left_scan.schema().field(0).clone();
    let member_field = right_scan.schema().field(0).clone();
    let present_field =
        Field::new("present", DataType::Boolean, true).with_id(goose_ir::next_column_id());
    let join = LogicalPlan::Join {
        left: Box::new(left_scan),
        right: Box::new(right_scan),
        kind: goose_ir::JoinKind::mark_in(
            goose_ir::col_ref(&needle_field),
            goose_ir::col_ref(&member_field),
        ),
        condition: None,
        schema: Schema::new(vec![needle_field, present_field.clone()]),
    };
    let config = ExecutionConfig::default().with_num_drivers(1);
    let plan = PhysicalPlanner::new(&config, &catalog).plan(&join).unwrap();
    let pool = MemoryPool::new(80 * 1024);
    let ctx = ExecutionContext::local(&config, &catalog).with_memory_pool(pool.clone());
    let err = execute_physical_plan(&plan, &ctx).unwrap_err();
    assert_eq!(err.code, goose_ir::ErrorCode::MemoryLimitExceeded);
    assert_eq!(pool.reserved_bytes(), 0);

    let pool = MemoryPool::new(256 * 1024);
    let ctx = ExecutionContext::local(&config, &catalog).with_memory_pool(pool.clone());
    let (result, _) = execute_physical_plan(&plan, &ctx).unwrap();
    assert_eq!(
        result[0].column(1).get_scalar(0),
        ScalarValue::Boolean(true)
    );
    assert!(pool.peak_bytes() >= 96 * 1024);
    assert_eq!(pool.reserved_bytes(), 0);

    let filtered = LogicalPlan::Filter {
        input: Box::new(join),
        predicate: goose_ir::unary(goose_ir::UnaryOp::Not, goose_ir::col_ref(&present_field)),
    };
    let plan = PhysicalPlanner::new(&config, &catalog)
        .plan(&filtered)
        .unwrap();
    let small = MemoryPool::new(32 * 1024);
    let ctx = ExecutionContext::local(&config, &catalog).with_memory_pool(small.clone());
    assert_eq!(
        execute_physical_plan(&plan, &ctx).unwrap_err().code,
        goose_ir::ErrorCode::MemoryLimitExceeded
    );
    assert_eq!(small.reserved_bytes(), 0);
    let ctx = ExecutionContext::local(&config, &catalog).with_memory_pool(pool.clone());
    let (batches, profile) = execute_physical_plan(&plan, &ctx).unwrap();
    assert_eq!(batches.iter().map(RowVector::active_rows).sum::<usize>(), 0);
    // Fusing membership and selection preserves both physical occurrences.
    let root = profile.root.as_ref().unwrap();
    assert_eq!(root.operator, "FilterExec (NOT IN)");
    let mark = profile.operator(goose_ir::PlanId::new(1)).unwrap();
    assert!(
        mark.operator.contains("NULL-aware anti membership"),
        "{profile:?}"
    );
    assert_eq!(root.children.len(), 1);
    assert_eq!(root.children[0].metrics.plan_id, mark.metrics.plan_id);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn memory_pool_enforces_limit_and_releases_across_stateful_operators() {
    use goose_exec::MemoryPool;
    use goose_ir::ErrorCode;
    use goose_ir::SortExpr;
    use goose_ir::WindowExpr;
    use goose_ir::WindowFunc;
    use goose_ir::count;
    use goose_ir::sum;

    let n = 4_000_i64;
    let schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]);
    let batch = make_batch(
        &schema,
        vec![
            (0..n).map(ScalarValue::Int64).collect::<Vec<_>>(),
            (0..n)
                .map(|i| ScalarValue::Int64(i * 3))
                .collect::<Vec<_>>(),
        ],
    );
    let mut cat: HashMap<String, Arc<dyn goose_vector::TableSource>> = HashMap::new();
    cat.insert(
        "t".into(),
        Arc::new(goose_vector::MemoryTableSource::new(
            "t",
            schema.clone(),
            vec![batch],
        )),
    );

    let cfg = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_morsel_size(1_000);
    let scan = || LogicalPlan::TableScan(TableScanSpec::new("t", schema.clone()));

    let agg_plan = PhysicalPlanner::new(&cfg, &cat)
        .plan(&goose_ir::test_support::bind_test_plan(
            LogicalPlan::Aggregate {
                input: Box::new(scan()),
                group_exprs: vec![col("k")],
                grouping_sets: vec![],
                default_groups: vec![],
                aggr_exprs: vec![count(col("v")), sum(col("v"))],
                schema: Schema::new(vec![
                    Field::new("k", DataType::Int64, false),
                    Field::new("c", DataType::Int64, false),
                    Field::new("s", DataType::Int64, true),
                ]),
            },
        ))
        .unwrap();

    let join_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
        Field::new("rk", DataType::Int64, false),
        Field::new("rv", DataType::Int64, false),
    ]);
    let join_plan = PhysicalPlanner::new(&cfg, &cat)
        .plan(&goose_ir::test_support::bind_test_plan(LogicalPlan::Join {
            left: Box::new(scan()),
            right: Box::new(LogicalPlan::Project {
                input: Box::new(scan()),
                exprs: vec![col("k"), col("v")],
                schema: Schema::new(vec![
                    Field::new("rk", DataType::Int64, false),
                    Field::new("rv", DataType::Int64, false),
                ]),
            }),
            kind: goose_ir::JoinKind::Regular(JoinType::Inner),
            condition: Some(col("k").eq(col("rk"))),
            schema: join_schema,
        }))
        .unwrap();

    let sort_plan = PhysicalPlanner::new(&cfg, &cat)
        .plan(&goose_ir::test_support::bind_test_plan(LogicalPlan::Sort {
            input: Box::new(scan()),
            exprs: vec![SortExpr::new(col("v"), false, false)],
        }))
        .unwrap();

    let win_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
        Field::new("rn", DataType::Int64, false),
    ]);
    let win_plan = PhysicalPlanner::new(&cfg, &cat)
        .plan(&goose_ir::test_support::bind_test_plan(
            LogicalPlan::Window {
                input: Box::new(scan()),
                window_exprs: vec![WindowExpr {
                    func: WindowFunc::RowNumber,
                    args: vec![],
                    partition_by: vec![],
                    order_by: vec![SortExpr::new(col("v"), true, false)],
                    frame: None,
                    filter: None,
                    data_type: DataType::Int64,
                    ignore_nulls: false,
                }],
                partition_limit: None,
                schema: win_schema,
            },
        ))
        .unwrap();

    for (name, plan) in [
        ("HashAgg", &agg_plan),
        ("HashJoin", &join_plan),
        ("Sort", &sort_plan),
        ("Window", &win_plan),
    ] {
        // Tight budget must reject with ErrorCode::MemoryLimitExceeded and leak 0 bytes.
        let tight = MemoryPool::new(4 * 1024);
        let ctx_tight = ExecutionContext::local(&cfg, &cat).with_memory_pool(Arc::clone(&tight));
        let err = execute_physical_plan(plan, &ctx_tight)
            .expect_err(&format!("{name} must fail under 4 KiB budget"));
        assert_eq!(
            err.code,
            ErrorCode::MemoryLimitExceeded,
            "{name} returned wrong error code: {err:?}"
        );
        assert_eq!(
            tight.reserved_bytes(),
            0,
            "{name} leaked reserved bytes on OOM failure"
        );

        // Generous budget must succeed, record positive peak usage, and release back to 0.
        let generous = MemoryPool::new(64 * 1024 * 1024);
        let ctx_ok = ExecutionContext::local(&cfg, &cat).with_memory_pool(Arc::clone(&generous));
        let (batches, _) = execute_physical_plan(plan, &ctx_ok)
            .unwrap_or_else(|e| panic!("{name} failed under 64 MiB budget: {e}"));
        assert_eq!(
            batches.iter().map(|b| b.active_rows()).sum::<usize>(),
            n as usize
        );
        assert!(
            generous.peak_bytes() > 0,
            "{name} should record positive peak memory reservation"
        );
        assert_eq!(
            generous.reserved_bytes(),
            0,
            "{name} leaked reserved bytes after completion"
        );
    }
}

#[test]
fn hash_agg_promoted_utf8_dedup_and_count_distinct_memory_limit() {
    use goose_ir::AggFunc;
    use goose_ir::ErrorCode;
    use goose_ir::Expr;
    use goose_ir::count;

    // Part A: > 4,096 distinct 64-byte UTF-8 groups trigger adaptive promotion across P
    // partitions. Shared StringArena Arc slabs must be deduplicated across partitions so a
    // realistic tight MemoryPool succeeds instead of hitting a spurious 16x-64x over-count OOM.
    let n_groups = 5_000usize;
    let schema = Schema::new(vec![
        Field::new("k", DataType::Utf8, false),
        Field::new("v", DataType::Int64, false),
    ])
    .with_global_ids();
    let keys: Vec<ScalarValue> = (0..n_groups)
        .map(|i| ScalarValue::Utf8(format!("group_key_payload_{i:046}")))
        .collect();
    let vals: Vec<ScalarValue> = (0..n_groups)
        .map(|i| ScalarValue::Int64(i as i64))
        .collect();
    let batch = make_batch(&schema, vec![keys, vals]);
    let mut cat: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    cat.insert(
        "t_utf8".into(),
        Arc::new(goose_vector::MemoryTableSource::new(
            "t_utf8",
            schema.clone(),
            vec![batch],
        )),
    );
    let cfg = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_hash_partitions(64)
        .with_morsel_size(1_024);
    let agg_plan = PhysicalPlanner::new(&cfg, &cat)
        .plan(&LogicalPlan::Aggregate {
            input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                "t_utf8",
                schema.clone(),
            ))),
            group_exprs: vec![goose_ir::col_ref(schema.field(0))],
            grouping_sets: vec![],
            default_groups: vec![],
            aggr_exprs: vec![count(goose_ir::col_ref(schema.field(1)))],
            schema: Schema::new(vec![
                schema.field(0).clone(),
                Field::new("c", DataType::Int64, false).with_id(goose_ir::next_column_id()),
            ]),
        })
        .unwrap();
    // Actual UTF-8 data is ~320 KiB; with 64 partitions, un-deduplicated accounting would claim
    // >20 MiB on group 4,097. A 4 MiB pool must easily succeed!
    let pool = MemoryPool::new(4 * 1024 * 1024);
    let ctx = ExecutionContext::local(&cfg, &cat).with_memory_pool(Arc::clone(&pool));
    let (batches, _) = execute_physical_plan(&agg_plan, &ctx)
        .expect("promoted UTF-8 HashAgg must not over-count shared Arc slabs across 64 partitions");
    assert_eq!(
        batches.iter().map(|b| b.active_rows()).sum::<usize>(),
        n_groups
    );
    assert_eq!(pool.reserved_bytes(), 0);
    assert!(
        pool.peak_bytes() < 4 * 1024 * 1024,
        "peak bytes {} unexpectedly high",
        pool.peak_bytes()
    );

    // Part B: COUNT(DISTINCT) heap memory (both Global and Grouped) must be enforced by
    // MemoryPool and deterministically released on drop.
    let n_distinct = 10_000usize;
    let cd_schema = Schema::new(vec![
        Field::new("g", DataType::Int64, false),
        Field::new("s", DataType::Utf8, false),
    ])
    .with_global_ids();
    let gs: Vec<ScalarValue> = (0..n_distinct)
        .map(|i| ScalarValue::Int64((i % 4) as i64))
        .collect();
    let ss: Vec<ScalarValue> = (0..n_distinct)
        .map(|i| ScalarValue::Utf8(format!("distinct_value_string_{i:024}")))
        .collect();
    let cd_batch = make_batch(&cd_schema, vec![gs, ss]);
    cat.insert(
        "t_cd".into(),
        Arc::new(goose_vector::MemoryTableSource::new(
            "t_cd",
            cd_schema.clone(),
            vec![cd_batch],
        )),
    );
    let count_distinct_expr = Expr::Aggregate {
        func: AggFunc::Count,
        args: vec![goose_ir::col_ref(cd_schema.field(1))],

        order_by: Vec::new(),
        distinct: true,
        filter: None,
        data_type: DataType::Int64,
        ignore_nulls: false,
        limit: None,
    };
    let global_cd_plan = PhysicalPlanner::new(&cfg, &cat)
        .plan(&LogicalPlan::Aggregate {
            input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                "t_cd",
                cd_schema.clone(),
            ))),
            group_exprs: vec![],
            grouping_sets: vec![],
            default_groups: vec![],
            aggr_exprs: vec![count_distinct_expr.clone()],
            schema: Schema::new(vec![
                Field::new("cd", DataType::Int64, false).with_id(goose_ir::next_column_id()),
            ]),
        })
        .unwrap();
    let grouped_cd_plan = PhysicalPlanner::new(&cfg, &cat)
        .plan(&LogicalPlan::Aggregate {
            input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                "t_cd",
                cd_schema.clone(),
            ))),
            group_exprs: vec![goose_ir::col_ref(cd_schema.field(0))],
            grouping_sets: vec![],
            default_groups: vec![],
            aggr_exprs: vec![count_distinct_expr],
            schema: Schema::new(vec![
                cd_schema.field(0).clone(),
                Field::new("cd", DataType::Int64, false).with_id(goose_ir::next_column_id()),
            ]),
        })
        .unwrap();
    for (label, plan, expected_rows) in [
        ("Global COUNT(DISTINCT)", &global_cd_plan, 1usize),
        ("Grouped COUNT(DISTINCT)", &grouped_cd_plan, 4usize),
    ] {
        let tight = MemoryPool::new(32 * 1024);
        let ctx_tight = ExecutionContext::local(&cfg, &cat).with_memory_pool(Arc::clone(&tight));
        let err = execute_physical_plan(plan, &ctx_tight)
            .expect_err(&format!("{label} must fail under 32 KiB pool"));
        assert_eq!(err.code, ErrorCode::MemoryLimitExceeded);
        assert_eq!(tight.reserved_bytes(), 0);

        let generous = MemoryPool::new(32 * 1024 * 1024);
        let ctx_ok = ExecutionContext::local(&cfg, &cat).with_memory_pool(Arc::clone(&generous));
        let (out, _) = execute_physical_plan(plan, &ctx_ok).unwrap();
        assert_eq!(
            out.iter().map(|b| b.active_rows()).sum::<usize>(),
            expected_rows
        );
        assert!(generous.peak_bytes() > 100 * 1024);
        assert_eq!(generous.reserved_bytes(), 0);
    }

    // Part C: Sliced batches sharing one backing allocation must not be over-counted N-fold.
    let big_n = 16_384usize;
    let slice_schema = Schema::new(vec![Field::new("x", DataType::Int64, false)]).with_global_ids();
    let xs: Vec<ScalarValue> = (0..big_n)
        .rev()
        .map(|i| ScalarValue::Int64(i as i64))
        .collect();
    let big_batch = make_batch(&slice_schema, vec![xs]);
    let slices: Vec<RowVector> = (0..16).map(|i| big_batch.slice(i * 1024, 1024)).collect();
    cat.insert(
        "t_sliced".into(),
        Arc::new(goose_vector::MemoryTableSource::new(
            "t_sliced",
            slice_schema.clone(),
            slices,
        )),
    );
    let sort_plan = PhysicalPlanner::new(&cfg, &cat)
        .plan(&LogicalPlan::Sort {
            input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                "t_sliced",
                slice_schema.clone(),
            ))),
            exprs: vec![SortExpr::new(
                goose_ir::col_ref(slice_schema.field(0)),
                true,
                false,
            )],
        })
        .unwrap();
    // Single Int64 column of 16,384 rows is 128 KiB. Un-deduplicated 16 slices would charge >2 MiB
    // before sorting; deduplicated accounting fits comfortably inside 1 MiB.
    let slice_pool = MemoryPool::new(1024 * 1024);
    let ctx_slice = ExecutionContext::local(&cfg, &cat).with_memory_pool(Arc::clone(&slice_pool));
    let (sorted, _) = execute_physical_plan(&sort_plan, &ctx_slice)
        .expect("sliced batch sort must deduplicate shared backing allocation");
    assert_eq!(sorted.iter().map(|b| b.active_rows()).sum::<usize>(), big_n);
    assert_eq!(slice_pool.reserved_bytes(), 0);
}

#[test]
fn coordinator_memory_limit_propagates_over_wire_to_tcp_worker() {
    use goose_ir::ErrorCode;

    let n = 40_000i64;
    let schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ])
    .with_global_ids();
    let ks: Vec<ScalarValue> = (0..n).map(ScalarValue::Int64).collect();
    let vs: Vec<ScalarValue> = (0..n).map(|i| ScalarValue::Int64(i * 2)).collect();
    let batch = make_batch(&schema, vec![ks, vs]);

    let mut cat: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    cat.insert(
        "t_wire".into(),
        Arc::new(goose_vector::MemoryTableSource::new(
            "t_wire",
            schema.clone(),
            vec![batch],
        )),
    );

    // Worker itself has NO memory limit configured (memory_limit_bytes: None).
    let worker_cfg = ExecutionConfig::default().with_num_drivers(2);
    assert_eq!(worker_cfg.memory_limit_bytes, None);
    let mut worker = WorkerNode::start("127.0.0.1:0", worker_cfg).unwrap();
    let addr = worker.addr();

    let logical = LogicalPlan::Aggregate {
        input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
            "t_wire",
            schema.clone(),
        ))),
        group_exprs: vec![goose_ir::col_ref(schema.field(0))],
        grouping_sets: vec![],
        default_groups: vec![],
        aggr_exprs: vec![sum(goose_ir::col_ref(schema.field(1)))],
        schema: Schema::new(vec![
            schema.field(0).clone(),
            Field::new("s", DataType::Int64, true).with_id(goose_ir::next_column_id()),
        ]),
    };

    let coord = Coordinator::default();

    // Coordinator sets a tight 16 KiB limit; wire propagation must make the unlimited worker fail
    // with ErrorCode::MemoryLimitExceeded.
    let tight_cfg = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_execution_mode(ExecutionMode::DistributedTcp {
            worker_addrs: vec![addr.clone()],
        })
        .with_memory_limit_bytes(Some(16 * 1024));
    let phys_tight = PhysicalPlanner::new(&tight_cfg, &cat)
        .plan(&logical)
        .unwrap();
    let err = coord
        .execute_plan_cancellable(&phys_tight, &tight_cfg, &cat, None)
        .expect_err("coordinator memory limit must propagate to remote TCP worker");
    assert_eq!(
        err.code,
        ErrorCode::MemoryLimitExceeded,
        "expected MemoryLimitExceeded over TCP wire, got {err:?}"
    );

    // Coordinator raises the limit to 64 MiB; the same worker succeeds cleanly.
    let ok_cfg = tight_cfg.with_memory_limit_bytes(Some(64 * 1024 * 1024));
    let phys_ok = PhysicalPlanner::new(&ok_cfg, &cat).plan(&logical).unwrap();
    let (out, _) = coord
        .execute_plan_cancellable(&phys_ok, &ok_cfg, &cat, None)
        .unwrap();
    assert_eq!(
        out.iter().map(|b| b.active_rows()).sum::<usize>(),
        n as usize
    );

    worker.stop();
}

struct CountedRange {
    planned_on: Option<std::sync::mpsc::Sender<std::thread::ThreadId>>,
    source: goose_io::RangeTableSource,
    decoded_rows: std::sync::atomic::AtomicUsize,
    empty_at_open: Option<Arc<MemoryPool>>,
}

impl CountedRange {
    fn new(rows: usize) -> Self {
        Self {
            source: goose_io::RangeTableSource::from_scan_query(
                "generated",
                "range",
                &format!("start=0&stop={rows}&step=1"),
            )
            .unwrap(),
            decoded_rows: Default::default(),
            empty_at_open: None,
            planned_on: None,
        }
    }

    fn observe(&self, rows: usize) {
        self.decoded_rows
            .fetch_add(rows, std::sync::atomic::Ordering::Relaxed);
    }
}

impl TableSource for CountedRange {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn name(&self) -> &str {
        self.source.name()
    }

    fn schema(&self) -> &Schema {
        self.source.schema()
    }

    fn estimated_size_bytes(&self) -> Option<u64> {
        self.source.estimated_size_bytes()
    }

    fn estimated_row_count(&self) -> Option<goose_ir::stats::Estimate<u64>> {
        self.source.estimated_row_count()
    }

    fn plan_morsels(
        &self,
        req: goose_vector::ScanPlanRequest<'_>,
    ) -> exn::Result<
        (Vec<goose_vector::IoMorsel>, goose_vector::ScanPlanStats),
        goose_vector::IoError,
    > {
        if let Some(sender) = &self.planned_on {
            sender.send(std::thread::current().id()).unwrap();
        }
        if let Some(pool) = &self.empty_at_open {
            assert_eq!(
                pool.reserved_bytes(),
                0,
                "previous branch still pins the query pool"
            );
        }
        self.source.plan_morsels(req)
    }

    fn read_morsel(
        &self,
        morsel: &goose_vector::IoMorsel,
        batch_size: usize,
    ) -> exn::Result<Vec<RowVector>, goose_vector::IoError> {
        let batches = self.source.read_morsel(morsel, batch_size)?;
        self.observe(batches.iter().map(RowVector::active_rows).sum());
        Ok(batches)
    }

    fn read_morsel_streaming(
        &self,
        morsel: &goose_vector::IoMorsel,
        batch_size: usize,
        max_window_bytes: usize,
        on_batch: &mut dyn FnMut(RowVector) -> exn::Result<bool, goose_vector::IoError>,
    ) -> exn::Result<(), goose_vector::IoError> {
        self.source
            .read_morsel_streaming(morsel, batch_size, max_window_bytes, &mut |batch| {
                self.observe(batch.active_rows());
                on_batch(batch)
            })
    }
}

#[test]
fn physical_pull_stream_backpressures_project_filter_limit_and_cleans_up_on_drop() {
    use goose_ir::BinaryOp;
    use goose_ir::Expr;

    let batch_size = 256;
    let fetch = 64_000;
    let source = Arc::new(CountedRange::new(1_000_000));
    let schema = source.schema().clone();
    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([(
        source.name().to_owned(),
        source.clone() as Arc<dyn TableSource>,
    )]);
    let logical = LogicalPlan::Limit {
        input: Box::new(LogicalPlan::Project {
            input: Box::new(LogicalPlan::Filter {
                input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                    source.name(),
                    schema,
                ))),
                predicate: Expr::BinaryExpr {
                    left: Box::new(col("range")),
                    op: BinaryOp::GtEq,
                    right: Box::new(goose_ir::lit(72i64)),
                    data_type: DataType::Boolean,
                },
            }),
            exprs: vec![col("range")],
            schema: Schema::new(vec![Field::new("v", DataType::Int64, false)]),
        }),
        skip: 5,
        fetch: Some(fetch),
    };
    let cfg = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_batch_size(batch_size)
        .with_morsel_size(batch_size * 4);
    let logical = goose_ir::test_support::bind_test_plan(logical);
    let plan = PhysicalPlanner::new(&cfg, &catalog).plan(&logical).unwrap();
    let pool = MemoryPool::new(192 * 1024);
    let ctx = ExecutionContext::local(&cfg, &catalog).with_memory_pool(pool.clone());

    let mut stream = execute_physical_plan_stream(&plan, &ctx).unwrap();
    let batch = stream.next().unwrap().unwrap().compact();
    assert_eq!(batch.column(0).get_scalar(0), ScalarValue::Int64(77));
    drop(batch);
    drop(stream);
    let decoded = source
        .decoded_rows
        .load(std::sync::atomic::Ordering::Relaxed);
    assert!(
        decoded <= 4 * batch_size,
        "early stream drop decoded {decoded} rows of a {fetch}-row result"
    );
    assert_eq!(pool.reserved_bytes(), 0);

    let mut next = 77;
    for result in execute_physical_plan_stream(&plan, &ctx).unwrap() {
        let batch = result.unwrap().compact();
        for row in 0..batch.num_rows {
            assert_eq!(batch.column(0).get_scalar(row), ScalarValue::Int64(next));
            next += 1;
        }
    }
    assert_eq!(next, 77 + fetch as i64);
    assert!(pool.peak_bytes() > 0 && pool.peak_bytes() <= pool.limit_bytes());
    assert_eq!(pool.reserved_bytes(), 0);

    let error = execute_physical_plan(&plan, &ctx).unwrap_err();
    assert_eq!(error.code, goose_ir::ErrorCode::MemoryLimitExceeded);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn limit_above_union_forwards_by_position_and_never_opens_the_next_scan() {
    let source = Arc::new(CountedRange::new(100_000));
    let schema = Schema::new(vec![Field::new("value", DataType::Int64, false)]);
    let catalog = HashMap::from([(source.name().into(), source.clone() as Arc<dyn TableSource>)]);
    let union = PhysicalPlan::Union {
        schema: schema.clone(),
        inputs: vec![
            PhysicalPlan::Values {
                schema: Schema::new(vec![Field::new("first", DataType::Int64, false)]),
                rows: vec![vec![ScalarValue::Int64(5)], vec![ScalarValue::Int64(7)]],
            },
            PhysicalPlan::Scan {
                spec: TableScanSpec::new(source.name(), source.schema().clone()),
            },
        ],
    };
    let plan = PhysicalPlan::Limit {
        input: Box::new(PhysicalPlan::Project {
            input: Box::new(union),
            exprs: vec![col("value")],
            schema,
        }),
        skip: 1,
        fetch: Some(1),
    };
    let config = ExecutionConfig::default().with_num_drivers(4);
    let pool = MemoryPool::new(128 << 10);
    let ctx = ExecutionContext::local(&config, &catalog).with_memory_pool(pool.clone());
    let batches = execute_physical_plan_stream(&plan, &ctx)
        .unwrap()
        .collect::<exn::Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(batches.len(), 1);
    assert_eq!(
        batches[0].compact().column(0).get_scalar(0),
        ScalarValue::Int64(7)
    );
    assert_eq!(
        source
            .decoded_rows
            .load(std::sync::atomic::Ordering::Relaxed),
        0
    );
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn pull_hash_aggregation_spills_multi_million_groups_under_16_mib() {
    use goose_vector::SpillRuntime;

    const ROWS: usize = 2_250_000;
    const LIMIT: usize = 16 * 1024 * 1024;
    let source = goose_io::RangeTableSource::from_scan_query(
        "generated",
        "range",
        &format!("start=0&stop={ROWS}&step=1"),
    )
    .unwrap();
    let schema = source.schema().with_global_ids();
    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([(
        source.name().to_owned(),
        Arc::new(source) as Arc<dyn TableSource>,
    )]);
    let logical = LogicalPlan::Aggregate {
        grouping_sets: vec![],
        default_groups: vec![],
        input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
            "generated",
            schema.clone(),
        ))),
        group_exprs: vec![goose_ir::col_ref(schema.field(0))],
        aggr_exprs: vec![count_star()],
        schema: Schema::new(vec![
            schema.field(0).clone(),
            Field::new("COUNT(*)", DataType::Int64, false).with_id(goose_ir::next_column_id()),
        ]),
    };
    let cfg = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_batch_size(1024)
        .with_morsel_size(4096);
    let plan = PhysicalPlanner::new(&cfg, &catalog).plan(&logical).unwrap();
    let pool = MemoryPool::new(LIMIT);
    let dir = crate::common::TestDir::new("pull_aggregate");
    let runtime = Arc::new(goose_io::spill::DiskSpillRuntime::new(dir.path()));
    let ctx = ExecutionContext::local(&cfg, &catalog)
        .with_memory_pool(pool.clone())
        .with_spill_runtime(runtime.clone());
    let mut emitted = 0;
    let mut seen = vec![0u64; ROWS.div_ceil(64)];
    for result in execute_physical_plan_stream(&plan, &ctx).unwrap() {
        let batch = result.unwrap().compact();
        for row in 0..batch.num_rows {
            let ScalarValue::Int64(key) = batch.column(0).get_scalar(row) else {
                panic!("expected an integer group key");
            };
            let key = usize::try_from(key).unwrap();
            assert!(key < ROWS);
            let bit = 1u64 << (key % 64);
            let word = &mut seen[key / 64];
            assert_eq!(*word & bit, 0, "duplicate group key {key}");
            *word |= bit;
            assert_eq!(batch.column(1).get_scalar(row), ScalarValue::Int64(1));
            emitted += 1;
        }
    }
    assert_eq!(emitted, ROWS);
    assert!(runtime.bytes_spilled() > 0 && runtime.files_created() > 0);
    assert!(pool.peak_bytes() > 0 && pool.peak_bytes() <= LIMIT);
    assert_eq!(pool.reserved_bytes(), 0);
    drop(ctx);
    drop(runtime);
    assert!(std::fs::read_dir(dir.path()).unwrap().next().is_none());

    let mut stream = execute_physical_plan_stream(
        &plan,
        &ExecutionContext::local(&cfg, &catalog).with_memory_pool(pool.clone()),
    )
    .unwrap();
    let error = stream
        .find_map(Result::err)
        .expect("large hash aggregation requires spill");
    assert_eq!(error.code, goose_ir::ErrorCode::MemoryLimitExceeded);
    drop(stream);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn unordered_window_preserves_its_sorted_input_across_batches() {
    use goose_ir::WindowExpr;
    use goose_ir::WindowFunc;

    const ROWS: i64 = 2_048;
    let schema = Schema::new(vec![Field::new("k", DataType::Int64, false)]).with_global_ids();
    let batch = make_batch(
        &schema,
        vec![(0..ROWS).map(ScalarValue::Int64).collect::<Vec<_>>()],
    );
    let catalog = memory_catalog("t", &schema, vec![batch]);
    let config = ExecutionConfig::default()
        .with_num_drivers(4)
        .with_batch_size(17)
        .with_morsel_size(64);
    let logical = LogicalPlan::Window {
        input: Box::new(LogicalPlan::Sort {
            input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                "t",
                schema.clone(),
            ))),
            exprs: vec![SortExpr::new(
                goose_ir::col_ref(schema.field(0)),
                false,
                false,
            )],
        }),
        window_exprs: vec![WindowExpr {
            func: WindowFunc::RowNumber,
            args: vec![],
            partition_by: vec![],
            order_by: vec![],
            frame: None,
            filter: None,
            data_type: DataType::Int64,
            ignore_nulls: false,
        }],
        partition_limit: None,
        schema: Schema::new(vec![
            schema.field(0).clone(),
            Field::new("rn", DataType::Int64, false).with_id(goose_ir::next_column_id()),
        ]),
    };
    let plan = PhysicalPlanner::new(&config, &catalog)
        .plan(&logical)
        .unwrap();
    let ctx = ExecutionContext::local(&config, &catalog);
    let (batches, _) = execute_physical_plan(&plan, &ctx).unwrap();
    assert!(batches.len() > 1);
    let mut rows = 0;
    for batch in batches {
        for row in 0..batch.num_rows {
            rows += 1;
            assert_eq!(
                batch.column(0).get_scalar(row),
                ScalarValue::Int64(ROWS - rows)
            );
            assert_eq!(batch.column(1).get_scalar(row), ScalarValue::Int64(rows));
        }
    }
    assert_eq!(rows, ROWS);
}

#[test]
fn cte_collection_reuses_shared_batch_reservations() {
    use goose_ir::CteDef;

    const ROWS: i64 = 8_192;
    let schema = Schema::new(vec![Field::new("k", DataType::Int64, false)]);
    let batch = make_batch(
        &schema,
        vec![(0..ROWS).map(ScalarValue::Int64).collect::<Vec<_>>()],
    );
    let catalog = memory_catalog("t", &schema, vec![batch]);
    let config = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_batch_size(128);
    let plan = PhysicalPlanner::new(&config, &catalog)
        .plan(&LogicalPlan::WithCtes {
            ctes: vec![CteDef {
                materialized: false,
                id: 1,
                plan: LogicalPlan::TableScan(TableScanSpec::new("t", schema.clone())),
            }],
            body: Box::new(LogicalPlan::CteRef { id: 1, schema }),
        })
        .unwrap();
    let pool = MemoryPool::new(120 * 1024);
    let ctx = ExecutionContext::local(&config, &catalog).with_memory_pool(Arc::clone(&pool));
    let (batches, profile) = execute_physical_plan(&plan, &ctx).unwrap();
    assert_eq!(
        batches.iter().map(RowVector::active_rows).sum::<usize>(),
        ROWS as usize
    );
    assert!(profile.peak_memory_bytes <= pool.limit_bytes() as u64);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn streaming_union_pulls_lazily_under_tight_memory_and_releases_on_early_drop() {
    use std::sync::atomic::Ordering;

    const ROWS: usize = 65_536;
    let first = Arc::new(CountedRange::new(ROWS));
    let second = Arc::new(CountedRange::new(ROWS));
    let schema = first.schema().clone();
    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([
        ("r1".into(), Arc::clone(&first) as Arc<dyn TableSource>),
        ("r2".into(), Arc::clone(&second) as Arc<dyn TableSource>),
    ]);
    let config = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_morsel_size(4_096)
        .with_batch_size(1_024)
        .with_memory_limit_bytes(Some(192 * 1024));
    let union = LogicalPlan::Union {
        inputs: vec![
            LogicalPlan::TableScan(TableScanSpec::new("r1", schema.clone())),
            LogicalPlan::TableScan(TableScanSpec::new("r2", schema.clone())),
        ],
        schema,
    };
    let plan = PhysicalPlanner::new(&config, &catalog)
        .plan(&union)
        .unwrap();
    let pool = MemoryPool::new(192 * 1024);
    let ctx = ExecutionContext::local(&config, &catalog).with_memory_pool(Arc::clone(&pool));
    let mut stream = execute_physical_plan_stream(&plan, &ctx).unwrap();
    let head = stream.next().unwrap().unwrap();
    assert!(head.active_rows() > 0);
    assert_eq!(second.decoded_rows.load(Ordering::Acquire), 0);
    drop(stream);
    assert!(first.decoded_rows.load(Ordering::Acquire) < ROWS / 2);
    assert_eq!(second.decoded_rows.load(Ordering::Acquire), 0);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn union_buffers_output_and_groups_before_lazy_cte_until_host_pressure() {
    let host = goose_ir::GlobalContext::isolated()
        .cgroup_memory_limit_bytes(Some(640 << 20))
        .build();
    let _guard = host.enter();
    let schema = Schema::new(vec![Field::new("k", DataType::Int64, false)]);
    let scan = PhysicalPlan::Scan {
        spec: TableScanSpec::new("t", schema.clone()),
    };
    let batch = make_batch(&schema, vec![(0..512).map(ScalarValue::Int64).collect()]);
    let catalog = memory_catalog("t", &schema, vec![batch]);
    let union = PhysicalPlan::Union {
        inputs: vec![
            scan.clone(),
            PhysicalPlan::CteRef {
                id: 1,
                schema: schema.clone(),
                partitioning: None,
            },
        ],
        schema: schema.clone(),
    };
    for (drivers, pressure) in [(1, false), (4, false), (1, true)] {
        let mut peer = MemoryReservation::new(Some(MemoryPool::unbounded()), "peer query");
        if pressure {
            peer.try_grow(300 << 20).unwrap();
        }
        for distinct in [false, true] {
            let input = Box::new(union.clone());
            let body = if distinct {
                PhysicalPlan::Distinct {
                    input,
                    partial: false,
                }
            } else {
                PhysicalPlan::Project {
                    input,
                    exprs: vec![col("k")],
                    schema: schema.clone(),
                }
            };
            let plan = PhysicalPlan::WithCtes {
                ctes: vec![planner::PhysicalCteDef {
                    id: 1,
                    plan: scan.clone(),
                }],
                body: Box::new(body),
            };
            let dir = crate::common::TestDir::new("union_lazy_cte");
            let config = ExecutionConfig::default().with_num_drivers(drivers);
            let pool = MemoryPool::unbounded();
            let ctx = ExecutionContext::local(&config, &catalog)
                .with_memory_pool(pool.clone())
                .with_spill_runtime(Arc::new(goose_io::DiskSpillRuntime::new(dir.path())));
            let (batches, profile) = execute_physical_plan(&plan, &ctx).unwrap();
            assert_eq!(
                batches.iter().map(RowVector::active_rows).sum::<usize>(),
                if distinct { 512 } else { 1024 }
            );
            assert_eq!(profile.spill_files > 0, pressure, "distinct={distinct}");
            assert!(pool.peak_bytes() > 0);
            assert_eq!(pool.reserved_bytes(), 0);
        }
    }
}

#[test]
fn retaining_union_sort_releases_memory_before_opening_the_next_branch() {
    let pool = MemoryPool::new(192 * 1024);
    let first = CountedRange::new(8192);
    let schema = first.schema().clone();
    let mut second = CountedRange::new(256);
    second.empty_at_open = Some(pool.clone());
    let catalog = HashMap::from([
        ("first".to_owned(), Arc::new(first) as Arc<dyn TableSource>),
        (
            "second".to_owned(),
            Arc::new(second) as Arc<dyn TableSource>,
        ),
    ]);
    let plan = PhysicalPlan::TopN {
        input: Box::new(PhysicalPlan::Union {
            inputs: ["first", "second"]
                .into_iter()
                .map(|name| PhysicalPlan::Scan {
                    spec: TableScanSpec::new(name, schema.clone()),
                })
                .collect(),
            schema,
        }),
        exprs: vec![SortExpr::new(col("range"), false, false)],
        fetch: 1024,
    };
    let dir = crate::common::TestDir::new("union_topn");
    let config = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_batch_size(128);
    let ctx = ExecutionContext::local(&config, &catalog)
        .with_memory_pool(pool.clone())
        .with_spill_runtime(Arc::new(goose_io::DiskSpillRuntime::new(dir.path())));
    let mut expected = (7168..8192).rev().map(ScalarValue::Int64);
    for batch in execute_physical_plan_stream(&plan, &ctx).unwrap() {
        let batch = batch.unwrap().compact();
        for row in 0..batch.num_rows {
            assert_eq!(Some(batch.column(0).get_scalar(row)), expected.next());
        }
    }
    assert_eq!(expected.next(), None);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn bounded_union_hashagg_streams_without_sealing_and_spills_under_tight_memory() {
    use goose_vector::SpillRuntime;

    let input_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]);
    let output_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("total", DataType::Int64, true),
        Field::new("cnt", DataType::Int64, false),
    ]);
    let make_union_agg = |groups: i64, rows_per_branch: i64| {
        let mut catalog = HashMap::new();
        for (name, offset) in [("b1", 0i64), ("b2", 1i64)] {
            let batches: Vec<_> = (0..rows_per_branch)
                .step_by(512)
                .map(|start| {
                    let end = (start + 512).min(rows_per_branch);
                    let keys = (start..end)
                        .map(|i| ScalarValue::Int64(i % groups))
                        .collect();
                    let vals = (start..end)
                        .map(|i| ScalarValue::Int64((i % groups) + offset))
                        .collect();
                    make_batch(&input_schema, vec![keys, vals])
                })
                .collect();
            catalog.extend(memory_catalog(name, &input_schema, batches));
        }
        let plan = PhysicalPlan::HashAgg {
            grouping_plan: Default::default(),
            input: Box::new(PhysicalPlan::Union {
                inputs: ["b1", "b2"]
                    .into_iter()
                    .map(|name| PhysicalPlan::Scan {
                        spec: TableScanSpec::new(name, input_schema.clone()),
                    })
                    .collect(),
                schema: input_schema.clone(),
            }),
            group_exprs: vec![col("k")],
            aggr_exprs: vec![sum(col("v")), count_star()],
            default_groups: vec![],
            default_key_positions: vec![],
            mode: HashAggMode::Single,
            schema: output_schema.clone(),
        };
        (catalog, plan)
    };

    let config = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_morsel_size(1024)
        .with_batch_size(512);

    // 1. Low-cardinality union (~2 MiB raw input) under a 256 KiB pool succeeds
    // both without spill and with spill (and spills 0 bytes even when spill is enabled).
    const LOW_GROUPS: i64 = 64;
    const LOW_ROWS_PER_BRANCH: i64 = 65_536;
    const LIMIT: usize = 256 * 1024;
    let (catalog, plan) = make_union_agg(LOW_GROUPS, LOW_ROWS_PER_BRANCH);
    for with_spill in [false, true] {
        let pool = MemoryPool::new(LIMIT);
        let dir = crate::common::TestDir::new("union_hashagg_stream");
        let runtime = Arc::new(goose_io::DiskSpillRuntime::new(dir.path()));
        let mut ctx = ExecutionContext::local(&config, &catalog).with_memory_pool(pool.clone());
        if with_spill {
            ctx = ctx.with_spill_runtime(runtime.clone());
        }
        let (batches, _) = execute_physical_plan(&plan, &ctx).unwrap();
        let mut rows: Vec<_> = batches
            .iter()
            .flat_map(|b| (0..b.num_rows).map(|i| b.get_row(i)))
            .collect();
        rows.sort_unstable();
        assert_eq!(rows.len(), LOW_GROUPS as usize);
        let reps = LOW_ROWS_PER_BRANCH / LOW_GROUPS;
        for (k, row) in rows.iter().enumerate() {
            let k = k as i64;
            assert_eq!(
                row,
                &[
                    ScalarValue::Int64(k),
                    ScalarValue::Int64(reps * (2 * k + 1)),
                    ScalarValue::Int64(2 * reps),
                ]
            );
        }
        assert!(pool.peak_bytes() <= LIMIT);
        assert_eq!(pool.reserved_bytes(), 0);
        if with_spill {
            assert_eq!(runtime.bytes_spilled(), 0);
        }
    }

    // 2. High-cardinality union under a tight 256 KiB pool spills aggregate
    // state cleanly instead of OOMing and merges exact totals across branches.
    const HIGH_GROUPS: i64 = 16_384;
    const HIGH_ROWS_PER_BRANCH: i64 = 16_384;
    let (catalog, plan) = make_union_agg(HIGH_GROUPS, HIGH_ROWS_PER_BRANCH);
    let pool = MemoryPool::new(LIMIT);
    let dir = crate::common::TestDir::new("union_hashagg_spill");
    let runtime = Arc::new(goose_io::DiskSpillRuntime::new(dir.path()));
    let ctx = ExecutionContext::local(&config, &catalog)
        .with_memory_pool(pool.clone())
        .with_spill_runtime(runtime.clone());
    let mut rows = Vec::new();
    for batch in execute_physical_plan_stream(&plan, &ctx).unwrap() {
        let batch = batch.unwrap().compact();
        for i in 0..batch.num_rows {
            rows.push(batch.get_row(i));
        }
    }
    rows.sort_unstable();
    assert_eq!(rows.len(), HIGH_GROUPS as usize);
    for (k, row) in rows.iter().enumerate() {
        let k = k as i64;
        assert_eq!(
            row,
            &[
                ScalarValue::Int64(k),
                ScalarValue::Int64(2 * k + 1),
                ScalarValue::Int64(2),
            ]
        );
    }
    assert!(runtime.bytes_spilled() > 0);
    assert!(pool.peak_bytes() <= LIMIT);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn bounded_union_hashagg_flushes_before_blocking_next_branch_under_tight_memory() {
    use goose_vector::SpillRuntime;

    const LIMIT: usize = 384 * 1024;
    let pool = MemoryPool::new(LIMIT);
    let first = CountedRange::new(4096);
    let schema = first.schema().clone();
    let mut second = CountedRange::new(2048);
    second.empty_at_open = Some(pool.clone());
    let catalog = HashMap::from([
        ("first".to_owned(), Arc::new(first) as Arc<dyn TableSource>),
        (
            "second".to_owned(),
            Arc::new(second) as Arc<dyn TableSource>,
        ),
    ]);
    let inner_agg_schema = Schema::new(vec![
        Field::new("range", DataType::Int64, false),
        Field::new("cnt", DataType::Int64, false),
    ]);
    let outer_agg_schema = Schema::new(vec![
        Field::new("range", DataType::Int64, false),
        Field::new("cnt", DataType::Int64, false),
    ]);
    // Branch 1 is a blocking HashAgg + Project so the outer HashAgg must flush
    // its state before opening Branch 1.
    let blocking_branch = PhysicalPlan::Project {
        input: Box::new(PhysicalPlan::HashAgg {
            grouping_plan: Default::default(),
            input: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("second", schema.clone()),
            }),
            group_exprs: vec![col("range")],
            aggr_exprs: vec![count_star()],
            default_groups: vec![],
            default_key_positions: vec![],
            mode: HashAggMode::Single,
            schema: inner_agg_schema,
        }),
        exprs: vec![col("range")],
        schema: schema.clone(),
    };
    let plan = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        input: Box::new(PhysicalPlan::Union {
            inputs: vec![
                PhysicalPlan::Scan {
                    spec: TableScanSpec::new("first", schema.clone()),
                },
                blocking_branch,
            ],
            schema,
        }),
        group_exprs: vec![col("range")],
        aggr_exprs: vec![count_star()],
        default_groups: vec![],
        default_key_positions: vec![],
        mode: HashAggMode::Single,
        schema: outer_agg_schema,
    };
    let dir = crate::common::TestDir::new("union_hashagg_blocking_branch");
    let runtime = Arc::new(goose_io::DiskSpillRuntime::new(dir.path()));
    let config = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_morsel_size(512)
        .with_batch_size(256);
    let ctx = ExecutionContext::local(&config, &catalog)
        .with_memory_pool(pool.clone())
        .with_spill_runtime(runtime.clone());
    let mut rows = Vec::new();
    for batch in execute_physical_plan_stream(&plan, &ctx).unwrap() {
        let batch = batch.unwrap().compact();
        for i in 0..batch.num_rows {
            rows.push(batch.get_row(i));
        }
    }
    rows.sort_unstable();
    assert_eq!(rows.len(), 4096);
    for (k, row) in rows.iter().enumerate() {
        let expected_cnt = if k < 2048 { 2 } else { 1 };
        assert_eq!(
            row,
            &[
                ScalarValue::Int64(k as i64),
                ScalarValue::Int64(expected_cnt),
            ]
        );
    }
    assert!(runtime.bytes_spilled() > 0);
    assert!(pool.peak_bytes() <= LIMIT);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn paused_multi_driver_pull_stream_does_not_starve_concurrent_morsel_pool_work() {
    const ROWS: i64 = 32_768;
    let schema = Schema::new(vec![Field::new("k", DataType::Int64, false)]);
    let source = Arc::new(
        goose_io::RangeTableSource::from_scan_query(
            "generated",
            "range",
            &format!("start=0&stop={ROWS}&step=1"),
        )
        .unwrap(),
    );
    let catalog: HashMap<String, Arc<dyn TableSource>> =
        HashMap::from([("r".into(), source as Arc<dyn TableSource>)]);
    let config = ExecutionConfig::default()
        .with_num_drivers(4)
        .with_morsel_size(256)
        .with_batch_size(128);
    let scan = LogicalPlan::TableScan(TableScanSpec::new("r", schema.clone()));
    let pull_plan = PhysicalPlanner::new(&config, &catalog).plan(&scan).unwrap();
    let ctx = ExecutionContext::local(&config, &catalog);

    let mut held_streams = Vec::new();
    for _ in 0..8 {
        let mut stream = execute_physical_plan_stream(&pull_plan, &ctx).unwrap();
        let first = stream.next().unwrap().unwrap();
        assert!(first.active_rows() > 0);
        held_streams.push(stream);
    }

    let agg = LogicalPlan::Aggregate {
        grouping_sets: vec![],
        default_groups: vec![],
        input: Box::new(scan),
        group_exprs: vec![],
        aggr_exprs: vec![count_star()],
        schema: Schema::new(vec![Field::new("c", DataType::Int64, false)]),
    };
    let agg_plan = PhysicalPlanner::new(&config, &catalog).plan(&agg).unwrap();
    let (batches, _) = execute_physical_plan(&agg_plan, &ctx).unwrap();
    assert_eq!(batches[0].column(0).get_scalar(0), ScalarValue::Int64(ROWS));
    drop(held_streams);
}

#[test]
fn blocking_pull_defers_work_and_releases_results_on_cancel_drop_and_exhaustion() {
    let catalog = HashMap::new();
    let cfg = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_batch_size(1);
    let pool = MemoryPool::new(1024 * 1024);
    let ctx = ExecutionContext::local(&cfg, &catalog).with_memory_pool(Arc::clone(&pool));
    let plan = PhysicalPlan::Sort {
        input: Box::new(PhysicalPlan::Values {
            schema: Schema::new(vec![Field::new("k", DataType::Int64, false)]),
            rows: vec![vec![ScalarValue::Int64(7)], vec![ScalarValue::Int64(1)]],
        }),
        exprs: vec![SortExpr::new(col("k"), true, false)],
    };

    let mut unopened = execute_physical_plan_stream(&plan, &ctx).unwrap();
    unopened.cancel_handle().cancel();
    assert_eq!(
        unopened.next().unwrap().unwrap_err().code,
        goose_ir::ErrorCode::Cancelled
    );
    assert!(unopened.next().is_none() && unopened.profile().is_none());
    assert_eq!(pool.peak_bytes(), 0);

    let mut interrupted = execute_physical_plan_stream(&plan, &ctx).unwrap();
    assert_eq!(
        interrupted.next().unwrap().unwrap().get_row(0),
        [ScalarValue::Int64(1)]
    );
    assert!(interrupted.profile().is_none());
    interrupted.cancel_handle().cancel();
    assert_eq!(
        interrupted.next().unwrap().unwrap_err().code,
        goose_ir::ErrorCode::Cancelled
    );
    assert!(interrupted.profile().is_none());
    assert_eq!(pool.reserved_bytes(), 0);

    let mut released = execute_physical_plan_stream(&plan, &ctx).unwrap();
    assert!(released.next().unwrap().is_ok());
    drop(released);
    assert_eq!(pool.reserved_bytes(), 0);

    let mut complete = execute_physical_plan_stream(&plan, &ctx).unwrap();
    let mut keys = vec![];
    for batch in complete.by_ref() {
        let batch = batch.unwrap().compact();
        keys.extend((0..batch.num_rows).map(|i| batch.column(0).get_scalar(i)));
    }
    assert_eq!(keys, [ScalarValue::Int64(1), ScalarValue::Int64(7)]);
    assert!(complete.profile().unwrap().peak_memory_bytes > 0);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn pull_stream_observes_ambient_query_deadline_and_shared_cancel() {
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::Ordering;

    let schema = Schema::new(vec![Field::new("k", DataType::Int64, false)]);
    let source = Arc::new(
        goose_io::RangeTableSource::from_scan_query(
            "generated",
            "range",
            "start=0&stop=262144&step=1",
        )
        .unwrap(),
    );
    let catalog: HashMap<String, Arc<dyn TableSource>> =
        HashMap::from([("r".into(), source as Arc<dyn TableSource>)]);
    let config = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_morsel_size(256)
        .with_batch_size(64);
    let plan = PhysicalPlanner::new(&config, &catalog)
        .plan(&LogicalPlan::TableScan(TableScanSpec::new("r", schema)))
        .unwrap();

    let expired = goose_vector::QueryDeadline::after_ms(Some(0));
    let _guard = expired.enter();
    let err = match execute_physical_plan_stream(&plan, &ExecutionContext::local(&config, &catalog))
    {
        Ok(mut stream) => stream
            .find_map(Result::err)
            .expect("expired deadline fails"),
        Err(err) => err,
    };
    assert_eq!(err.code, goose_ir::ErrorCode::Cancelled);
    drop(_guard);

    let shared_cancel = Arc::new(AtomicBool::new(false));
    let ctx = ExecutionContext::local(&config, &catalog)
        .with_shared_cancelled(Arc::clone(&shared_cancel));
    let mut stream = execute_physical_plan_stream(&plan, &ctx).unwrap();
    assert!(stream.next().unwrap().is_ok());
    shared_cancel.store(true, Ordering::Release);
    let cancelled = stream
        .find_map(Result::err)
        .expect("shared cancel flag stops running pull stream");
    assert_eq!(cancelled.code, goose_ir::ErrorCode::Cancelled);
}

#[test]
fn cancelled_result_worker_completes_the_next_scan_on_the_same_thread() {
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::Ordering;

    // Isolate the engine's idle list from other queries in the parallel test suite.
    let global = goose_ir::GlobalContext::builder_from_host()
        .parallelism(1)
        .build();
    let _global = global.enter();
    let (record, observed) = std::sync::mpsc::channel();
    let mut source = CountedRange::new(1024);
    source.planned_on = Some(record);
    let plan = PhysicalPlan::Scan {
        spec: TableScanSpec::new(source.name(), source.schema().clone()),
    };
    let catalog = HashMap::from([(
        source.name().into(),
        Arc::new(source) as Arc<dyn TableSource>,
    )]);
    let config = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_batch_size(16);
    let ctx = ExecutionContext::local(&config, &catalog);
    let cancelled = Arc::new(AtomicBool::new(false));
    let mut first =
        execute_physical_plan_stream(&plan, &ctx.with_shared_cancelled(cancelled.clone())).unwrap();
    assert!(first.next().unwrap().is_ok());
    let first_worker = observed.try_recv().unwrap();
    assert_ne!(first_worker, std::thread::current().id());
    cancelled.store(true, Ordering::Release);
    assert_eq!(
        first.find_map(Result::err).unwrap().code,
        goose_ir::ErrorCode::Cancelled
    );
    drop(first);

    let ctx = ExecutionContext::local(&config, &catalog);
    let mut expected = 0_i64;
    for batch in execute_physical_plan_stream(&plan, &ctx).unwrap() {
        let batch = batch.unwrap().compact();
        for row in 0..batch.num_rows {
            assert_eq!(
                batch.column(0).get_scalar(row),
                ScalarValue::Int64(expected)
            );
            expected += 1;
        }
    }
    assert_eq!(expected, 1024);
    assert_eq!(observed.try_recv().unwrap(), first_worker);
    assert!(observed.try_recv().is_err());
}

#[test]
fn oversized_group_key_and_partial_are_rejected_before_any_spill_write() {
    use goose_vector::SpillRuntime;

    let limit = 128 * 1024;
    let input = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
    let large = goose_ir::Expr::Literal(ScalarValue::Utf8("x".repeat(limit * 2)));
    let catalog = HashMap::new();
    let cfg = ExecutionConfig::default().with_num_drivers(1);
    for (keys, aggregates, tail, expected) in [
        (
            vec![col("id"), large.clone()],
            vec![count_star()],
            vec![
                Field::new("s", DataType::Utf8, false),
                Field::new("n", DataType::Int64, false),
            ],
            "group key",
        ),
        (
            vec![col("id")],
            vec![goose_ir::max(large)],
            vec![Field::new("m", DataType::Utf8, true)],
            "spill partial",
        ),
    ] {
        let mut fields = vec![input.field(0).clone()];
        fields.extend(tail);
        let plan = PhysicalPlan::HashAgg {
            grouping_plan: Default::default(),
            input: Box::new(PhysicalPlan::Values {
                schema: input.clone(),
                rows: vec![vec![ScalarValue::Int64(1)]],
            }),
            group_exprs: keys,
            aggr_exprs: aggregates,
            default_groups: vec![],
            default_key_positions: vec![],
            mode: HashAggMode::Single,
            schema: Schema::new(fields),
        };
        let root = crate::common::TestDir::new("oversize_aggregate");
        let runtime = Arc::new(goose_io::spill::DiskSpillRuntime::new(root.path()));
        let pool = MemoryPool::new(limit);
        let ctx = ExecutionContext::local(&cfg, &catalog)
            .with_memory_pool(pool.clone())
            .with_spill_runtime(runtime.clone());
        let error = execute_physical_plan(&plan, &ctx).unwrap_err();
        assert_eq!(error.code, goose_ir::ErrorCode::MemoryLimitExceeded);
        assert!(error.message.contains(expected), "{error}");
        assert_eq!(runtime.files_created(), 0);
        assert_eq!(pool.reserved_bytes(), 0);
    }
}

#[test]
fn spill_replay_releases_sort_and_aggregate_reservations_on_cancellation_or_error() {
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::Ordering;

    use goose_vector::IoError;
    use goose_vector::SpillFileReader;
    use goose_vector::SpillFileWriter;
    use goose_vector::SpillRuntime;

    struct CancelOnSpillRead(Arc<AtomicBool>, Option<usize>);
    struct SpillRun {
        cancel: Arc<AtomicBool>,
        decoded_bytes: Option<usize>,
        batches: Vec<RowVector>,
    }

    impl SpillRuntime for CancelOnSpillRead {
        fn create_spill_file(&self, _: &str) -> exn::Result<Box<dyn SpillFileWriter>, IoError> {
            Ok(Box::new(SpillRun {
                cancel: self.0.clone(),
                decoded_bytes: self.1,
                batches: Vec::new(),
            }))
        }

        fn bytes_spilled(&self) -> u64 {
            0
        }

        fn files_created(&self) -> u64 {
            0
        }
    }

    impl SpillFileWriter for SpillRun {
        fn retained_bytes(&self) -> usize {
            self.batches.iter().map(RowVector::decoded_bytes).sum()
        }
        fn write_batch(&mut self, batch: &RowVector) -> exn::Result<u64, IoError> {
            self.batches.push(batch.clone());
            Ok(0)
        }

        fn finish(self: Box<Self>) -> exn::Result<Box<dyn SpillFileReader>, IoError> {
            Ok(self)
        }
    }

    impl SpillFileReader for SpillRun {
        fn num_batches(&self) -> usize {
            self.batches.len()
        }

        fn decoded_batch_bytes(&self, _: usize) -> Option<usize> {
            self.decoded_bytes
        }

        fn read_batch(&self, idx: usize) -> exn::Result<RowVector, IoError> {
            self.cancel.store(true, Ordering::Release);
            Ok(self.batches[idx].clone())
        }
    }

    let source = goose_io::RangeTableSource::from_scan_query(
        "generated",
        "range",
        "start=0&stop=32768&step=1",
    )
    .unwrap();
    let sort = PhysicalPlan::Sort {
        input: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new(source.name(), source.schema().clone()),
        }),
        exprs: vec![SortExpr::new(col("range"), false, false)],
    };
    let agg = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        input: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new(source.name(), source.schema().clone()),
        }),
        mode: HashAggMode::Single,
        default_groups: vec![],
        default_key_positions: vec![],
        group_exprs: vec![col("range")],
        aggr_exprs: vec![count_star()],
        schema: Schema::new(vec![
            Field::new("range", DataType::Int64, false),
            Field::new("n", DataType::Int64, false),
        ]),
    };
    let catalog = HashMap::from([("generated".into(), Arc::new(source) as Arc<dyn TableSource>)]);
    let config = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_morsel_size(1024)
        .with_batch_size(256);
    for (plan, size, expected) in [
        (&sort, None, goose_ir::ErrorCode::Cancelled),
        (&agg, None, goose_ir::ErrorCode::Cancelled),
        (
            &agg,
            Some(1024 * 1024),
            goose_ir::ErrorCode::MemoryLimitExceeded,
        ),
    ] {
        let cancel = Arc::new(AtomicBool::new(false));
        let pool = MemoryPool::new(128 * 1024);
        let ctx = ExecutionContext::local(&config, &catalog)
            .with_shared_cancelled(cancel.clone())
            .with_spill_runtime(Arc::new(CancelOnSpillRead(cancel.clone(), size)))
            .with_memory_pool(pool.clone());
        let error = execute_physical_plan(plan, &ctx).unwrap_err();
        assert_eq!(error.code, expected, "{error}");
        assert_eq!(cancel.load(Ordering::Acquire), size.is_none());
        if std::ptr::eq(plan, &sort) {
            assert_eq!(error.message, "Sort cancelled");
        }
        assert_eq!(pool.reserved_bytes(), 0);
    }
}

#[test]
fn reversed_semi_join_falls_back_to_grace_spill_when_wide_keys_overflow() {
    use goose_vector::SpillRuntime;

    let dir = crate::common::TestDir::new("semi_reverse_grace_fallback");
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("txt", DataType::Utf8, false),
    ]);
    let probe_rows = 16usize;
    let build_rows = 8_192usize;
    let pad = "x".repeat(512);
    let small_schema = schema.clone().with_global_ids();
    let big_schema = schema.clone().with_global_ids();
    let wide_batch = |batch_schema: &Schema, rows: usize, distinct: usize| {
        let ids: Vec<_> = (0..rows as i64).map(ScalarValue::Int64).collect();
        let texts: Vec<_> = (0..rows)
            .map(|i| ScalarValue::Utf8(format!("{pad}_{:05}", i % distinct)))
            .collect();
        make_batch(batch_schema, vec![ids, texts])
    };
    let small_source = Arc::new(MemoryTableSource::new(
        "small",
        small_schema.clone(),
        vec![wide_batch(&small_schema, probe_rows, 16)],
    )) as Arc<dyn TableSource>;
    let big_source = Arc::new(MemoryTableSource::new(
        "big",
        big_schema.clone(),
        vec![wide_batch(&big_schema, build_rows, 10)],
    )) as Arc<dyn TableSource>;
    let catalog: HashMap<String, Arc<dyn TableSource>> =
        HashMap::from([("small".into(), small_source), ("big".into(), big_source)]);
    let config = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_batch_size(512)
        .with_memory_limit_bytes(Some(1_500 * 1024));
    let join = |join_type| LogicalPlan::Join {
        left: Box::new(LogicalPlan::Filter {
            input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                "small",
                small_schema.clone(),
            ))),
            predicate: goose_ir::col_ref(small_schema.field(0))
                .lt(goose_ir::lit(ScalarValue::Int64(10))),
        }),
        right: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
            "big",
            big_schema.clone(),
        ))),
        kind: goose_ir::JoinKind::Regular(join_type),
        condition: Some(
            goose_ir::col_ref(small_schema.field(1)).eq(goose_ir::col_ref(big_schema.field(1))),
        ),
        schema: small_schema.clone(),
    };
    // A semi join builds the ten preserved rows instead. An anti join keeps the
    // reversed membership build, which spills the wide keys of the larger input.
    for (join_type, rows) in [(JoinType::LeftSemi, 10), (JoinType::LeftAnti, 0)] {
        let plan = PhysicalPlanner::new(&config, &catalog)
            .plan(&join(join_type))
            .unwrap();
        let semi = join_type == JoinType::LeftSemi;
        assert_eq!(
            plan.display_tree().contains("RightSemi"),
            semi,
            "{}",
            plan.display_tree()
        );
        let pool = MemoryPool::new(1_500 * 1024);
        let runtime = Arc::new(goose_io::DiskSpillRuntime::new(dir.path()));
        let ctx = ExecutionContext::local(&config, &catalog)
            .with_memory_pool(Arc::clone(&pool))
            .with_spill_runtime(runtime.clone());
        let (batches, _) = execute_physical_plan(&plan, &ctx).unwrap();
        assert_eq!(
            batches.iter().map(RowVector::active_rows).sum::<usize>(),
            rows
        );
        assert_eq!(pool.reserved_bytes(), 0);
        assert_eq!(runtime.bytes_spilled() > 0, !semi);
    }
}

#[test]
fn multi_driver_pull_stream_bounds_inflight_channel_charge_to_one_batch() {
    use goose_vector::SpillRuntime;

    struct JoinSpill(goose_io::DiskSpillRuntime);
    impl SpillRuntime for JoinSpill {
        fn create_spill_file(
            &self,
            tag: &str,
        ) -> exn::Result<Box<dyn goose_vector::SpillFileWriter>, goose_vector::IoError> {
            assert!(
                tag.starts_with("grace_build") || tag.starts_with("grace_probe"),
                "streamed join wrote intermediate {tag}"
            );
            self.0.create_spill_file(tag)
        }
        fn bytes_spilled(&self) -> u64 {
            self.0.bytes_spilled()
        }
        fn files_created(&self) -> u64 {
            self.0.files_created()
        }
    }
    let dir = crate::common::TestDir::new("pull_4_driver_grace_bound");
    let left_schema = Schema::new(vec![
        Field::new("lk", DataType::Int64, false),
        Field::new("l_id", DataType::Int64, false),
    ])
    .with_global_ids();
    let right_schema = Schema::new(vec![
        Field::new("rk", DataType::Int64, false),
        Field::new("r_pad", DataType::Utf8, false),
    ])
    .with_global_ids();

    let right_rows = 24_000usize;
    let left_rows = 32_768usize;
    let pad = "p".repeat(52);

    let make_right = || {
        let mut out = Vec::new();
        let chunk = 4_096usize;
        for start in (0..right_rows).step_by(chunk) {
            let len = (right_rows - start).min(chunk);
            let keys: Vec<_> = (start..start + len)
                .map(|i| ScalarValue::Int64(i as i64))
                .collect();
            let pads: Vec<_> = (start..start + len)
                .map(|i| ScalarValue::Utf8(format!("{pad}_{i:05}")))
                .collect();
            out.push(
                RowVector::new_with_rows(
                    Arc::new(right_schema.clone()),
                    vec![
                        Vector::from_scalars(&DataType::Int64, &keys).unwrap(),
                        Vector::from_scalars(&DataType::Utf8, &pads).unwrap(),
                    ],
                    len,
                )
                .unwrap(),
            );
        }
        out
    };
    let make_left = || {
        let mut out = Vec::new();
        let chunk = 4_096usize;
        for start in (0..left_rows).step_by(chunk) {
            let len = (left_rows - start).min(chunk);
            let keys: Vec<_> = (start..start + len)
                .map(|i| ScalarValue::Int64((i % right_rows) as i64))
                .collect();
            let ids: Vec<_> = (start..start + len)
                .map(|i| ScalarValue::Int64(i as i64))
                .collect();
            out.push(
                RowVector::new_with_rows(
                    Arc::new(left_schema.clone()),
                    vec![
                        Vector::from_scalars(&DataType::Int64, &keys).unwrap(),
                        Vector::from_scalars(&DataType::Int64, &ids).unwrap(),
                    ],
                    len,
                )
                .unwrap(),
            );
        }
        out
    };

    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([
        (
            "l".into(),
            Arc::new(MemoryTableSource::new(
                "l",
                left_schema.clone(),
                make_left(),
            )) as Arc<dyn TableSource>,
        ),
        (
            "r".into(),
            Arc::new(MemoryTableSource::new(
                "r",
                right_schema.clone(),
                make_right(),
            )) as Arc<dyn TableSource>,
        ),
    ]);
    let joined_schema = left_schema.merge(&right_schema);
    let lk_col = goose_ir::col_ref(left_schema.field(0));
    let rk_col = goose_ir::col_ref(right_schema.field(0));
    let limit = 1024 * 1024;
    let config = ExecutionConfig::default()
        .with_num_drivers(4)
        .with_batch_size(4_096)
        .with_morsel_size(4_096)
        .with_memory_limit_bytes(Some(limit));
    let join = LogicalPlan::Join {
        left: Box::new(LogicalPlan::TableScan(TableScanSpec::new("l", left_schema))),
        right: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
            "r",
            right_schema,
        ))),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(lk_col.eq(rk_col)),
        schema: joined_schema,
    };
    let plan = PhysicalPlanner::new(&config, &catalog).plan(&join).unwrap();
    let pool = MemoryPool::new(limit);
    let runtime = Arc::new(JoinSpill(goose_io::DiskSpillRuntime::new(dir.path())));
    let ctx = ExecutionContext::local(&config, &catalog)
        .with_memory_pool(Arc::clone(&pool))
        .with_spill_runtime(runtime.clone());

    let mut total_rows = 0usize;
    let mut stream = execute_physical_plan_stream(&plan, &ctx).unwrap();
    for (batch_idx, result) in stream.by_ref().enumerate() {
        let batch = result.unwrap().compact();
        if batch_idx < 4 {
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        total_rows += batch.num_rows;
    }
    assert_eq!(total_rows, left_rows);
    let join = stream.profile().unwrap().root.as_ref().unwrap();
    assert!(
        join.children[0]
            .rf_meta
            .applied_producer_join_ids
            .contains(&join.rf_meta.join_id),
        "{join:?}"
    );
    assert!(runtime.bytes_spilled() > 0 && runtime.files_created() > 0);
    assert!(pool.peak_bytes() <= limit);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn grace_releases_partition_memory_before_next_build_and_sort() {
    use goose_vector::SpillRuntime;

    for limit in [1 << 20, 64 << 20] {
        let dir = crate::common::TestDir::new("grace_chained_sort");
        let config = ExecutionConfig::default()
            .with_num_drivers(4)
            .with_batch_size(128)
            .with_morsel_size(256)
            .with_memory_limit_bytes(Some(limit));
        let mut catalog = HashMap::new();
        let mut source = |key: &str, count: usize, width: usize| {
            let schema = Schema::new(vec![
                Field::new(key, DataType::Int64, false),
                Field::new(format!("{key}_pad"), DataType::Utf8, false),
            ]);
            let pad = "p".repeat(width);
            let batches = (0..count)
                .step_by(128)
                .map(|start| {
                    let rows = start..(start + 128).min(count);
                    make_batch(
                        &schema,
                        vec![
                            rows.clone().map(|i| ScalarValue::Int64(i as i64)).collect(),
                            rows.map(|i| ScalarValue::Utf8(format!("{pad}{i}")))
                                .collect(),
                        ],
                    )
                })
                .collect();
            catalog.insert(
                key.to_owned(),
                Arc::new(MemoryTableSource::new(key, schema.clone(), batches))
                    as Arc<dyn TableSource>,
            );
            PhysicalPlan::Scan {
                spec: TableScanSpec::new(key, schema),
            }
        };
        let probe = source("p", 1024, 8);
        let big = source("a", 8192, limit / 6144);
        let upper = source("b", 4096, limit / 5500);
        let join = |left: PhysicalPlan, right: PhysicalPlan, key| {
            let schema = Schema::new(
                left.schema()
                    .fields()
                    .iter()
                    .chain(right.schema().fields())
                    .cloned()
                    .collect(),
            );
            PhysicalPlan::HashJoin {
                left: Box::new(left),
                right: Box::new(right),
                join_type: JoinType::Inner,
                build_side: Default::default(),
                on: vec![(col("p"), col(key))],
                filter: None,
                null_equals_null: vec![],
                output_projection: None,
                schema,
            }
        };
        let plan = PhysicalPlan::Sort {
            input: Box::new(join(join(probe, big, "a"), upper, "b")),
            exprs: vec![SortExpr::new(col("p"), false, false)],
        };
        let pool = MemoryPool::new(limit);
        let runtime = Arc::new(goose_io::DiskSpillRuntime::new(dir.path()));
        let ctx = ExecutionContext::local(&config, &catalog)
            .with_memory_pool(pool.clone())
            .with_spill_runtime(runtime.clone());
        let mut ids = Vec::new();
        for batch in execute_physical_plan_stream(&plan, &ctx).unwrap() {
            let batch = batch.unwrap().compact();
            for row in 0..batch.num_rows {
                ids.push(batch.columns[0].get_scalar(row));
            }
        }
        let expected: Vec<_> = (0..1024).rev().map(ScalarValue::Int64).collect();
        assert_eq!(ids, expected);
        assert!(runtime.bytes_spilled() > 0);
        assert!(pool.peak_bytes() <= limit);
        assert_eq!(pool.reserved_bytes(), 0);
    }
}

#[test]
fn streaming_partial_hashagg_flushes_under_tight_pool_and_merges_exactly() {
    const GROUPS: i64 = 12_000;
    const INPUT_ROWS: i64 = GROUPS * 3;
    const LIMIT: usize = 128 * 1024;
    let input = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]);
    let output = Schema::new(vec![
        input.field(0).clone(),
        Field::new("total", DataType::Int64, true),
        Field::new("cnt", DataType::Int64, false),
    ]);
    let partial_schema = Schema::new(vec![
        input.field(0).clone(),
        Field::new("__sum_lo_0", DataType::Int64, true),
        Field::new("__sum_hi_0", DataType::Int64, true),
        output.field(2).clone(),
    ]);
    let mut batches: Vec<_> = (0..INPUT_ROWS)
        .step_by(256)
        .map(|start| {
            let end = (start + 256).min(INPUT_ROWS);
            let keys = (start..end)
                .map(|i| ScalarValue::Int64(i % GROUPS))
                .collect::<Vec<_>>();
            let vals = (start..end).map(ScalarValue::Int64).collect::<Vec<_>>();
            make_batch(&input, vec![keys, vals])
        })
        .collect();
    let second = batches.split_off(batches.len() / 2);
    let mut catalog = memory_catalog("first", &input, batches);
    catalog.extend(memory_catalog("second", &input, second));
    let agg_plan = |mode, name, input_schema, schema| PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        input: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new(name, input_schema),
        }),
        group_exprs: vec![col("k")],
        aggr_exprs: vec![sum(col("v")), count_star()],
        default_groups: vec![],
        default_key_positions: vec![],
        mode,
        schema,
    };
    let mut partial = agg_plan(
        HashAggMode::Partial,
        "first",
        input.clone(),
        partial_schema.clone(),
    );
    let PhysicalPlan::HashAgg { input: child, .. } = &mut partial else {
        unreachable!()
    };
    **child = PhysicalPlan::Union {
        inputs: ["first", "second"]
            .into_iter()
            .map(|name| PhysicalPlan::Scan {
                spec: TableScanSpec::new(name, input.clone()),
            })
            .collect(),
        schema: input,
    };
    let config = ExecutionConfig::default()
        .with_num_drivers(3)
        .with_morsel_size(1024)
        .with_batch_size(256);
    let pool = MemoryPool::new(LIMIT);
    let ctx = ExecutionContext::local(&config, &catalog).with_memory_pool(Arc::clone(&pool));
    let err = execute_physical_plan(&partial, &ctx).unwrap_err();
    assert_eq!(err.code, goose_ir::ErrorCode::MemoryLimitExceeded);
    assert_eq!(pool.reserved_bytes(), 0);

    let dir = crate::common::TestDir::new("bounded_partial");
    let scratch = ExecutionContext::local(&config, &catalog)
        .with_memory_pool(Arc::clone(&pool))
        .with_spill_runtime(Arc::new(goose_io::DiskSpillRuntime::new(dir.path())));
    let collect_partial = |ctx: &ExecutionContext<'_>| {
        let mut stream = execute_physical_plan_stream(&partial, ctx).unwrap();
        let flushed: Vec<_> = stream.by_ref().map(Result::unwrap).collect();
        let profile = stream.profile().unwrap();
        let root = profile.root.as_ref().unwrap();
        assert_eq!(
            root.kind,
            ProfileOperatorKind::HashAgg(ProfileHashAggMode::Partial)
        );
        assert!(root.operator.contains("StreamingPartial"));
        assert_eq!(root.metrics.rows_in, INPUT_ROWS as u64);
        assert!(root.metrics.rows_out > GROUPS as u64);
        assert_eq!(
            root.metrics.rows_out,
            flushed.iter().map(|b| b.num_rows as u64).sum::<u64>()
        );
        assert_eq!(profile.spilled_bytes, 0);
        assert!(profile.peak_memory_bytes <= LIMIT as u64);
        assert_eq!(pool.reserved_bytes(), 0);

        flushed
    };
    drop(collect_partial(&ctx));
    let flushed = collect_partial(&scratch);

    let catalog = memory_catalog("partial", &partial_schema, flushed);
    let final_plan = agg_plan(HashAggMode::Final, "partial", partial_schema, output);
    let final_pool = MemoryPool::new(4 * 1024 * 1024);
    let final_ctx =
        ExecutionContext::local(&config, &catalog).with_memory_pool(Arc::clone(&final_pool));
    let (batches, _) = execute_physical_plan(&final_plan, &final_ctx).unwrap();
    let mut rows = batches
        .iter()
        .flat_map(|b| (0..b.num_rows).map(|i| b.get_row(i)))
        .collect::<Vec<_>>();
    rows.sort_unstable();
    assert_eq!(rows.len(), GROUPS as usize);
    for (key, row) in rows.iter().enumerate() {
        let key = key as i64;
        assert_eq!(
            row,
            &[
                ScalarValue::Int64(key),
                ScalarValue::Int64(3 * key + 3 * GROUPS),
                ScalarValue::Int64(3),
            ]
        );
    }
    assert_eq!(final_pool.reserved_bytes(), 0);
}

fn global_partial_agg(
    rows: Vec<Vec<ScalarValue>>,
    aggr_exprs: Vec<goose_ir::Expr>,
    schema: Schema,
) -> PhysicalPlan {
    let global_input = Schema::new(vec![Field::new("value", DataType::Utf8, false)]);
    PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        input: Box::new(PhysicalPlan::Values {
            schema: global_input,
            rows,
        }),
        group_exprs: vec![],
        aggr_exprs,
        default_groups: vec![],
        default_key_positions: vec![],
        mode: HashAggMode::Partial,
        schema,
    }
}

#[test]
fn streaming_partial_hashagg_returns_count_zero_for_empty_global_input() {
    let cfg = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_batch_size(1);
    let pool = MemoryPool::new(32 * 1024);
    let catalog = HashMap::new();
    let ctx = ExecutionContext::local(&cfg, &catalog).with_memory_pool(Arc::clone(&pool));
    let count_schema = Schema::new(vec![Field::new("cnt", DataType::Int64, false)]);
    let empty = global_partial_agg(vec![], vec![count_star()], count_schema);
    let mut stream = execute_physical_plan_stream(&empty, &ctx).unwrap();
    assert_eq!(
        stream.next().unwrap().unwrap().get_row(0),
        vec![ScalarValue::Int64(0)]
    );
    assert!(stream.next().is_none());
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn streaming_partial_hashagg_rejects_indivisible_state_and_releases_memory() {
    let cfg = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_batch_size(1);
    let pool = MemoryPool::new(32 * 1024);
    let catalog = HashMap::new();
    let ctx = ExecutionContext::local(&cfg, &catalog).with_memory_pool(Arc::clone(&pool));
    let string_agg = goose_ir::Expr::Aggregate {
        func: goose_ir::AggFunc::StringAgg,
        args: vec![col("value"), goose_ir::lit("x".repeat(12 * 1024))],

        order_by: Vec::new(),
        distinct: false,
        filter: None,
        data_type: DataType::Utf8,
        ignore_nulls: false,
        limit: None,
    };
    let large = global_partial_agg(
        vec![vec![ScalarValue::Utf8("y".repeat(12 * 1024))]],
        vec![string_agg],
        Schema::new(vec![
            Field::new("combined", DataType::Utf8, true),
            Field::new("__agg_sep_0", DataType::Utf8, true),
        ]),
    );
    let mut stream = execute_physical_plan_stream(&large, &ctx).unwrap();
    let err = stream.next().unwrap().unwrap_err();
    assert_eq!(err.code, goose_ir::ErrorCode::MemoryLimitExceeded);
    assert!(err.message.contains("HashAggStreamingPartial"), "{err}");
    assert!(stream.next().is_none());
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn streaming_partial_hashagg_retries_dense_and_sparse_single_key_batches() {
    // COUNT reduces into a single group in the tile frame. A Boolean MAX
    // also exercises the batch reducer, where dense group IDs alone need
    // 16 KiB and the consumer must retry with smaller slices.
    const LIMIT: usize = 12 * 1024;
    const ROWS: usize = 4096;

    let schema = Schema::new(vec![
        Field::new("k", DataType::Int32, false),
        Field::new("keep", DataType::Boolean, false),
    ]);
    let config = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_batch_size(ROWS);
    for (sparse, batch_reducer) in [(false, false), (true, false), (false, true), (true, true)] {
        let mut fields = vec![
            schema.field(0).clone(),
            Field::new("count", DataType::Int64, false),
        ];
        let mut aggr_exprs = vec![count_star()];
        if batch_reducer {
            fields.push(Field::new("present", DataType::Boolean, true));
            aggr_exprs.push(goose_ir::max(goose_ir::lit(true)));
        }
        // Project the constant key so the input itself fits below the scratch budget.
        let values = PhysicalPlan::Project {
            input: Box::new(PhysicalPlan::Values {
                schema: Schema::new(vec![schema.field(1).clone()]),
                rows: (0..ROWS)
                    .map(|row| vec![ScalarValue::Boolean(row == ROWS - 1)])
                    .collect(),
            }),
            exprs: vec![goose_ir::lit(7i32), col("keep")],
            schema: schema.clone(),
        };
        let input = if sparse {
            PhysicalPlan::Filter {
                input: Box::new(values),
                predicate: col("keep"),
            }
        } else {
            values
        };
        let partial = PhysicalPlan::HashAgg {
            grouping_plan: Default::default(),
            input: Box::new(input),
            group_exprs: vec![col("k")],
            aggr_exprs,
            default_groups: Vec::new(),
            default_key_positions: Vec::new(),
            mode: HashAggMode::Partial,
            schema: Schema::new(fields),
        };

        let catalog = HashMap::new();
        let pool = MemoryPool::new(LIMIT);
        let ctx = ExecutionContext::local(&config, &catalog).with_memory_pool(Arc::clone(&pool));
        let mut stream = execute_physical_plan_stream(&partial, &ctx).unwrap();
        let counts: Vec<_> = stream
            .by_ref()
            .map(Result::unwrap)
            .flat_map(|batch| {
                (0..batch.num_rows).map(move |row| match batch.get_row(row).as_slice() {
                    [ScalarValue::Int32(7), ScalarValue::Int64(count)] if !batch_reducer => {
                        *count as usize
                    }
                    [
                        ScalarValue::Int32(7),
                        ScalarValue::Int64(count),
                        ScalarValue::Boolean(true),
                    ] if batch_reducer => *count as usize,
                    other => panic!("unexpected partial hash aggregate row: {other:?}"),
                })
            })
            .collect();
        assert_eq!(counts.iter().sum::<usize>(), if sparse { 1 } else { ROWS });
        assert_eq!(counts.len() > 1, batch_reducer && !sparse, "{counts:?}");
        assert!(stream.profile().unwrap().peak_memory_bytes <= LIMIT as u64);
        assert_eq!(pool.reserved_bytes(), 0);
    }
}

#[test]
fn streaming_partial_string_agg_retries_large_batches_and_merges_in_input_order() {
    use std::fmt::Write;

    const LIMIT: usize = 32 * 1024;
    let input = Schema::new(vec![
        Field::new("value", DataType::Utf8, false),
        Field::new("separator", DataType::Utf8, false),
    ]);
    let values: Vec<_> = (0..21)
        .map(|i| format!("{i:02}:{}", "x".repeat(797)))
        .collect();
    let separators: Vec<_> = (0..21).map(|i| format!("|{i:02}|")).collect();
    let batches = [0..3, 3..21]
        .iter()
        .map(|range| {
            let columns = [&values[range.clone()], &separators[range.clone()]]
                .into_iter()
                .map(|strings| {
                    let scalars = strings
                        .iter()
                        .cloned()
                        .map(ScalarValue::Utf8)
                        .collect::<Vec<_>>();
                    Vector::from_scalars(&DataType::Utf8, &scalars).unwrap()
                })
                .collect();
            RowVector::new(Arc::new(input.clone()), columns).unwrap()
        })
        .collect();
    let catalog = memory_catalog("strings", &input, batches);

    let string_agg = goose_ir::Expr::Aggregate {
        func: goose_ir::AggFunc::StringAgg,
        args: vec![col("value"), col("separator")],

        order_by: Vec::new(),
        distinct: false,
        filter: None,
        data_type: DataType::Utf8,
        ignore_nulls: false,
        limit: None,
    };
    let agg_plan = |mode, name, schema, output| PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        input: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new(name, schema),
        }),
        group_exprs: Vec::new(),
        aggr_exprs: vec![string_agg.clone()],
        default_groups: Vec::new(),
        default_key_positions: Vec::new(),
        mode,
        schema: output,
    };
    let partial_schema = Schema::new(vec![
        Field::new("combined", DataType::Utf8, true),
        Field::new("__agg_sep_0", DataType::Utf8, true),
    ]);
    let partial = agg_plan(
        HashAggMode::Partial,
        "strings",
        input,
        partial_schema.clone(),
    );
    let config = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_batch_size(4096);
    let pool = MemoryPool::new(LIMIT);
    let ctx = ExecutionContext::local(&config, &catalog).with_memory_pool(Arc::clone(&pool));
    let mut stream = execute_physical_plan_stream(&partial, &ctx).unwrap();
    let fragments: Vec<_> = stream.by_ref().map(Result::unwrap).collect();
    assert!(
        fragments.len() >= 3,
        "the new batch must emit multiple partials"
    );
    let first = fragments[0].get_row(0);
    assert_eq!(first[1], ScalarValue::Utf8(separators[0].clone()));
    assert_eq!(
        first[0],
        ScalarValue::Utf8(format!(
            "{}{}{}{}{}",
            values[0], separators[1], values[1], separators[2], values[2]
        ))
    );
    assert!(stream.profile().unwrap().peak_memory_bytes <= LIMIT as u64);
    assert_eq!(pool.reserved_bytes(), 0);

    let catalog = memory_catalog("partial_strings", &partial_schema, fragments);
    let final_plan = agg_plan(
        HashAggMode::Final,
        "partial_strings",
        partial_schema,
        Schema::new(vec![Field::new("combined", DataType::Utf8, true)]),
    );
    let final_ctx = ExecutionContext::local(&config, &catalog);
    let (result, _) = execute_physical_plan(&final_plan, &final_ctx).unwrap();

    let mut expected = values[0].clone();
    for (value, separator) in values.iter().zip(&separators).skip(1) {
        write!(expected, "{separator}{value}").unwrap();
    }
    assert_eq!(result[0].get_row(0), [ScalarValue::Utf8(expected)]);
}

#[test]
fn streaming_partial_approx_distinct_avoids_over_budget_dense_sketches() {
    // Admit two 16 KiB input slabs while keeping the dense 64 KiB sketch over budget.
    const LIMIT: usize = 40 * 1024;
    const BATCH_ROWS: i16 = 6400;
    const FIRST_DISTINCT: i16 = 128;

    let input = Schema::new(vec![Field::new("value", DataType::Int16, false)]);
    let partial_schema = Schema::new(vec![Field::new("sketch", DataType::Variant, true)]);
    let aggregate = |input, mode, schema| PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        input: Box::new(input),
        group_exprs: Vec::new(),
        aggr_exprs: vec![goose_ir::Expr::Aggregate {
            func: goose_ir::AggFunc::ApproxCountDistinct,
            args: vec![col("value"), goose_ir::lit(0.0040625_f64)],

            order_by: Vec::new(),
            distinct: false,
            filter: None,
            data_type: DataType::Int64,
            ignore_nulls: false,
            limit: None,
        }],
        default_groups: Vec::new(),
        default_key_positions: Vec::new(),
        mode,
        schema,
    };
    // The first batch stays sparse, while the next would promote to 65,536 registers.
    let partial = aggregate(
        PhysicalPlan::Values {
            schema: input,
            rows: (0..BATCH_ROWS)
                .map(|row| vec![ScalarValue::Int16(row % FIRST_DISTINCT)])
                .chain(
                    (FIRST_DISTINCT..FIRST_DISTINCT + BATCH_ROWS)
                        .map(|row| vec![ScalarValue::Int16(row)]),
                )
                .collect(),
        },
        HashAggMode::Partial,
        partial_schema.clone(),
    );
    let config = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_batch_size(BATCH_ROWS as usize);
    let catalog = HashMap::new();
    let pool = MemoryPool::new(LIMIT);
    let ctx = ExecutionContext::local(&config, &catalog).with_memory_pool(Arc::clone(&pool));
    let mut stream = execute_physical_plan_stream(&partial, &ctx).unwrap();
    let fragments: Vec<_> = stream.by_ref().map(Result::unwrap).collect();
    assert!(fragments.len() > 2, "the growing sketch must be split");
    assert!(stream.profile().unwrap().peak_memory_bytes <= LIMIT as u64);
    assert_eq!(pool.reserved_bytes(), 0);

    let catalog = memory_catalog("sketches", &partial_schema, fragments);
    let final_plan = aggregate(
        PhysicalPlan::Scan {
            spec: TableScanSpec::new("sketches", partial_schema),
        },
        HashAggMode::Final,
        Schema::new(vec![Field::new("estimate", DataType::Int64, false)]),
    );
    let final_ctx = ExecutionContext::local(&config, &catalog);
    let (result, _) = execute_physical_plan(&final_plan, &final_ctx).unwrap();
    let row = result[0].get_row(0);
    let [ScalarValue::Int64(estimate)] = row.as_slice() else {
        panic!("unexpected distinct estimate: {row:?}");
    };
    let expected = i64::from(BATCH_ROWS + FIRST_DISTINCT);
    assert!(estimate.abs_diff(expected) <= expected as u64 / 50);
}

#[test]
fn one_large_scan_lends_unread_ranges_and_limits_retain_one_owner() {
    const ROWS: usize = 4096;
    let schema = Schema::new(vec![Field::new("k", DataType::Int64, false)]);
    let catalog = memory_catalog(
        "ranges",
        &schema,
        vec![make_batch(
            &schema,
            vec![(0..ROWS).map(|v| ScalarValue::Int64(v as i64)).collect()],
        )],
    );
    let source = &catalog["ranges"];
    let (empty, _) = source
        .plan_morsels(goose_vector::ScanPlanRequest::new(Some(&[]), &[], ROWS))
        .unwrap();
    assert_eq!(source.scan_tail_rows(&empty[0]), 0);
    assert!(source.split_scan_tail(&empty[0], 0).unwrap().is_none());
    let (singles, _) = source
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 1))
        .unwrap();
    assert!(source.split_scan_tail(&singles[0], 0).unwrap().is_none());
    let mut cfg = ExecutionConfig::default()
        .with_num_drivers(4)
        .with_batch_size(128)
        .with_morsel_size(65536);
    cfg.scan_byte_budget =
        goose_vector::ScanByteBudget::tracked_for_host(goose_ir::GlobalContext::current(), None);
    let scan = PhysicalPlan::Scan {
        spec: TableScanSpec::new("ranges", schema),
    };
    let plan = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        input: Box::new(scan.clone()),
        group_exprs: vec![],
        aggr_exprs: vec![sum(col("k"))],
        default_groups: vec![],
        default_key_positions: vec![],
        mode: HashAggMode::Single,
        schema: Schema::new(vec![Field::new("total", DataType::Int64, true)]),
    };
    let pool = MemoryPool::new(2 << 20);
    let ctx = ExecutionContext::local(&cfg, &catalog).with_memory_pool(pool.clone());
    let (result, _) = execute_physical_plan(&plan, &ctx).unwrap();
    assert_eq!(
        result[0].get_row(0),
        [ScalarValue::Int64((ROWS * (ROWS - 1) / 2) as i64)]
    );
    let (planned, completed, rows, _) = cfg.scan_byte_budget.progress().unwrap();
    assert!(planned >= 4, "only {planned} ranges");
    assert_eq!((completed, rows), (planned, ROWS as u64));
    assert_eq!(pool.reserved_bytes(), 0);
    cfg.scan_byte_budget.reset_progress();
    let limited = PhysicalPlan::Limit {
        input: Box::new(scan),
        skip: 0,
        fetch: Some(2),
    };
    let (result, _) = execute_physical_plan(&limited, &ctx).unwrap();
    assert_eq!(result[0].get_row(0), [ScalarValue::Int64(0)]);
    assert_eq!(result[0].get_row(1), [ScalarValue::Int64(1)]);
    assert_eq!(cfg.scan_byte_budget.progress().unwrap().0, 1);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn abandoned_tail_queues_stop_peers_and_release_prepaid_memory() {
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    use goose_vector::IoError;
    use goose_vector::IoMorsel;
    use goose_vector::ScanPlanStats;

    #[derive(Clone, Copy)]
    enum Failure {
        Error,
        Panic,
        Cancel,
    }
    struct FailingSource {
        inner: MemoryTableSource,
        mode: Failure,
        failed: AtomicBool,
        cancelled: Arc<AtomicBool>,
    }
    impl TableSource for FailingSource {
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }
        fn name(&self) -> &str {
            self.inner.name()
        }
        fn schema(&self) -> &Schema {
            self.inner.schema()
        }
        fn estimated_size_bytes(&self) -> Option<u64> {
            self.inner.estimated_size_bytes()
        }
        fn plan_morsels(
            &self,
            req: goose_vector::ScanPlanRequest<'_>,
        ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
            self.inner.plan_morsels(req)
        }
        fn scan_tail_rows(&self, m: &IoMorsel) -> usize {
            self.inner.scan_tail_rows(m)
        }
        fn split_scan_tail(
            &self,
            m: &IoMorsel,
            n: usize,
        ) -> exn::Result<Option<(IoMorsel, IoMorsel)>, IoError> {
            // The original has already published a paid suffix. A panic here also
            // interrupts the current claim before its ordinary publication epilogue.
            if m.estimated_rows() == 2048 && !self.failed.swap(true, Ordering::AcqRel) {
                match self.mode {
                    Failure::Error => exn::bail!(IoError::internal("forced tail error")),
                    Failure::Panic => panic!("forced tail panic"),
                    Failure::Cancel => self.cancelled.store(true, Ordering::Release),
                }
            }
            self.inner.split_scan_tail(m, n)
        }
        fn read_morsel(&self, m: &IoMorsel, n: usize) -> exn::Result<Vec<RowVector>, IoError> {
            self.inner.read_morsel(m, n)
        }
    }
    for mode in [Failure::Error, Failure::Panic, Failure::Cancel] {
        let (done, receiver) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let schema = Schema::new(vec![Field::new("k", DataType::Int64, false)]);
            let cancelled = Arc::new(AtomicBool::new(false));
            let batch = make_batch(&schema, vec![(0..4096).map(ScalarValue::Int64).collect()]);
            let source = Arc::new(FailingSource {
                inner: MemoryTableSource::new("t", schema.clone(), vec![batch]),
                mode,
                failed: AtomicBool::new(false),
                cancelled: cancelled.clone(),
            });
            let catalog =
                HashMap::from([("t".to_string(), source.clone() as Arc<dyn TableSource>)]);
            let plan = PhysicalPlan::HashAgg {
                grouping_plan: Default::default(),
                input: Box::new(PhysicalPlan::Scan {
                    spec: TableScanSpec::new("t", schema),
                }),
                group_exprs: vec![],
                aggr_exprs: vec![sum(col("k"))],
                default_groups: vec![],
                default_key_positions: vec![],
                mode: HashAggMode::Single,
                schema: Schema::new(vec![Field::new("sum", DataType::Int64, true)]),
            };
            let cfg = ExecutionConfig::default()
                .with_num_drivers(4)
                .with_batch_size(128)
                .with_morsel_size(8192);
            let pool = MemoryPool::new(2 << 20);
            let ctx = ExecutionContext::local(&cfg, &catalog)
                .with_memory_pool(pool.clone())
                .with_cancelled(&cancelled);
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                execute_physical_plan(&plan, &ctx)
            }));
            match mode {
                Failure::Error => assert!(
                    result
                        .unwrap()
                        .unwrap_err()
                        .message
                        .contains("forced tail error")
                ),
                Failure::Panic => assert!(result.is_err()),
                Failure::Cancel => assert_eq!(
                    result.unwrap().unwrap_err().code,
                    goose_ir::ErrorCode::Cancelled
                ),
            }
            assert!(source.failed.load(Ordering::Acquire));
            assert_eq!(pool.reserved_bytes(), 0);
            done.send(()).unwrap();
        });
        receiver
            .recv_timeout(Duration::from_secs(10))
            .expect("scan drivers did not terminate");
    }
}

#[test]
fn centered_int_stddev_partial_spills_under_tight_pool_and_matches_exact() {
    use goose_ir::AggFunc;
    use goose_ir::Expr;

    const GROUPS: i64 = 8_000;
    const BASE: i64 = 1_i64 << 54;
    const LIMIT: usize = 192 * 1024;
    let input = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, true),
    ]);
    let stddev_expr = Expr::Aggregate {
        func: AggFunc::StddevSampCentered,
        args: vec![col("v")],
        distinct: false,
        filter: None,
        order_by: vec![],
        data_type: DataType::Float64,
        ignore_nulls: false,
        limit: None,
    };
    let output = Schema::new(vec![
        input.field(0).clone(),
        Field::new("dev", DataType::Float64, true),
    ]);
    // Four interleaved passes so every group spans multiple batches:
    // - k = 0: all NULLs (n = 0) -> NULL
    // - k = 1: single non-null + 3 NULLs (n = 1) -> NULL
    // - k >= 2: four values BASE + [0, 2, 4, 6] -> exact sample stddev = sqrt(20 / 3)
    let mut batches = Vec::new();
    for pass in 0..4_i64 {
        for start in (0..GROUPS).step_by(512) {
            let end = (start + 512).min(GROUPS);
            let keys = (start..end).map(ScalarValue::Int64).collect::<Vec<_>>();
            let vals = (start..end)
                .map(|k| match (k, pass) {
                    (0, _) => ScalarValue::Null(DataType::Int64),
                    (1, 0) => ScalarValue::Int64(BASE),
                    (1, _) => ScalarValue::Null(DataType::Int64),
                    _ => ScalarValue::Int64(BASE + pass * 2),
                })
                .collect::<Vec<_>>();
            batches.push(make_batch(&input, vec![keys, vals]));
        }
    }
    let catalog = memory_catalog("t", &input, batches);
    let plan = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        input: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("t", input.clone()),
        }),
        group_exprs: vec![col("k")],
        aggr_exprs: vec![stddev_expr],
        default_groups: vec![],
        default_key_positions: vec![],
        mode: HashAggMode::Single,
        schema: output,
    };
    let config = ExecutionConfig::default()
        .with_num_drivers(3)
        .with_morsel_size(1024)
        .with_batch_size(256);
    let dir = crate::common::TestDir::new("centered_int_stddev_spill");
    let pool = MemoryPool::new(LIMIT);
    let ctx = ExecutionContext::local(&config, &catalog)
        .with_memory_pool(Arc::clone(&pool))
        .with_spill_runtime(Arc::new(goose_io::DiskSpillRuntime::new(dir.path())));
    let mut stream = execute_physical_plan_stream(&plan, &ctx).unwrap();
    let res: Vec<_> = stream.by_ref().map(Result::unwrap).collect();
    assert!(
        stream.profile().unwrap().spilled_bytes > 0,
        "tight memory pool must spill 4-column centered stddev partial state to disk"
    );
    assert_eq!(pool.reserved_bytes(), 0);

    let mut rows: Vec<_> = res
        .iter()
        .flat_map(|b| {
            (0..b.num_rows).map(|r| (b.column(0).get_scalar(r), b.column(1).get_scalar(r)))
        })
        .collect();
    rows.sort_by_key(|(k, _)| k.as_integer().unwrap());
    assert_eq!(rows.len(), GROUPS as usize);
    // Three drivers and the spill replay merge each group's partial moments in an arbitrary
    // order. Enumerating every split of BASE + [0, 2, 4, 6] into ordered partial states and
    // every merge order yields sqrt(20 / 3) or its lower neighbour, never further.
    let merge_order = Comparison::Ulp {
        max: 1,
        justification: "centered STDDEV_SAMP merges partial moments from three drivers and \
                        spilled partitions in arbitrary order; every order of these four \
                        values ends within one ULP of sqrt(20 / 3)",
    };
    let expected = ScalarValue::Float64((20.0_f64 / 3.0).sqrt());
    for (k, val) in rows {
        let key = k.as_integer().unwrap();
        let (want, comparison) = match key {
            0 | 1 => (ScalarValue::Null(DataType::Float64), Comparison::Exact),
            _ => (expected.clone(), merge_order),
        };
        if let Err(err) = compare_values(&want, &val, comparison, FloatIdentity::Sql) {
            panic!("key {key}: {err}");
        }
    }
}

#[test]
fn sequential_union_keeps_groups_across_an_affordable_join() {
    use goose_vector::SpillRuntime;

    let mut catalog = HashMap::new();
    let mut scan = |name: &str, key: &str, keys: std::ops::Range<i64>| {
        let schema = Schema::new(vec![Field::new(key, DataType::Int64, false)]);
        let batch = make_batch(&schema, vec![keys.map(ScalarValue::Int64).collect()]);
        catalog.extend(memory_catalog(name, &schema, vec![batch]));
        PhysicalPlan::Scan {
            spec: TableScanSpec::new(name, schema),
        }
    };
    let first = scan("first", "k", 0..512);
    let schema = first.schema();
    let next = PhysicalPlan::HashJoin {
        left: Box::new(scan("second", "k", 256..1024)),
        right: Box::new(scan("keep", "id", 0..768)),
        join_type: JoinType::LeftSemi,
        build_side: Default::default(),
        on: vec![(col("k"), col("id"))],
        filter: None,
        null_equals_null: vec![],
        output_projection: None,
        schema: schema.clone(),
    };
    let plan = PhysicalPlan::Distinct {
        input: Box::new(PhysicalPlan::Union {
            inputs: vec![first, next],
            schema,
        }),
        partial: false,
    };
    // One driver forces serial branches independently of host parallelism.
    let config = ExecutionConfig::default().with_num_drivers(1);
    for (budget_mib, expect_spill) in [(512, false), (16, true)] {
        let dir = crate::common::TestDir::new("serial_union_join");
        let runtime = Arc::new(goose_io::DiskSpillRuntime::new(dir.path()));
        let pool = MemoryPool::new(budget_mib << 20);
        let ctx = ExecutionContext::local(&config, &catalog)
            .with_memory_pool(pool.clone())
            .with_spill_runtime(runtime.clone());
        let (batches, _) = execute_physical_plan(&plan, &ctx).unwrap();
        let mut rows: Vec<_> = batches
            .iter()
            .flat_map(|b| (0..b.num_rows).map(|i| b.get_row(i)))
            .collect();
        rows.sort_unstable();
        assert_eq!(
            rows,
            (0..768)
                .map(|i| vec![ScalarValue::Int64(i)])
                .collect::<Vec<_>>()
        );
        assert_eq!(runtime.bytes_spilled() > 0, expect_spill);
        assert_eq!(pool.reserved_bytes(), 0);
    }
}

#[test]
fn merge_minimum_workspace_pre_reserves_before_reading_run() {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use goose_vector::IoError;
    use goose_vector::SpillFileReader;
    use goose_vector::SpillFileWriter;
    use goose_vector::SpillRuntime;

    struct CountingReader {
        inner: Box<dyn SpillFileReader>,
        working_bytes_override: usize,
        read_calls: Arc<AtomicUsize>,
    }

    impl SpillFileReader for CountingReader {
        fn num_batches(&self) -> usize {
            self.inner.num_batches()
        }
        fn batch_rows(&self, idx: usize) -> Option<usize> {
            self.inner.batch_rows(idx)
        }
        fn decoded_batch_bytes(&self, idx: usize) -> Option<usize> {
            self.inner.decoded_batch_bytes(idx)
        }
        fn read_working_bytes(&self, _idx: usize) -> Option<usize> {
            Some(self.working_bytes_override)
        }
        fn read_batch(&self, idx: usize) -> exn::Result<RowVector, IoError> {
            self.read_calls.fetch_add(1, Ordering::SeqCst);
            self.inner.read_batch(idx)
        }
    }

    struct CountingWriter {
        inner: Box<dyn SpillFileWriter>,
        working_bytes_override: usize,
        read_calls: Arc<AtomicUsize>,
    }

    impl SpillFileWriter for CountingWriter {
        fn retained_bytes(&self) -> usize {
            self.inner.retained_bytes()
        }
        fn write_batch(&mut self, batch: &RowVector) -> exn::Result<u64, IoError> {
            self.inner.write_batch(batch)
        }
        fn write_streaming_batch(&mut self, batch: &RowVector) -> exn::Result<u64, IoError> {
            self.inner.write_streaming_batch(batch)
        }
        fn finish(self: Box<Self>) -> exn::Result<Box<dyn SpillFileReader>, IoError> {
            let reader = self.inner.finish()?;
            Ok(Box::new(CountingReader {
                inner: reader,
                working_bytes_override: self.working_bytes_override,
                read_calls: self.read_calls,
            }))
        }
    }

    struct CountingSpillRuntime {
        inner: goose_io::DiskSpillRuntime,
        working_bytes_override: usize,
        read_calls: Arc<AtomicUsize>,
    }

    impl SpillRuntime for CountingSpillRuntime {
        fn create_spill_file(&self, tag: &str) -> exn::Result<Box<dyn SpillFileWriter>, IoError> {
            Ok(Box::new(CountingWriter {
                inner: self.inner.create_spill_file(tag)?,
                working_bytes_override: self.working_bytes_override,
                read_calls: Arc::clone(&self.read_calls),
            }))
        }
        fn bytes_spilled(&self) -> u64 {
            self.inner.bytes_spilled()
        }
        fn files_created(&self) -> u64 {
            self.inner.files_created()
        }
        fn live_bytes(&self) -> u64 {
            self.inner.live_bytes()
        }
    }

    let dir = crate::common::TestDir::new("merge_prereserve");
    let schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Utf8, false),
    ]);
    let mut batches = Vec::new();
    for chunk in 0..16i64 {
        let keys: Vec<ScalarValue> = (0..512)
            .map(|i| ScalarValue::Int64((chunk * 512 + i) * 37 % 4096))
            .collect();
        let vals: Vec<ScalarValue> = (0..512)
            .map(|i| ScalarValue::Utf8(format!("payload_{chunk}_{i:04}_padding_padding")))
            .collect();
        batches.push(make_batch(&schema, vec![keys, vals]));
    }
    let catalog = memory_catalog("t", &schema, batches);
    let plan = PhysicalPlan::Sort {
        input: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("t", schema.clone()),
        }),
        exprs: vec![SortExpr::new(col("k"), true, false)],
    };

    let read_calls = Arc::new(AtomicUsize::new(0));
    let pool = MemoryPool::new(512 * 1024);
    // Report a working-bytes requirement larger than the 512 KiB pool so merge cursor
    // pre-reservation MUST reject before issuing any `read_batch` allocation.
    let runtime = Arc::new(CountingSpillRuntime {
        inner: goose_io::DiskSpillRuntime::new(dir.path()),
        working_bytes_override: 1024 * 1024,
        read_calls: Arc::clone(&read_calls),
    });
    let config = ExecutionConfig {
        num_drivers: 1,
        batch_size: 256,
        morsel_size: 512,
        memory_limit_bytes: Some(512 * 1024),
        ..ExecutionConfig::default()
    };
    let ctx = ExecutionContext::local(&config, &catalog)
        .with_memory_pool(pool.clone())
        .with_spill_runtime(runtime.clone());

    let err = execute_physical_plan(&plan, &ctx)
        .expect_err("oversized merge cursor working bytes must fail with MemoryLimitExceeded");
    assert_eq!(err.code, goose_ir::ErrorCode::MemoryLimitExceeded);
    assert!(
        runtime.files_created() > 0,
        "sort must spill runs before merge cursor pre-reservation triggers"
    );
    assert_eq!(
        read_calls.load(Ordering::SeqCst),
        0,
        "merge cursor must pre-reserve working memory BEFORE calling read_batch"
    );
    assert_eq!(pool.reserved_bytes(), 0);
}

fn wide_sort_input(chunks: i64, width: usize) -> (Schema, Vec<RowVector>, String) {
    let schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Utf8, false),
    ]);
    let payload = "x".repeat(width);
    let batches = (0..chunks)
        .map(|chunk| {
            let keys = (0..1024)
                .rev()
                .map(|row| ScalarValue::Int64(row * chunks + chunk))
                .collect();
            make_batch(
                &schema,
                vec![keys, vec![ScalarValue::Utf8(payload.clone()); 1024]],
            )
        })
        .collect();
    (schema, batches, payload)
}

fn assert_ordered_csv(target: &std::path::Path, rows: u64, payload: &str) {
    use std::io::BufRead;
    let mut lines = std::io::BufReader::new(std::fs::File::open(target).unwrap()).lines();
    assert_eq!(lines.next().unwrap().unwrap(), "k,v");
    for k in 0..rows {
        let line = lines.next().unwrap().unwrap();
        let (key, value) = line.split_once(',').unwrap();
        assert_eq!(key, k.to_string());
        assert_eq!(value, payload);
    }
    assert!(lines.next().is_none());
}

#[test]
fn wide_ordered_copy_spills_and_preserves_global_order() {
    use goose_ir::SinkFormat;
    use goose_ir::SinkSpec;
    use goose_ir::SinkWriteMode;
    use goose_vector::SpillRuntime;

    let dir = crate::common::TestDir::new("wide_ordered_copy");
    let target = dir.join("sorted.csv");
    let (schema, batches, payload) = wide_sort_input(24, 4096);
    let catalog = memory_catalog("input", &schema, batches);
    let plan = PhysicalPlan::Sink {
        input: Box::new(PhysicalPlan::Sort {
            input: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("input", schema),
            }),
            exprs: vec![SortExpr::new(col("k"), true, false)],
        }),
        spec: SinkSpec::new(
            target.to_string_lossy(),
            SinkFormat::Csv,
            SinkWriteMode::Overwrite,
        ),
    };
    let limit = 256 << 20;
    let pool = MemoryPool::new(limit);
    let config = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_memory_limit_bytes(Some(limit));
    let spill = Arc::new(goose_io::DiskSpillRuntime::new(dir.path()));
    let ctx = ExecutionContext::local(&config, &catalog)
        .with_memory_pool(pool.clone())
        .with_spill_runtime(spill.clone())
        .with_sink_runtime(goose_lakehouse::io_sink_runtime());
    let (summary, _) = execute_sink_plan(&plan, &ctx).unwrap();
    assert_eq!(summary.rows_written, 24 * 1024);
    assert!(spill.files_created() > 0);
    assert_eq!(pool.reserved_bytes(), 0);
    assert!(pool.peak_bytes() <= limit);
    assert_ordered_csv(&target, summary.rows_written, &payload);
}

#[test]
fn distributed_sort_releases_runs_for_shuffle_decode() {
    use goose_ir::SinkFormat;
    use goose_ir::SinkSpec;
    use goose_ir::SinkWriteMode;

    let dir = crate::common::TestDir::new("exchange_sort");
    let (schema, batches, payload) = wide_sort_input(32, 2048);
    let catalog = memory_catalog("input", &schema, batches);
    let plan = goose_ir::test_support::bind_test_plan(LogicalPlan::Sort {
        input: Box::new(LogicalPlan::TableScan(TableScanSpec::new("input", schema))),
        exprs: vec![SortExpr::new(col("k"), true, false)],
    });
    let limit = 128 << 20;
    let config = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_morsel_size(1024)
        .with_memory_limit_bytes(Some(limit));
    let worker = || {
        WorkerNode::start_with_storage(
            "127.0.0.1:0",
            config.clone(),
            goose_lakehouse::io_storage_provider_with_spill_dir(Some(dir.join("spill"))),
        )
        .unwrap()
    };
    let mut w1 = worker();
    let mut w2 = worker();
    let config = config.with_execution_mode(ExecutionMode::DistributedTcp {
        worker_addrs: vec![w1.addr(), w2.addr()],
    });
    let target = dir.join("ordered.csv");
    let physical = PhysicalPlanner::new(&config, &catalog)
        .plan_sink(
            &plan,
            &SinkSpec::new(
                target.to_string_lossy(),
                SinkFormat::Csv,
                SinkWriteMode::Overwrite,
            ),
        )
        .unwrap();
    let result = Coordinator::execute_with_sink_runtime(
        &physical,
        &config,
        &catalog,
        goose_lakehouse::io_sink_runtime(),
    );
    w1.stop();
    w2.stop();
    let (_, profile) = result.unwrap();
    assert!(profile.spilled_bytes > 0);
    assert!(
        profile
            .stage_telemetry
            .iter()
            .any(|s| s.worker_samples.len() == 2)
    );
    assert!(
        profile
            .stage_telemetry
            .iter()
            .flat_map(|s| &s.worker_samples)
            .all(|w| w.peak_memory_bytes <= limit as u64)
    );
    assert_ordered_csv(&target, 32 * 1024, &payload);
}

#[test]
fn merge_join_limit_stops_inside_a_spanning_tie_without_spill() {
    let sorted = |name: &str| {
        let schema = Schema::new(vec![Field::new(name, DataType::Int64, false)]).with_global_ids();
        let key = goose_ir::col_ref(schema.field(0));
        let input = PhysicalPlan::Values {
            schema: schema.clone(),
            rows: vec![vec![ScalarValue::Int64(7)]; 512],
        };
        let sorted = PhysicalPlan::Sort {
            input: Box::new(input),
            exprs: vec![SortExpr::new(key.clone(), true, false)],
        };
        (Box::new(sorted), key, schema)
    };
    let (left, a, l) = sorted("a");
    let (right, b, r) = sorted("b");
    let join = PhysicalPlan::HashJoin {
        left,
        right,
        build_side: Default::default(),
        join_type: JoinType::Inner,
        on: vec![(a, b)],
        null_equals_null: vec![false],
        filter: None,
        schema: l.merge(&r),
        output_projection: None,
    };
    let plan = PhysicalPlan::Limit {
        input: Box::new(join),
        skip: 33,
        fetch: Some(1),
    };
    let pool = MemoryPool::new(256 << 10);
    let cfg = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_batch_size(32);
    let catalog = HashMap::new();
    let ctx = ExecutionContext::local(&cfg, &catalog).with_memory_pool(pool.clone());
    let (rows, profile) = execute_physical_plan(&plan, &ctx).unwrap();
    assert_eq!(rows[0].get_row(0), vec![ScalarValue::Int64(7); 2]);
    let join = &profile.root.as_ref().unwrap().children[0];
    assert_eq!(join.kind, ProfileOperatorKind::SortMergeJoin);
    assert_eq!(join.metrics.batches_in, 2);
    assert_eq!(join.metrics.batches_out, 2);
    assert_eq!(pool.reserved_bytes(), 0);
}
