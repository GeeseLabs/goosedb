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

//! Parallel unmatched-right collection and union branch execution.

use std::sync::Arc;

use goose_exec::config::ExecutionConfig;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_vector::RowVector;
use goose_vector::TableSource;
use goose_vector::Vector;

use crate::engine::ExecutionContext;
use crate::engine::pipeline::PipelineSinkKind;
use crate::engine::pipeline::decompose::decompose_pipeline;
use crate::engine::pipeline::stage::run_decomposed_pipeline;
use crate::engine::steps::GlobalSinkResult;
use crate::planner::PhysicalPlan;

#[test]
fn parallel_unmatched_right_collect_and_union_branch() {
    use goose_vector::MemoryTableSource;

    let probe_schema = Schema::new(vec![
        Field::new("pk", DataType::Int64, true),
        Field::new("pv", DataType::Int64, true),
    ]);
    let build_schema = Schema::new(vec![
        Field::new("bk", DataType::Int64, true),
        Field::new("bv", DataType::Int64, true),
    ]);
    // Build side > 65,536 rows so MorselThreadPool::effective_workers(rows, 8, 4) > 1.
    let n_build = 70_000_usize;
    let build_keys: Vec<_> = (0..n_build)
        .map(|i| {
            if i % 500 == 0 {
                ScalarValue::Null(DataType::Int64)
            } else {
                ScalarValue::Int64((i as i64) / 2)
            }
        })
        .collect();
    let build_vals: Vec<_> = (0..n_build).map(|i| ScalarValue::Int64(i as i64)).collect();
    let build_batches: Vec<_> = (0..n_build)
        .step_by(4096)
        .map(|s| {
            let e = (s + 4096).min(n_build);
            RowVector::new_with_rows(
                Arc::new(build_schema.clone()),
                vec![
                    Vector::from_scalars(&DataType::Int64, &build_keys[s..e]).unwrap(),
                    Vector::from_scalars(&DataType::Int64, &build_vals[s..e]).unwrap(),
                ],
                e - s,
            )
            .unwrap()
        })
        .collect();

    // Probe side matches ~10% of build keys plus unmatched probe rows (for Full join).
    let probe_batches: Vec<_> = (0..8)
        .map(|chunk| {
            let base = chunk * 500;
            let pk: Vec<_> = (0..500)
                .map(|j| {
                    let k = (base + j) as i64;
                    if k % 10 == 0 {
                        ScalarValue::Int64(1_000_000 + k)
                    } else {
                        ScalarValue::Int64(k * 7)
                    }
                })
                .collect();
            let pv: Vec<_> = (0..500)
                .map(|j| ScalarValue::Int64((base + j) as i64))
                .collect();
            RowVector::new_with_rows(
                Arc::new(probe_schema.clone()),
                vec![
                    Vector::from_scalars(&DataType::Int64, &pk).unwrap(),
                    Vector::from_scalars(&DataType::Int64, &pv).unwrap(),
                ],
                500,
            )
            .unwrap()
        })
        .collect();

    let catalog: std::collections::HashMap<String, Arc<dyn TableSource>> = [
        (
            "probe".to_string(),
            Arc::new(MemoryTableSource::new(
                "probe",
                probe_schema.clone(),
                probe_batches,
            )) as Arc<dyn TableSource>,
        ),
        (
            "build".to_string(),
            Arc::new(MemoryTableSource::new(
                "build",
                build_schema.clone(),
                build_batches,
            )) as Arc<dyn TableSource>,
        ),
    ]
    .into_iter()
    .collect();

    let join_schema = Schema::new(vec![
        Field::new("pk", DataType::Int64, true),
        Field::new("pv", DataType::Int64, true),
        Field::new("bk", DataType::Int64, true),
        Field::new("bv", DataType::Int64, true),
    ]);
    let proj_schema = Schema::new(vec![
        Field::new("pv", DataType::Int64, true),
        Field::new("bv2", DataType::Int64, true),
    ]);
    let make_join_proj = |join_type: JoinType, offset: i64| PhysicalPlan::Project {
        input: Box::new(PhysicalPlan::HashJoin {
            build_side: crate::planner::BuildSide::Right,
            left: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("probe", probe_schema.clone()),
            }),
            right: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("build", build_schema.clone()),
            }),
            join_type,
            on: vec![(goose_ir::col("pk"), goose_ir::col("bk"))],
            null_equals_null: vec![],
            filter: None,
            schema: join_schema.clone(),
            output_projection: None,
        }),
        exprs: vec![
            goose_ir::col("pv"),
            goose_ir::Expr::BinaryExpr {
                left: Box::new(goose_ir::col("bv")),
                op: goose_ir::BinaryOp::Add,
                right: Box::new(goose_ir::lit(ScalarValue::Int64(offset))),
                data_type: DataType::Int64,
            },
        ],
        schema: proj_schema.clone(),
    };

    let collect_pairs = |plan: &PhysicalPlan, drivers: usize, ordered: bool, bounded: bool| {
        let cfg = ExecutionConfig::default()
            .with_num_drivers(drivers)
            .with_batch_size(512);
        let mut ctx = ExecutionContext::local(&cfg, &catalog);
        if bounded {
            ctx.memory_pool = Some(goose_exec::memory_pool::MemoryPool::new(256 * 1024 * 1024));
        }
        let (source, steps) = decompose_pipeline(plan, &ctx, vec![]).unwrap();
        let pipe = run_decomposed_pipeline(source, steps, ordered, PipelineSinkKind::Collect, &ctx)
            .unwrap();
        let GlobalSinkResult::Batches(stream) = pipe.sink_result else {
            panic!("expected Collect batches");
        };
        let mut out = Vec::new();
        while let Some(batch) = stream.next_batch().unwrap() {
            for r in batch.active_indices() {
                let pv = match batch.column(0).get_scalar(r) {
                    ScalarValue::Int64(v) => Some(v),
                    ScalarValue::Null(_) => None,
                    other => panic!("unexpected pv {other:?}"),
                };
                let bv = match batch.column(1).get_scalar(r) {
                    ScalarValue::Int64(v) => Some(v),
                    ScalarValue::Null(_) => None,
                    other => panic!("unexpected bv {other:?}"),
                };
                out.push((pv, bv));
            }
        }
        out
    };

    // 1. Direct Right join + Project -> Collect (unbounded and bounded pool)
    let right_plan = make_join_proj(JoinType::Right, 1);
    let mut expected_right = collect_pairs(&right_plan, 1, false, false);
    expected_right.sort_unstable();
    for bounded in [false, true] {
        let mut actual = collect_pairs(&right_plan, 4, false, bounded);
        actual.sort_unstable();
        assert_eq!(actual, expected_right, "Right join bounded={bounded}");
    }

    // 2. Ordered Right join -> Collect preserves exact unmatched build order
    let single_build_batch = RowVector::new_with_rows(
        Arc::new(build_schema.clone()),
        vec![
            Vector::from_scalars(&DataType::Int64, &build_keys).unwrap(),
            Vector::from_scalars(&DataType::Int64, &build_vals).unwrap(),
        ],
        n_build,
    )
    .unwrap();
    let mut ordered_catalog = catalog.clone();
    ordered_catalog.insert(
        "build".to_string(),
        Arc::new(MemoryTableSource::new(
            "build",
            build_schema.clone(),
            vec![single_build_batch],
        )) as Arc<dyn TableSource>,
    );
    let run_ordered = |drivers: usize| {
        let build_cfg = ExecutionConfig::default()
            .with_num_drivers(1)
            .with_batch_size(512);
        let build_ctx = ExecutionContext::local(&build_cfg, &ordered_catalog);
        let (source, steps) = decompose_pipeline(&right_plan, &build_ctx, vec![]).unwrap();
        let cfg = ExecutionConfig::default()
            .with_num_drivers(drivers)
            .with_batch_size(512);
        let ctx = ExecutionContext::local(&cfg, &ordered_catalog);
        let pipe =
            run_decomposed_pipeline(source, steps, true, PipelineSinkKind::Collect, &ctx).unwrap();
        let GlobalSinkResult::Batches(stream) = pipe.sink_result else {
            panic!("expected Collect batches");
        };
        let mut out = Vec::new();
        while let Some(batch) = stream.next_batch().unwrap() {
            for r in batch.active_indices() {
                if matches!(batch.column(0).get_scalar(r), ScalarValue::Null(_)) {
                    let ScalarValue::Int64(bv) = batch.column(1).get_scalar(r) else {
                        panic!("expected Int64 bv");
                    };
                    out.push(bv);
                }
            }
        }
        out
    };
    assert_eq!(run_ordered(4), run_ordered(1));

    // 3. Union of two Right join + Project branches -> Collect (Branch -> Collect)
    let union_plan = PhysicalPlan::Union {
        inputs: vec![
            make_join_proj(JoinType::Right, 1),
            make_join_proj(JoinType::Right, 100),
        ],
        schema: proj_schema.clone(),
    };
    let mut expected_union = collect_pairs(&union_plan, 1, false, false);
    expected_union.sort_unstable();
    for bounded in [false, true] {
        let mut actual = collect_pairs(&union_plan, 4, false, bounded);
        actual.sort_unstable();
        assert_eq!(actual, expected_union, "Union Right join bounded={bounded}");
    }

    // 4. Full join + Project -> Collect
    let full_plan = make_join_proj(JoinType::Full, 7);
    let mut expected_full = collect_pairs(&full_plan, 1, false, false);
    expected_full.sort_unstable();
    let mut actual_full = collect_pairs(&full_plan, 4, false, false);
    actual_full.sort_unstable();
    assert_eq!(actual_full, expected_full);
}

#[test]
fn cross_join_parallel_fanout_matches_single_driver_across_sinks_and_boundaries() {
    use goose_exec::memory_pool::MemoryPool;
    use goose_ir::AggFunc;
    use goose_ir::BinaryOp;
    use goose_ir::Expr;
    use goose_ir::binary;
    use goose_ir::col;
    use goose_ir::lit;
    use goose_vector::MemoryTableSource;

    let make_col = |name: &str, range: std::ops::Range<i64>| -> (Schema, RowVector) {
        let schema = Schema::new(vec![Field::new(name, DataType::Int64, false)]);
        let vals: Vec<_> = range.map(ScalarValue::Int64).collect();
        let batch = RowVector::new(
            Arc::new(schema.clone()),
            vec![Vector::from_scalars(&DataType::Int64, &vals).unwrap()],
        )
        .unwrap();
        (schema, batch)
    };

    // 1. Cascading 3-way keyless cross joins from a single-morsel source (70 x 70 x 70).
    let (sa, batch_a) = make_col("a", 1..71);
    let (sb, batch_b) = make_col("b", 1..71);
    let (sc, batch_c) = make_col("c", 1..71);
    let mut catalog: std::collections::HashMap<String, Arc<dyn TableSource>> =
        std::collections::HashMap::new();
    catalog.insert(
        "ta".into(),
        Arc::new(MemoryTableSource::new("ta", sa.clone(), vec![batch_a])),
    );
    catalog.insert(
        "tb".into(),
        Arc::new(MemoryTableSource::new("tb", sb.clone(), vec![batch_b])),
    );
    catalog.insert(
        "tc".into(),
        Arc::new(MemoryTableSource::new("tc", sc.clone(), vec![batch_c])),
    );

    let ab_schema = sa.merge(&sb);
    let abc_schema = ab_schema.merge(&sc);
    let make_cascade = |join_type: JoinType| -> PhysicalPlan {
        let ab = PhysicalPlan::HashJoin {
            build_side: Default::default(),
            left: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("ta", sa.clone()),
            }),
            right: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("tb", sb.clone()),
            }),
            join_type,
            on: vec![],
            null_equals_null: vec![],
            filter: Some(binary(col("a"), BinaryOp::Lt, col("b"))),
            schema: ab_schema.clone(),
            output_projection: None,
        };
        let abc = PhysicalPlan::HashJoin {
            build_side: Default::default(),
            left: Box::new(ab),
            right: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("tc", sc.clone()),
            }),
            join_type,
            on: vec![],
            null_equals_null: vec![],
            filter: Some(binary(col("b"), BinaryOp::Lt, col("c"))),
            schema: abc_schema.clone(),
            output_projection: None,
        };
        // Selective downstream filter keeps output small while exercising full fanout tail.
        PhysicalPlan::Filter {
            input: Box::new(abc),
            predicate: binary(
                binary(
                    binary(col("a"), BinaryOp::Add, col("b")),
                    BinaryOp::Add,
                    col("c"),
                ),
                BinaryOp::Eq,
                lit(100_i64),
            ),
        }
    };

    let collect_triples =
        |plan: &PhysicalPlan, drivers: usize, ordered: bool| -> Vec<(i64, i64, i64)> {
            let cfg = ExecutionConfig::default().with_num_drivers(drivers);
            let ctx = ExecutionContext::local(&cfg, &catalog);
            let (source, steps) = decompose_pipeline(plan, &ctx, vec![]).unwrap();
            let res =
                run_decomposed_pipeline(source, steps, ordered, PipelineSinkKind::Collect, &ctx)
                    .unwrap();
            let GlobalSinkResult::Batches(batches) = res.sink_result else {
                unreachable!()
            };
            let mut out = Vec::new();
            while let Some(batch) = batches.next_batch().unwrap() {
                for r in batch.active_indices() {
                    let (ScalarValue::Int64(a), ScalarValue::Int64(b), ScalarValue::Int64(c)) = (
                        batch.column(0).get_scalar(r),
                        batch.column(1).get_scalar(r),
                        batch.column(2).get_scalar(r),
                    ) else {
                        unreachable!()
                    };
                    out.push((a, b, c));
                }
            }
            out
        };

    for join_type in [JoinType::Cross, JoinType::Inner] {
        let plan = make_cascade(join_type);
        let expected_ordered = collect_triples(&plan, 1, true);
        assert!(!expected_ordered.is_empty());

        // Ordered pipeline must preserve exact row order without parallel reordering.
        assert_eq!(collect_triples(&plan, 4, true), expected_ordered);

        // Unordered Collect fan-out matches single-driver multiset exactly.
        let mut expected_sorted = expected_ordered.clone();
        expected_sorted.sort_unstable();
        let mut actual_collect = collect_triples(&plan, 4, false);
        actual_collect.sort_unstable();
        assert_eq!(actual_collect, expected_sorted);

        // Pull stream sink (used by CLI and streaming readers) matches exactly.
        let cfg = ExecutionConfig::default().with_num_drivers(4);
        let ctx_pull = ExecutionContext::local(&cfg, &catalog);
        let mut pull_rows = Vec::new();
        let stream = crate::engine::pull::execute_physical_plan_stream(&plan, &ctx_pull).unwrap();
        for batch in stream {
            let batch = batch.unwrap();
            for r in batch.active_indices() {
                let (ScalarValue::Int64(a), ScalarValue::Int64(b), ScalarValue::Int64(c)) = (
                    batch.column(0).get_scalar(r),
                    batch.column(1).get_scalar(r),
                    batch.column(2).get_scalar(r),
                ) else {
                    unreachable!()
                };
                pull_rows.push((a, b, c));
            }
        }
        pull_rows.sort_unstable();
        assert_eq!(pull_rows, expected_sorted);

        // HashAgg sink (COUNT + SUM) under bounded memory pool matches single-driver.
        let agg_schema = Schema::new(vec![
            Field::new("cnt", DataType::Int64, false),
            Field::new("s", DataType::Int64, true),
        ]);
        let agg_plan = PhysicalPlan::HashAgg {
            grouping_plan: Default::default(),
            default_key_positions: vec![],
            default_groups: vec![],
            input: Box::new(plan.clone()),
            group_exprs: vec![],
            aggr_exprs: vec![
                Expr::Aggregate {
                    func: AggFunc::Count,
                    args: vec![col("a")],
                    distinct: false,
                    filter: None,
                    order_by: vec![],
                    data_type: DataType::Int64,
                    ignore_nulls: false,
                    limit: None,
                },
                Expr::Aggregate {
                    func: AggFunc::Sum,
                    args: vec![col("c")],
                    distinct: false,
                    filter: None,
                    order_by: vec![],
                    data_type: DataType::Int64,
                    ignore_nulls: false,
                    limit: None,
                },
            ],
            schema: agg_schema,
            mode: goose_exec::HashAggMode::Single,
        };
        let pool = MemoryPool::new(64 << 20);
        let cfg_agg = ExecutionConfig::default().with_num_drivers(4);
        let mut ctx_agg = ExecutionContext::local(&cfg_agg, &catalog);
        ctx_agg.memory_pool = Some(pool.clone());
        let (agg_batches, _) = crate::engine::execute_physical_plan(&agg_plan, &ctx_agg).unwrap();
        assert_eq!(agg_batches.len(), 1);
        assert_eq!(
            agg_batches[0].column(0).get_scalar(0),
            ScalarValue::Int64(expected_sorted.len() as i64)
        );
        let expected_sum: i64 = expected_sorted.iter().map(|(_, _, c)| *c).sum();
        assert_eq!(
            agg_batches[0].column(1).get_scalar(0),
            ScalarValue::Int64(expected_sum)
        );
        assert_eq!(pool.reserved_bytes(), 0);

        // LIMIT early-stop emits exact row count without hanging.
        let limit_plan = PhysicalPlan::Limit {
            input: Box::new(plan),
            skip: 0,
            fetch: Some(7),
        };
        let limited = collect_triples(&limit_plan, 4, false);
        assert_eq!(limited.len(), 7);
    }

    // 2. Produce the probe row once, then shard its 70,000 matches. A
    // filter and a computed projection precede the split point.
    let (big_s, big_b) = make_col("v", 1..70_001);
    catalog.insert(
        "big".into(),
        Arc::new(MemoryTableSource::new("big", big_s.clone(), vec![big_b])),
    );
    let one_s = Schema::new(vec![Field::new("k", DataType::Int64, false)]);
    let term_schema = one_s.merge(&big_s);
    let term_plan = PhysicalPlan::HashJoin {
        build_side: Default::default(),
        left: Box::new(PhysicalPlan::Project {
            input: Box::new(PhysicalPlan::Filter {
                input: Box::new(PhysicalPlan::Values {
                    rows: vec![vec![ScalarValue::Int64(6)], vec![ScalarValue::Int64(8)]],
                    schema: one_s.clone(),
                }),
                predicate: binary(col("k"), BinaryOp::Lt, lit(8_i64)),
            }),
            exprs: vec![binary(col("k"), BinaryOp::Add, lit(1_i64))],
            schema: one_s,
        }),
        right: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("big", big_s),
        }),
        join_type: JoinType::Cross,
        on: vec![],
        null_equals_null: vec![],
        filter: Some(binary(
            binary(col("v"), BinaryOp::Mod, lit(1000_i64)),
            BinaryOp::Eq,
            col("k"),
        )),
        schema: term_schema,
        output_projection: None,
    };
    let collect_term = |drivers: usize| -> Vec<i64> {
        let cfg = ExecutionConfig::default().with_num_drivers(drivers);
        let ctx = ExecutionContext::local(&cfg, &catalog);
        let (batches, _) = crate::engine::execute_physical_plan(&term_plan, &ctx).unwrap();
        assert_eq!(
            cfg.fast_paths
                .selections()
                .count(goose_exec::FastPath::JoinCrossFanout)
                > 0,
            drivers > 1,
            "a computed probe prefix should preserve the fanout boundary"
        );
        let mut out = Vec::new();
        for batch in batches {
            for r in batch.active_indices() {
                if let ScalarValue::Int64(v) = batch.column(1).get_scalar(r) {
                    out.push(v);
                }
            }
        }
        out.sort_unstable();
        out
    };
    let term_1 = collect_term(1);
    assert_eq!(term_1.len(), 70);
    assert_eq!(collect_term(4), term_1);

    // 3. Runtime error inside a fanned-out residual predicate propagates cleanly with zero leaks.
    let err_pool = MemoryPool::new(32 << 20);
    let err_plan = PhysicalPlan::HashJoin {
        build_side: Default::default(),
        left: Box::new(PhysicalPlan::Values {
            rows: vec![vec![ScalarValue::Int64(1)]],
            schema: Schema::new(vec![Field::new("k", DataType::Int64, false)]),
        }),
        right: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new(
                "big",
                Schema::new(vec![Field::new("v", DataType::Int64, false)]),
            ),
        }),
        join_type: JoinType::Cross,
        on: vec![],
        null_equals_null: vec![],
        filter: Some(binary(
            binary(
                col("k"),
                BinaryOp::Div,
                binary(col("v"), BinaryOp::Sub, lit(50_000_i64)),
            ),
            BinaryOp::Gt,
            lit(0_i64),
        )),
        schema: Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("v", DataType::Int64, false),
        ]),
        output_projection: None,
    };
    let cfg_err = ExecutionConfig::default().with_num_drivers(4);
    let mut ctx_err = ExecutionContext::local(&cfg_err, &catalog);
    ctx_err.memory_pool = Some(err_pool.clone());
    assert!(crate::engine::execute_physical_plan(&err_plan, &ctx_err).is_err());
    assert_eq!(err_pool.reserved_bytes(), 0);
}
