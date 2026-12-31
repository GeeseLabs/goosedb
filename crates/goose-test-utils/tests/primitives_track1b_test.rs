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

//! End-to-end correctness and parity tests for Track 1B:
//! 1. Late-fused `StreamStep::FusedFilterProject` (`Filter+ -> Project` single-pass evaluation,
//!    dictionary pass-through & fast path, `NotIn -> Filter -> Project` mark-column schema
//!    tracking, error propagation, `EvalScratchGuard` OOM handling, and `FilterExec -> ProjectExec`
//!    profile tree restoration).
//! 2. `HashAggMode::Partial -> Final` multi-driver parity with `FusedFilterProject` upstream and
//!    defensive empty-global partial emit coverage.

use std::collections::HashMap;
use std::sync::Arc;

use goose_exec::ExecutionConfig;
use goose_exec::ExecutionContext;
use goose_exec::ExecutionProfileNode;
use goose_exec::HashAggMode;
use goose_exec::PhysicalPlan;
use goose_exec::ProfileOperatorKind;
use goose_exec::execute_physical_plan;
use goose_exec::planner::BuildSide;
use goose_exec::test_utils::operators::hash_agg::AggSpec;
use goose_io::MemoryTableSource;
use goose_ir::AggFunc;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::GlobalContext;
use goose_ir::JoinType;
use goose_ir::ScalarValue as V;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_ir::UnaryOp;
use goose_ir::col;
use goose_ir::col_ref;
use goose_ir::lit;
use goose_session::SessionContext;
use goose_vector::AlignedBuffer;
use goose_vector::DictionaryVector;
use goose_vector::FlatVector;
use goose_vector::MutableBuffer;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::TableSource;
use goose_vector::Vector;
use goose_vector::VectorError;
use goose_vector::eval_memory::EvalMemoryScope;
use goose_vector::eval_memory::EvalMemoryTracker;

fn norm_cell(v: V) -> (V, bool) {
    match v {
        V::Float64(f) if f == 0.0 && f.is_sign_negative() => (V::Float64(0.0), true),
        V::Float32(f) if f == 0.0 && f.is_sign_negative() => (V::Float32(0.0), true),
        other => (other, false),
    }
}

type SortedRows = Vec<Vec<(V, bool)>>;

fn collect_sorted_rows(batches: &[RowVector]) -> SortedRows {
    let mut rows = Vec::new();
    for b in batches {
        for r in b.active_indices() {
            rows.push(b.get_row(r).into_iter().map(norm_cell).collect());
        }
    }
    rows.sort_unstable();
    rows
}

fn agg_expr(func: AggFunc, arg: Option<Expr>, data_type: DataType) -> Expr {
    Expr::Aggregate {
        func,
        args: arg.into_iter().collect(),
        order_by: vec![],
        distinct: false,
        ignore_nulls: false,
        limit: None,
        filter: None,
        data_type,
    }
}

fn build_agg_plan(
    input: PhysicalPlan,
    group_exprs: Vec<Expr>,
    aggr_exprs: Vec<Expr>,
    mode: HashAggMode,
) -> PhysicalPlan {
    let input_schema = input.schema();
    let mut fields = Vec::new();
    for (i, g) in group_exprs.iter().enumerate() {
        let dt = g.data_type(&input_schema).unwrap();
        fields.push(Field::new(format!("g{i}"), dt, true));
    }
    for (i, e) in aggr_exprs.iter().enumerate() {
        let spec = AggSpec::from_expr(e, &input_schema).unwrap();
        match mode {
            HashAggMode::Partial => fields.extend(spec.partial_fields(i)),
            _ => fields.push(Field::new(format!("agg{i}"), spec.output_type, true)),
        }
    }
    PhysicalPlan::HashAgg {
        input: Box::new(input),
        group_exprs,
        aggr_exprs,
        default_groups: vec![],
        default_key_positions: vec![],
        mode,
        schema: Schema::new(fields),
    }
}

fn build_two_phase_agg_plan(
    input: PhysicalPlan,
    group_exprs: Vec<Expr>,
    aggr_exprs: Vec<Expr>,
) -> PhysicalPlan {
    let single = build_agg_plan(
        input.clone(),
        group_exprs.clone(),
        aggr_exprs.clone(),
        HashAggMode::Single,
    );
    let PhysicalPlan::HashAgg {
        schema: final_schema,
        ..
    } = single
    else {
        unreachable!()
    };
    let partial = build_agg_plan(
        input,
        group_exprs.clone(),
        aggr_exprs.clone(),
        HashAggMode::Partial,
    );
    let partial_schema = partial.schema();
    let final_group_exprs: Vec<Expr> = (0..group_exprs.len())
        .map(|i| col_ref(partial_schema.field(i)))
        .collect();
    PhysicalPlan::HashAgg {
        input: Box::new(partial),
        group_exprs: final_group_exprs,
        aggr_exprs,
        default_groups: vec![],
        default_key_positions: vec![],
        mode: HashAggMode::Final,
        schema: final_schema,
    }
}

fn run_physical(
    source: Arc<dyn TableSource>,
    plan: &PhysicalPlan,
    num_drivers: usize,
    batch_size: usize,
    primitives_on: bool,
) -> (Vec<RowVector>, ExecutionProfileNode) {
    let global = GlobalContext::isolated()
        .env(
            "GOOSE_EXEC_PRIMITIVES",
            if primitives_on { "1" } else { "0" },
        )
        .build();
    let _guard = global.enter();
    let cfg = ExecutionConfig::default()
        .with_num_drivers(num_drivers)
        .with_batch_size(batch_size)
        .with_morsel_size(batch_size.max(64));
    let catalog = HashMap::from([("t".to_string(), source)]);
    let ctx = ExecutionContext::local(&cfg, &catalog);
    let (batches, profile) = execute_physical_plan(plan, &ctx).unwrap();
    (batches, profile.root.expect("profile root"))
}

fn make_agg_dataset(n: usize) -> (Schema, Vec<RowVector>) {
    make_agg_dataset_chunked(n, 512)
}

fn make_agg_dataset_chunked(n: usize, chunk: usize) -> (Schema, Vec<RowVector>) {
    let schema = Schema::new(vec![
        Field::new("g32", DataType::Int32, true),
        Field::new("g64", DataType::Int64, true),
        Field::new("gtag", DataType::Utf8, true),
        Field::new("v_i64", DataType::Int64, true),
        Field::new("v_dec", DataType::Decimal(15, 2), true),
        Field::new("v_f64", DataType::Float64, true),
        Field::new("flag", DataType::Int32, false),
    ]);
    let mut batches = Vec::new();
    let mut start = 0usize;
    while start < n {
        let len = (n - start).min(chunk);
        let g32: Vec<V> = (start..start + len)
            .map(|i| {
                if i % 29 == 0 {
                    V::Null(DataType::Int32)
                } else {
                    V::Int32((i % 97) as i32 - 48)
                }
            })
            .collect();
        let g64: Vec<V> = (start..start + len)
            .map(|i| {
                if i % 31 == 0 {
                    V::Null(DataType::Int64)
                } else {
                    V::Int64((i % 131) as i64 * 1_000_000)
                }
            })
            .collect();
        let gtag: Vec<V> = (start..start + len)
            .map(|i| {
                if i % 37 == 0 {
                    V::Null(DataType::Utf8)
                } else {
                    V::Utf8(format!("k{:02}", i % 23))
                }
            })
            .collect();
        let v_i64: Vec<V> = (start..start + len)
            .map(|i| {
                if i % 11 == 0 {
                    V::Null(DataType::Int64)
                } else {
                    V::Int64(((i as i64) * 17 - 10_000) % 100_000)
                }
            })
            .collect();
        let v_dec: Vec<V> = (start..start + len)
            .map(|i| {
                if i % 13 == 0 {
                    V::Null(DataType::Decimal(15, 2))
                } else {
                    V::Decimal128(((i as i128) * 137 - 50_000) % 1_000_000, 15, 2)
                }
            })
            .collect();
        let v_f64: Vec<V> = (start..start + len)
            .map(|i| {
                if i % 17 == 0 {
                    V::Null(DataType::Float64)
                } else {
                    V::Float64(((i % 200) as f64) * 0.25 - 25.0)
                }
            })
            .collect();
        let flag: Vec<V> = (start..start + len)
            .map(|i| V::Int32((i % 5) as i32))
            .collect();
        batches.push(
            RowVector::new(
                Arc::new(schema.clone()),
                vec![
                    Vector::from_scalars(&DataType::Int32, &g32).unwrap(),
                    Vector::from_scalars(&DataType::Int64, &g64).unwrap(),
                    Vector::from_scalars(&DataType::Utf8, &gtag).unwrap(),
                    Vector::from_scalars(&DataType::Int64, &v_i64).unwrap(),
                    Vector::from_scalars(&DataType::Decimal(15, 2), &v_dec).unwrap(),
                    Vector::from_scalars(&DataType::Float64, &v_f64).unwrap(),
                    Vector::from_scalars(&DataType::Int32, &flag).unwrap(),
                ],
            )
            .unwrap(),
        );
        start += len;
    }
    (schema, batches)
}

#[test]
fn fused_partial_global_empty_input_matches_multi_column_schema_and_finalizes() {
    let (schema, _) = make_agg_dataset(0);
    let source: Arc<dyn TableSource> =
        Arc::new(MemoryTableSource::new("t", schema.clone(), vec![]));
    let scan = PhysicalPlan::Scan {
        spec: TableScanSpec::new("t", schema.clone()),
    };
    let filtered = PhysicalPlan::Filter {
        input: Box::new(scan),
        predicate: col("flag").gt(lit(0i32)),
    };
    let projected = PhysicalPlan::Project {
        input: Box::new(filtered),
        exprs: vec![col("v_i64").add(lit(1i64)), col("v_dec"), col("v_f64")],
        schema: Schema::new(vec![
            Field::new("p_i64", DataType::Int64, true),
            Field::new("p_dec", DataType::Decimal(15, 2), true),
            Field::new("p_f64", DataType::Float64, true),
        ]),
    };
    let aggs = vec![
        agg_expr(AggFunc::Count, None, DataType::Int64),
        agg_expr(AggFunc::Count, Some(col("p_i64")), DataType::Int64),
        agg_expr(AggFunc::Sum, Some(col("p_i64")), DataType::Int64),
        agg_expr(AggFunc::Sum, Some(col("p_dec")), DataType::Decimal(38, 2)),
        agg_expr(AggFunc::Avg, Some(col("p_i64")), DataType::Float64),
        agg_expr(AggFunc::Avg, Some(col("p_dec")), DataType::Float64),
        agg_expr(AggFunc::Avg, Some(col("p_f64")), DataType::Float64),
        agg_expr(AggFunc::Min, Some(col("p_i64")), DataType::Int64),
        agg_expr(AggFunc::Max, Some(col("p_dec")), DataType::Decimal(15, 2)),
    ];

    // 1. Direct Partial plan emits 1 row matching the multi-column Partial schema (zero mismatch).
    let partial_plan = build_agg_plan(
        projected.clone(),
        vec![],
        aggs.clone(),
        HashAggMode::Partial,
    );
    let partial_expected_cols = partial_plan.schema().len();
    assert!(
        partial_expected_cols > aggs.len(),
        "multi-column partial state expected"
    );
    let (partial_on, _) = run_physical(Arc::clone(&source), &partial_plan, 4, 256, true);
    let (partial_off, _) = run_physical(Arc::clone(&source), &partial_plan, 4, 256, false);
    assert_eq!(partial_on.len(), 1);
    assert_eq!(partial_on[0].num_rows, 1);
    assert_eq!(partial_on[0].columns.len(), partial_expected_cols);
    assert_eq!(
        collect_sorted_rows(&partial_on),
        collect_sorted_rows(&partial_off)
    );

    // 2. Partial -> Final produces exact global empty aggregate result (COUNT=0,
    //    SUM/AVG/MIN/MAX=NULL).
    let two_phase = build_two_phase_agg_plan(projected, vec![], aggs);
    let (final_on, _) = run_physical(Arc::clone(&source), &two_phase, 4, 256, true);
    let (final_off, _) = run_physical(Arc::clone(&source), &two_phase, 4, 256, false);
    assert_eq!(
        collect_sorted_rows(&final_on),
        collect_sorted_rows(&final_off)
    );
    assert_eq!(final_on[0].num_rows, 1);
    assert_eq!(final_on[0].columns[0].get_scalar(0), V::Int64(0));
    assert_eq!(final_on[0].columns[1].get_scalar(0), V::Int64(0));
    for (ci, col) in final_on[0].columns.iter().enumerate().take(9).skip(2) {
        assert!(col.get_scalar(0).is_null(), "col {ci}");
    }
}

#[test]
fn fused_partial_grouped_64_and_128_and_global_multi_driver_parity() {
    let (schema, batches) = make_agg_dataset(6_000);
    let source: Arc<dyn TableSource> =
        Arc::new(MemoryTableSource::new("t", schema.clone(), batches));
    let scan = PhysicalPlan::Scan {
        spec: TableScanSpec::new("t", schema.clone()),
    };
    let filtered = PhysicalPlan::Filter {
        input: Box::new(scan),
        predicate: col("flag").neq(lit(0i32)),
    };
    let projected = PhysicalPlan::Project {
        input: Box::new(filtered),
        exprs: vec![
            col("g32"),
            col("g64"),
            col("gtag"),
            col("v_i64").mul(lit(2i64)),
            col("v_dec"),
            col("v_f64"),
        ],
        schema: Schema::new(vec![
            Field::new("g32", DataType::Int32, true),
            Field::new("g64", DataType::Int64, true),
            Field::new("gtag", DataType::Utf8, true),
            Field::new("p_i64", DataType::Int64, true),
            Field::new("p_dec", DataType::Decimal(15, 2), true),
            Field::new("p_f64", DataType::Float64, true),
        ]),
    };
    let aggs = vec![
        agg_expr(AggFunc::Count, None, DataType::Int64),
        agg_expr(AggFunc::Count, Some(col("p_i64")), DataType::Int64),
        agg_expr(AggFunc::Sum, Some(col("p_i64")), DataType::Int64),
        agg_expr(AggFunc::Sum, Some(col("p_dec")), DataType::Decimal(38, 2)),
        agg_expr(AggFunc::Sum, Some(col("p_f64")), DataType::Float64),
        agg_expr(AggFunc::Avg, Some(col("p_i64")), DataType::Float64),
        agg_expr(AggFunc::Avg, Some(col("p_dec")), DataType::Float64),
        agg_expr(AggFunc::Avg, Some(col("p_f64")), DataType::Float64),
        agg_expr(AggFunc::Min, Some(col("p_i64")), DataType::Int64),
        agg_expr(AggFunc::Max, Some(col("p_dec")), DataType::Decimal(15, 2)),
    ];

    for (label, groups) in [
        ("global", vec![]),
        // 64-bit packed key: Int32 + short inline Utf8
        ("grouped_64", vec![col("g32"), col("gtag")]),
        // 128-bit packed key: Int64 + Int32 + short inline Utf8
        ("grouped_128", vec![col("g64"), col("g32"), col("gtag")]),
    ] {
        let two_phase = build_two_phase_agg_plan(projected.clone(), groups.clone(), aggs.clone());
        let single = build_agg_plan(projected.clone(), groups, aggs.clone(), HashAggMode::Single);

        let (two_on, _) = run_physical(Arc::clone(&source), &two_phase, 4, 256, true);
        let (two_off, _) = run_physical(Arc::clone(&source), &two_phase, 4, 256, false);
        let (single_off, _) = run_physical(Arc::clone(&source), &single, 4, 256, false);

        let r_on = collect_sorted_rows(&two_on);
        let r_off = collect_sorted_rows(&two_off);
        let r_single = collect_sorted_rows(&single_off);
        assert_eq!(r_on, r_off, "{label}: primitives ON vs OFF mismatch");
        assert_eq!(r_on, r_single, "{label}: Partial->Final vs Single mismatch");
        assert!(!r_on.is_empty(), "{label}: expected non-empty result");
    }
}

fn find_profile_kinds(node: &ExecutionProfileNode, out: &mut Vec<(ProfileOperatorKind, u64, u64)>) {
    out.push((
        node.kind.clone(),
        node.metrics.rows_in,
        node.metrics.rows_out,
    ));
    for c in &node.children {
        find_profile_kinds(c, out);
    }
}

fn run_sql_with_profile(
    sql: &str,
    tables: Vec<(&str, Schema, Vec<RowVector>)>,
    num_drivers: usize,
    batch_size: usize,
    primitives_on: bool,
) -> Result<(SortedRows, ExecutionProfileNode), ErrorCode> {
    let global = GlobalContext::isolated()
        .env(
            "GOOSE_EXEC_PRIMITIVES",
            if primitives_on { "1" } else { "0" },
        )
        .build();
    let _guard = global.enter();
    let cfg = ExecutionConfig::default()
        .with_num_drivers(num_drivers)
        .with_batch_size(batch_size)
        .with_morsel_size(batch_size.max(64));
    let mut ctx = SessionContext::with_config(cfg);
    for (name, schema, batches) in tables {
        ctx.register_memory(name, schema, batches);
    }
    let logical = ctx.query_logical_plan(sql).unwrap();
    let optimized = ctx.optimize_logical(&logical).unwrap();
    let (batches, profile) = ctx.execute_logical_plan(optimized).map_err(|e| e.code)?;
    Ok((
        collect_sorted_rows(&batches),
        profile.root.expect("profile root"),
    ))
}

#[test]
fn fused_filter_project_parity_with_join_topn_sort_and_profile_tree() {
    let fact_schema = Schema::new(vec![
        Field::new("k", DataType::Int32, false),
        Field::new("qty", DataType::Int64, true),
        Field::new("price", DataType::Decimal(15, 2), true),
        Field::new("disc", DataType::Decimal(15, 2), true),
        Field::new("rate", DataType::Float64, true),
        Field::new("dt", DataType::Date32, true),
        Field::new("tag", DataType::Utf8, true),
    ]);
    let dim_schema = Schema::new(vec![
        Field::new("dk", DataType::Int32, false),
        Field::new("region", DataType::Utf8, false),
    ]);

    let n = 1_500usize;
    let fact_batch = RowVector::new(
        Arc::new(fact_schema.clone()),
        vec![
            Vector::from_scalars(
                &DataType::Int32,
                &(0..n)
                    .map(|i| V::Int32((i % 50) as i32))
                    .collect::<Vec<_>>(),
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Int64,
                &(0..n)
                    .map(|i| {
                        if i % 19 == 0 {
                            V::Null(DataType::Int64)
                        } else {
                            V::Int64((i % 40) as i64)
                        }
                    })
                    .collect::<Vec<_>>(),
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Decimal(15, 2),
                &(0..n)
                    .map(|i| {
                        if i % 23 == 0 {
                            V::Null(DataType::Decimal(15, 2))
                        } else {
                            V::Decimal128((i as i128 + 1) * 100, 15, 2)
                        }
                    })
                    .collect::<Vec<_>>(),
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Decimal(15, 2),
                &(0..n)
                    .map(|i| V::Decimal128((i % 10) as i128, 15, 2))
                    .collect::<Vec<_>>(),
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Float64,
                &(0..n)
                    .map(|i| {
                        if i % 17 == 0 {
                            V::Null(DataType::Float64)
                        } else {
                            V::Float64((i % 100) as f64 * 0.5)
                        }
                    })
                    .collect::<Vec<_>>(),
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Date32,
                &(0..n)
                    .map(|i| V::Date32(10_000 + (i % 365) as i32))
                    .collect::<Vec<_>>(),
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Utf8,
                &(0..n)
                    .map(|i| {
                        if i % 29 == 0 {
                            V::Null(DataType::Utf8)
                        } else {
                            V::Utf8(format!("item_{:02}", i % 15))
                        }
                    })
                    .collect::<Vec<_>>(),
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let dim_batch = RowVector::new(
        Arc::new(dim_schema.clone()),
        vec![
            Vector::from_scalars(
                &DataType::Int32,
                &(0..50i32).map(V::Int32).collect::<Vec<_>>(),
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Utf8,
                &(0..50)
                    .map(|i| V::Utf8(format!("R{}", i % 5)))
                    .collect::<Vec<_>>(),
            )
            .unwrap(),
        ],
    )
    .unwrap();

    let queries = [
        // Filter -> Project (LaneOut + PassThrough + Constant + Fallback Utf8) -> TopN
        "SELECT k, price * (CAST(1.00 AS DECIMAL(15, 2)) - disc) AS rev, qty > 20 AS big, UPPER(tag) AS utag, 42 AS c
         FROM fact
         WHERE dt >= DATE '1997-06-01' AND qty < 30 AND rate >= 5.0
         ORDER BY rev DESC, k ASC
         LIMIT 40",
        // Filter -> Project -> HashJoin -> Filter -> Project -> Sort
        "SELECT d.region, f.k, f.rev, f.rate2
         FROM (
             SELECT k, price * (CAST(1.00 AS DECIMAL(15, 2)) - disc) AS rev, rate * 2.0 AS rate2
             FROM fact
             WHERE qty BETWEEN 5 AND 25 AND disc <= CAST(0.07 AS DECIMAL(15, 2))
         ) f
         JOIN dim d ON f.k = d.dk
         WHERE f.rev > CAST(500.00 AS DECIMAL(15, 2))
         ORDER BY d.region, f.k",
        // 0% survival batch
        "SELECT k, price + disc AS s FROM fact WHERE qty > 1000 AND dt > DATE '2020-01-01'",
        // 100% survival batch
        "SELECT k, qty + 1 AS q1, price * disc AS pd FROM fact WHERE dt >= DATE '1990-01-01'",
    ];

    for batch_size in [63usize, 64, 256] {
        for sql in queries {
            let (rows_on, _) = run_sql_with_profile(
                sql,
                vec![
                    ("fact", fact_schema.clone(), vec![fact_batch.clone()]),
                    ("dim", dim_schema.clone(), vec![dim_batch.clone()]),
                ],
                4,
                batch_size,
                true,
            )
            .unwrap();
            let (rows_off, _) = run_sql_with_profile(
                sql,
                vec![
                    ("fact", fact_schema.clone(), vec![fact_batch.clone()]),
                    ("dim", dim_schema.clone(), vec![dim_batch.clone()]),
                ],
                4,
                batch_size,
                false,
            )
            .unwrap();
            assert_eq!(rows_on, rows_off, "mismatch for bs={batch_size} sql={sql}");
        }
    }

    // Verify explicit Filter -> Project physical plan restores FilterExec -> ProjectExec profile
    // tree.
    let source: Arc<dyn TableSource> = Arc::new(MemoryTableSource::new(
        "t",
        fact_schema.clone(),
        vec![fact_batch],
    ));
    for rate_limit in [30.0_f64, 0.0] {
        let plan = PhysicalPlan::Project {
            input: Box::new(PhysicalPlan::Filter {
                input: Box::new(PhysicalPlan::Filter {
                    input: Box::new(PhysicalPlan::Scan {
                        spec: TableScanSpec::new("t", fact_schema.clone()),
                    }),
                    predicate: col_ref(fact_schema.field(1))
                        .gt(lit(10i64))
                        .and(col_ref(fact_schema.field(1)).lt(lit(33i64))),
                }),
                predicate: col_ref(fact_schema.field(4)).lt(lit(rate_limit)),
            }),
            exprs: vec![
                col_ref(fact_schema.field(0)),
                col_ref(fact_schema.field(1)).add(lit(5i64)),
                col_ref(fact_schema.field(2)).sub(col_ref(fact_schema.field(3))),
            ],
            schema: Schema::new(vec![
                Field::new("k", DataType::Int32, false),
                Field::new("q5", DataType::Int64, true),
                Field::new("net", DataType::Decimal(16, 2), true),
            ]),
        };
        let aggregate = build_agg_plan(
            plan.clone(),
            vec![],
            vec![agg_expr(AggFunc::Count, None, DataType::Int64)],
            HashAggMode::Single,
        );
        for root in [&plan, &aggregate] {
            let run = |enabled| {
                let (batches, profile) = run_physical(Arc::clone(&source), root, 2, 128, enabled);
                let mut nodes = Vec::new();
                find_profile_kinds(&profile, &mut nodes);
                (collect_sorted_rows(&batches), nodes)
            };
            let (rows, nodes) = run(true);
            let (expected, reference) = run(false);
            assert_eq!(rows, expected);
            assert_eq!(nodes, reference);
            let filters: Vec<_> = nodes
                .iter()
                .filter(|(kind, ..)| *kind == ProfileOperatorKind::Filter)
                .map(|(_, input, output)| (*input, *output))
                .collect();
            assert_eq!(filters.len(), 2);
            assert_eq!(filters[1].0, n as u64);
            assert_eq!(filters[1].1, filters[0].0);
            assert!(filters[0].0 > filters[0].1);
            assert_eq!(filters[0].1 == 0, rate_limit == 0.0);
        }
    }
}

#[test]
fn fused_filter_project_dictionary_passthrough_and_single_col_fast_path() {
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("x", DataType::Int64, false),
        Field::new("label", DataType::Utf8, false),
    ]);
    let n = 512usize;
    let dict_vals = Arc::new(
        Vector::from_scalars(
            &DataType::Utf8,
            &[
                V::Utf8("A".into()),
                V::Utf8("B".into()),
                V::Utf8("C".into()),
            ],
        )
        .unwrap()
        .to_flat(),
    );
    let indices = AlignedBuffer::from_slice(&(0..n as u32).map(|i| i % 3).collect::<Vec<_>>());
    let dict_col = Vector::Dictionary(DictionaryVector {
        indices,
        values: Arc::clone(&dict_vals),
        nulls: None,
    });
    let batch = RowVector::new(
        Arc::new(schema.clone()),
        vec![
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&(0..n as i64).collect::<Vec<_>>()),
                nulls: None,
            }),
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(
                    &(0..n as i64).map(|i| (i % 20) - 5).collect::<Vec<_>>(),
                ),
                nulls: None,
            }),
            dict_col,
        ],
    )
    .unwrap();
    let source: Arc<dyn TableSource> =
        Arc::new(MemoryTableSource::new("t", schema.clone(), vec![batch]));

    // Multi-column filter + pass-through Dictionary(Utf8) + computed LaneOut: preserves
    // Arc<FlatVector>.
    let plan = PhysicalPlan::Project {
        input: Box::new(PhysicalPlan::Filter {
            input: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("t", schema.clone()),
            }),
            predicate: col("id").gt(lit(10i64)).and(col("x").gt(lit(0i64))),
        }),
        exprs: vec![col("label"), col("x").mul(lit(3i64))],
        schema: Schema::new(vec![
            Field::new("label", DataType::Utf8, false),
            Field::new("x3", DataType::Int64, false),
        ]),
    };
    let (out_on, _) = run_physical(Arc::clone(&source), &plan, 1, 256, true);
    let (out_off, _) = run_physical(Arc::clone(&source), &plan, 1, 256, false);
    assert_eq!(collect_sorted_rows(&out_on), collect_sorted_rows(&out_off));
    assert!(!out_on.is_empty());
    for b in &out_on {
        let Vector::Dictionary(d) = &b.columns[0] else {
            panic!("expected DictionaryVector preserved on pass-through");
        };
        assert!(Arc::ptr_eq(&d.values, &dict_vals));
    }

    // Single-column dictionary filter (takes CompiledFilter O(dict_size) fast path via replay).
    let dict_filter_plan = PhysicalPlan::Project {
        input: Box::new(PhysicalPlan::Filter {
            input: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("t", schema.clone()),
            }),
            predicate: col("label").eq(lit("B")),
        }),
        exprs: vec![col("label"), col("id").add(lit(1i64))],
        schema: Schema::new(vec![
            Field::new("label", DataType::Utf8, false),
            Field::new("id1", DataType::Int64, false),
        ]),
    };
    let (d_on, _) = run_physical(Arc::clone(&source), &dict_filter_plan, 1, 256, true);
    let (d_off, _) = run_physical(Arc::clone(&source), &dict_filter_plan, 1, 256, false);
    assert_eq!(collect_sorted_rows(&d_on), collect_sorted_rows(&d_off));
}

struct RejectingTracker;

impl EvalMemoryTracker for RejectingTracker {
    fn try_reserve(&self, bytes: usize) -> exn::Result<(), VectorError> {
        if bytes > 0 {
            exn::bail!(VectorError::new(
                ErrorCode::MemoryLimitExceeded,
                "forced scratch OOM"
            ));
        }
        Ok(())
    }

    fn release(&self, _bytes: usize) {}
}

#[test]
fn fused_filter_project_error_semantics_and_oom_propagation() {
    let schema = Schema::new(vec![
        Field::new("a", DataType::Int64, false),
        Field::new("b", DataType::Int64, false),
    ]);
    let batch = RowVector::new(
        Arc::new(schema.clone()),
        vec![
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&[100, 200, i64::MAX, 400]),
                nulls: None,
            }),
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&[0, 5, 1, 2]),
                nulls: None,
            }),
        ],
    )
    .unwrap();
    let source: Arc<dyn TableSource> = Arc::new(MemoryTableSource::new(
        "t",
        schema.clone(),
        vec![batch.clone()],
    ));

    // 1. Dead-lane division by zero is suppressed when filter excludes b = 0.
    let dead_lane_plan = PhysicalPlan::Project {
        input: Box::new(PhysicalPlan::Filter {
            input: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("t", schema.clone()),
            }),
            predicate: col("b").neq(lit(0i64)).and(col("a").lt(lit(1_000i64))),
        }),
        exprs: vec![Expr::BinaryExpr {
            left: Box::new(col("a")),
            op: BinaryOp::IntDiv,
            right: Box::new(col("b")),
            data_type: DataType::Int64,
        }],
        schema: Schema::new(vec![Field::new("q", DataType::Int64, false)]),
    };
    let (ok_on, _) = run_physical(Arc::clone(&source), &dead_lane_plan, 1, 64, true);
    let (ok_off, _) = run_physical(Arc::clone(&source), &dead_lane_plan, 1, 64, false);
    assert_eq!(collect_sorted_rows(&ok_on), collect_sorted_rows(&ok_off));

    // 2. Live-lane division by zero returns the canonical error.
    let div0_plan = PhysicalPlan::Project {
        input: Box::new(PhysicalPlan::Filter {
            input: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("t", schema.clone()),
            }),
            predicate: col("a").gt(lit(0i64)),
        }),
        exprs: vec![Expr::BinaryExpr {
            left: Box::new(col("a")),
            op: BinaryOp::IntDiv,
            right: Box::new(col("b")),
            data_type: DataType::Int64,
        }],
        schema: Schema::new(vec![Field::new("q", DataType::Int64, false)]),
    };
    let run_err = |plan: &PhysicalPlan| -> ErrorCode {
        let global = GlobalContext::isolated()
            .env("GOOSE_EXEC_PRIMITIVES", "1")
            .build();
        let _guard = global.enter();
        let cfg = ExecutionConfig::default()
            .with_num_drivers(1)
            .with_batch_size(64);
        let catalog = HashMap::from([("t".to_string(), Arc::clone(&source))]);
        let ctx = ExecutionContext::local(&cfg, &catalog);
        execute_physical_plan(plan, &ctx).unwrap_err().code
    };
    assert_eq!(run_err(&div0_plan), ErrorCode::DivisionByZero);

    // 3. Live-lane checked overflow returns the canonical Overflow error.
    let overflow_plan = PhysicalPlan::Project {
        input: Box::new(PhysicalPlan::Filter {
            input: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("t", schema.clone()),
            }),
            predicate: col("b").eq(lit(1i64)),
        }),
        exprs: vec![col("a").add(lit(1i64))],
        schema: Schema::new(vec![Field::new("s", DataType::Int64, false)]),
    };
    assert_eq!(run_err(&overflow_plan), ErrorCode::Overflow);

    // 4. EvalScratchGuard OOM returns MemoryLimitExceeded directly (never swallowed).
    let oom_plan = PhysicalPlan::Project {
        input: Box::new(PhysicalPlan::Filter {
            input: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("t", schema.clone()),
            }),
            predicate: col("b").gt(lit(0i64)),
        }),
        exprs: vec![col("a").sub(col("b"))],
        schema: Schema::new(vec![Field::new("d", DataType::Int64, false)]),
    };
    let global = GlobalContext::isolated()
        .env("GOOSE_EXEC_PRIMITIVES", "1")
        .build();
    let _guard = global.enter();
    let _scope = EvalMemoryScope::enter(Arc::new(RejectingTracker));
    let cfg = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_batch_size(64);
    let catalog = HashMap::from([("t".to_string(), Arc::clone(&source))]);
    let ctx = ExecutionContext::local(&cfg, &catalog);
    let err = execute_physical_plan(&oom_plan, &ctx).unwrap_err();
    assert_eq!(err.code, ErrorCode::MemoryLimitExceeded);
}

#[test]
fn deferred_cast_errors_survive_a_tight_projection_budget() {
    let _guard = GlobalContext::isolated()
        .env("GOOSE_EXEC_PRIMITIVES", "1")
        .build()
        .enter();
    let n = 4096;
    let schema = Schema::from_fields([
        Field::new("id", DataType::Int64, false),
        Field::new("s", DataType::Utf8, false),
    ]);
    let ids = Vector::Flat(FlatVector::Int64 {
        values: AlignedBuffer::from_fn(n + 1, |i| i as i64),
        nulls: None,
    });
    let dictionary = ["7", "bad"].map(|s| V::Utf8(s.into()));
    let strings = Vector::from_dictionary(
        AlignedBuffer::from_fn(n + 1, |i| u32::from(!(3..=6).contains(&i))),
        Vector::from_scalars(&DataType::Utf8, &dictionary).unwrap(),
        None,
    )
    .unwrap();
    let batch = RowVector::new(Arc::new(schema.clone()), vec![ids, strings])
        .unwrap()
        .slice(1, n);
    let source: Arc<dyn TableSource> =
        Arc::new(MemoryTableSource::new("t", schema.clone(), vec![batch]));
    let tables = HashMap::from([("t".to_owned(), source)]);
    let config = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_batch_size(n)
        .with_morsel_size(n);
    let ctx = ExecutionContext::local(&config, &tables);
    let run = |skip: i64| {
        // The pass-through keeps a lazy selection. WHERE excludes IDs >= 7
        // and CASE skips ID 2, leaving ID 1 as the only possible bad cast.
        let selected = PhysicalPlan::Project {
            input: Box::new(PhysicalPlan::Filter {
                input: Box::new(PhysicalPlan::Scan {
                    spec: TableScanSpec::new("t", schema.clone()),
                }),
                predicate: col("id").neq(lit(skip)),
            }),
            exprs: vec![col("id"), col("s")],
            schema: schema.clone(),
        };
        let plan = PhysicalPlan::Project {
            input: Box::new(PhysicalPlan::Filter {
                input: Box::new(selected),
                predicate: col("id").lt(lit(7_i64)),
            }),
            exprs: vec![Expr::Case {
                operand: None,
                when_then: vec![(
                    col("id").neq(lit(2_i64)),
                    goose_ir::cast(col("s"), DataType::Int64),
                )],
                else_expr: Some(Box::new(lit(-1_i64))),
                data_type: DataType::Int64,
            }],
            schema: Schema::from_fields([Field::new("v", DataType::Int64, false)]),
        };
        // The selections and compact CASE fit below one full Int64 column.
        // Replaying CASE on the original batch would mask the cast error with OOM.
        let pool = goose_exec::MemoryPool::new(n * size_of::<i64>() - 1);
        let scope = EvalMemoryScope::enter(pool.clone());
        let result = execute_physical_plan(&plan, &ctx);
        drop(scope);
        assert_eq!(pool.reserved_bytes(), 0);
        result
    };
    let (out, _) = run(1).unwrap();
    let values: Vec<_> = collect_sorted_rows(&out)
        .into_iter()
        .map(|row| row[0].0.clone())
        .collect();
    assert_eq!(values, [-1, 7, 7, 7, 7].map(V::Int64));
    assert_eq!(run(7).unwrap_err().code, ErrorCode::TypeMismatch);
}

#[test]
fn passthrough_admits_the_live_buffers_once() {
    #[derive(Clone, Copy)]
    enum Case {
        Alias,
        Decimal,
        Dictionary,
        Fallback,
    }

    let _guard = GlobalContext::isolated()
        .env("GOOSE_EXEC_PRIMITIVES", "1")
        .build()
        .enter();
    let n = 100;
    let kept = n * size_of::<u32>();
    let slab = MutableBuffer::<i64>::allocation_bytes_for_capacity(1);
    for (end, case, bytes) in [
        (1, Case::Alias, kept + slab),
        (
            99,
            Case::Alias,
            kept + MutableBuffer::<u16>::allocation_bytes_for_capacity(99),
        ),
        (1, Case::Decimal, kept + 3 * slab),
        (1, Case::Dictionary, kept + 3 * slab),
        // `TRY(y)` lowers natively as zero-copy pass-through, avoiding dead-column compaction.
        (1, Case::Fallback, kept + slab),
    ] {
        let fallback = matches!(case, Case::Fallback);
        let ty = match case {
            Case::Decimal | Case::Dictionary => DataType::Decimal(10, 2),
            Case::Alias | Case::Fallback => DataType::Int64,
        };
        let schema = Schema::from_fields([
            Field::new("x", DataType::Int64, ty.is_narrow_decimal()),
            Field::new("y", ty.clone(), false),
        ]);
        // One byte below the peak, the last gather must fail after widening succeeds.
        let x = Vector::Flat(FlatVector::Int64 {
            values: AlignedBuffer::from_fn(n, |row| row as i64),
            nulls: ty.is_narrow_decimal().then(|| {
                goose_vector::Bitmap::from_bools(
                    &(0..n).map(|row| row + 1 != n).collect::<Vec<_>>(),
                )
            }),
        });
        let y = |len| {
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_fn(len, |row| 42 + row as i64),
                nulls: None,
            })
        };
        let y = if matches!(case, Case::Dictionary) {
            // One selected row costs one slab if widened directly,
            // two if we allocate codes and widen the single entry.
            Vector::from_dictionary(AlignedBuffer::from_fn(n, |_| 0), y(1), None).unwrap()
        } else {
            y(n)
        };
        let batch = RowVector::new(Arc::new(schema.clone()), vec![x, y]).unwrap();
        let source = MemoryTableSource::new("t", schema.clone(), vec![batch]);
        let tables = HashMap::from([("t".to_owned(), Arc::new(source) as Arc<dyn TableSource>)]);
        let config = ExecutionConfig::default()
            .with_num_drivers(1)
            .with_batch_size(n);
        let ctx = ExecutionContext::local(&config, &tables);
        let x = col_ref(schema.field(0));
        let y = col_ref(schema.field(1));
        let (expressions, expected) = if fallback {
            (
                vec![Expr::Try(Box::new(y.clone())), y],
                [V::Int64(42), V::Int64(42)],
            )
        } else if ty.is_narrow_decimal() {
            (vec![y, x.clone()], [V::Decimal128(42, 10, 2), V::Int64(0)])
        } else {
            (vec![y.clone(), y], [V::Int64(42), V::Int64(42)])
        };
        let plan = PhysicalPlan::Project {
            input: Box::new(PhysicalPlan::Filter {
                input: Box::new(PhysicalPlan::Scan {
                    spec: TableScanSpec::new("t", schema.clone()),
                }),
                predicate: x.lt(lit(end as i64)),
            }),
            exprs: expressions,
            schema: Schema::from_fields([
                Field::new("a", ty.clone(), fallback),
                Field::new("b", DataType::Int64, ty.is_narrow_decimal()),
            ]),
        };
        for limit in [bytes - 1, bytes] {
            let pool = goose_exec::MemoryPool::new(limit);
            let scope = EvalMemoryScope::enter(pool.clone());
            let result = execute_physical_plan(&plan, &ctx);
            if limit < bytes {
                assert!(
                    result.is_err_and(|e| e.code == ErrorCode::MemoryLimitExceeded),
                    "end={end} type={ty} limit={limit}"
                );
                assert_eq!(pool.reserved_bytes(), 0);
            } else {
                let (out, _) = result.unwrap();
                assert_eq!(out.iter().map(RowVector::active_rows).sum::<usize>(), end);
                assert_eq!(out[0].get_row(0), expected);
                if end == 1 && ty == DataType::Int64 {
                    let first = out[0].column(0).storage_identity().unwrap();
                    assert_eq!(out[0].column(1).storage_identity(), Some(first));
                }
                assert_eq!(pool.peak_bytes(), limit);
            }
            drop(scope);
            assert_eq!(pool.reserved_bytes(), 0);
        }
    }
}

#[test]
fn compacted_projection_stays_within_its_output_reservation() {
    // A sparse first surviving tile can be followed by full ones.
    let n = 200usize;
    let schema = Schema::from_fields([Field::new("x", DataType::Int64, false)]);
    let data = RowVector::new(
        Arc::new(schema.clone()),
        vec![Vector::Flat(FlatVector::Int64 {
            values: AlignedBuffer::from_fn(n, |i| i as i64),
            nulls: None,
        })],
    )
    .unwrap();
    let source: Arc<dyn TableSource> =
        Arc::new(MemoryTableSource::new("t", schema.clone(), vec![data]));
    let x = col_ref(schema.field(0));
    let budget = MutableBuffer::<i64>::allocation_bytes_for_capacity(n)
        + MutableBuffer::<u64>::allocation_bytes_for_capacity(n.div_ceil(64));
    for (first, end, limit) in [
        (0, n, budget),
        (48, n, budget),
        (63, n, budget),
        (64, n, budget),
        (127, n, budget),
        (135, n, budget),
        (199, n, budget),
        // A single early survivor leaves a large backing allocation. Allow
        // and deny the extra reservation for a compact copy.
        (0, 1, budget * 2),
        (0, 1, budget),
    ] {
        let plan = PhysicalPlan::Project {
            input: Box::new(PhysicalPlan::Filter {
                input: Box::new(PhysicalPlan::Scan {
                    spec: TableScanSpec::new("t", schema.clone()),
                }),
                predicate: x
                    .clone()
                    .gt(lit(first as i64 - 1))
                    .and(x.clone().lt(lit(end as i64))),
            }),
            exprs: vec![x.clone().add(lit(1i64)), lit(true)],
            schema: Schema::from_fields([
                Field::new("next", DataType::Int64, false),
                Field::new("flag", DataType::Boolean, false),
            ]),
        };
        let pool = goose_exec::MemoryPool::new(limit);
        let scope = EvalMemoryScope::enter(pool.clone());
        let (out, _) = run_physical(Arc::clone(&source), &plan, 1, n, true);
        drop(scope);
        assert_eq!(pool.reserved_bytes(), 0);
        let mut retained = 0;
        let mut expected = first;
        for batch in out {
            batch
                .column(0)
                .visit_allocations(&mut |_, bytes| retained += bytes);
            for row in batch.active_indices() {
                expected += 1;
                assert_eq!(
                    batch.get_row(row),
                    [V::Int64(expected as i64), V::Boolean(true)]
                );
            }
        }
        assert_eq!(expected, end);
        if limit > budget {
            assert_eq!(
                retained,
                MutableBuffer::<i64>::allocation_bytes_for_capacity(1)
            );
        }
        assert!(
            retained <= pool.peak_bytes(),
            "first={first}, retained={retained}, peak={}",
            pool.peak_bytes()
        );
    }
}

#[test]
fn fused_filter_project_handles_upstream_sparse_and_dense_selection() {
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]);
    let n = 512usize;
    let base = RowVector::new(
        Arc::new(schema.clone()),
        vec![
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&(0..n as i64).collect::<Vec<_>>()),
                nulls: None,
            }),
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(
                    &(0..n as i64).map(|i| i * 3).collect::<Vec<_>>(),
                ),
                nulls: None,
            }),
        ],
    )
    .unwrap();
    // Sparse (~12.5% active) and dense (~75% active) pre-selected input batches.
    let sparse_sel = SelectivityVector::from_sorted_u32_indices(
        n,
        &(0..n as u32).filter(|i| i % 8 == 0).collect::<Vec<_>>(),
    );
    let dense_sel = SelectivityVector::from_bitmap(goose_vector::Bitmap::from_bools(
        &(0..n).map(|i| i % 4 != 0).collect::<Vec<_>>(),
    ));
    let source: Arc<dyn TableSource> = Arc::new(MemoryTableSource::new(
        "t",
        schema.clone(),
        vec![
            base.clone().with_selection(sparse_sel),
            base.with_selection(dense_sel),
        ],
    ));
    let plan = PhysicalPlan::Project {
        input: Box::new(PhysicalPlan::Filter {
            input: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("t", schema.clone()),
            }),
            predicate: col("id").gt(lit(20i64)).and(col("v").lt(lit(1_200i64))),
        }),
        exprs: vec![col("id"), col("v").add(col("id"))],
        schema: Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("sum_iv", DataType::Int64, false),
        ]),
    };
    let (on, _) = run_physical(Arc::clone(&source), &plan, 1, 256, true);
    let (off, _) = run_physical(Arc::clone(&source), &plan, 1, 256, false);
    assert_eq!(collect_sorted_rows(&on), collect_sorted_rows(&off));
    assert!(!collect_sorted_rows(&on).is_empty());
}

#[test]
fn fused_filter_project_after_not_in_mark_step_parity_and_profile() {
    let left_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("v", DataType::Int64, false),
    ]);
    let right_schema = Schema::new(vec![Field::new("rk", DataType::Int64, true)]);
    let mark_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("v", DataType::Int64, false),
        Field::new("__mark", DataType::Boolean, true),
    ]);

    let n = 512usize;
    let left_batch = RowVector::new(
        Arc::new(left_schema.clone()),
        vec![
            Vector::from_scalars(
                &DataType::Int64,
                &(0..n)
                    .map(|i| {
                        if i % 41 == 0 {
                            V::Null(DataType::Int64)
                        } else {
                            V::Int64((i % 100) as i64)
                        }
                    })
                    .collect::<Vec<_>>(),
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Int64,
                &(0..n).map(|i| V::Int64(i as i64)).collect::<Vec<_>>(),
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let right_batch = RowVector::new(
        Arc::new(right_schema.clone()),
        vec![
            Vector::from_scalars(
                &DataType::Int64,
                &(0..25i64).map(|i| V::Int64(i * 2)).collect::<Vec<_>>(),
            )
            .unwrap(),
        ],
    )
    .unwrap();

    let not_in_step = PhysicalPlan::Filter {
        input: Box::new(PhysicalPlan::HashJoin {
            build_side: BuildSide::Right,
            left: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("left_t", left_schema.clone()),
            }),
            right: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("right_t", right_schema.clone()),
            }),
            join_type: JoinType::LeftMarkIn,
            on: vec![(col("k"), col("rk"))],
            null_equals_null: vec![false],
            filter: None,
            schema: mark_schema,
            output_projection: None,
        }),
        predicate: Expr::UnaryExpr {
            op: UnaryOp::Not,
            expr: Box::new(col("__mark")),
            data_type: DataType::Boolean,
        },
    };
    let plan = PhysicalPlan::Project {
        input: Box::new(PhysicalPlan::Filter {
            input: Box::new(not_in_step),
            predicate: col("v").gt(lit(50i64)).and(col("v").lt(lit(450i64))),
        }),
        exprs: vec![
            col("k"),
            col("v").mul(lit(2i64)).add(lit(1i64)),
            col("__mark"),
        ],
        schema: Schema::new(vec![
            Field::new("k", DataType::Int64, true),
            Field::new("v2p1", DataType::Int64, false),
            Field::new("mark_out", DataType::Boolean, true),
        ]),
    };

    let left_src: Arc<dyn TableSource> = Arc::new(MemoryTableSource::new(
        "left_t",
        left_schema.clone(),
        vec![left_batch.clone()],
    ));
    let right_src: Arc<dyn TableSource> = Arc::new(MemoryTableSource::new(
        "right_t",
        right_schema.clone(),
        vec![right_batch.clone()],
    ));

    let run = |primitives_on: bool| -> (SortedRows, ExecutionProfileNode) {
        let global = GlobalContext::isolated()
            .env(
                "GOOSE_EXEC_PRIMITIVES",
                if primitives_on { "1" } else { "0" },
            )
            .build();
        let _guard = global.enter();
        let cfg = ExecutionConfig::default()
            .with_num_drivers(2)
            .with_batch_size(128)
            .with_morsel_size(128);
        let catalog = HashMap::from([
            ("left_t".to_string(), Arc::clone(&left_src)),
            ("right_t".to_string(), Arc::clone(&right_src)),
        ]);
        let ctx = ExecutionContext::local(&cfg, &catalog);
        let (batches, profile) = execute_physical_plan(&plan, &ctx).unwrap();
        (
            collect_sorted_rows(&batches),
            profile.root.expect("profile root"),
        )
    };

    let (rows_on, prof_on) = run(true);
    let (rows_off, _) = run(false);
    assert_eq!(rows_on, rows_off);
    assert!(!rows_on.is_empty());
    // Every surviving row must have `__mark == false` (not in right_t, non-null key).
    for row in &rows_on {
        assert_eq!(row[2].0, V::Boolean(false));
    }

    let mut nodes = Vec::new();
    find_profile_kinds(&prof_on, &mut nodes);
    assert_eq!(nodes[0].0, ProfileOperatorKind::Project);
    assert_eq!(nodes[0].2, rows_on.len() as u64);
    assert_eq!(nodes[1].0, ProfileOperatorKind::Filter);
    assert_eq!(nodes[1].2, rows_on.len() as u64);

    // Also verify end-to-end SQL NOT IN -> Filter -> Project parity.
    let sql = "SELECT k, v * 2 + 1 AS v2p1 FROM left_t WHERE k NOT IN (SELECT rk FROM right_t) AND v > 50 AND v < 450";
    let (sql_on, _) = run_sql_with_profile(
        sql,
        vec![
            ("left_t", left_schema.clone(), vec![left_batch.clone()]),
            ("right_t", right_schema.clone(), vec![right_batch.clone()]),
        ],
        2,
        128,
        true,
    )
    .unwrap();
    let (sql_off, _) = run_sql_with_profile(
        sql,
        vec![
            ("left_t", left_schema.clone(), vec![left_batch]),
            ("right_t", right_schema, vec![right_batch]),
        ],
        2,
        128,
        false,
    )
    .unwrap();
    let left_schema_for_const = left_schema;
    assert_eq!(sql_on, sql_off);
    assert_eq!(sql_on.len(), rows_on.len());

    // Regression check: constant-only filter predicate (`filter_used_cols.is_empty()`) must not
    // panic during `FusedFilterProjectOp::try_compile`.
    let const_pred_plan = PhysicalPlan::Project {
        input: Box::new(PhysicalPlan::Filter {
            input: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("left_t", left_schema_for_const),
            }),
            predicate: lit(1i64).eq(lit(0i64)),
        }),
        exprs: vec![col("k"), col("v").add(lit(1i64))],
        schema: Schema::new(vec![
            Field::new("k", DataType::Int64, true),
            Field::new("v1", DataType::Int64, false),
        ]),
    };
    let (const_on, _) = {
        let global = GlobalContext::isolated()
            .env("GOOSE_EXEC_PRIMITIVES", "1")
            .build();
        let _guard = global.enter();
        let cfg = ExecutionConfig::default().with_num_drivers(1);
        let catalog = HashMap::from([("left_t".to_string(), Arc::clone(&left_src))]);
        let ctx = ExecutionContext::local(&cfg, &catalog);
        execute_physical_plan(&const_pred_plan, &ctx).unwrap()
    };
    assert!(collect_sorted_rows(&const_on).is_empty());
}

#[test]
#[ignore = "release A/B benchmark for Track 1B FusedFilterProject"]
fn bench_track1b_release() {
    use fastant::Instant;

    let n = 1_000_000usize;
    let (schema, batches) = make_agg_dataset_chunked(n, 4096);
    let source: Arc<dyn TableSource> =
        Arc::new(MemoryTableSource::new("t", schema.clone(), batches));
    let scan = PhysicalPlan::Scan {
        spec: TableScanSpec::new("t", schema.clone()),
    };
    let filtered = PhysicalPlan::Filter {
        input: Box::new(scan),
        predicate: col("flag").eq(lit(1i32)).and(col("v_i64").gt(lit(0i64))),
    };
    let projected = PhysicalPlan::Project {
        input: Box::new(filtered),
        exprs: vec![
            col("g32"),
            col("gtag"),
            col("v_i64").mul(lit(2i64)).add(lit(7i64)),
            col("v_dec"),
            col("v_f64").mul(lit(1.25f64)),
        ],
        schema: Schema::new(vec![
            Field::new("g32", DataType::Int32, true),
            Field::new("gtag", DataType::Utf8, true),
            Field::new("p_i64", DataType::Int64, true),
            Field::new("p_dec", DataType::Decimal(15, 2), true),
            Field::new("p_f64", DataType::Float64, true),
        ]),
    };
    let aggs = vec![
        agg_expr(AggFunc::Count, None, DataType::Int64),
        agg_expr(AggFunc::Sum, Some(col("p_i64")), DataType::Int64),
        agg_expr(AggFunc::Sum, Some(col("p_dec")), DataType::Decimal(38, 2)),
        agg_expr(AggFunc::Avg, Some(col("p_f64")), DataType::Float64),
    ];
    let partial_final_global = build_two_phase_agg_plan(projected.clone(), vec![], aggs.clone());
    let partial_final_grouped =
        build_two_phase_agg_plan(projected.clone(), vec![col("g32"), col("gtag")], aggs);
    let high_sel_filtered = PhysicalPlan::Filter {
        input: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("t", schema.clone()),
        }),
        predicate: col("flag").neq(lit(0i32)).and(col("v_i64").gt(lit(0i64))),
    };
    let high_sel_projected = PhysicalPlan::Project {
        input: Box::new(high_sel_filtered),
        exprs: vec![
            col("g32"),
            col("gtag"),
            col("v_i64").mul(lit(2i64)).add(lit(7i64)),
            col("v_dec"),
            col("v_f64").mul(lit(1.25f64)),
        ],
        schema: projected.schema(),
    };

    let bench_plan = |label: &str, plan: &PhysicalPlan| {
        let mut off_ms = Vec::new();
        let mut on_ms = Vec::new();
        // Warmup
        let _ = run_physical(Arc::clone(&source), plan, 4, 4096, false);
        let _ = run_physical(Arc::clone(&source), plan, 4, 4096, true);
        // A/B/B/A x 3
        for order in [false, true, true, false, false, true] {
            let t0 = Instant::now();
            let (out, _) = run_physical(Arc::clone(&source), plan, 4, 4096, order);
            let ms = t0.elapsed().as_secs_f64() * 1000.0;
            assert!(!out.is_empty());
            if order {
                on_ms.push(ms);
            } else {
                off_ms.push(ms);
            }
        }
        off_ms.sort_by(f64::total_cmp);
        on_ms.sort_by(f64::total_cmp);
        let med_off = off_ms[off_ms.len() / 2];
        let med_on = on_ms[on_ms.len() / 2];
        eprintln!(
            "[Track1B] {label}: OFF={med_off:.2}ms ON={med_on:.2}ms speedup={:.2}x",
            med_off / med_on
        );
    };

    bench_plan("partial_final_global_1M_10pct", &partial_final_global);
    bench_plan("partial_final_grouped64_1M_10pct", &partial_final_grouped);
    bench_plan("fused_filter_project_1M_10pct", &projected);
    bench_plan("fused_filter_project_1M_40pct", &high_sel_projected);

    // TPC-H SF=0.2 (1.2M lineitem rows) A/B/B/A across Q01/Q03/Q05/Q06/Q07/Q08/Q09/Q14/Q19.
    let mut spec = goose_sample::SampleMountSpec::for_dataset(goose_sample::SampleDataset::Tpch);
    spec.scale_factor = 0.2;
    let tables: Vec<(&'static str, Arc<dyn TableSource>)> =
        goose_sample::sample_dataset_tables("tpch")
            .unwrap()
            .iter()
            .map(|&name| {
                (
                    name,
                    Arc::new(spec.open(name, name).unwrap()) as Arc<dyn TableSource>,
                )
            })
            .collect();

    let mut total_off = 0.0f64;
    let mut total_on = 0.0f64;
    for q in [1, 3, 5, 6, 7, 8, 9, 14, 19] {
        let sql = goose_sample::lookup_sample_query("tpch", q).unwrap();
        let run_q = |primitives_on: bool| -> (f64, SortedRows) {
            let global = GlobalContext::isolated()
                .env(
                    "GOOSE_EXEC_PRIMITIVES",
                    if primitives_on { "1" } else { "0" },
                )
                .build();
            let _guard = global.enter();
            let cfg = ExecutionConfig::default()
                .with_num_drivers(8)
                .with_batch_size(4096)
                .with_morsel_size(4096);
            let mut ctx = SessionContext::with_config(cfg);
            for (name, src) in &tables {
                ctx.register_table(*name, Arc::clone(src));
            }
            let logical = ctx.query_logical_plan(sql).unwrap();
            let optimized = ctx.optimize_logical(&logical).unwrap();
            let t0 = Instant::now();
            let (out, _) = ctx.execute_logical_plan(optimized).unwrap();
            let ms = t0.elapsed().as_secs_f64() * 1000.0;
            (ms, collect_sorted_rows(&out))
        };
        let (_, warm_off) = run_q(false);
        let (_, warm_on) = run_q(true);
        assert_eq!(warm_on, warm_off, "TPC-H Q{q:02} parity mismatch");
        let mut off_ms = Vec::new();
        let mut on_ms = Vec::new();
        for order in [false, true, true, false, false, true] {
            let (ms, _) = run_q(order);
            if order {
                on_ms.push(ms);
            } else {
                off_ms.push(ms);
            }
        }
        off_ms.sort_by(f64::total_cmp);
        on_ms.sort_by(f64::total_cmp);
        let med_off = off_ms[off_ms.len() / 2];
        let med_on = on_ms[on_ms.len() / 2];
        total_off += med_off;
        total_on += med_on;
        eprintln!(
            "[Track1B TPCH SF0.2] Q{q:02}: OFF={med_off:.2}ms ON={med_on:.2}ms speedup={:.2}x",
            med_off / med_on
        );
    }
    eprintln!(
        "[Track1B TPCH SF0.2] TOTAL(9Q): OFF={total_off:.2}ms ON={total_on:.2}ms speedup={:.2}x",
        total_off / total_on
    );
}
